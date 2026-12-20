package service

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// RenewalShadow accepts explicit, reviewed replay inputs only. It has no
// reference to the panel, a scheduler, a Runtime or any dispatch function.
type RenewalShadow struct {
	db        *gorm.DB
	authority string
	epoch     int64
}

type RenewalSeed struct {
	Contracts []RenewalContract
	Members   []RenewalMember
	Inbounds  []RenewalInbound
}

type RenewalStop struct {
	Reason lc.StopReason `json:"reason"`
	Scope  string        `json:"scope"`
	Actor  string        `json:"actor"`
	Since  int64         `json:"since"`
	Window *int64        `json:"window,omitempty"`
	Period *int64        `json:"period,omitempty"`
}

type RenewalDeadline struct {
	EndMS, DelayedMS, ActivationVersion, FirstUseMS int64
	ActivationPeriod                                *int64
}

type RenewalContract struct {
	ContractID, UnitID, AuthorityID, Role, Owner, Kind, BindingID        string
	Epoch, Period, Revision, Spent, ParentResetGeneration, SchemaVersion int64
	RenewalPolicy                                                        `gorm:"embedded"`
	RenewalDeadline                                                      `gorm:"embedded"`
	Stops                                                                []RenewalStop `gorm:"serializer:json"`
	Deleted                                                              bool
}

type RenewalBytes struct{ Up, Down int64 }

func (b RenewalBytes) valid() bool { return b.Up >= 0 && b.Down >= 0 && b.Up <= math.MaxInt64-b.Down }

func (b RenewalBytes) plus(d RenewalBytes) (RenewalBytes, error) {
	total := RenewalBytes{b.Up + d.Up, b.Down + d.Down}
	if !b.valid() || !d.valid() || !total.valid() {
		return b, errRenewalInvalid
	}
	return total, nil
}

func (b RenewalBytes) minus(d RenewalBytes) RenewalBytes {
	return RenewalBytes{b.Up - d.Up, b.Down - d.Down}
}
func (b RenewalBytes) depleted(limit int64) bool { return limit > 0 && b.Up+b.Down >= limit }

type RenewalChild struct {
	Email, Group, Standalone               string
	Live, Lifetime                         RenewalBytes
	LastOnline, CoveredThrough, GroupEpoch int64
	Barrier                                bool
}

type RenewalMember struct {
	ClientID, ContractID               string
	ClientRowID                        *int64
	Membership, MemberRevision, Window int64
	Child                              RenewalChild    `gorm:"serializer:json"`
	Stops                              []RenewalStop   `gorm:"serializer:json"`
	Sources                            []RenewalSource `gorm:"serializer:json"`
	Deleted                            bool
}

type RenewalSource struct {
	ID, Stream, Enrollment     string
	EnrolledMS, NoUseThroughMS int64
	Links                      []RenewalLink
}

type RenewalLink struct {
	InboundID, Landing string
	// Preserve protocol-specific keys and ordered arrays for this link.
	Settings json.RawMessage
}

type RenewalInbound struct {
	ID, Target, Boot  string
	Node, EnableEpoch int64
	Disabled          bool
	Config            lc.LifecycleInbound `gorm:"serializer:json"`
}

type shadowState struct {
	Contracts map[string]*RenewalContract
	Members   []*RenewalMember
	Inbounds  map[string]*RenewalInbound
}

func decimal(n int64) string { return strconv.FormatInt(n, 10) }

func NewRenewalShadow(authority string, epoch, now int64, seed RenewalSeed) (*RenewalShadow, error) {
	if !lc.ValidID(authority) || epoch <= 0 || now <= 0 {
		return nil, errRenewalInvalid
	}
	db, err := database.NewLifecycleShadow()
	if err != nil {
		return nil, err
	}
	s := &RenewalShadow{db, authority, epoch}
	if err = db.AutoMigrate(&model.ClientRecord{}, &xray.ClientTraffic{}, &model.ClientGroup{}, &model.TrafficHourly{}, &RenewalInbound{}); err == nil {
		err = db.Transaction(func(tx *gorm.DB) error { return s.seed(tx, now, seed) })
	}
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

func (s *RenewalShadow) Close() error {
	pool, err := s.db.DB()
	if err != nil {
		return err
	}
	return pool.Close()
}

func (s *RenewalShadow) seed(tx *gorm.DB, now int64, seed RenewalSeed) error {
	if err := tx.Exec("CREATE TABLE shadow_parent_reset(contract_id TEXT PRIMARY KEY, covered_through INTEGER NOT NULL CHECK(covered_through>0)) STRICT").Error; err != nil {
		return err
	}
	if err := tx.Exec("INSERT INTO cutover_unit VALUES('replay','shadow','','','{}',?,'{}')", decimal(now)).Error; err != nil {
		return err
	}
	nodes := map[string]int64{}
	boots := map[string]string{}
	ids := map[int64]string{}
	for _, i := range seed.Inbounds {
		if !lc.ValidID(i.ID) || !lc.ValidID(i.Target) || !lc.ValidID(i.Boot) || i.EnableEpoch <= 0 || i.Node < 0 || i.Target == s.authority {
			return errRenewalInvalid
		}
		if n, ok := nodes[i.Target]; ok && n != i.Node || ids[i.Node] != "" && ids[i.Node] != i.Target {
			return errRenewalInvalid
		}
		if boots[i.Target] != "" && boots[i.Target] != i.Boot {
			return errRenewalInvalid
		}
		boots[i.Target] = i.Boot
		nodes[i.Target], ids[i.Node] = i.Node, i.Target
		if err := tx.Create(&i).Error; err != nil {
			return err
		}
	}
	for _, c := range seed.Contracts {
		if c.AuthorityID != "" && c.AuthorityID != s.authority || c.Epoch != 0 && c.Epoch != s.epoch || c.Owner != "" && c.Role != c.Owner {
			return database.ErrLifecycleConflict
		}
		if !lc.ValidID(c.ContractID) || !lc.ValidID(c.BindingID) || c.Role != "master" && c.Role != "local" || c.Deleted || !c.valid() {
			return errRenewalInvalid
		}
		c.UnitID, c.SchemaVersion, c.AuthorityID, c.Epoch, c.Owner = "replay", 1, s.authority, s.epoch, c.Role
		for _, stop := range c.Stops {
			validScope := stop.Scope == "contract" || c.Kind == "account" && stop.Scope == "parent"
			if !validScope || stop.Reason == lc.Account {
				return errRenewalInvalid
			}
		}
		if c.Stops == nil {
			c.Stops = []RenewalStop{}
		}
		if err := tx.Table("lifecycle_contract").Create(&c).Error; err != nil {
			return err
		}
	}
	emails := map[string]bool{}
	for _, m := range seed.Members {
		email := strings.ToLower(m.Child.Email)
		if !lc.ValidID(m.ClientID) || !lc.ValidID(email) || m.Child.CoveredThrough < 0 || m.Child.CoveredThrough > now || m.Child.GroupEpoch < 0 || m.Child.LastOnline < 0 || m.Child.LastOnline > now || emails[email] || validateClientEmail(m.Child.Email) != nil || m.Deleted || !m.Child.Live.valid() || !m.Child.Lifetime.valid() {
			return errRenewalInvalid
		}
		emails[email] = true
		row := model.ClientRecord{Email: m.Child.Email, Group: m.Child.Group}
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		m.ClientRowID = new(int64(row.Id))
		if m.Stops == nil {
			m.Stops = []RenewalStop{}
		}
		if m.Sources == nil {
			m.Sources = []RenewalSource{}
		}
		if err := tx.Table("lifecycle_member").Create(&m).Error; err != nil {
			return err
		}
		if err := tx.Create(&xray.ClientTraffic{Email: m.Child.Email}).Error; err != nil {
			return err
		}
	}
	st, err := s.load(tx)
	if err != nil {
		return err
	}
	before, err := s.load(tx)
	if err != nil {
		return err
	}
	for _, m := range st.Members {
		own, c := st.Contracts[m.Child.Standalone], st.Contracts[m.ContractID]
		if own == nil || own.Kind != "standalone" || own.BindingID != m.ClientID || c == nil || c != own && c.Kind != "account" {
			return errRenewalInvalid
		}
		if own == c && hasStop(m.Stops, lc.Manual) {
			own.stop(lc.Manual, true, "seed", 0)
			m.stop(lc.Manual, false, "seed")
		}
		if own != c {
			if own.quarantined() || own.ActivationPeriod != nil && c.ActivationPeriod != nil {
				m.stop(lc.MigrationLegacy, true, "ambiguous-binding")
			}
			if hasStop(own.Stops, lc.Manual) {
				m.stop(lc.Manual, true, "bound-manual")
			}
		}
		if err = st.bindSources(tx, m, now); err != nil {
			return err
		}
		if err = st.bindContribution(tx, m); err != nil {
			return err
		}
	}
	for _, c := range st.Contracts {
		if c.Kind == "standalone" && (st.member(c.BindingID) == nil || st.member(c.BindingID).Child.Standalone != c.ContractID) {
			return errRenewalInvalid
		}
	}
	// Imported stops and usage must restrict even the first projection.
	if err = st.evaluate(tx, now, "seed"); err != nil {
		return err
	}
	return st.persist(tx, before, true)
}

func (c *RenewalContract) valid() bool {
	if !c.RenewalPolicy.valid(c.Spent) || c.EndMS < 0 || c.DelayedMS < 0 || c.FirstUseMS < 0 {
		return false
	}
	if c.ActivationPeriod == nil {
		return c.DelayedMS == 0 && c.FirstUseMS == 0
	}
	return *c.ActivationPeriod == c.Period && c.ActivationVersion > 0 && (c.DelayedMS > 2000 && c.EndMS == 0 && c.FirstUseMS == 0 || c.DelayedMS == 0 && c.FirstUseMS > 0 && c.EndMS-c.FirstUseMS > 2000)
}

func (s *RenewalShadow) load(tx *gorm.DB) (*shadowState, error) {
	var cs []*RenewalContract
	var is []*RenewalInbound
	st := &shadowState{Contracts: map[string]*RenewalContract{}, Inbounds: map[string]*RenewalInbound{}}
	if err := tx.Table("lifecycle_contract").Find(&cs).Error; err != nil {
		return nil, err
	}
	if err := tx.Table("lifecycle_member").Order("client_id").Find(&st.Members).Error; err != nil {
		return nil, err
	}
	if err := tx.Find(&is).Error; err != nil {
		return nil, err
	}
	for _, c := range cs {
		if c.AuthorityID != s.authority || c.Epoch != s.epoch || c.Owner != c.Role || c.Role == "node" || c.UnitID != "replay" {
			return nil, database.ErrLifecycleConflict
		}
		st.Contracts[c.ContractID] = c
	}
	for _, i := range is {
		st.Inbounds[i.ID] = i
	}
	return st, nil
}

func (st *shadowState) member(id string) *RenewalMember {
	for _, m := range st.Members {
		if m.ClientID == id {
			return m
		}
	}
	return nil
}

func (st *shadowState) children(id string) []*RenewalMember {
	var ms []*RenewalMember
	for _, m := range st.Members {
		if m.ContractID == id && !m.Deleted {
			ms = append(ms, m)
		}
	}
	return ms
}

func (st *shadowState) persist(tx *gorm.DB, before *shadowState, initial bool) error {
	dirty := map[string]bool{}
	if initial {
		for id := range st.Inbounds {
			dirty[id] = true
		}
	}
	for id, c := range st.Contracts {
		if reflect.DeepEqual(c, before.Contracts[id]) {
			continue
		}
		if c.Revision == math.MaxInt64 {
			return errRenewalInvalid
		}
		c.Revision++
		if err := tx.Table("lifecycle_contract").Where("contract_id=?", id).Select("*").Omit("contract_id", "binding_id", "kind").Updates(c).Error; err != nil {
			return err
		}
	}
	for i, m := range st.Members {
		old := before.Members[i]
		c, own := st.Contracts[m.ContractID], st.Contracts[m.Child.Standalone]
		if old.Deleted {
			continue
		}
		changed := c.Revision != before.Contracts[c.ContractID].Revision ||
			own.Revision != before.Contracts[own.ContractID].Revision ||
			m.Window != old.Window || m.Membership != old.Membership ||
			m.Deleted != old.Deleted || m.Child.Barrier != old.Child.Barrier ||
			!reflect.DeepEqual(m.Stops, old.Stops)
		if changed {
			if m.MemberRevision == math.MaxInt64 {
				return errRenewalInvalid
			}
			m.MemberRevision++
		}
		if initial || changed {
			for _, member := range []*RenewalMember{old, m} {
				for _, source := range member.Sources {
					for _, link := range source.Links {
						dirty[link.InboundID] = true
					}
				}
			}
		}
		if !reflect.DeepEqual(m, old) {
			if err := tx.Table("lifecycle_member").Where("client_id=?", m.ClientID).Select("*").Omit("client_id").Updates(m).Error; err != nil {
				return err
			}
		}
		if initial || changed || m.Child.Live != old.Child.Live || m.Child.LastOnline != old.Child.LastOnline {
			if err := st.projectClient(tx, m); err != nil {
				return err
			}
		}
	}
	for id, in := range st.Inbounds {
		if *in != *before.Inbounds[id] {
			if err := tx.Save(in).Error; err != nil {
				return err
			}
			dirty[id] = true
		}
		if dirty[id] {
			if err := st.publish(tx, in); err != nil {
				return err
			}
		}
	}
	return nil
}
