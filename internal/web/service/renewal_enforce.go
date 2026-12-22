package service

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// EnforceRuntime reconciles a managed inbound without disturbing unchanged credentials.
type EnforceRuntime interface {
	AddInbound(ctx context.Context, ib *model.Inbound) error
	DelInbound(ctx context.Context, ib *model.Inbound) error
	AddUser(ctx context.Context, ib *model.Inbound, userMap map[string]any) error
	RemoveUser(ctx context.Context, ib *model.Inbound, email string) error
	RunningInbounds() []xray.InboundConfig
}

// ReplicaEnforcer drives the runtime from committed replica state: it removes
// revoked credentials, installs granted ones, verifies the result and applies
// the D7 restart bound for withdrawals from serving.
type ReplicaEnforcer struct {
	store    *replica.Store
	db       *gorm.DB
	rt       EnforceRuntime
	teardown *replica.Teardown

	mu   sync.Mutex
	live bool
}

func NewReplicaEnforcer(store *replica.Store, rt EnforceRuntime, core replica.CoreControl, restartOnDisable bool) (*ReplicaEnforcer, error) {
	if store == nil || rt == nil || core == nil {
		return nil, lc.ErrInvalid
	}
	teardown, err := replica.NewTeardown(restartOnDisable, core)
	if err != nil {
		return nil, err
	}
	return &ReplicaEnforcer{store: store, db: database.GetDB(), rt: rt, teardown: teardown}, nil
}

// Enforce applies every outstanding generation. Denials are already durable
// before any runtime call, and a failure keeps the inbound pending.
func (e *ReplicaEnforcer) Enforce(ctx context.Context, nowMS int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.live {
		store, err := ReplicaStore()
		if err != nil {
			return err
		}
		e.store, e.db = store, database.GetDB()
	}
	work, err := e.store.Pending()
	if err != nil {
		return err
	}
	if len(work) > 0 && e.live {
		immediate, err := (&SettingService{}).GetRestartXrayOnClientDisable()
		e.teardown.SetImmediate(err != nil || immediate)
	}
	var failures []error
	for _, w := range work {
		plan, err := e.store.Plan(w.AuthorityID, w.TargetID, w.InboundID, nowMS)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if err = e.enforceOne(ctx, plan, nowMS); err != nil {
			logger.Warningf("lifecycle enforcement failed for %s/%s: %v", w.TargetID, w.InboundID, err)
			failures = append(failures, err)
		}
	}
	return errors.Join(append(failures, e.runTeardown(ctx, nowMS), releaseDeletedInbounds(e.db))...)
}

func (e *ReplicaEnforcer) enforceOne(ctx context.Context, plan replica.InboundPlan, nowMS int64) error {
	ib, err := e.boundInbound(plan)
	if err != nil {
		return err
	}
	if plan.Deleted && ib == nil {
		return e.confirmAbsent(plan, nowMS)
	}
	conflict, err := e.withholdForeignEmails(&plan, ib)
	if err != nil {
		return err
	}
	retagRefused, err := e.keepTagOnCollision(&plan, ib)
	if err != nil {
		return err
	}
	granted := map[string]bool{}
	for _, l := range plan.Links {
		if l.Granted {
			granted[l.Email] = true
		}
	}
	removedBefore, err := e.confirmedRemovals(plan)
	if err != nil {
		return err
	}
	// A link not yet confirmed removed may still own the credential running under its email.
	holders := map[string]bool{}
	contested := map[string]bool{}
	for _, l := range plan.Links {
		if removedBefore[l.ClientID] {
			continue
		}
		holders[l.Email] = true
		contested[l.Email] = contested[l.Email] || !l.Granted
	}
	settings, clients, err := installedSettings(plan.Apply.Inbound.Settings, granted)
	if err != nil {
		return err
	}
	if ib == nil {
		if ib, err = e.createLocalInbound(plan, settings); err != nil {
			return err
		}
	}
	old := *ib
	b := plan.Apply.Inbound
	oldBase, _, err := installedSettings(old.Settings, nil)
	if err != nil {
		return err
	}
	newBase, _, err := installedSettings(settings, nil)
	if err != nil {
		return err
	}
	rebuild := oldBase != newBase || old.Port != b.Port || old.Listen != b.Listen || old.Protocol != model.Protocol(b.Protocol) || old.StreamSettings != b.StreamSettings || old.Sniffing != b.Sniffing || old.Tag != b.Tag
	ib.Port, ib.Listen, ib.Protocol, ib.StreamSettings, ib.Sniffing, ib.Tag, ib.Remark = b.Port, b.Listen, model.Protocol(b.Protocol), b.StreamSettings, b.Sniffing, b.Tag, b.Remark
	ib.TrafficReset, ib.TrafficResetDay = b.TrafficReset, b.TrafficResetDay
	ib.Settings = settings
	ib.Enable = plan.Enabled && !plan.Deleted
	if err = e.db.Model(&model.Inbound{}).Where("id=?", ib.Id).Updates(map[string]any{
		"tag": ib.Tag, "settings": ib.Settings, "enable": ib.Enable, "protocol": ib.Protocol, "port": ib.Port,
		"listen": ib.Listen, "stream_settings": ib.StreamSettings, "sniffing": ib.Sniffing,
		"remark": ib.Remark, "traffic_reset": ib.TrafficReset, "traffic_reset_day": ib.TrafficResetDay,
	}).Error; err != nil {
		return err
	}
	running, present := e.runningEmails(old.Tag)
	ranBefore := maps.Clone(running)
	hashes := map[string]string{}
	rotated := map[string]bool{}
	for _, l := range plan.Links {
		if l.Granted {
			raw, err := json.Marshal(clients[l.Email])
			if err != nil {
				return err
			}
			hashes[l.ClientID] = wirecodec.Sha256Hex(raw)
			rotated[l.Email] = running[l.Email] && (hashes[l.ClientID] != l.CredentialHash || contested[l.Email])
		}
	}
	if rebuild && present {
		if err = e.rt.DelInbound(ctx, &old); err != nil {
			return e.recoverRemoval(ctx, plan, nowMS, err)
		}
		present = false
	}
	statuses := make([]lc.LifecycleStatus, 0, len(plan.Links))
	withdrawn := map[string]bool{}
	switch {
	case plan.Deleted || !plan.Enabled:
		if present {
			if err = e.rt.DelInbound(ctx, ib); err != nil {
				return e.recoverRemoval(ctx, plan, nowMS, err)
			}
		}
		for _, l := range plan.Links {
			withdrawn[l.Email] = running[l.Email]
		}
	case !present:
		if err = e.rt.AddInbound(ctx, lockedInbound(ib)); err != nil {
			if rebuild {
				return e.recoverRemoval(ctx, plan, nowMS, err)
			}
			return err
		}
	default:
		// A rename can leave an old user with no remaining link under that name.
		for email := range running {
			if granted[email] && !rotated[email] {
				continue
			}
			if err = e.rt.RemoveUser(ctx, ib, email); err != nil {
				return e.recoverRemoval(ctx, plan, nowMS, err)
			}
			withdrawn[email] = !granted[email]
			delete(running, email)
		}
		for _, l := range plan.Links {
			if !l.Granted || running[l.Email] {
				continue
			}
			client, ok := clients[l.Email]
			if !ok {
				return lc.ErrInvalid
			}
			user, err := coreUser(ib, client)
			if err != nil {
				return err
			}
			if err = e.rt.AddUser(ctx, ib, user); err != nil {
				return e.recoverRemoval(ctx, plan, nowMS, err)
			}
		}
	}
	if r, ok := e.rt.(interface{ RecordLifecycleInbound(*model.Inbound) }); ok && ib.Enable && present {
		r.RecordLifecycleInbound(ib)
	}
	// Verify against the running core, never against the request we sent.
	after, _ := e.runningEmails(ib.Tag)
	runtime := "denied"
	for email := range after {
		if !granted[email] {
			e.teardown.Schedule("recovery", nowMS)
			runtime = "pending"
		}
	}
	serving, awaiting := false, false
	linked := map[string]bool{}
	for _, l := range plan.Links {
		linked[l.Email] = true
		// The email now runs another client's credential, so this link's own is gone.
		replaced := granted[l.Email] && !l.Granted
		status := lc.LifecycleStatus{
			InboundID: plan.InboundID, ClientID: l.ClientID, MemberRevision: l.MemberRevision,
			Reason: reasonOrGranted(l.Reason), CredentialRemoved: !after[l.Email] || replaced, DrainState: "unknown",
		}
		if status.CredentialRemoved {
			// The credential is gone, so nothing remains to drain.
			status.DrainState = "complete"
		}
		if l.Granted && after[l.Email] {
			serving = true
		}
		if l.Granted && !after[l.Email] {
			runtime = "pending"
		}
		if l.Eligible && !l.Granted {
			awaiting = true
		}
		held := !removedBefore[l.ClientID]
		lost := withdrawn[l.Email] && (held || !holders[l.Email]) || replaced && held && ranBefore[l.Email]
		if l.Withdraw || lost || (l.DrainDueMS > 0 && !l.Granted) {
			deadline := e.teardown.Withdraw(plan.InboundID+"/"+l.ClientID, nowMS)
			status.DrainDueMS = decimalInt(deadline)
			status.DrainState = "pending"
		}
		if after[l.Email] && !granted[l.Email] {
			status.CredentialRemoved = false
			status.DrainState = "unknown"
			runtime = "pending"
		}
		statuses = append(statuses, status)
	}
	for email, removed := range withdrawn {
		if removed && !linked[email] {
			e.teardown.Withdraw(plan.InboundID+"/"+email, nowMS)
		}
	}
	if runtime != "pending" {
		switch {
		case serving && !awaiting:
			runtime = "serving"
		case awaiting:
			runtime = "ready"
		}
	}
	if retagRefused {
		conflict, runtime = lc.ErrConflict, "pending"
	}
	return errors.Join(conflict, e.store.ConfirmPlan(plan, runtime, statuses, hashes))
}

// confirmAbsent settles a deleted incarnation that has no local row. It never
// asks the core: the tag may already belong to an unrelated inbound.
func (e *ReplicaEnforcer) confirmAbsent(plan replica.InboundPlan, nowMS int64) error {
	statuses := make([]lc.LifecycleStatus, 0, len(plan.Links))
	for _, l := range plan.Links {
		status := lc.LifecycleStatus{
			InboundID: plan.InboundID, ClientID: l.ClientID, MemberRevision: l.MemberRevision,
			Reason: reasonOrGranted(l.Reason), CredentialRemoved: true, DrainState: "complete",
		}
		if l.Withdraw || l.DrainDueMS > 0 {
			status.DrainDueMS = decimalInt(e.teardown.Withdraw(plan.InboundID+"/"+l.ClientID, nowMS))
			status.DrainState = "pending"
		}
		statuses = append(statuses, status)
	}
	return e.store.ConfirmPlan(plan, "denied", statuses, nil)
}

func (e *ReplicaEnforcer) recoverRemoval(ctx context.Context, p replica.InboundPlan, now int64, cause error) error {
	e.teardown.Schedule("recovery", now)
	return errors.Join(cause, e.store.Confirm(p.AuthorityID, p.TargetID, p.InboundID, p.Generation, "pending", nil), e.runTeardown(ctx, now))
}

func (e *ReplicaEnforcer) runTeardown(ctx context.Context, now int64) error {
	ok, err := e.teardown.Run(ctx, now)
	if err != nil || !ok {
		return err
	}
	if err = e.store.CompleteDrains(); err != nil {
		return err
	}
	return releaseDeletedInbounds(e.db)
}

func (e *ReplicaEnforcer) Start(ctx context.Context) error {
	e.live = true
	if err := e.store.BootReset(); err != nil {
		return err
	}
	due, err := e.store.EarliestDrain()
	if err != nil {
		return err
	}
	if due > 0 {
		e.teardown.Schedule("restored", due)
	}
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				e.mu.Lock()
				if err := e.runTeardown(ctx, now.UnixMilli()); err != nil {
					logger.Warning("lifecycle teardown failed:", err)
				}
				e.mu.Unlock()
			}
		}
	}()
	return nil
}

func (e *ReplicaEnforcer) runningEmails(tag string) (map[string]bool, bool) {
	emails := map[string]bool{}
	for _, in := range e.rt.RunningInbounds() {
		if in.Tag != tag {
			continue
		}
		type identity struct {
			Email string `json:"email"`
		}
		var settings struct {
			Clients []identity `json:"clients"`
			Peers   []identity `json:"peers"`
		}
		if json.Unmarshal(in.Settings, &settings) != nil {
			return emails, true
		}
		for _, c := range append(settings.Clients, settings.Peers...) {
			email, _ := xray.SplitInboundIdentity(c.Email)
			if email != xray.LockedShadowsocks2022Email {
				emails[email] = true
			}
		}
		return emails, true
	}
	return emails, false
}

// boundInbound loads the row that carries an adopted incarnation, or nil when none does.
func (e *ReplicaEnforcer) boundInbound(plan replica.InboundPlan) (*model.Inbound, error) {
	if plan.LocalInboundID == nil {
		return nil, nil
	}
	var ib model.Inbound
	if err := e.db.First(&ib, *plan.LocalInboundID).Error; errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return &ib, nil
}

// keepTagOnCollision never takes over an unrelated inbound's tag: the bound row keeps
// its own, so a withdrawal in the same payload still reaches the core.
func (e *ReplicaEnforcer) keepTagOnCollision(plan *replica.InboundPlan, bound *model.Inbound) (bool, error) {
	if bound == nil || bound.Tag == plan.Apply.Inbound.Tag {
		return false, nil
	}
	var count int64
	if err := e.db.Model(&model.Inbound{}).Where("tag=?", plan.Apply.Inbound.Tag).Count(&count).Error; err != nil {
		return false, err
	}
	if count == 0 {
		return false, nil
	}
	plan.Apply.Inbound.Tag = bound.Tag
	return !plan.Deleted, nil
}

// withholdForeignEmails keeps an unrelated local client's email from being
// taken over: a first adoption is refused, a bound inbound only skips that grant.
func (e *ReplicaEnforcer) withholdForeignEmails(plan *replica.InboundPlan, bound *model.Inbound) (conflict, err error) {
	installed := map[string]map[string]any{}
	if bound != nil {
		if installed, err = settingsClientsByEmail(bound.Settings); err != nil {
			return nil, err
		}
	}
	names := map[string]bool{}
	for _, m := range plan.Apply.Lifecycle.Members {
		names[strings.ToLower(m.Email)] = true
	}
	members := slices.Collect(maps.Keys(names))
	for _, l := range plan.Links {
		names[strings.ToLower(l.Email)] = true
	}
	for email := range installed {
		names[strings.ToLower(email)] = true
	}
	if err = dropMigratedClientRows(e.db, slices.Collect(maps.Keys(names))); err != nil {
		return nil, err
	}
	foreign := map[string]bool{}
	for _, batch := range chunkStrings(members, sqlInChunk) {
		var page []string
		if err = e.db.Raw("SELECT lower(email) FROM clients WHERE lower(email) IN ? UNION SELECT lower(email) FROM client_traffics WHERE lower(email) IN ?", batch, batch).Scan(&page).Error; err != nil {
			return nil, err
		}
		for _, email := range page {
			foreign[email] = true
		}
	}
	if bound == nil && len(foreign) > 0 {
		return nil, lc.ErrConflict
	}
	for i := range plan.Links {
		l := &plan.Links[i]
		if _, kept := installed[l.Email]; l.Granted && !kept && foreign[strings.ToLower(l.Email)] {
			l.Granted, l.Reason = false, "email_conflict"
			conflict = lc.ErrConflict
		}
	}
	return conflict, nil
}

func (e *ReplicaEnforcer) confirmedRemovals(plan replica.InboundPlan) (map[string]bool, error) {
	statuses, err := e.store.Statuses(plan.AuthorityID, plan.TargetID, plan.InboundID)
	if err != nil {
		return nil, err
	}
	removed := make(map[string]bool, len(statuses))
	for _, st := range statuses {
		removed[st.ClientID] = st.CredentialRemoved
	}
	return removed, nil
}

// createLocalInbound adds and binds the row for a first adoption. An unrelated
// inbound with the same tag is never hijacked.
func (e *ReplicaEnforcer) createLocalInbound(plan replica.InboundPlan, settings string) (*model.Inbound, error) {
	b := plan.Apply.Inbound
	var existing int64
	if err := e.db.Model(&model.Inbound{}).Where("tag=?", b.Tag).Count(&existing).Error; err != nil {
		return nil, err
	}
	if existing != 0 {
		return nil, lc.ErrConflict
	}
	ib := &model.Inbound{
		Remark: b.Remark, Enable: plan.Enabled && !plan.Deleted, ExpiryTime: parseInt(b.ExpiryTime), Total: parseInt(b.Total),
		Port: b.Port, Protocol: model.Protocol(b.Protocol), Settings: settings, StreamSettings: b.StreamSettings,
		Tag: b.Tag, Listen: b.Listen, Sniffing: b.Sniffing, SubSortIndex: b.SubSortIndex, ExcludeFromSub: b.ExcludeFromSub,
		ShareAddrStrategy: b.ShareAddrStrategy, ShareAddr: b.ShareAddr, DisableFlow: b.DisableFlow,
		TrafficReset: b.TrafficReset, TrafficResetDay: b.TrafficResetDay,
	}
	if err := e.db.Create(ib).Error; err != nil {
		return nil, err
	}
	if err := e.store.BindLocalInbound(plan.AuthorityID, plan.TargetID, plan.InboundID, int64(ib.Id)); err != nil {
		return nil, err
	}
	return ib, nil
}

// installedSettings keeps only the credentials that may serve now, so a core
// restart from this row can never re-grant a revoked credential.
func installedSettings(raw string, granted map[string]bool) (string, map[string]map[string]any, error) {
	var settings map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &settings); err != nil || settings == nil {
		return "", nil, lc.ErrInvalid
	}
	var clients []map[string]any
	if err := json.Unmarshal(settings["clients"], &clients); err != nil {
		return "", nil, lc.ErrInvalid
	}
	kept := make([]map[string]any, 0, len(clients))
	byEmail := map[string]map[string]any{}
	for _, c := range clients {
		email, _ := c["email"].(string)
		if !granted[email] {
			continue
		}
		kept = append(kept, c)
		byEmail[email] = c
	}
	encoded, err := json.Marshal(kept)
	if err != nil {
		return "", nil, err
	}
	settings["clients"] = encoded
	out, err := json.Marshal(settings)
	if err != nil {
		return "", nil, err
	}
	return string(out), byEmail, nil
}

// lockedInbound gives a client-less Shadowsocks 2022 inbound the placeholder user every
// other path adds: without one the core serves the bare server key and takes no users.
func lockedInbound(ib *model.Inbound) *model.Inbound {
	if ib.Protocol != model.Shadowsocks {
		return ib
	}
	settings := map[string]any{}
	if json.Unmarshal([]byte(ib.Settings), &settings) != nil || !xray.LockShadowsocks2022(settings) {
		return ib
	}
	raw, err := json.Marshal(settings)
	if err != nil {
		return ib
	}
	locked := *ib
	locked.Settings = string(raw)
	return &locked
}

// coreUser shapes a stored client for AddUser. The credential hash is taken
// from the stored form, so nothing added here counts as a rotation.
func coreUser(ib *model.Inbound, client map[string]any) (map[string]any, error) {
	cipher := ""
	if ib.Protocol == model.Shadowsocks {
		var settings struct {
			Method string `json:"method"`
		}
		if err := json.Unmarshal([]byte(ib.Settings), &settings); err != nil {
			return nil, err
		}
		cipher = settings.Method
		if healed, removed := model.ReplaceRemovedShadowsocksCipher(cipher); removed {
			cipher = healed
		}
	}
	user := apiUserFromClient(client, cipher)
	if raw, ok := user["keepAlive"]; ok && ib.Protocol == model.WireGuard {
		encoded, err := json.Marshal(raw)
		if err != nil {
			return nil, err
		}
		var keepAlive model.KeepAliveValue
		if err = json.Unmarshal(encoded, &keepAlive); err != nil {
			return nil, err
		}
		user["keepAlive"] = keepAliveStr(keepAlive.Seconds())
	}
	return user, nil
}

func settingsClientsByEmail(raw string) (map[string]map[string]any, error) {
	var settings struct {
		Clients []map[string]any `json:"clients"`
	}
	if err := json.Unmarshal([]byte(raw), &settings); err != nil {
		return nil, lc.ErrInvalid
	}
	byEmail := make(map[string]map[string]any, len(settings.Clients))
	for _, c := range settings.Clients {
		email, _ := c["email"].(string)
		byEmail[email] = c
	}
	return byEmail, nil
}

func decimalInt(n int64) string { return strconv.FormatInt(n, 10) }

func reasonOrGranted(reason string) string {
	if reason == "" {
		return "granted"
	}
	return reason
}

func parseInt(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
