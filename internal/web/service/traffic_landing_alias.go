package service

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

// landingAliasTagWindow bounds the ledger scan that lists recent exits for the alias editor.
const landingAliasTagWindow = 7 * 24 * time.Hour

// ErrInvalidLandingAlias reports an alias table the save refuses.
var ErrInvalidLandingAlias = errors.New("invalid landing alias")

// LandingAliasConfig is returned by GET /panel/api/traffic/landingAliases.
type LandingAliasConfig struct {
	Aliases   []model.LandingAlias `json:"aliases"`
	KnownTags []string             `json:"knownTags" example:"[\"to-exit-a\",\"to-relay-exit-a\"]"`
}

// LandingAliasSaveRequest is the body of POST /panel/api/traffic/landingAliases.
type LandingAliasSaveRequest struct {
	Aliases []model.LandingAlias `json:"aliases"`
}

// landingAliases folds raw exit tags into the landings traffic reports show.
type landingAliases struct {
	landingOf map[string]string
	landings  map[string]struct{}
	labelOf   map[string]string
}

func loadLandingAliases(db *gorm.DB) (landingAliases, error) {
	var rows []model.LandingAlias
	if err := db.Find(&rows).Error; err != nil {
		return landingAliases{}, err
	}
	a := landingAliases{
		landingOf: make(map[string]string, len(rows)),
		landings:  make(map[string]struct{}, len(rows)),
		labelOf:   make(map[string]string),
	}
	for _, r := range rows {
		a.landingOf[r.OutboundTag] = r.LandingTag
		a.landings[r.LandingTag] = struct{}{}
		if r.Label != "" {
			a.labelOf[r.LandingTag] = r.Label
		}
	}
	return a, nil
}

// landing resolves one hop only; the save refuses chains, so that hop is final. The table
// holds trimmed tags and catches every padded spelling; other tags stay exactly as recorded.
func (a landingAliases) landing(tag string) string {
	key := strings.TrimSpace(tag)
	if to, ok := a.landingOf[key]; ok {
		return to
	}
	if _, ok := a.landings[key]; ok {
		return key
	}
	return tag
}

func (a landingAliases) landingOfDim(d trafficDim) string { return a.landing(d.LandingTag) }

// bucketKey is the landing an account child's bound tag counts toward; "" is legacy.
func (a landingAliases) bucketKey(boundTag string) string {
	return a.landing(landingTagBucketKey(boundTag))
}

func (a landingAliases) label(landing string) string {
	if l, ok := a.labelOf[landing]; ok {
		return l
	}
	return landingLabel(landing)
}

// isReservedLandingTag matches direct and blocked exactly, as Xray tags are case-sensitive,
// and legacy in any case, as account bindings read it.
func isReservedLandingTag(tag string) bool {
	return isLegacyLandingTag(tag) || tag == "direct" || tag == "blocked"
}

// unshowableLanding vanishes from byLanding in the browser: the schema parser copies cells onto
// a plain object, where assigning __proto__ sets the prototype instead of adding the cell.
const unshowableLanding = "__proto__"

// GetLandingAliases returns the stored aliases and the exits the editor can offer.
func (s *TrafficAnalyticsService) GetLandingAliases() (*LandingAliasConfig, error) {
	db := database.GetDB()
	var aliases []model.LandingAlias
	if err := db.Order("outbound_tag ASC").Find(&aliases).Error; err != nil {
		return nil, err
	}
	if aliases == nil {
		aliases = []model.LandingAlias{}
	}
	known, err := s.knownLandingTags(db)
	if err != nil {
		return nil, err
	}
	return &LandingAliasConfig{Aliases: aliases, KnownTags: known}, nil
}

// knownLandingTags lists what the running core routes to, what carried traffic lately on
// any node, and what account children are bound to; reserved tags are never offered.
func (s *TrafficAnalyticsService) knownLandingTags(db *gorm.DB) ([]string, error) {
	var tags []string
	if process := currentXrayProcess(); process != nil && process.GetConfig() != nil {
		cfg := process.GetConfig()
		var outbounds []struct {
			Tag string `json:"tag"`
		}
		var routing struct {
			Balancers []struct {
				Tag string `json:"tag"`
			} `json:"balancers"`
		}
		_ = json.Unmarshal(cfg.OutboundConfigs, &outbounds)
		_ = json.Unmarshal(cfg.RouterConfig, &routing)
		for _, ob := range outbounds {
			tags = append(tags, ob.Tag)
		}
		for _, b := range routing.Balancers {
			tags = append(tags, b.Tag)
		}
	}
	since := s.now().Add(-landingAliasTagWindow).UTC().Truncate(time.Hour).Unix()
	var recent, bound []string
	if err := db.Model(&model.TrafficHourly{}).
		Where("hour_bucket >= ? AND landing_tag <> ''", since).
		Distinct("landing_tag").Pluck("landing_tag", &recent).Error; err != nil {
		return nil, err
	}
	if err := db.Model(&model.ClientRecord{}).
		Where("account_id IS NOT NULL AND landing_tag <> ''").
		Distinct("landing_tag").Pluck("landing_tag", &bound).Error; err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	known := []string{}
	for _, tag := range slices.Concat(tags, recent, bound) {
		tag = strings.TrimSpace(tag)
		if _, dup := seen[tag]; dup || isReservedLandingTag(tag) {
			continue
		}
		seen[tag] = struct{}{}
		known = append(known, tag)
	}
	sortLandingTags(known)
	return known, nil
}

// SaveLandingAliases replaces the whole alias table. It touches nothing else: reports
// read it per request, and Xray, routing and the ledger never see it.
func (s *TrafficAnalyticsService) SaveLandingAliases(aliases []model.LandingAlias) ([]model.LandingAlias, error) {
	rows, err := normalizeLandingAliases(aliases)
	if err != nil {
		return nil, err
	}
	err = database.GetDB().Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("1 = 1").Delete(&model.LandingAlias{}).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		return tx.CreateInBatches(rows, 200).Error
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// normalizeLandingAliases trims every row and refuses a table that would be read two
// ways: a reserved or repeated source, a self or chained alias, or a landing with two labels.
func normalizeLandingAliases(aliases []model.LandingAlias) ([]model.LandingAlias, error) {
	rows := make([]model.LandingAlias, 0, len(aliases))
	landingOf := make(map[string]string, len(aliases))
	for i, a := range aliases {
		r := model.LandingAlias{
			OutboundTag: strings.TrimSpace(a.OutboundTag),
			LandingTag:  strings.TrimSpace(a.LandingTag),
			Label:       strings.TrimSpace(a.Label),
		}
		switch _, dup := landingOf[r.OutboundTag]; {
		case r.OutboundTag == "":
			return nil, fmt.Errorf("%w: row %d has no outbound tag", ErrInvalidLandingAlias, i+1)
		case isReservedLandingTag(r.OutboundTag):
			return nil, fmt.Errorf("%w: %q is a reserved tag and cannot be mapped", ErrInvalidLandingAlias, r.OutboundTag)
		case dup:
			return nil, fmt.Errorf("%w: %q is mapped more than once", ErrInvalidLandingAlias, r.OutboundTag)
		case r.LandingTag == "":
			return nil, fmt.Errorf("%w: %q has no landing", ErrInvalidLandingAlias, r.OutboundTag)
		case r.LandingTag == r.OutboundTag:
			return nil, fmt.Errorf("%w: %q is mapped to itself", ErrInvalidLandingAlias, r.OutboundTag)
		case isReservedLandingTag(r.LandingTag):
			return nil, fmt.Errorf("%w: %q cannot be mapped into reserved tag %q", ErrInvalidLandingAlias, r.OutboundTag, r.LandingTag)
		case r.LandingTag == unshowableLanding:
			return nil, fmt.Errorf("%w: %q cannot be mapped into %q: the traffic page cannot show a landing by that name",
				ErrInvalidLandingAlias, r.OutboundTag, r.LandingTag)
		}
		landingOf[r.OutboundTag] = r.LandingTag
		rows = append(rows, r)
	}
	labelOf := make(map[string]string)
	for _, r := range rows {
		if next, chained := landingOf[r.LandingTag]; chained {
			return nil, fmt.Errorf("%w: %q maps to %q, which is itself mapped to %q; chained aliases are not allowed",
				ErrInvalidLandingAlias, r.OutboundTag, r.LandingTag, next)
		}
		if r.Label == "" {
			continue
		}
		if prev, ok := labelOf[r.LandingTag]; ok && prev != r.Label {
			return nil, fmt.Errorf("%w: landing %q has conflicting labels %q and %q", ErrInvalidLandingAlias, r.LandingTag, prev, r.Label)
		}
		labelOf[r.LandingTag] = r.Label
	}
	slices.SortFunc(rows, func(a, b model.LandingAlias) int { return cmp.Compare(a.OutboundTag, b.OutboundTag) })
	return rows, nil
}
