package service

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

// TrafficLandingColumn summarizes one landing exit column across all logical accounts.
type TrafficLandingColumn struct {
	Tag      string  `json:"tag" example:"to-exit-a"`
	Label    string  `json:"label" example:"exit-a"`
	Up       int64   `json:"up" example:"536870912"`
	Down     int64   `json:"down" example:"2147483648"`
	Total    int64   `json:"total" example:"2684354560"`
	SharePct float64 `json:"sharePct" example:"50"`
}

// TrafficLandingCell holds one logical account's period usage on a single landing exit.
type TrafficLandingCell struct {
	Up       int64   `json:"up" example:"268435456"`
	Down     int64   `json:"down" example:"1073741824"`
	Total    int64   `json:"total" example:"1342177280"`
	SharePct float64 `json:"sharePct" example:"50"`
	Assigned bool    `json:"assigned" example:"true"`
}

// TrafficAccountLandingItem holds one logical account row in the landing traffic matrix.
type TrafficAccountLandingItem struct {
	AccountId   int                           `json:"accountId" example:"1"`
	Name        string                        `json:"name" example:"alice"`
	Enable      bool                          `json:"enable" example:"true"`
	Online      bool                          `json:"online" example:"true"`
	UpSpeed     int64                         `json:"upSpeed" example:"65536"`
	DownSpeed   int64                         `json:"downSpeed" example:"524288"`
	Up          int64                         `json:"up" example:"268435456"`
	Down        int64                         `json:"down" example:"1073741824"`
	Total       int64                         `json:"total" example:"1342177280"`
	SharePct    float64                       `json:"sharePct" example:"25"`
	ByLanding   map[string]TrafficLandingCell `json:"byLanding"`
	LegacyUp    int64                         `json:"legacyUp" example:"0"`
	LegacyDown  int64                         `json:"legacyDown" example:"0"`
	LegacyTotal int64                         `json:"legacyTotal" example:"0"`
	Nodes       []TrafficNodeBreakdownItem    `json:"nodes"`
}

// TrafficLandingsResponse is returned by GET /panel/api/traffic/landings.
type TrafficLandingsResponse struct {
	Total                  int                         `json:"total" example:"8"`
	Page                   int                         `json:"page" example:"1"`
	PageSize               int                         `json:"pageSize" example:"25"`
	PeriodTotal            int64                       `json:"periodTotal" example:"5368709120"`
	HasUnattributedHistory bool                        `json:"hasUnattributedHistory" example:"false"`
	Landings               []TrafficLandingColumn      `json:"landings"`
	Items                  []TrafficAccountLandingItem `json:"items"`
}

// TrafficLandingSeries holds one landing exit's (or legacy) time series for an account.
type TrafficLandingSeries struct {
	Tag      string               `json:"tag" example:"to-exit-a"`
	Label    string               `json:"label" example:"exit-a"`
	IsLegacy bool                 `json:"isLegacy" example:"false"`
	Series   []TrafficSeriesPoint `json:"series"`
}

// TrafficLandingBreakdownItem holds one landing exit's usage and live speed for an account.
type TrafficLandingBreakdownItem struct {
	Tag       string  `json:"tag" example:"to-exit-a"`
	Label     string  `json:"label" example:"exit-a"`
	Up        int64   `json:"up" example:"268435456"`
	Down      int64   `json:"down" example:"1073741824"`
	Total     int64   `json:"total" example:"1342177280"`
	SharePct  float64 `json:"sharePct" example:"50"`
	Assigned  bool    `json:"assigned" example:"true"`
	Online    bool    `json:"online" example:"true"`
	UpSpeed   int64   `json:"upSpeed" example:"32768"`
	DownSpeed int64   `json:"downSpeed" example:"262144"`
}

// TrafficAccountChildItem summarizes one child email under a logical account.
type TrafficAccountChildItem struct {
	ClientId    int    `json:"clientId" example:"12"`
	Email       string `json:"email" example:"alice__exit-a"`
	LandingTag  string `json:"landingTag" example:"to-exit-a"`
	IsLegacy    bool   `json:"isLegacy" example:"false"`
	Enable      bool   `json:"enable" example:"true"`
	Online      bool   `json:"online" example:"true"`
	InboundIds  []int  `json:"inboundIds" example:"[1]"`
	UpSpeed     int64  `json:"upSpeed" example:"32768"`
	DownSpeed   int64  `json:"downSpeed" example:"262144"`
	PeriodUp    int64  `json:"periodUp" example:"268435456"`
	PeriodDown  int64  `json:"periodDown" example:"1073741824"`
	PeriodTotal int64  `json:"periodTotal" example:"1342177280"`
	QuotaUp     int64  `json:"quotaUp" example:"1073741824"`
	QuotaDown   int64  `json:"quotaDown" example:"4294967296"`
	QuotaTotal  int64  `json:"quotaTotal" example:"5368709120"`
}

// TrafficAccountQuotaSummary summarizes shared quota, expiry, and renewal state for an account.
type TrafficAccountQuotaSummary struct {
	TotalGB         int64  `json:"totalGB" example:"10737418240"`
	UsedUp          int64  `json:"usedUp" example:"1073741824"`
	UsedDown        int64  `json:"usedDown" example:"4294967296"`
	UsedTotal       int64  `json:"usedTotal" example:"5368709120"`
	Remaining       int64  `json:"remaining" example:"5368709120"`
	ExpiryTime      int64  `json:"expiryTime" example:"1735689600000"`
	Expired         bool   `json:"expired" example:"false"`
	Depleted        bool   `json:"depleted" example:"false"`
	Reset           int    `json:"reset" example:"0"`
	ResetDay        int    `json:"resetDay" example:"0"`
	ResetWeekday    int    `json:"resetWeekday" example:"0"`
	ResetMax        int    `json:"resetMax" example:"0"`
	ResetCount      int    `json:"resetCount" example:"0"`
	TrafficReset    string `json:"trafficReset" example:"never"`
	TrafficResetDay int    `json:"trafficResetDay" example:"1"`
}

// TrafficAccountDetailResponse is returned by GET /panel/api/traffic/account/:id.
type TrafficAccountDetailResponse struct {
	AccountId              int                           `json:"accountId" example:"1"`
	Name                   string                        `json:"name" example:"alice"`
	Enable                 bool                          `json:"enable" example:"true"`
	Group                  string                        `json:"group" example:"vip"`
	Comment                string                        `json:"comment" example:"Primary account"`
	Online                 bool                          `json:"online" example:"true"`
	UpSpeed                int64                         `json:"upSpeed" example:"65536"`
	DownSpeed              int64                         `json:"downSpeed" example:"524288"`
	Period                 string                        `json:"period" example:"day"`
	Anchor                 string                        `json:"anchor" example:"2026-11-20"`
	RangeStart             string                        `json:"rangeStart" example:"2026-11-20"`
	RangeEnd               string                        `json:"rangeEnd" example:"2026-11-20"`
	BucketUnit             string                        `json:"bucketUnit" example:"hour"`
	Summary                TrafficSummaryMetrics         `json:"summary"`
	LegacyUp               int64                         `json:"legacyUp" example:"0"`
	LegacyDown             int64                         `json:"legacyDown" example:"0"`
	LegacyTotal            int64                         `json:"legacyTotal" example:"0"`
	HasUnattributedHistory bool                          `json:"hasUnattributedHistory" example:"false"`
	Series                 []TrafficSeriesPoint          `json:"series"`
	LandingSeries          []TrafficLandingSeries        `json:"landingSeries"`
	Landings               []TrafficLandingBreakdownItem `json:"landings"`
	Nodes                  []TrafficNodeBreakdownItem    `json:"nodes"`
	Children               []TrafficAccountChildItem     `json:"children"`
	Quota                  TrafficAccountQuotaSummary    `json:"quota"`
}

func isLegacyLandingTag(tag string) bool {
	t := strings.TrimSpace(tag)
	return t == "" || strings.EqualFold(t, "legacy")
}

// landingTagBucketKey defines the single canonical landing bucket equivalence
// shared by write-guard validation and read-side landing traffic aggregation.
func landingTagBucketKey(tag string) string {
	if isLegacyLandingTag(tag) {
		return ""
	}
	return strings.TrimSpace(tag)
}

func landingLabel(tag string) string {
	t := strings.TrimSpace(tag)
	if trimmed := strings.TrimPrefix(t, "to-"); trimmed != "" && trimmed != t {
		return trimmed
	}
	return t
}

func paginateSliceBounds(totalCount, page, pageSize int) (start, end int) {
	if totalCount <= 0 || pageSize <= 0 {
		return 0, 0
	}
	if page <= 1 {
		return 0, min(pageSize, totalCount)
	}
	if page-1 > totalCount/pageSize {
		return totalCount, totalCount
	}
	start = (page - 1) * pageSize
	if start >= totalCount {
		return totalCount, totalCount
	}
	end = start + pageSize
	if end < start || end > totalCount {
		end = totalCount
	}
	return start, end
}

func sortLandingTags(tags []string) {
	slices.SortFunc(tags, func(a, b string) int {
		if c := cmp.Compare(strings.ToLower(a), strings.ToLower(b)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
}

func loadTrafficNodeMap(db *gorm.DB) (map[int]model.Node, error) {
	var nodes []model.Node
	if err := db.Model(&model.Node{}).Find(&nodes).Error; err != nil {
		return nil, err
	}
	nodeMap := make(map[int]model.Node, len(nodes))
	for _, n := range nodes {
		nodeMap[n.Id] = n
	}
	return nodeMap, nil
}

func queryTrafficByEmailAndNodeChunked(db *gorm.DB, plan trafficWindowPlan, pending map[TrafficLedgerKey]TrafficDelta, emails []string) (map[string]map[int]TrafficDelta, error) {
	uniqueEmails := uniqueNonEmptyStrings(emails)
	if len(uniqueEmails) == 0 {
		return map[string]map[int]TrafficDelta{}, nil
	}
	merged := make(map[string]map[int]TrafficDelta, len(uniqueEmails))
	for _, batch := range chunkStrings(uniqueEmails, sqlInChunk) {
		batchSet := make(map[string]struct{}, len(batch))
		for _, em := range batch {
			batchSet[em] = struct{}{}
		}
		part, err := queryTrafficByEmailAndNode(db, plan, pending, trafficFilter{
			emails:   batch,
			emailSet: batchSet,
		})
		if err != nil {
			return nil, err
		}
		for em, nodes := range part {
			for nid, d := range nodes {
				addEmailDimDelta(merged, em, nid, d.Up, d.Down)
			}
		}
	}
	return merged, nil
}

func addEmailBucketDelta(dst map[string]map[string]TrafficDelta, email, bucketKey string, up, down int64) {
	byBucket := dst[email]
	if byBucket == nil {
		byBucket = make(map[string]TrafficDelta)
		dst[email] = byBucket
	}
	cur := byBucket[bucketKey]
	cur.Up += up
	cur.Down += down
	byBucket[bucketKey] = cur
}

func queryTrafficSeriesByEmailChunked(db *gorm.DB, plan trafficWindowPlan, pending map[TrafficLedgerKey]TrafficDelta, emails []string) (map[string]map[string]TrafficDelta, error) {
	uniqueEmails := uniqueNonEmptyStrings(emails)
	if len(uniqueEmails) == 0 {
		return map[string]map[string]TrafficDelta{}, nil
	}
	byEmailBucket := make(map[string]map[string]TrafficDelta, len(uniqueEmails))
	for _, batch := range chunkStrings(uniqueEmails, sqlInChunk) {
		batchSet := make(map[string]struct{}, len(batch))
		for _, em := range batch {
			batchSet[em] = struct{}{}
		}
		filter := trafficFilter{emails: batch, emailSet: batchSet}
		if len(plan.dailyDates) > 0 {
			var rows []struct {
				Date  string
				Email string
				Up    int64
				Down  int64
			}
			q := applyTrafficFilter(db.Model(&model.TrafficDaily{}).Where("date IN ?", plan.dailyDates), filter)
			if err := q.Select("date, email, COALESCE(SUM(up), 0) AS up, COALESCE(SUM(down), 0) AS down").Group("date, email").Scan(&rows).Error; err != nil {
				return nil, err
			}
			for _, r := range rows {
				addEmailBucketDelta(byEmailBucket, r.Email, r.Date, r.Up, r.Down)
			}
		}
		if plan.hourlyEnd > plan.hourlyStart {
			var rows []struct {
				HourBucket int64
				Email      string
				Up         int64
				Down       int64
			}
			q := applyTrafficFilter(
				db.Model(&model.TrafficHourly{}).Where("hour_bucket >= ? AND hour_bucket < ?", plan.hourlyStart, plan.hourlyEnd),
				filter,
			)
			if err := q.Select("hour_bucket, email, COALESCE(SUM(up), 0) AS up, COALESCE(SUM(down), 0) AS down").Group("hour_bucket, email").Scan(&rows).Error; err != nil {
				return nil, err
			}
			for _, r := range rows {
				var key string
				if plan.bucketUnit == "hour" {
					key = fmt.Sprintf("%d", r.HourBucket)
				} else {
					ds := time.Unix(r.HourBucket, 0).In(plan.loc).Format("2006-01-02")
					if _, ok := plan.hourlyDateSet[ds]; !ok {
						continue
					}
					key = ds
				}
				addEmailBucketDelta(byEmailBucket, r.Email, key, r.Up, r.Down)
			}
			for k, d := range pending {
				if !matchesPendingFilter(k, filter) {
					continue
				}
				key, ok := pendingBucketKey(k, plan)
				if !ok {
					continue
				}
				addEmailBucketDelta(byEmailBucket, k.Email, key, d.Up, d.Down)
			}
		}
	}
	return byEmailBucket, nil
}

func queryTrafficScalarTotalChunked(db *gorm.DB, plan trafficWindowPlan, pending map[TrafficLedgerKey]TrafficDelta, emails []string) (int64, int64, error) {
	uniqueEmails := uniqueNonEmptyStrings(emails)
	if len(uniqueEmails) == 0 {
		return 0, 0, nil
	}
	var totalUp, totalDown int64
	for _, batch := range chunkStrings(uniqueEmails, sqlInChunk) {
		batchSet := make(map[string]struct{}, len(batch))
		for _, em := range batch {
			batchSet[em] = struct{}{}
		}
		u, d, err := queryTrafficScalarTotal(db, plan, pending, trafficFilter{emails: batch, emailSet: batchSet})
		if err != nil {
			return 0, 0, err
		}
		totalUp += u
		totalDown += d
	}
	return totalUp, totalDown, nil
}

func queryTrafficByNodeChunked(db *gorm.DB, plan trafficWindowPlan, pending map[TrafficLedgerKey]TrafficDelta, emails []string) (map[int]TrafficDelta, error) {
	uniqueEmails := uniqueNonEmptyStrings(emails)
	if len(uniqueEmails) == 0 {
		return map[int]TrafficDelta{}, nil
	}
	merged := make(map[int]TrafficDelta)
	for _, batch := range chunkStrings(uniqueEmails, sqlInChunk) {
		batchSet := make(map[string]struct{}, len(batch))
		for _, em := range batch {
			batchSet[em] = struct{}{}
		}
		part, err := queryTrafficByNode(db, plan, pending, trafficFilter{emails: batch, emailSet: batchSet})
		if err != nil {
			return nil, err
		}
		for nid, d := range part {
			cur := merged[nid]
			cur.Up += d.Up
			cur.Down += d.Down
			merged[nid] = cur
		}
	}
	return merged, nil
}

// GetLandingsPage returns a server-paginated logical-account × landing-exit traffic matrix.
func (s *TrafficAnalyticsService) GetLandingsPage(period, anchor, search, sortBy string, activeOnly bool, page, pageSize int) (*TrafficLandingsResponse, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 25
	}
	if pageSize > 100 {
		pageSize = 100
	}
	if sortBy == "" {
		sortBy = "traffic"
	}
	if sortBy != "traffic" && sortBy != "speed" {
		return nil, fmt.Errorf("%w: unsupported sort %q", ErrInvalidTrafficQuery, sortBy)
	}

	loc, _ := s.panelLocation()
	now := s.now()
	rng, err := resolveTrafficRange(period, anchor, now, loc)
	if err != nil {
		return nil, err
	}

	db := database.GetDB()
	var accounts []model.ClientAccount
	if err := db.Find(&accounts).Error; err != nil {
		return nil, err
	}
	if len(accounts) == 0 {
		return &TrafficLandingsResponse{
			Total:                  0,
			Page:                   page,
			PageSize:               pageSize,
			PeriodTotal:            0,
			HasUnattributedHistory: false,
			Landings:               []TrafficLandingColumn{},
			Items:                  []TrafficAccountLandingItem{},
		}, nil
	}

	var children []model.ClientRecord
	if err := db.Select("id", "email", "account_id", "landing_tag", "enable").
		Where("account_id IS NOT NULL").
		Find(&children).Error; err != nil {
		return nil, err
	}
	nodeMap, err := loadTrafficNodeMap(db)
	if err != nil {
		return nil, err
	}
	aliases, err := loadLandingAliases(db)
	if err != nil {
		return nil, err
	}

	childrenByAcc := make(map[int][]model.ClientRecord, len(accounts))
	landingTagSet := make(map[string]struct{})
	allChildEmails := make([]string, 0, len(children))
	for _, c := range children {
		if c.AccountID == nil {
			continue
		}
		childrenByAcc[*c.AccountID] = append(childrenByAcc[*c.AccountID], c)
		if c.Email != "" {
			allChildEmails = append(allChildEmails, c.Email)
		}
		if tag := aliases.bucketKey(c.LandingTag); tag != "" {
			landingTagSet[tag] = struct{}{}
		}
	}

	landingTags := make([]string, 0, len(landingTagSet))
	for tag := range landingTagSet {
		landingTags = append(landingTags, tag)
	}
	sortLandingTags(landingTags)

	cutoffDate, cutoffUnix := TrafficHourlyCutoffDate(now, loc)
	curPlan := buildWindowPlan(rng.bucketUnit, rng.startTime, rng.endTime, rng.dates, cutoffDate, cutoffUnix, loc)

	var byEmailNode map[string]map[int]TrafficDelta
	if err := WithTrafficLedgerReadLock(func() error {
		pending := SnapshotPendingTraffic()
		var innerErr error
		byEmailNode, innerErr = queryTrafficByEmailAndNodeChunked(db, curPlan, pending, allChildEmails)
		return innerErr
	}); err != nil {
		return nil, err
	}

	onlineSet := s.onlineEmailSet()
	live := GetLiveSpeedSnapshot(now)
	localStatus := s.localNodeStatus()

	landingColTotals := make(map[string]TrafficDelta, len(landingTags))
	var periodTotal int64
	hasUnattr := false

	type builtAccountRow struct {
		item       TrafficAccountLandingItem
		nodeTotals map[int]TrafficDelta
	}
	allRows := make([]builtAccountRow, 0, len(accounts))

	for _, acc := range accounts {
		members := childrenByAcc[acc.Id]
		byLanding := make(map[string]TrafficLandingCell, len(landingTags))
		for _, tag := range landingTags {
			byLanding[tag] = TrafficLandingCell{Assigned: false}
		}

		nodeTotals := make(map[int]TrafficDelta)
		var accUp, accDown, legacyUp, legacyDown, upSpeed, downSpeed int64
		online := false

		for _, c := range members {
			if _, isOn := onlineSet[c.Email]; isOn {
				online = true
			}
			if sp, ok := live.Users[c.Email]; ok {
				upSpeed += sp.Up
				downSpeed += sp.Down
			}

			var emailUp, emailDown int64
			for nid, d := range byEmailNode[c.Email] {
				emailUp += d.Up
				emailDown += d.Down
				nt := nodeTotals[nid]
				nt.Up += d.Up
				nt.Down += d.Down
				nodeTotals[nid] = nt
			}
			accUp += emailUp
			accDown += emailDown

			tag := aliases.bucketKey(c.LandingTag)
			if tag == "" {
				legacyUp += emailUp
				legacyDown += emailDown
				continue
			}
			cell := byLanding[tag]
			cell.Assigned = true
			cell.Up += emailUp
			cell.Down += emailDown
			cell.Total = cell.Up + cell.Down
			byLanding[tag] = cell

			col := landingColTotals[tag]
			col.Up += emailUp
			col.Down += emailDown
			landingColTotals[tag] = col
		}

		accTotal := accUp + accDown
		legacyTotal := legacyUp + legacyDown
		periodTotal += accTotal
		if legacyTotal > 0 {
			hasUnattr = true
		}
		for tag, cell := range byLanding {
			cell.SharePct = calcSharePct(cell.Total, accTotal)
			byLanding[tag] = cell
		}

		allRows = append(allRows, builtAccountRow{
			item: TrafficAccountLandingItem{
				AccountId:   acc.Id,
				Name:        acc.Name,
				Enable:      acc.Enable,
				Online:      online,
				UpSpeed:     upSpeed,
				DownSpeed:   downSpeed,
				Up:          accUp,
				Down:        accDown,
				Total:       accTotal,
				ByLanding:   byLanding,
				LegacyUp:    legacyUp,
				LegacyDown:  legacyDown,
				LegacyTotal: legacyTotal,
			},
			nodeTotals: nodeTotals,
		})
	}

	landings := make([]TrafficLandingColumn, 0, len(landingTags))
	for _, tag := range landingTags {
		d := landingColTotals[tag]
		tot := d.Up + d.Down
		landings = append(landings, TrafficLandingColumn{
			Tag:      tag,
			Label:    aliases.label(tag),
			Up:       d.Up,
			Down:     d.Down,
			Total:    tot,
			SharePct: calcSharePct(tot, periodTotal),
		})
	}

	lowerSearch := strings.ToLower(strings.TrimSpace(search))
	filtered := make([]builtAccountRow, 0, len(allRows))
	for i := range allRows {
		row := allRows[i]
		row.item.SharePct = calcSharePct(row.item.Total, periodTotal)
		if lowerSearch != "" && !strings.Contains(strings.ToLower(row.item.Name), lowerSearch) {
			continue
		}
		hasLive := row.item.Online || row.item.UpSpeed > 0 || row.item.DownSpeed > 0
		if activeOnly && row.item.Total <= 0 && (!rng.includesToday || !hasLive) {
			continue
		}
		filtered = append(filtered, row)
	}

	slices.SortFunc(filtered, func(a, b builtAccountRow) int {
		if sortBy == "speed" {
			if c := cmp.Compare(b.item.UpSpeed+b.item.DownSpeed, a.item.UpSpeed+a.item.DownSpeed); c != 0 {
				return c
			}
		}
		if c := cmp.Compare(b.item.Total, a.item.Total); c != 0 {
			return c
		}
		if c := cmp.Compare(strings.ToLower(a.item.Name), strings.ToLower(b.item.Name)); c != 0 {
			return c
		}
		return cmp.Compare(a.item.AccountId, b.item.AccountId)
	})

	totalCount := len(filtered)
	start, end := paginateSliceBounds(totalCount, page, pageSize)

	pageItems := make([]TrafficAccountLandingItem, 0, end-start)
	for _, row := range filtered[start:end] {
		row.item.Nodes = buildClientNodeBreakdown(row.nodeTotals, row.item.Total, nodeMap, localStatus)
		pageItems = append(pageItems, row.item)
	}

	return &TrafficLandingsResponse{
		Total:                  totalCount,
		Page:                   page,
		PageSize:               pageSize,
		PeriodTotal:            periodTotal,
		HasUnattributedHistory: hasUnattr,
		Landings:               landings,
		Items:                  pageItems,
	}, nil
}

// GetAccountDetail returns one logical account's time series, landing/node breakdowns, children, and shared quota.
func (s *TrafficAnalyticsService) GetAccountDetail(accountID int, period, anchor string) (*TrafficAccountDetailResponse, error) {
	if accountID <= 0 {
		return nil, fmt.Errorf("%w: invalid account id", ErrInvalidTrafficQuery)
	}
	loc, _ := s.panelLocation()
	now := s.now()
	rng, err := resolveTrafficRange(period, anchor, now, loc)
	if err != nil {
		return nil, err
	}

	db := database.GetDB()
	var acc model.ClientAccount
	if err := db.First(&acc, accountID).Error; err != nil {
		return nil, err
	}

	var children []model.ClientRecord
	if err := db.Where("account_id = ?", accountID).Order("email ASC").Find(&children).Error; err != nil {
		return nil, err
	}

	aliases, err := loadLandingAliases(db)
	if err != nil {
		return nil, err
	}
	var rawGlobalTags []string
	if err := db.Model(&model.ClientRecord{}).
		Where("account_id IS NOT NULL AND landing_tag <> ''").
		Distinct("landing_tag").
		Pluck("landing_tag", &rawGlobalTags).Error; err != nil {
		return nil, err
	}
	landingTagSet := make(map[string]struct{}, len(rawGlobalTags))
	for _, t := range rawGlobalTags {
		if tag := aliases.bucketKey(t); tag != "" {
			landingTagSet[tag] = struct{}{}
		}
	}

	childIDs := make([]int, 0, len(children))
	childEmails := make([]string, 0, len(children))
	assignedLandings := make(map[string]struct{})
	for _, c := range children {
		childIDs = append(childIDs, c.Id)
		if c.Email != "" {
			childEmails = append(childEmails, c.Email)
		}
		if tag := aliases.bucketKey(c.LandingTag); tag != "" {
			landingTagSet[tag] = struct{}{}
			assignedLandings[tag] = struct{}{}
		}
	}
	landingTags := make([]string, 0, len(landingTagSet))
	for tag := range landingTagSet {
		landingTags = append(landingTags, tag)
	}
	sortLandingTags(landingTags)

	inboundsByClient := make(map[int][]int, len(childIDs))
	for _, batch := range chunkInts(childIDs, sqlInChunk) {
		var links []model.ClientInbound
		if err := db.Where("client_id IN ?", batch).Order("inbound_id ASC").Find(&links).Error; err != nil {
			return nil, err
		}
		for _, l := range links {
			inboundsByClient[l.ClientId] = append(inboundsByClient[l.ClientId], l.InboundId)
		}
	}

	// Overlay fresh client_global_traffics MAX values onto child cumulative counters to match Slice 1 quota rules.
	quotaByEmail := make(map[string]xray.ClientTraffic, len(childEmails))
	if len(childEmails) > 0 {
		foundRows := make(map[string]xray.ClientTraffic, len(childEmails))
		for _, batch := range chunkStrings(childEmails, sqlInChunk) {
			var rows []xray.ClientTraffic
			if err := db.Where("email IN ?", batch).Find(&rows).Error; err != nil {
				return nil, err
			}
			for _, r := range rows {
				foundRows[r.Email] = r
			}
		}
		overlayRows := make([]xray.ClientTraffic, 0, len(childEmails))
		for _, em := range uniqueNonEmptyStrings(childEmails) {
			if r, ok := foundRows[em]; ok {
				overlayRows = append(overlayRows, r)
			} else {
				overlayRows = append(overlayRows, xray.ClientTraffic{Email: em})
			}
		}
		overlayGlobalTrafficValues(db, overlayRows)
		for _, r := range overlayRows {
			quotaByEmail[r.Email] = r
		}
	}

	nodeMap, err := loadTrafficNodeMap(db)
	if err != nil {
		return nil, err
	}

	cutoffDate, cutoffUnix := TrafficHourlyCutoffDate(now, loc)
	curPlan := buildWindowPlan(rng.bucketUnit, rng.startTime, rng.endTime, rng.dates, cutoffDate, cutoffUnix, loc)
	prevPlan := buildWindowPlan(rng.bucketUnit, rng.prevStartTime, rng.prevEndTime, rng.prevDates, cutoffDate, cutoffUnix, loc)

	var (
		byEmailBucket map[string]map[string]TrafficDelta
		prevUp        int64
		prevDown      int64
		nodeTotals    map[int]TrafficDelta
	)
	if len(childEmails) > 0 {
		if err := WithTrafficLedgerReadLock(func() error {
			pending := SnapshotPendingTraffic()
			var innerErr error
			if byEmailBucket, innerErr = queryTrafficSeriesByEmailChunked(db, curPlan, pending, childEmails); innerErr != nil {
				return innerErr
			}
			if prevUp, prevDown, innerErr = queryTrafficScalarTotalChunked(db, prevPlan, pending, childEmails); innerErr != nil {
				return innerErr
			}
			nodeTotals, innerErr = queryTrafficByNodeChunked(db, curPlan, pending, childEmails)
			return innerErr
		}); err != nil {
			return nil, err
		}
	}

	onlineSet := s.onlineEmailSet()
	live := GetLiveSpeedSnapshot(now)

	totalSeriesMap := make(map[string]TrafficDelta)
	landingBuckets := make(map[string]map[string]TrafficDelta, len(assignedLandings))
	legacyBuckets := make(map[string]TrafficDelta)

	type landingAgg struct {
		up        int64
		down      int64
		upSpeed   int64
		downSpeed int64
		online    bool
	}
	landingStats := make(map[string]*landingAgg, len(landingTags))
	for _, tag := range landingTags {
		landingStats[tag] = &landingAgg{}
	}

	var totalUp, totalDown, legacyUp, legacyDown, accUpSpeed, accDownSpeed int64
	var quotaUsedUp, quotaUsedDown int64
	accOnline := false
	childItems := make([]TrafficAccountChildItem, 0, len(children))

	for _, c := range children {
		_, isOn := onlineSet[c.Email]
		if isOn {
			accOnline = true
		}
		sp := live.Users[c.Email]
		accUpSpeed += sp.Up
		accDownSpeed += sp.Down

		boundKey := landingTagBucketKey(c.LandingTag)
		tag := aliases.landing(boundKey)
		isLegacy := tag == ""
		// An aliased child reports the landing it counts toward, so the drawer labels it alike.
		childLanding := c.LandingTag
		if tag != boundKey {
			childLanding = tag
		}

		var childPeriodUp, childPeriodDown int64
		for bk, d := range byEmailBucket[c.Email] {
			childPeriodUp += d.Up
			childPeriodDown += d.Down

			totCur := totalSeriesMap[bk]
			totCur.Up += d.Up
			totCur.Down += d.Down
			totalSeriesMap[bk] = totCur

			if isLegacy {
				lc := legacyBuckets[bk]
				lc.Up += d.Up
				lc.Down += d.Down
				legacyBuckets[bk] = lc
			} else {
				lb := landingBuckets[tag]
				if lb == nil {
					lb = make(map[string]TrafficDelta)
					landingBuckets[tag] = lb
				}
				lc := lb[bk]
				lc.Up += d.Up
				lc.Down += d.Down
				lb[bk] = lc
			}
		}

		totalUp += childPeriodUp
		totalDown += childPeriodDown
		if isLegacy {
			legacyUp += childPeriodUp
			legacyDown += childPeriodDown
		} else if ls := landingStats[tag]; ls != nil {
			ls.up += childPeriodUp
			ls.down += childPeriodDown
			ls.upSpeed += sp.Up
			ls.downSpeed += sp.Down
			if isOn {
				ls.online = true
			}
		}

		qt := quotaByEmail[c.Email]
		quotaUsedUp = clampedTrafficAdd(quotaUsedUp, qt.Up)
		quotaUsedDown = clampedTrafficAdd(quotaUsedDown, qt.Down)

		ibs := inboundsByClient[c.Id]
		if ibs == nil {
			ibs = []int{}
		}
		childItems = append(childItems, TrafficAccountChildItem{
			ClientId:    c.Id,
			Email:       c.Email,
			LandingTag:  childLanding,
			IsLegacy:    isLegacy,
			Enable:      c.Enable,
			Online:      isOn,
			InboundIds:  ibs,
			UpSpeed:     sp.Up,
			DownSpeed:   sp.Down,
			PeriodUp:    childPeriodUp,
			PeriodDown:  childPeriodDown,
			PeriodTotal: childPeriodUp + childPeriodDown,
			QuotaUp:     qt.Up,
			QuotaDown:   qt.Down,
			QuotaTotal:  clampedTrafficAdd(qt.Up, qt.Down),
		})
	}

	total := totalUp + totalDown
	prevTotal := prevUp + prevDown
	legacyTotal := legacyUp + legacyDown

	landings := make([]TrafficLandingBreakdownItem, 0, len(landingTags))
	landingSeries := make([]TrafficLandingSeries, 0, len(assignedLandings)+1)
	for _, tag := range landingTags {
		_, assigned := assignedLandings[tag]
		ls := landingStats[tag]
		ltot := ls.up + ls.down
		landings = append(landings, TrafficLandingBreakdownItem{
			Tag:       tag,
			Label:     aliases.label(tag),
			Up:        ls.up,
			Down:      ls.down,
			Total:     ltot,
			SharePct:  calcSharePct(ltot, total),
			Assigned:  assigned,
			Online:    ls.online,
			UpSpeed:   ls.upSpeed,
			DownSpeed: ls.downSpeed,
		})
		if assigned {
			landingSeries = append(landingSeries, TrafficLandingSeries{
				Tag:      tag,
				Label:    aliases.label(tag),
				IsLegacy: false,
				Series:   buildSeriesPoints(rng.buckets, landingBuckets[tag]),
			})
		}
	}
	if legacyTotal > 0 {
		landingSeries = append(landingSeries, TrafficLandingSeries{
			Tag:      "legacy",
			Label:    "legacy",
			IsLegacy: true,
			Series:   buildSeriesPoints(rng.buckets, legacyBuckets),
		})
	}

	quotaUsedTotal := clampedTrafficAdd(quotaUsedUp, quotaUsedDown)
	var remaining int64
	if acc.TotalGB > 0 && acc.TotalGB > quotaUsedTotal {
		remaining = acc.TotalGB - quotaUsedTotal
	}
	expired := acc.ExpiryTime > 0 && acc.ExpiryTime <= now.UnixMilli()
	depleted := expired || (acc.TotalGB > 0 && quotaUsedTotal >= acc.TotalGB)

	return &TrafficAccountDetailResponse{
		AccountId:  acc.Id,
		Name:       acc.Name,
		Enable:     acc.Enable,
		Group:      acc.Group,
		Comment:    acc.Comment,
		Online:     accOnline,
		UpSpeed:    accUpSpeed,
		DownSpeed:  accDownSpeed,
		Period:     rng.period,
		Anchor:     rng.anchor,
		RangeStart: rng.rangeStartDate,
		RangeEnd:   rng.rangeEndDate,
		BucketUnit: rng.bucketUnit,
		Summary: TrafficSummaryMetrics{
			TotalUp:   totalUp,
			TotalDown: totalDown,
			Total:     total,
			PrevTotal: prevTotal,
			ChangePct: calcChangePct(total, prevTotal),
		},
		LegacyUp:               legacyUp,
		LegacyDown:             legacyDown,
		LegacyTotal:            legacyTotal,
		HasUnattributedHistory: legacyTotal > 0,
		Series:                 buildSeriesPoints(rng.buckets, totalSeriesMap),
		LandingSeries:          landingSeries,
		Landings:               landings,
		Nodes:                  buildClientNodeBreakdown(nodeTotals, total, nodeMap, s.localNodeStatus()),
		Children:               childItems,
		Quota: TrafficAccountQuotaSummary{
			TotalGB:         acc.TotalGB,
			UsedUp:          quotaUsedUp,
			UsedDown:        quotaUsedDown,
			UsedTotal:       quotaUsedTotal,
			Remaining:       remaining,
			ExpiryTime:      acc.ExpiryTime,
			Expired:         expired,
			Depleted:        depleted,
			Reset:           acc.Reset,
			ResetDay:        acc.ResetDay,
			ResetWeekday:    acc.ResetWeekday,
			ResetMax:        acc.ResetMax,
			ResetCount:      acc.ResetCount,
			TrafficReset:    acc.TrafficReset,
			TrafficResetDay: acc.TrafficResetDay,
		},
	}, nil
}
