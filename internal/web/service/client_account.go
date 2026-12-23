package service

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/common"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

// ClientAccountChildSummary summarizes one child client bound to a ClientAccount.
type ClientAccountChildSummary struct {
	ClientId   int    `json:"clientId" example:"12"`
	Email      string `json:"email" example:"alice__exit-a"`
	LandingTag string `json:"landingTag" example:"to-exit-a"`
	Enable     bool   `json:"enable" example:"true"`
	InboundIds []int  `json:"inboundIds" example:"[1]"`
	Up         int64  `json:"up" example:"1048576"`
	Down       int64  `json:"down" example:"2097152"`
	Total      int64  `json:"total" example:"3145728"`
}

// ClientAccountView combines a logical account with its bound children and totals.
type ClientAccountView struct {
	model.ClientAccount
	ChildCount  int                         `json:"childCount" example:"3"`
	Up          int64                       `json:"up" example:"3145728"`
	Down        int64                       `json:"down" example:"6291456"`
	TrafficUsed int64                       `json:"trafficUsed" example:"9437184"`
	Children    []ClientAccountChildSummary `json:"children"`
}

// ClientAccountMutation holds create or update fields for a logical account.
type ClientAccountMutation struct {
	Name            string `json:"name" example:"alice"`
	Enable          *bool  `json:"enable,omitempty" example:"true"`
	TotalGB         int64  `json:"totalGB" example:"10737418240"`
	ExpiryTime      int64  `json:"expiryTime" example:"1735689600000"`
	Reset           int    `json:"reset" example:"0"`
	ResetDay        int    `json:"resetDay" example:"0"`
	ResetWeekday    int    `json:"resetWeekday" example:"0"`
	ResetMax        int    `json:"resetMax" example:"0"`
	TrafficReset    string `json:"trafficReset" example:"never"`
	TrafficResetDay int    `json:"trafficResetDay" example:"1"`
	LimitIP         int    `json:"limitIp" example:"0"`
	Group           string `json:"group" example:"vip"`
	SubID           string `json:"subId" example:"acc-sub-001"`
	Comment         string `json:"comment" example:"Primary account"`
}

// ClientAccountBindRequest binds existing client emails to a logical account.
type ClientAccountBindRequest struct {
	Emails         []string          `json:"emails" example:"[\"alice__exit-a\",\"alice__exit-b\"]"`
	LandingTag     string            `json:"landingTag,omitempty" example:"to-exit-a"`
	LandingByEmail map[string]string `json:"landingByEmail,omitempty"`
}

// ClientAccountUnbindRequest detaches client emails from a logical account.
type ClientAccountUnbindRequest struct {
	Emails          []string `json:"emails" example:"[\"alice__exit-a\"]"`
	ClearLandingTag bool     `json:"clearLandingTag,omitempty" example:"false"`
}

// ClientAccountDeleteRequest controls whether child emails are removed with the account.
type ClientAccountDeleteRequest struct {
	DeleteChildren *bool `json:"deleteChildren,omitempty" example:"true"`
	KeepTraffic    bool  `json:"keepTraffic,omitempty" example:"false"`
}

// ClientAccountActionResult reports the affected child count of an account operation.
type ClientAccountActionResult struct {
	AccountId int `json:"accountId" example:"1"`
	Affected  int `json:"affected" example:"3"`
}

// ClientAccountPortable carries parent account attributes in client export/import JSON.
type ClientAccountPortable struct {
	Name            string `json:"name" example:"alice"`
	Enable          bool   `json:"enable" example:"true"`
	TotalGB         int64  `json:"totalGB" example:"10737418240"`
	ExpiryTime      int64  `json:"expiryTime" example:"1735689600000"`
	Reset           int    `json:"reset" example:"0"`
	ResetDay        int    `json:"resetDay" example:"0"`
	ResetWeekday    int    `json:"resetWeekday" example:"0"`
	ResetMax        int    `json:"resetMax" example:"0"`
	ResetCount      int    `json:"resetCount" example:"0"`
	TrafficReset    string `json:"trafficReset" example:"never"`
	TrafficResetDay int    `json:"trafficResetDay" example:"1"`
	LimitIP         int    `json:"limitIp" example:"0"`
	Group           string `json:"group,omitempty" example:"vip"`
	SubID           string `json:"subId,omitempty" example:"acc-sub-001"`
	Comment         string `json:"comment,omitempty" example:"Primary account"`
}

// ErrLandingTagReassignmentWithHistory rejects moving an email with existing traffic
// history across landing buckets (including concrete <-> legacy) to prevent retroactive attribution.
var ErrLandingTagReassignmentWithHistory = errors.New("cannot reassign landingTag for client with existing traffic history")

func landingTagBucketEqual(a, b string) bool {
	return landingTagBucketKey(a) == landingTagBucketKey(b)
}

func trafficTableHasPositiveRow(db *gorm.DB, modelPtr any, email string) (bool, error) {
	var hit int
	err := db.Model(modelPtr).
		Select("1").
		Where("email = ? AND (up > 0 OR down > 0)", email).
		Limit(1).
		Scan(&hit).Error
	return hit == 1, err
}

func clientHasTrafficHistory(db *gorm.DB, email string) (bool, error) {
	email = strings.TrimSpace(email)
	if email == "" {
		return false, nil
	}
	hasHist := false
	err := WithTrafficLedgerReadLock(func() error {
		for k, d := range SnapshotPendingTraffic() {
			if k.Email == email && (d.Up > 0 || d.Down > 0) {
				hasHist = true
				return nil
			}
		}
		for _, table := range []any{&model.TrafficHourly{}, &model.TrafficDaily{}, &xray.ClientTraffic{}} {
			found, err := trafficTableHasPositiveRow(db, table, email)
			if err != nil {
				return err
			}
			if found {
				hasHist = true
				return nil
			}
		}
		return nil
	})
	return hasHist, err
}

func validateLandingTagTransition(db *gorm.DB, email, prevTag, nextTag string) error {
	if landingTagBucketEqual(prevTag, nextTag) {
		return nil
	}
	hasHist, err := clientHasTrafficHistory(db, email)
	if err != nil {
		return err
	}
	if hasHist {
		return fmt.Errorf("%w: %s (create/split a dedicated child email instead)", ErrLandingTagReassignmentWithHistory, email)
	}
	return nil
}

func portableAccountName(acc *ClientAccountPortable) string {
	if acc == nil {
		return ""
	}
	return strings.TrimSpace(acc.Name)
}

// validateClientAttributionRestore blocks restoring or attributing an email with residual
// traffic history when the operation would assign or alter its account or concrete landing.
func validateClientAttributionRestore(db *gorm.DB, email string, existing *model.ClientRecord, nextAccountName, nextLandingTag string) error {
	email = strings.TrimSpace(email)
	nextAccountName = strings.TrimSpace(nextAccountName)
	nextLandingTag = strings.TrimSpace(nextLandingTag)
	if email == "" {
		return nil
	}
	if existing == nil {
		if nextAccountName == "" && landingTagBucketKey(nextLandingTag) == "" {
			return nil
		}
		hasHist, err := clientHasTrafficHistory(db, email)
		if err != nil {
			return err
		}
		if hasHist {
			return fmt.Errorf("%w: %s (cannot restore email with historical traffic into account or landing attribution)", ErrLandingTagReassignmentWithHistory, email)
		}
		return nil
	}
	if nextLandingTag != "" {
		if err := validateLandingTagTransition(db, email, existing.LandingTag, nextLandingTag); err != nil {
			return err
		}
	}
	if nextAccountName != "" {
		sameAccount := false
		if existing.AccountID != nil {
			var acc model.ClientAccount
			if err := db.Select("id", "name").First(&acc, *existing.AccountID).Error; err == nil {
				sameAccount = accountNameKey(acc.Name) == accountNameKey(nextAccountName)
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		if !sameAccount {
			hasHist, err := clientHasTrafficHistory(db, email)
			if err != nil {
				return err
			}
			if hasHist {
				return fmt.Errorf("%w: %s (cannot reassign client with existing traffic history to another account)", ErrLandingTagReassignmentWithHistory, email)
			}
		}
	}
	return nil
}

// validateClientRenameTargetHistory rejects renaming an attributed client onto an email
// that still has residual traffic history, preventing retroactive landing/account attribution.
func validateClientRenameTargetHistory(db *gorm.DB, src *model.ClientRecord, newEmail string) error {
	newEmail = strings.TrimSpace(newEmail)
	if src == nil || newEmail == "" || src.Email == newEmail {
		return nil
	}
	if src.AccountID == nil && landingTagBucketKey(src.LandingTag) == "" {
		return nil
	}
	hasHist, err := clientHasTrafficHistory(db, newEmail)
	if err != nil {
		return err
	}
	if hasHist {
		return fmt.Errorf("%w: %s (cannot rename attributed client onto email with existing traffic history)", ErrLandingTagReassignmentWithHistory, newEmail)
	}
	return nil
}

// AccountService manages logical user accounts and their shared lifecycle rules.
type AccountService struct{}

func validateAccountMutation(req *ClientAccountMutation) error {
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		return common.NewError("account name is required")
	}
	if err := validateClientEmail(req.Name); err != nil {
		return common.NewError("account name contains an invalid character:", req.Name)
	}
	if req.TotalGB < 0 {
		return common.NewError("account totalGB must not be negative")
	}
	if req.LimitIP < 0 {
		return common.NewError("account limitIp must not be negative")
	}
	if err := validateClientSubID(strings.TrimSpace(req.SubID)); err != nil {
		return err
	}
	if err := validateClientRenewal(model.Client{
		Reset:        req.Reset,
		ResetDay:     req.ResetDay,
		ResetWeekday: req.ResetWeekday,
	}); err != nil {
		return err
	}
	if err := validateClientResetMax(req.ResetMax); err != nil {
		return err
	}
	if err := validateClientTrafficReset(req.TrafficReset, req.TrafficResetDay); err != nil {
		return err
	}
	if req.TrafficReset == "" {
		req.TrafficReset = "never"
	}
	req.TrafficResetDay = normalizeTrafficResetDay(req.TrafficResetDay)
	req.Group = strings.TrimSpace(req.Group)
	req.SubID = strings.TrimSpace(req.SubID)
	return nil
}

func (s *AccountService) List() ([]ClientAccountView, error) {
	db := database.GetDB()
	var accounts []model.ClientAccount
	if err := db.Find(&accounts).Error; err != nil {
		return nil, err
	}
	views, err := buildAccountViews(db, accounts)
	if err != nil {
		return nil, err
	}
	sort.Slice(views, func(i, j int) bool {
		return strings.ToLower(views[i].Name) < strings.ToLower(views[j].Name)
	})
	return views, nil
}

func (s *AccountService) Get(id int) (*ClientAccountView, error) {
	if id <= 0 {
		return nil, common.NewError("invalid account id")
	}
	db := database.GetDB()
	var acc model.ClientAccount
	if err := db.First(&acc, id).Error; err != nil {
		return nil, err
	}
	views, err := buildAccountViews(db, []model.ClientAccount{acc})
	if err != nil {
		return nil, err
	}
	return &views[0], nil
}

func buildAccountViews(db *gorm.DB, accounts []model.ClientAccount) ([]ClientAccountView, error) {
	out := make([]ClientAccountView, len(accounts))
	if len(accounts) == 0 {
		return out, nil
	}
	accIDs := make([]int, len(accounts))
	for i := range accounts {
		accIDs[i] = accounts[i].Id
		out[i] = ClientAccountView{
			ClientAccount: accounts[i],
			Children:      []ClientAccountChildSummary{},
		}
	}

	var children []model.ClientRecord
	for _, batch := range chunkInts(accIDs, sqlInChunk) {
		var page []model.ClientRecord
		if err := db.Where("account_id IN ?", batch).Order("email ASC").Find(&page).Error; err != nil {
			return nil, err
		}
		children = append(children, page...)
	}

	childIDs := make([]int, 0, len(children))
	childEmails := make([]string, 0, len(children))
	for i := range children {
		childIDs = append(childIDs, children[i].Id)
		if children[i].Email != "" {
			childEmails = append(childEmails, children[i].Email)
		}
	}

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

	trafficByEmail := make(map[string]xray.ClientTraffic, len(childEmails))
	for _, batch := range chunkStrings(childEmails, sqlInChunk) {
		var rows []xray.ClientTraffic
		if err := db.Where("email IN ?", batch).Find(&rows).Error; err != nil {
			return nil, err
		}
		overlayGlobalTrafficValues(db, rows)
		for _, r := range rows {
			trafficByEmail[r.Email] = r
		}
	}

	idxByAcc := make(map[int]int, len(accounts))
	for i := range accounts {
		idxByAcc[accounts[i].Id] = i
	}
	for i := range children {
		c := children[i]
		if c.AccountID == nil {
			continue
		}
		idx, ok := idxByAcc[*c.AccountID]
		if !ok {
			continue
		}
		tr := trafficByEmail[c.Email]
		ibs := inboundsByClient[c.Id]
		if ibs == nil {
			ibs = []int{}
		}
		childTotal := clampedTrafficAdd(tr.Up, tr.Down)
		out[idx].Children = append(out[idx].Children, ClientAccountChildSummary{
			ClientId:   c.Id,
			Email:      c.Email,
			LandingTag: c.LandingTag,
			Enable:     c.Enable,
			InboundIds: ibs,
			Up:         tr.Up,
			Down:       tr.Down,
			Total:      childTotal,
		})
		out[idx].ChildCount++
		out[idx].Up = clampedTrafficAdd(out[idx].Up, tr.Up)
		out[idx].Down = clampedTrafficAdd(out[idx].Down, tr.Down)
		out[idx].TrafficUsed = clampedTrafficAdd(out[idx].Up, out[idx].Down)
	}
	return out, nil
}

func (s *AccountService) Create(req ClientAccountMutation) (*model.ClientAccount, error) {
	if err := validateAccountMutation(&req); err != nil {
		return nil, err
	}
	enable := true
	if req.Enable != nil {
		enable = *req.Enable
	}
	now := time.Now().UnixMilli()
	acc := &model.ClientAccount{
		Name:            req.Name,
		Enable:          enable,
		TotalGB:         req.TotalGB,
		ExpiryTime:      req.ExpiryTime,
		Reset:           req.Reset,
		ResetDay:        req.ResetDay,
		ResetWeekday:    req.ResetWeekday,
		ResetMax:        req.ResetMax,
		TrafficReset:    req.TrafficReset,
		TrafficResetDay: req.TrafficResetDay,
		LimitIP:         req.LimitIP,
		Group:           req.Group,
		SubID:           req.SubID,
		Comment:         req.Comment,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	err := database.GetDB().Transaction(func(tx *gorm.DB) error {
		if err := ensureAccountNameAvailableTx(tx, req.Name, 0); err != nil {
			return err
		}
		if req.SubID != "" {
			var subDup int64
			if err := tx.Model(&model.ClientAccount{}).
				Where("sub_id = ?", req.SubID).
				Count(&subDup).Error; err != nil {
				return err
			}
			if subDup > 0 {
				return common.NewError("account subId already in use:", req.SubID)
			}
		}
		if err := tx.Create(acc).Error; err != nil {
			return mapAccountNameConflictErr(err, req.Name)
		}
		if !enable {
			// GORM default:true drops explicit false on Create.
			if err := tx.Model(&model.ClientAccount{}).Where("id = ?", acc.Id).
				UpdateColumn("enable", false).Error; err != nil {
				return err
			}
			acc.Enable = false
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return acc, nil
}

func (s *AccountService) Update(inboundSvc *InboundService, clientSvc *ClientService, id int, req ClientAccountMutation) (*model.ClientAccount, bool, error) {
	if err := guardManagedAccount(id, nil); err != nil {
		return nil, false, err
	}

	if id <= 0 {
		return nil, false, common.NewError("invalid account id")
	}
	if err := validateAccountMutation(&req); err != nil {
		return nil, false, err
	}
	db := database.GetDB()
	var existing model.ClientAccount
	if err := db.First(&existing, id).Error; err != nil {
		return nil, false, err
	}
	prevEnable := existing.Enable
	prevTotalGB := existing.TotalGB
	prevExpiry := existing.ExpiryTime
	nextEnable := existing.Enable
	if req.Enable != nil {
		nextEnable = *req.Enable
	}
	now := time.Now().UnixMilli()
	updates := map[string]any{
		"name":              req.Name,
		"enable":            nextEnable,
		"total_gb":          req.TotalGB,
		"expiry_time":       req.ExpiryTime,
		"reset":             req.Reset,
		"reset_day":         req.ResetDay,
		"reset_weekday":     req.ResetWeekday,
		"reset_max":         req.ResetMax,
		"traffic_reset":     req.TrafficReset,
		"traffic_reset_day": req.TrafficResetDay,
		"limit_ip":          req.LimitIP,
		"group_name":        req.Group,
		"sub_id":            req.SubID,
		"comment":           req.Comment,
		"updated_at":        now,
	}
	if err := db.Transaction(func(tx *gorm.DB) error {
		var current model.ClientAccount
		if err := tx.Select("id", "name").First(&current, id).Error; err != nil {
			return err
		}
		// Legacy colliding rows keep non-name edits; audit lookups still fail closed on them.
		if req.Name != current.Name {
			if err := ensureAccountNameAvailableTx(tx, req.Name, id); err != nil {
				return err
			}
		}
		if req.SubID != "" && req.SubID != existing.SubID {
			var subDup int64
			if err := tx.Model(&model.ClientAccount{}).
				Where("sub_id = ? AND id <> ?", req.SubID, id).
				Count(&subDup).Error; err != nil {
				return err
			}
			if subDup > 0 {
				return common.NewError("account subId already in use:", req.SubID)
			}
		}
		if err := tx.Model(&model.ClientAccount{}).Where("id = ?", id).Updates(updates).Error; err != nil {
			return mapAccountNameConflictErr(err, req.Name)
		}
		return tx.First(&existing, id).Error
	}); err != nil {
		return nil, false, err
	}

	needRestart := false
	childEmails, err := accountChildEmails(db, id)
	if err != nil {
		return &existing, false, err
	}
	if len(childEmails) > 0 && inboundSvc != nil && clientSvc != nil {
		if !nextEnable {
			var activeEmails []string
			if err := db.Model(&model.ClientRecord{}).
				Where("account_id = ? AND enable = ?", id, true).
				Pluck("email", &activeEmails).Error; err != nil {
				return &existing, false, err
			}
			if len(activeEmails) > 0 {
				_, nr, err := clientSvc.BulkSetEnable(inboundSvc, activeEmails, false)
				if err != nil {
					return &existing, nr, err
				}
				needRestart = needRestart || nr
				if err := markAccountChildrenAutoDisabled(db, id, activeEmails); err != nil {
					return &existing, needRestart, err
				}
			}
		} else if !accountIsDepleted(db, &existing, now) {
			lifted := (!prevEnable && nextEnable) ||
				(prevTotalGB > 0 && (req.TotalGB == 0 || req.TotalGB > prevTotalGB)) ||
				(prevExpiry > 0 && (req.ExpiryTime == 0 || req.ExpiryTime > prevExpiry))
			if lifted {
				var disabled []string
				if err := db.Model(&model.ClientRecord{}).
					Where("account_id = ? AND enable = ? AND auto_disabled = ?", id, false, true).
					Pluck("email", &disabled).Error; err == nil && len(disabled) > 0 {
					_, nr, err := clientSvc.BulkSetEnable(inboundSvc, disabled, true)
					if err != nil {
						return &existing, nr, err
					}
					needRestart = needRestart || nr
				}
			}
		}
	}
	return &existing, needRestart, nil
}

func (s *AccountService) Delete(inboundSvc *InboundService, clientSvc *ClientService, id int, deleteChildren bool, keepTraffic bool) (int, bool, error) {
	if err := guardManagedAccount(id, nil); err != nil {
		return 0, false, err
	}

	if id <= 0 {
		return 0, false, common.NewError("invalid account id")
	}
	db := database.GetDB()
	var acc model.ClientAccount
	if err := db.First(&acc, id).Error; err != nil {
		return 0, false, err
	}

	var children []model.ClientRecord
	if err := db.Where("account_id = ?", id).Order("id ASC").Find(&children).Error; err != nil {
		return 0, false, err
	}

	needRestart := false
	if deleteChildren {
		for i := range children {
			nr, err := clientSvc.Delete(inboundSvc, children[i].Id, keepTraffic)
			needRestart = needRestart || nr
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return i, needRestart, err
			}
		}
		if err := db.Delete(&model.ClientAccount{}, id).Error; err != nil {
			return len(children), needRestart, err
		}
		return len(children), needRestart, nil
	}

	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&model.ClientRecord{}).
			Where("account_id = ?", id).
			Updates(map[string]any{"account_id": nil, "auto_disabled": false}).Error; err != nil {
			return err
		}
		return tx.Delete(&model.ClientAccount{}, id).Error
	}); err != nil {
		return 0, false, err
	}
	return len(children), false, nil
}

func (s *AccountService) BindClients(inboundSvc *InboundService, clientSvc *ClientService, accountID int, req ClientAccountBindRequest) (int, bool, error) {
	if err := guardManagedAccount(accountID, req.Emails); err != nil {
		return 0, false, err
	}

	if accountID <= 0 {
		return 0, false, common.NewError("invalid account id")
	}
	emails := trimmedUniqueEmails(req.Emails)
	landingByEmail := make(map[string]string, len(req.LandingByEmail))
	for e, tag := range req.LandingByEmail {
		trimmed := strings.TrimSpace(e)
		if trimmed != "" {
			landingByEmail[trimmed] = strings.TrimSpace(tag)
			emails = trimmedUniqueEmails(append(emails, trimmed))
		}
	}
	if len(emails) == 0 {
		return 0, false, common.NewError("at least one client email is required")
	}

	defaultLanding := strings.TrimSpace(req.LandingTag)
	now := time.Now().UnixMilli()
	affected := 0
	var enabledToDisable []string

	if err := runSerializedTx(func(tx *gorm.DB) error {
		var acc model.ClientAccount
		if err := tx.First(&acc, accountID).Error; err != nil {
			return err
		}

		var records []model.ClientRecord
		for _, batch := range chunkStrings(emails, sqlInChunk) {
			var page []model.ClientRecord
			if err := tx.Where("email IN ?", batch).Find(&page).Error; err != nil {
				return err
			}
			records = append(records, page...)
		}
		if len(records) != len(emails) {
			found := make(map[string]struct{}, len(records))
			for _, r := range records {
				found[r.Email] = struct{}{}
			}
			for _, e := range emails {
				if _, ok := found[e]; !ok {
					return common.NewError("client not found:", e)
				}
			}
		}
		for _, r := range records {
			if r.AccountID != nil && *r.AccountID != accountID {
				return common.NewError("client already bound to another account:", r.Email)
			}
		}

		for _, r := range records {
			nextLanding := ""
			hasExplicit := false
			if specific, ok := landingByEmail[r.Email]; ok {
				nextLanding = specific
				hasExplicit = true
			} else if defaultLanding != "" {
				nextLanding = defaultLanding
				hasExplicit = true
			}
			if hasExplicit {
				if err := validateLandingTagTransition(tx, r.Email, r.LandingTag, nextLanding); err != nil {
					return err
				}
			}
		}

		txAffected := 0
		var txEnabledToDisable []string
		for _, r := range records {
			updates := map[string]any{
				"account_id": accountID,
				"updated_at": now,
			}
			if specific, ok := landingByEmail[r.Email]; ok {
				updates["landing_tag"] = specific
			} else if defaultLanding != "" {
				updates["landing_tag"] = defaultLanding
			}
			res := tx.Model(&model.ClientRecord{}).Where("id = ?", r.Id).Updates(updates)
			if res.Error != nil {
				return res.Error
			}
			txAffected += int(res.RowsAffected)
			if !acc.Enable && r.Enable {
				txEnabledToDisable = append(txEnabledToDisable, r.Email)
			}
		}
		affected = txAffected
		enabledToDisable = txEnabledToDisable
		return nil
	}); err != nil {
		return 0, false, err
	}
	needRestart := false
	if len(enabledToDisable) > 0 && inboundSvc != nil && clientSvc != nil {
		_, nr, err := clientSvc.BulkSetEnable(inboundSvc, enabledToDisable, false)
		if err != nil {
			return affected, nr, err
		}
		needRestart = nr
		if err := markAccountChildrenAutoDisabled(database.GetDB(), accountID, enabledToDisable); err != nil {
			return affected, needRestart, err
		}
	}
	return affected, needRestart, nil
}

func markAccountChildrenAutoDisabled(db *gorm.DB, accountID int, emails []string) error {
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		if err := db.Model(&model.ClientRecord{}).
			Where("account_id = ? AND email IN ? AND enable = ?", accountID, batch, false).
			Update("auto_disabled", true).Error; err != nil {
			return err
		}
	}
	return nil
}

func (s *AccountService) UnbindClients(accountID int, req ClientAccountUnbindRequest) (int, error) {
	if err := guardManagedAccount(accountID, req.Emails); err != nil {
		return 0, err
	}

	if accountID <= 0 {
		return 0, common.NewError("invalid account id")
	}
	emails := trimmedUniqueEmails(req.Emails)
	if len(emails) == 0 {
		return 0, common.NewError("at least one client email is required")
	}

	var affected int64
	if err := runSerializedTx(func(tx *gorm.DB) error {
		var acc model.ClientAccount
		if err := tx.First(&acc, accountID).Error; err != nil {
			return err
		}

		if req.ClearLandingTag {
			var records []model.ClientRecord
			for _, batch := range chunkStrings(emails, sqlInChunk) {
				var page []model.ClientRecord
				if err := tx.Where("account_id = ? AND email IN ?", accountID, batch).Find(&page).Error; err != nil {
					return err
				}
				records = append(records, page...)
			}
			for _, r := range records {
				if err := validateLandingTagTransition(tx, r.Email, r.LandingTag, ""); err != nil {
					return err
				}
			}
		}

		updates := map[string]any{
			"account_id":    nil,
			"auto_disabled": false,
			"updated_at":    time.Now().UnixMilli(),
		}
		if req.ClearLandingTag {
			updates["landing_tag"] = ""
		}
		var txAffected int64
		for _, batch := range chunkStrings(emails, sqlInChunk) {
			res := tx.Model(&model.ClientRecord{}).
				Where("account_id = ? AND email IN ?", accountID, batch).
				Updates(updates)
			if res.Error != nil {
				return res.Error
			}
			txAffected += res.RowsAffected
		}
		affected = txAffected
		return nil
	}); err != nil {
		return 0, err
	}
	return int(affected), nil
}

// ResetTraffic zeroes all child counters of an account in one transaction while
// preserving traffic_hourlies and traffic_dailies, then re-enables depleted children.
func (s *AccountService) ResetTraffic(inboundSvc *InboundService, clientSvc *ClientService, accountID int) (int, bool, error) {
	if err := guardManagedAccount(accountID, nil); err != nil {
		return 0, false, err
	}

	if accountID <= 0 {
		return 0, false, common.NewError("invalid account id")
	}
	var acc model.ClientAccount
	var childEmails []string
	var restore []string
	var resetNodes []int

	err := submitTrafficWrite(func() error {
		return database.GetDB().Transaction(func(tx *gorm.DB) error {
			if err := tx.First(&acc, accountID).Error; err != nil {
				return err
			}
			var children []model.ClientRecord
			if err := tx.Where("account_id = ?", accountID).Find(&children).Error; err != nil {
				return err
			}
			childEmails = make([]string, 0, len(children))
			for _, c := range children {
				if c.Email != "" {
					childEmails = append(childEmails, c.Email)
				}
			}
			if len(childEmails) == 0 {
				return nil
			}
			if acc.Enable {
				now := time.Now().UnixMilli()
				expired := acc.ExpiryTime > 0 && acc.ExpiryTime <= now
				if !expired {
					for _, c := range children {
						if !c.Enable && c.AutoDisabled {
							restore = append(restore, c.Email)
						}
					}
				}
			}
			if err := adjustGroupBaselinesForRemovedTraffic(tx, childEmails); err != nil {
				return err
			}
			var keepOff []string
			for _, c := range children {
				if !acc.Enable || (!c.Enable && !c.AutoDisabled) {
					keepOff = append(keepOff, c.Email)
				}
			}
			if _, err := zeroClientTraffics(tx, childEmails, keepOff); err != nil {
				return err
			}
			if err := clearGlobalTraffic(tx, childEmails...); err != nil {
				return err
			}
			for _, batch := range chunkStrings(childEmails, sqlInChunk) {
				if err := tx.Where("email IN ?", batch).Delete(&model.NodeClientTraffic{}).Error; err != nil {
					return err
				}
			}
			var qErr error
			resetNodes, qErr = queueNodeResets(tx, childEmails)
			return qErr
		})
	})
	if err != nil {
		return 0, false, err
	}

	if inboundSvc != nil {
		inboundSvc.deliverNodeResetsNow(resetNodes)
	}
	needRestart := false
	if len(restore) > 0 && inboundSvc != nil && clientSvc != nil {
		var enableErr error
		if _, needRestart, enableErr = clientSvc.BulkSetEnable(inboundSvc, restore, true); enableErr != nil {
			logger.Warning("ResetAccountTraffic: re-enable children failed:", enableErr)
		}
	}
	return len(childEmails), needRestart, nil
}

// GetAccountsByTrafficReset returns accounts matching the periodic traffic reset cycle.
func (s *AccountService) GetAccountsByTrafficReset(period string) ([]model.ClientAccount, error) {
	var accounts []model.ClientAccount
	err := database.GetDB().Where("traffic_reset = ?", period).Find(&accounts).Error
	return accounts, err
}

func accountChildEmails(db *gorm.DB, accountID int) ([]string, error) {
	var emails []string
	err := db.Model(&model.ClientRecord{}).
		Where("account_id = ?", accountID).
		Pluck("email", &emails).Error
	return emails, err
}

func accountIsDepleted(db *gorm.DB, acc *model.ClientAccount, now int64) bool {
	if acc == nil {
		return false
	}
	if acc.ExpiryTime > 0 && acc.ExpiryTime <= now {
		return true
	}
	if acc.TotalGB <= 0 {
		return false
	}
	var allEmails []string
	if err := db.Model(&model.ClientRecord{}).
		Where("account_id = ?", acc.Id).
		Pluck("email", &allEmails).Error; err != nil || len(allEmails) == 0 {
		return false
	}
	var rows []xray.ClientTraffic
	for _, batch := range chunkStrings(allEmails, sqlInChunk) {
		var page []xray.ClientTraffic
		if err := db.Where("email IN ?", batch).Find(&page).Error; err != nil {
			return false
		}
		rows = append(rows, page...)
	}
	overlayGlobalTrafficValues(db, rows)
	var sum int64
	for _, r := range rows {
		sum = clampedTrafficAdd(sum, clampedTrafficAdd(r.Up, r.Down))
	}
	return sum >= acc.TotalGB
}

// activateAccountDelayedExpiries converts negative ExpiryTime durations to absolute
// deadlines on the first traffic tick of any child email in that account.
func activateAccountDelayedExpiries(tx *gorm.DB, committed []*xray.ClientTraffic, collectedAt int64) error {
	if len(committed) == 0 {
		return nil
	}
	emails := make([]string, 0, len(committed))
	for _, ct := range committed {
		if ct != nil && ct.Email != "" && (ct.Up > 0 || ct.Down > 0) {
			emails = append(emails, ct.Email)
		}
	}
	return activateAccountDelayedExpiriesAt(tx, emails, collectedAt)
}

func activateAccountDelayedExpiriesForEmails(tx *gorm.DB, emails []string) error {
	return activateAccountDelayedExpiriesAt(tx, emails, time.Now().UnixMilli())
}

func activateAccountDelayedExpiriesAt(tx *gorm.DB, emails []string, collectedAt int64) error {
	emails = uniqueNonEmptyStrings(emails)
	if len(emails) == 0 {
		return nil
	}

	var accountIDs []int
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var ids []int
		if err := tx.Model(&model.ClientRecord{}).
			Where("email IN ? AND account_id IS NOT NULL", batch).
			Distinct("account_id").
			Pluck("account_id", &ids).Error; err != nil {
			return err
		}
		accountIDs = append(accountIDs, ids...)
	}
	accountIDs = uniqueInts(accountIDs)
	if len(accountIDs) == 0 {
		return nil
	}

	var delayed []model.ClientAccount
	for _, batch := range chunkInts(accountIDs, sqlInChunk) {
		var page []model.ClientAccount
		if err := tx.Where("id IN ? AND expiry_time < 0", batch).Find(&page).Error; err != nil {
			return err
		}
		delayed = append(delayed, page...)
	}
	if len(delayed) == 0 {
		return nil
	}

	now := time.Now().UnixMilli()
	for _, acc := range delayed {
		deadline := collectedAt - acc.ExpiryTime
		if err := tx.Model(&model.ClientAccount{}).
			Where("id = ? AND expiry_time < 0", acc.Id).
			Updates(map[string]any{"expiry_time": deadline, "updated_at": now}).Error; err != nil {
			return err
		}
	}
	return nil
}

// collectDepletedAccountRows returns ClientTraffic rows and child emails for enabled
// accounts whose shared quota or expiry tripped, summing all bound children + global MAX.
func collectDepletedAccountRows(tx *gorm.DB, now int64) ([]xray.ClientTraffic, []string, error) {
	var accounts []model.ClientAccount
	if err := tx.Where("enable = ? AND (total_gb > 0 OR (expiry_time > 0 AND expiry_time <= ?))", true, now).
		Find(&accounts).Error; err != nil {
		return nil, nil, err
	}
	if len(accounts) == 0 {
		return nil, nil, nil
	}

	accIDs := make([]int, len(accounts))
	for i := range accounts {
		accIDs[i] = accounts[i].Id
	}
	var children []model.ClientRecord
	for _, batch := range chunkInts(accIDs, sqlInChunk) {
		var page []model.ClientRecord
		if err := tx.Where("account_id IN ?", batch).Find(&page).Error; err != nil {
			return nil, nil, err
		}
		children = append(children, page...)
	}
	if len(children) == 0 {
		return nil, nil, nil
	}

	byAcc := make(map[int][]model.ClientRecord, len(accounts))
	allEmails := make([]string, 0, len(children))
	for _, c := range children {
		if c.AccountID == nil || c.Email == "" {
			continue
		}
		byAcc[*c.AccountID] = append(byAcc[*c.AccountID], c)
		allEmails = append(allEmails, c.Email)
	}

	trafficByEmail := make(map[string]xray.ClientTraffic, len(allEmails))
	for _, batch := range chunkStrings(allEmails, sqlInChunk) {
		var rows []xray.ClientTraffic
		if err := tx.Where("email IN ?", batch).Find(&rows).Error; err != nil {
			return nil, nil, err
		}
		overlayGlobalTrafficValues(tx, rows)
		for _, r := range rows {
			trafficByEmail[r.Email] = r
		}
	}

	var trippedRows []xray.ClientTraffic
	var trippedEmails []string
	for i := range accounts {
		acc := accounts[i]
		members := byAcc[acc.Id]
		if len(members) == 0 {
			continue
		}
		tripped := acc.ExpiryTime > 0 && acc.ExpiryTime <= now
		if !tripped && acc.TotalGB > 0 {
			var sum int64
			for _, m := range members {
				tr := trafficByEmail[m.Email]
				sum = clampedTrafficAdd(sum, clampedTrafficAdd(tr.Up, tr.Down))
			}
			tripped = sum >= acc.TotalGB
		}
		if !tripped {
			continue
		}
		for _, m := range members {
			tr, hasRow := trafficByEmail[m.Email]
			if !m.Enable && (!hasRow || !tr.Enable) {
				continue
			}
			trippedEmails = append(trippedEmails, m.Email)
			if hasRow && tr.Enable {
				trippedRows = append(trippedRows, tr)
			}
		}
	}
	return trippedRows, trippedEmails, nil
}

// autoRenewAccounts renews expired logical accounts atomically across all child emails.
func (s *InboundService) autoRenewAccounts(tx *gorm.DB, mutationBatch *trafficMutationBatch) (bool, int64, error) {
	now := time.Now().UnixMilli()
	var accounts []model.ClientAccount
	if err := tx.Where("(reset > 0 OR reset_day > 0 OR reset_weekday > 0) AND expiry_time > 0 AND expiry_time <= ?", now).
		Where("reset_max <= 0 OR reset_count < reset_max").
		Where("id NOT IN (?)", tx.Model(&model.ClientRecord{}).Select("account_id").Where("account_id IS NOT NULL AND lower(email) IN (?)", managedEmailQuery(tx))).
		Find(&accounts).Error; err != nil {
		return false, 0, err
	}
	if len(accounts) == 0 {
		return false, 0, nil
	}

	renewLocation, locErr := (&SettingService{}).GetTimeLocation()
	if locErr != nil || renewLocation == nil {
		logger.Warning("autoRenewAccounts: could not read panel time zone, using UTC:", locErr)
		renewLocation = time.UTC
	}

	var renewedCount int64
	var resetEmails []string
	var reenableEmails []string
	for i := range accounts {
		acc := &accounts[i]
		probe := &xray.ClientTraffic{
			ExpiryTime:   acc.ExpiryTime,
			Reset:        acc.Reset,
			ResetDay:     acc.ResetDay,
			ResetWeekday: acc.ResetWeekday,
			ResetMax:     acc.ResetMax,
			ResetCount:   acc.ResetCount,
		}
		newExpiry, renewals := catchUpClientRenewal(probe, now, renewLocation)
		if renewals == 0 {
			continue
		}
		acc.ExpiryTime = newExpiry
		acc.ResetCount += renewals
		acc.UpdatedAt = now
		if err := tx.Model(&model.ClientAccount{}).Where("id = ?", acc.Id).Updates(map[string]any{
			"expiry_time": acc.ExpiryTime,
			"reset_count": acc.ResetCount,
			"updated_at":  now,
		}).Error; err != nil {
			return false, renewedCount, err
		}
		if acc.ExpiryTime <= now {
			continue
		}
		var children []model.ClientRecord
		if err := tx.Where("account_id = ?", acc.Id).Find(&children).Error; err != nil {
			return false, renewedCount, err
		}
		for _, c := range children {
			if c.Email == "" {
				continue
			}
			resetEmails = append(resetEmails, c.Email)
			if acc.Enable && !c.Enable && c.AutoDisabled {
				reenableEmails = append(reenableEmails, c.Email)
			}
		}
		renewedCount++
	}

	resetEmails = uniqueNonEmptyStrings(resetEmails)
	if len(resetEmails) == 0 {
		return false, renewedCount, nil
	}
	if err := adjustGroupBaselinesForRemovedTraffic(tx, resetEmails); err != nil {
		return false, renewedCount, err
	}
	keepOff := make([]string, 0)
	reenableSet := make(map[string]struct{}, len(reenableEmails))
	for _, e := range reenableEmails {
		reenableSet[e] = struct{}{}
	}
	var allResetRecs []model.ClientRecord
	for _, batch := range chunkStrings(resetEmails, sqlInChunk) {
		var page []model.ClientRecord
		if err := tx.Where("email IN ?", batch).Find(&page).Error; err != nil {
			return false, renewedCount, err
		}
		allResetRecs = append(allResetRecs, page...)
	}
	for _, rec := range allResetRecs {
		if !rec.Enable {
			if _, restore := reenableSet[rec.Email]; !restore {
				keepOff = append(keepOff, rec.Email)
			}
		}
	}
	if _, err := zeroClientTraffics(tx, resetEmails, keepOff); err != nil {
		return false, renewedCount, err
	}
	if err := clearGlobalTraffic(tx, resetEmails...); err != nil {
		return false, renewedCount, err
	}
	for _, batch := range chunkStrings(resetEmails, sqlInChunk) {
		if err := tx.Where("email IN ?", batch).Delete(&model.NodeClientTraffic{}).Error; err != nil {
			return false, renewedCount, err
		}
	}
	if _, err := queueNodeResets(tx, resetEmails); err != nil {
		return false, renewedCount, err
	}
	mutationBatch.renewedEmails = append(mutationBatch.renewedEmails, resetEmails...)

	if len(reenableEmails) > 0 {
		if err := s.reenableRenewedAccountChildren(tx, reenableEmails, mutationBatch); err != nil {
			return false, renewedCount, err
		}
	}
	return false, renewedCount, nil
}

func (s *InboundService) reenableRenewedAccountChildren(tx *gorm.DB, emails []string, mutationBatch *trafficMutationBatch) error {
	now := time.Now().UnixMilli()
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		if err := tx.Model(&model.ClientRecord{}).
			Where("email IN ?", batch).
			Updates(map[string]any{"enable": true, "auto_disabled": false, "updated_at": now}).Error; err != nil {
			return err
		}
	}

	var inboundIDs []int
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var ids []int
		if err := tx.Table("client_inbounds").
			Joins("JOIN clients ON clients.id = client_inbounds.client_id").
			Where("clients.email IN ?", batch).
			Distinct().
			Pluck("client_inbounds.inbound_id", &ids).Error; err != nil {
			return err
		}
		inboundIDs = append(inboundIDs, ids...)
	}
	inboundIDs = uniqueInts(inboundIDs)
	if len(inboundIDs) == 0 {
		return nil
	}

	emailSet := make(map[string]struct{}, len(emails))
	for _, e := range emails {
		emailSet[e] = struct{}{}
	}
	for _, ibID := range inboundIDs {
		var ib model.Inbound
		if err := tx.First(&ib, ibID).Error; err != nil {
			return err
		}
		for email := range emailSet {
			if err := s.markClientEnabledInSettings(tx, ib.Id, email); err != nil {
				return err
			}
		}
		if err := tx.First(&ib, ibID).Error; err != nil {
			return err
		}
		if ib.NodeID != nil {
			mutationBatch.addNode(*ib.NodeID)
			continue
		}
		clients, err := ParseInboundSettingsClients(ib.Settings)
		if err != nil {
			return err
		}
		cipher := ""
		if ib.Protocol == model.Shadowsocks {
			cipher = shadowsocksMethodFromSettings(ib.Settings)
		}
		for _, c := range clients {
			if _, hit := emailSet[c.Email]; !hit {
				continue
			}
			userMap := map[string]any{
				"email":    c.Email,
				"id":       c.ID,
				"auth":     c.Auth,
				"security": c.Security,
				"flow":     c.Flow,
				"password": c.Password,
				"cipher":   cipher,
				"reverse":  c.Reverse,
			}
			mutationBatch.localPlans = append(mutationBatch.localPlans, trafficLocalApplyPlan{
				action:  trafficAddUser,
				inbound: ib,
				client:  userMap,
			})
		}
	}
	InvalidateSubData()
	return nil
}
