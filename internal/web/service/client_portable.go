package service

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

// portableImportMu serializes portable client imports end-to-end (before any inbound
// lock or serialized DB transaction) so concurrent imports cannot interleave partial
// attached creates with history checks.
var portableImportMu sync.Mutex

// ErrImportRollbackFailed indicates that rolling back attached clients after a rejected
// portable import did not cleanly remove all newly created records.
var ErrImportRollbackFailed = errors.New("import rollback incomplete")

// ImportRollbackError reports which attached emails remain present after a failed
// rollback attempt and wraps both ErrImportRollbackFailed and the underlying cause.
type ImportRollbackError struct {
	RemainingEmails []string
	Cause           error
}

func (e *ImportRollbackError) Error() string {
	if len(e.RemainingEmails) == 0 {
		if e.Cause != nil {
			return fmt.Sprintf("%s: %v", ErrImportRollbackFailed, e.Cause)
		}
		return ErrImportRollbackFailed.Error()
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: remaining attached client(s) [%s] require cleanup/retry: %v",
			ErrImportRollbackFailed, strings.Join(e.RemainingEmails, ", "), e.Cause)
	}
	return fmt.Sprintf("%s: remaining attached client(s) [%s] require cleanup/retry",
		ErrImportRollbackFailed, strings.Join(e.RemainingEmails, ", "))
}

func (e *ImportRollbackError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrImportRollbackFailed}
	}
	return []error{ErrImportRollbackFailed, e.Cause}
}

// testHookImportBeforeFinalTx is a test-only seam invoked between attached client
// creation and the final atomic import transaction.
var testHookImportBeforeFinalTx func()

// ClientPortableTraffic is the client_traffics snapshot carried in export/import.
// model.Client only has the limit (totalGB); usage counters live in this table.
type ClientPortableTraffic struct {
	Up           int64 `json:"up"`
	Down         int64 `json:"down"`
	ResetCount   int   `json:"resetCount"`
	LastOnline   int64 `json:"lastOnline,omitempty"`
	LastSubFetch int64 `json:"lastSubFetch,omitempty"`
}

// ExportAll returns every client as {client, inboundIds[, traffic]} for round-trip
// import; orphan clients keep empty inboundIds, and traffic preserves usage (#5858).
func (s *ClientService) ExportAll() ([]ClientCreatePayload, error) {
	db := database.GetDB()
	var rows []model.ClientRecord
	if err := db.Order("id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]ClientCreatePayload, 0, len(rows))
	if len(rows) == 0 {
		return out, nil
	}

	ids := make([]int, 0, len(rows))
	emails := make([]string, 0, len(rows))
	for i := range rows {
		ids = append(ids, rows[i].Id)
		if rows[i].Email != "" {
			emails = append(emails, rows[i].Email)
		}
	}

	attachments := make(map[int][]int, len(rows))
	for _, batch := range chunkInts(ids, sqlInChunk) {
		var links []model.ClientInbound
		if err := db.Where("client_id IN ?", batch).Order("inbound_id ASC").Find(&links).Error; err != nil {
			return nil, err
		}
		for _, l := range links {
			attachments[l.ClientId] = append(attachments[l.ClientId], l.InboundId)
		}
	}

	trafficByEmail := make(map[string]*ClientPortableTraffic, len(emails))
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var traffics []xray.ClientTraffic
		if err := db.Where("email IN ?", batch).Find(&traffics).Error; err != nil {
			return nil, err
		}
		for i := range traffics {
			t := traffics[i]
			trafficByEmail[t.Email] = &ClientPortableTraffic{
				Up:           t.Up,
				Down:         t.Down,
				ResetCount:   t.ResetCount,
				LastOnline:   t.LastOnline,
				LastSubFetch: t.LastSubFetch,
			}
		}
	}

	accountIDs := make([]int, 0)
	for i := range rows {
		if rows[i].AccountID != nil {
			accountIDs = append(accountIDs, *rows[i].AccountID)
		}
	}
	accountIDs = uniqueInts(accountIDs)
	accountByID := make(map[int]*ClientAccountPortable, len(accountIDs))
	for _, batch := range chunkInts(accountIDs, sqlInChunk) {
		var accs []model.ClientAccount
		if err := db.Where("id IN ?", batch).Find(&accs).Error; err != nil {
			return nil, err
		}
		for i := range accs {
			a := accs[i]
			accountByID[a.Id] = &ClientAccountPortable{
				Name:            a.Name,
				Enable:          a.Enable,
				TotalGB:         a.TotalGB,
				ExpiryTime:      a.ExpiryTime,
				Reset:           a.Reset,
				ResetDay:        a.ResetDay,
				ResetWeekday:    a.ResetWeekday,
				ResetMax:        a.ResetMax,
				ResetCount:      a.ResetCount,
				TrafficReset:    a.TrafficReset,
				TrafficResetDay: a.TrafficResetDay,
				LimitIP:         a.LimitIP,
				Group:           a.Group,
				SubID:           a.SubID,
				Comment:         a.Comment,
			}
		}
	}

	for i := range rows {
		client := rows[i].ToClient()
		// The per-inbound flow_override is the reliable flow for multi-inbound
		// clients; the canonical column can be left stale by SyncInbound (#4792).
		if flow, err := s.EffectiveFlow(db, rows[i].Id); err == nil && flow != "" {
			client.Flow = flow
		}
		var portableAcc *ClientAccountPortable
		if rows[i].AccountID != nil {
			if src := accountByID[*rows[i].AccountID]; src != nil {
				cp := *src
				portableAcc = &cp
			}
		}
		out = append(out, ClientCreatePayload{
			Client:     *client,
			InboundIds: attachments[rows[i].Id],
			Traffic:    trafficByEmail[rows[i].Email],
			Account:    portableAcc,
			LandingTag: rows[i].LandingTag,
		})
	}
	return out, nil
}

// ImportClients recreates exported clients; existing emails are Skipped.
// Traffic and account/landing bindings are validated against residual history before
// any write and applied atomically; on any rejection, newly created clients are rolled back.
func (s *ClientService) ImportClients(inboundSvc *InboundService, items []ClientCreatePayload) (BulkCreateResult, bool, error) {
	result := BulkCreateResult{}
	if len(items) == 0 {
		return result, false, nil
	}

	portableImportMu.Lock()
	defer portableImportMu.Unlock()

	attached := make([]ClientCreatePayload, 0, len(items))
	attachedSrc := make([]int, 0, len(items))
	orphans := make([]ClientCreatePayload, 0)
	orphanSrc := make([]int, 0)
	for i := range items {
		if len(items[i].InboundIds) > 0 {
			attached = append(attached, items[i])
			attachedSrc = append(attachedSrc, i)
		} else {
			orphans = append(orphans, items[i])
			orphanSrc = append(orphanSrc, i)
		}
	}

	var preExistingTrafficEmails map[string]struct{}
	if err := runSerializedTx(func(tx *gorm.DB) error {
		var err error
		preExistingTrafficEmails, err = preflightPortableImportTx(tx, items, attached, orphans)
		return err
	}); err != nil {
		return BulkCreateResult{}, false, err
	}

	skip := func(email, reason string) {
		if strings.TrimSpace(email) == "" {
			email = "(missing email)"
		}
		result.Skipped = append(result.Skipped, BulkCreateReport{Email: email, Reason: reason})
	}

	needRestart := false
	attachedInsertedIdx := make([]int, 0, len(attached))
	rollbackEmails := make([]string, 0, len(attached))
	rollbackSeen := make(map[string]struct{}, len(attached))
	addRollbackEmail := func(email string) {
		e := strings.TrimSpace(email)
		if e == "" {
			return
		}
		if _, exists := rollbackSeen[e]; exists {
			return
		}
		rollbackSeen[e] = struct{}{}
		rollbackEmails = append(rollbackEmails, e)
	}
	if len(attached) > 0 {
		sub, subInserted, subPartialInserted, nr, err := s.bulkCreate(inboundSvc, attached)
		needRestart = needRestart || nr
		for _, j := range subInserted {
			origIdx := attachedSrc[j]
			attachedInsertedIdx = append(attachedInsertedIdx, origIdx)
			addRollbackEmail(items[origIdx].Client.Email)
		}
		for _, j := range subPartialInserted {
			origIdx := attachedSrc[j]
			addRollbackEmail(items[origIdx].Client.Email)
		}
		if err != nil {
			if len(rollbackEmails) > 0 {
				rbRestart, remaining, rbErr := rollbackImportedAttachedClients(s, inboundSvc, rollbackEmails, preExistingTrafficEmails)
				needRestart = needRestart || rbRestart
				if rbErr != nil {
					return BulkCreateResult{Created: len(remaining)}, true, fmt.Errorf("%w; %w", err, rbErr)
				}
			}
			return BulkCreateResult{}, needRestart, err
		}
		result.Created += sub.Created
		result.Skipped = append(result.Skipped, sub.Skipped...)
	}

	if testHookImportBeforeFinalTx != nil {
		testHookImportBeforeFinalTx()
	}

	var orphanCreated int
	var orphanSkipped []BulkCreateReport
	var allInserted []int
	if txErr := runSerializedTx(func(tx *gorm.DB) error {
		for _, idx := range attachedInsertedIdx {
			item := items[idx]
			email := strings.TrimSpace(item.Client.Email)
			if err := validateClientAttributionRestore(tx, email, nil, portableAccountName(item.Account), item.LandingTag); err != nil {
				return err
			}
		}

		orphanInserted := make([]int, 0, len(orphans))
		orphanCreated = 0
		orphanSkipped = nil
		now := time.Now().UnixMilli()
		for i := range orphans {
			client := orphans[i].Client
			email := strings.TrimSpace(client.Email)
			if email == "" {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: "(missing email)", Reason: "client email is required"})
				continue
			}
			if verr := validateClientEmail(email); verr != nil {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: verr.Error()})
				continue
			}
			if verr := validateClientSubID(client.SubID); verr != nil {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: verr.Error()})
				continue
			}
			if verr := validateClientRenewal(client); verr != nil {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: verr.Error()})
				continue
			}
			if verr := validateClientResetMax(client.ResetMax); verr != nil {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: verr.Error()})
				continue
			}
			if verr := validateClientTrafficReset(client.TrafficReset, client.TrafficResetDay); verr != nil {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: verr.Error()})
				continue
			}

			// An existing record (in the DB or just created from the attached set
			// above) always wins — import never clobbers a live client.
			var taken int64
			if err := tx.Model(&model.ClientRecord{}).Where("LOWER(email) = LOWER(?)", email).Count(&taken).Error; err != nil {
				return err
			}
			if taken > 0 {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: "email already in use: " + email})
				continue
			}

			client.Email = email
			if client.SubID == "" {
				client.SubID = uuid.NewString()
			}
			if client.SubID != "" {
				var subTaken int64
				if err := tx.Model(&model.ClientRecord{}).
					Where("sub_id = ? AND email <> ?", client.SubID, email).
					Count(&subTaken).Error; err != nil {
					return err
				}
				if subTaken > 0 {
					orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: "subId already in use: " + client.SubID})
					continue
				}
			}

			item := items[orphanSrc[i]]
			if err := validateClientAttributionRestore(tx, email, nil, portableAccountName(item.Account), item.LandingTag); err != nil {
				return err
			}

			// Preserve exported enable so a disabled orphan stays disabled (#6478).
			if client.CreatedAt == 0 {
				client.CreatedAt = now
			}
			client.UpdatedAt = now

			rec := client.ToRecord()
			if err := tx.Create(rec).Error; err != nil {
				orphanSkipped = append(orphanSkipped, BulkCreateReport{Email: email, Reason: err.Error()})
				continue
			}
			// gorm default:true drops enable=false on Create — restate (#6478).
			if !client.Enable {
				if err := tx.Model(&model.ClientRecord{}).Where("id = ?", rec.Id).
					UpdateColumn("enable", false).Error; err != nil {
					return err
				}
			}
			if state := serializedTxOf(tx); state != nil {
				state.createdClientEmails = append(state.createdClientEmails, email)
			}
			orphanCreated++
			orphanInserted = append(orphanInserted, orphanSrc[i])
		}

		allInserted = make([]int, 0, len(attachedInsertedIdx)+len(orphanInserted))
		allInserted = append(allInserted, attachedInsertedIdx...)
		allInserted = append(allInserted, orphanInserted...)

		return applyPortableAccountsTx(tx, items, allInserted)
	}); txErr != nil {
		if len(rollbackEmails) > 0 {
			rbRestart, remaining, rbErr := rollbackImportedAttachedClients(s, inboundSvc, rollbackEmails, preExistingTrafficEmails)
			needRestart = needRestart || rbRestart
			if rbErr != nil {
				return BulkCreateResult{Created: len(remaining)}, true, fmt.Errorf("%w; %w", txErr, rbErr)
			}
		}
		return BulkCreateResult{}, needRestart, txErr
	}

	result.Created += orphanCreated
	for _, sReport := range orphanSkipped {
		skip(sReport.Email, sReport.Reason)
	}
	if err := applyPortableTraffics(inboundSvc, items, allInserted); err != nil {
		return result, needRestart, err
	}
	return result, needRestart, nil
}

func preflightPortableImportTx(tx *gorm.DB, items, attached, orphans []ClientCreatePayload) (map[string]struct{}, error) {
	var allEmails []string
	if err := tx.Model(&model.ClientRecord{}).Pluck("email", &allEmails).Error; err != nil {
		return nil, err
	}
	existingClientsLower := make(map[string]struct{}, len(allEmails))
	for _, e := range allEmails {
		existingClientsLower[strings.ToLower(strings.TrimSpace(e))] = struct{}{}
	}

	var trafficEmails []string
	if err := tx.Model(&xray.ClientTraffic{}).Pluck("email", &trafficEmails).Error; err != nil {
		return nil, err
	}
	preExistingTraffic := make(map[string]struct{}, len(trafficEmails))
	for _, e := range trafficEmails {
		preExistingTraffic[e] = struct{}{}
	}

	var subRows []struct {
		Email string
		SubID string
	}
	if err := tx.Model(&model.ClientRecord{}).Select("email, sub_id").Where("sub_id <> ''").Scan(&subRows).Error; err != nil {
		return nil, err
	}
	existingSubOwner := make(map[string]string, len(subRows))
	for _, r := range subRows {
		existingSubOwner[r.SubID] = strings.ToLower(strings.TrimSpace(r.Email))
	}

	seenNewLower := make(map[string]struct{}, len(items))
	seenSubID := make(map[string]string, len(items))

	for _, batch := range [][]ClientCreatePayload{attached, orphans} {
		for i := range batch {
			client := batch[i].Client
			email := strings.TrimSpace(client.Email)
			if email == "" ||
				validateClientEmail(email) != nil ||
				validateClientSubID(client.SubID) != nil ||
				validateClientRenewal(client) != nil ||
				validateClientResetMax(client.ResetMax) != nil ||
				validateClientTrafficReset(client.TrafficReset, client.TrafficResetDay) != nil {
				continue
			}
			le := strings.ToLower(email)
			if _, exists := existingClientsLower[le]; exists {
				continue
			}
			if _, dup := seenNewLower[le]; dup {
				continue
			}
			if client.SubID != "" {
				if owner, taken := existingSubOwner[client.SubID]; taken && owner != le {
					continue
				}
				if owner, taken := seenSubID[client.SubID]; taken && owner != le {
					continue
				}
				seenSubID[client.SubID] = le
			}
			seenNewLower[le] = struct{}{}
			if err := validateClientAttributionRestore(tx, email, nil, portableAccountName(batch[i].Account), batch[i].LandingTag); err != nil {
				return nil, err
			}
		}
	}

	return preExistingTraffic, nil
}

func rollbackImportedAttachedClients(s *ClientService, inboundSvc *InboundService, emails []string, preExistingTraffic map[string]struct{}) (bool, []string, error) {
	cleanEmails := trimmedUniqueEmails(emails)
	if len(cleanEmails) == 0 {
		return false, nil, nil
	}
	res, needRestart, delErr := s.BulkDelete(inboundSvc, cleanEmails, true)

	var remaining []string
	var removedEmails []string
	txErr := runSerializedTx(func(tx *gorm.DB) error {
		remainingSet := make(map[string]struct{}, len(cleanEmails))
		for _, batch := range chunkStrings(cleanEmails, sqlInChunk) {
			var found []string
			if e := tx.Model(&model.ClientRecord{}).Where("email IN ?", batch).Pluck("email", &found).Error; e != nil {
				return e
			}
			for _, f := range found {
				remainingSet[f] = struct{}{}
			}
		}
		remaining = remaining[:0]
		removedEmails = removedEmails[:0]
		for _, email := range cleanEmails {
			if _, stillPresent := remainingSet[email]; stillPresent {
				remaining = append(remaining, email)
			} else {
				removedEmails = append(removedEmails, email)
			}
		}
		cleanZeroTraffic := make([]string, 0, len(removedEmails))
		for _, email := range removedEmails {
			if _, existed := preExistingTraffic[email]; !existed {
				cleanZeroTraffic = append(cleanZeroTraffic, email)
			}
		}
		for _, batch := range chunkStrings(cleanZeroTraffic, sqlInChunk) {
			if e := tx.Where("email IN ? AND up = 0 AND down = 0", batch).Delete(&xray.ClientTraffic{}).Error; e != nil {
				return e
			}
		}
		return nil
	})
	if txErr != nil {
		// Query/cleanup failed so we cannot prove any email was safely removed.
		remaining = append([]string(nil), cleanEmails...)
		removedEmails = nil
	}
	if len(removedEmails) > 0 {
		withdrawClientTombstones(removedEmails...)
	}
	if delErr != nil || txErr != nil || len(remaining) > 0 {
		sort.Strings(remaining)
		cause := errors.Join(delErr, txErr)
		if cause == nil && len(remaining) > 0 {
			skipReasons := make(map[string]string, len(res.Skipped))
			for _, rep := range res.Skipped {
				skipReasons[rep.Email] = rep.Reason
			}
			details := make([]string, 0, len(remaining))
			for _, email := range remaining {
				if r := skipReasons[email]; r != "" {
					details = append(details, fmt.Sprintf("%s: %s", email, r))
				} else {
					details = append(details, email)
				}
			}
			cause = fmt.Errorf("attached client record(s) still present after rollback: %s", strings.Join(details, "; "))
		}
		return needRestart || len(remaining) > 0, remaining, &ImportRollbackError{
			RemainingEmails: remaining,
			Cause:           cause,
		}
	}
	return needRestart, nil, nil
}

func applyPortableAccountsTx(tx *gorm.DB, items []ClientCreatePayload, inserted []int) error {
	if len(inserted) == 0 {
		return nil
	}
	accountIDByName := make(map[string]int)
	now := time.Now().UnixMilli()
	for _, idx := range inserted {
		item := items[idx]
		email := strings.TrimSpace(item.Client.Email)
		if email == "" || (item.Account == nil && strings.TrimSpace(item.LandingTag) == "") {
			continue
		}
		updates := map[string]any{}
		if tag := strings.TrimSpace(item.LandingTag); tag != "" {
			updates["landing_tag"] = tag
		}
		if item.Account != nil && strings.TrimSpace(item.Account.Name) != "" {
			name := strings.TrimSpace(item.Account.Name)
			key := strings.ToLower(name)
			accID, ok := accountIDByName[key]
			if !ok {
				var existing model.ClientAccount
				err := tx.Where("LOWER(name) = ?", key).First(&existing).Error
				if err == nil {
					accID = existing.Id
				} else if !errors.Is(err, gorm.ErrRecordNotFound) {
					return err
				} else {
					tr := item.Account.TrafficReset
					if tr == "" {
						tr = "never"
					}
					acc := model.ClientAccount{
						Name:            name,
						Enable:          item.Account.Enable,
						TotalGB:         item.Account.TotalGB,
						ExpiryTime:      item.Account.ExpiryTime,
						Reset:           item.Account.Reset,
						ResetDay:        item.Account.ResetDay,
						ResetWeekday:    item.Account.ResetWeekday,
						ResetMax:        item.Account.ResetMax,
						ResetCount:      item.Account.ResetCount,
						TrafficReset:    tr,
						TrafficResetDay: normalizeTrafficResetDay(item.Account.TrafficResetDay),
						LimitIP:         item.Account.LimitIP,
						Group:           strings.TrimSpace(item.Account.Group),
						SubID:           strings.TrimSpace(item.Account.SubID),
						Comment:         item.Account.Comment,
						CreatedAt:       now,
						UpdatedAt:       now,
					}
					if err := tx.Create(&acc).Error; err != nil {
						return err
					}
					if !item.Account.Enable {
						if err := tx.Model(&model.ClientAccount{}).Where("id = ?", acc.Id).
							UpdateColumn("enable", false).Error; err != nil {
							return err
						}
					}
					accID = acc.Id
				}
				accountIDByName[key] = accID
			}
			updates["account_id"] = accID
		}
		if len(updates) == 0 {
			continue
		}
		if err := tx.Model(&model.ClientRecord{}).Where("email = ?", email).Updates(updates).Error; err != nil {
			return err
		}
	}
	return nil
}

// applyPortableTraffics restores counters only for items that inserted a record,
// batched at 400 rows per serialized transaction so large imports do not hold one long lock.
func applyPortableTraffics(inboundSvc *InboundService, items []ClientCreatePayload, inserted []int) error {
	withTraffic := make([]int, 0, len(inserted))
	for _, i := range inserted {
		if items[i].Traffic != nil {
			withTraffic = append(withTraffic, i)
		}
	}
	if len(withTraffic) == 0 {
		return nil
	}
	const batchSize = 400
	for start := 0; start < len(withTraffic); start += batchSize {
		end := start + batchSize
		if end > len(withTraffic) {
			end = len(withTraffic)
		}
		batch := withTraffic[start:end]
		if err := runSerializedTx(func(tx *gorm.DB) error {
			emails := make([]string, 0, len(batch))
			for _, i := range batch {
				if err := applyPortableTraffic(tx, inboundSvc, items[i]); err != nil {
					return err
				}
				emails = append(emails, strings.TrimSpace(items[i].Client.Email))
			}
			return adjustGroupBaselinesForRestoredTraffic(tx, emails)
		}); err != nil {
			return err
		}
	}
	return nil
}

// applyPortableTraffic writes the exported counters. Attached clients got their row
// on create; an orphan's row (new, or kept by a keepTraffic delete) is upserted here.
func applyPortableTraffic(tx *gorm.DB, inboundSvc *InboundService, item ClientCreatePayload) error {
	client := item.Client
	client.Email = strings.TrimSpace(client.Email)
	if len(item.InboundIds) == 0 {
		if err := inboundSvc.AddClientStat(tx, 0, &client); err != nil {
			return err
		}
	}
	return tx.Model(&xray.ClientTraffic{}).Where("email = ?", client.Email).Updates(map[string]any{
		"up":             item.Traffic.Up,
		"down":           item.Traffic.Down,
		"reset_count":    item.Traffic.ResetCount,
		"last_online":    item.Traffic.LastOnline,
		"last_sub_fetch": item.Traffic.LastSubFetch,
	}).Error
}

// DeleteOrphans removes every unattached client plus its traffic, IP log, and
// external links in one transaction; returns how many clients were deleted.
func (s *ClientService) DeleteOrphans() (int, error) {
	db := database.GetDB()
	sub := database.GetDB().Table("client_inbounds").Select("client_id")
	var rows []model.ClientRecord
	if err := db.Where("id NOT IN (?)", sub).Order("id ASC").Find(&rows).Error; err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}

	ids := make([]int, 0, len(rows))
	emails := make([]string, 0, len(rows))
	for i := range rows {
		ids = append(ids, rows[i].Id)
		if rows[i].Email != "" {
			emails = append(emails, rows[i].Email)
		}
	}
	tombstoneClientEmails(emails)

	if err := runSerializedTx(func(tx *gorm.DB) error {
		if e := adjustGroupBaselinesForRemovedTraffic(tx, emails); e != nil {
			return e
		}
		for _, batch := range chunkInts(ids, sqlInChunk) {
			if e := tx.Where("client_id IN ?", batch).Delete(&model.ClientInbound{}).Error; e != nil {
				return e
			}
			if e := tx.Where("client_id IN ?", batch).Delete(&model.ClientExternalLink{}).Error; e != nil {
				return e
			}
		}
		if len(emails) > 0 {
			for _, batch := range chunkStrings(emails, sqlInChunk) {
				if e := tx.Where("email IN ?", batch).Delete(&xray.ClientTraffic{}).Error; e != nil {
					return e
				}
				if e := tx.Where("client_email IN ?", batch).Delete(&model.InboundClientIps{}).Error; e != nil {
					return e
				}
			}
			if e := clearGlobalTraffic(tx, emails...); e != nil {
				return e
			}
		}
		for _, batch := range chunkInts(ids, sqlInChunk) {
			if e := tx.Where("id IN ?", batch).Delete(&model.ClientRecord{}).Error; e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return len(ids), nil
}
