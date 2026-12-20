package service

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/common"
	"github.com/TingChieh/FluxPanel/internal/util/random"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

// portableImportMu serializes portable client imports end-to-end (before any inbound
// lock or serialized DB transaction) so concurrent imports cannot interleave partial
// attached creates with history checks.
var portableImportMu sync.Mutex

// testHookImportBeforeFinalTx and testHookImportInTxAfterAttach are test-only seams
// invoked before ImportClients enters its serialized transaction and inside that
// transaction right after attached inbounds are written, respectively.
var (
	testHookImportBeforeFinalTx   func()
	testHookImportInTxAfterAttach func()
)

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

type committedInboundPush struct {
	ib           model.Inbound
	prevSettings string
	newSettings  string
	clients      []model.Client
	cipher       string
}

// ImportClients recreates exported clients; existing emails are Skipped.
// All attached inbound mutations, orphan client creates, attribution/history checks,
// and account/landing bindings execute atomically inside a single serialized transaction
// so any rejection leaves zero DB or runtime residue.
func (s *ClientService) ImportClients(inboundSvc *InboundService, items []ClientCreatePayload) (BulkCreateResult, bool, error) {
	if len(items) == 0 {
		return BulkCreateResult{}, false, nil
	}

	if err := guardManagedPayloads(items); err != nil {
		return BulkCreateResult{}, false, err
	}

	portableImportMu.Lock()
	defer portableImportMu.Unlock()
	defer InvalidateSubData()

	attached := make([]ClientCreatePayload, 0, len(items))
	attachedSrc := make([]int, 0, len(items))
	orphans := make([]ClientCreatePayload, 0)
	orphanSrc := make([]int, 0)
	inboundIDSet := make(map[int]struct{})
	for i := range items {
		if len(items[i].InboundIds) > 0 {
			attached = append(attached, items[i])
			attachedSrc = append(attachedSrc, i)
			for _, id := range items[i].InboundIds {
				if id > 0 {
					inboundIDSet[id] = struct{}{}
				}
			}
		} else {
			orphans = append(orphans, items[i])
			orphanSrc = append(orphanSrc, i)
		}
	}

	targetInboundIDs := make([]int, 0, len(inboundIDSet))
	for id := range inboundIDSet {
		targetInboundIDs = append(targetInboundIDs, id)
	}
	sort.Ints(targetInboundIDs)

	// Acquire inbound locks in canonical ascending ID order before entering
	// runSerializedTx to match single-inbound handlers' lock order (portableImportMu ->
	// lockInbound(s) -> runSerializedTx -> trafficLedger locks).
	heldLocks := make([]*sync.Mutex, 0, len(targetInboundIDs))
	for _, id := range targetInboundIDs {
		heldLocks = append(heldLocks, lockInbound(id))
	}
	for i := len(heldLocks) - 1; i >= 0; i-- {
		defer heldLocks[i].Unlock()
	}

	if testHookImportBeforeFinalTx != nil {
		testHookImportBeforeFinalTx()
	}

	var (
		txResult         BulkCreateResult
		postCommitPushes []committedInboundPush
	)
	if txErr := runSerializedTx(func(tx *gorm.DB) error {
		txResult = BulkCreateResult{}
		postCommitPushes = nil

		skip := func(email, reason string) {
			if strings.TrimSpace(email) == "" {
				email = "(missing email)"
			}
			txResult.Skipped = append(txResult.Skipped, BulkCreateReport{Email: email, Reason: reason})
		}

		var existingRecs []model.ClientRecord
		if err := tx.Model(&model.ClientRecord{}).
			Select("id, email, sub_id, uuid, password, auth, secret").
			Find(&existingRecs).Error; err != nil {
			return err
		}
		existingByEmail := make(map[string]model.ClientRecord, len(existingRecs))
		existingSubOwner := make(map[string]string, len(existingRecs))
		for i := range existingRecs {
			r := existingRecs[i]
			le := strings.ToLower(strings.TrimSpace(r.Email))
			existingByEmail[le] = r
			if r.SubID != "" {
				existingSubOwner[r.SubID] = le
			}
		}

		inboundByID := make(map[int]*model.Inbound, len(targetInboundIDs))
		for _, batch := range chunkInts(targetInboundIDs, sqlInChunk) {
			var rows []model.Inbound
			if err := tx.Where("id IN ?", batch).Find(&rows).Error; err != nil {
				return err
			}
			for i := range rows {
				row := rows[i]
				inboundByID[row.Id] = &row
			}
		}

		type preparedAttached struct {
			origIdx int
			reused  bool
		}
		prepAttached := make([]preparedAttached, 0, len(attached))
		byInbound := make(map[int][]model.Client)
		inboundOrder := make([]int, 0, len(targetInboundIDs))
		inboundSeen := make(map[int]struct{}, len(targetInboundIDs))
		seenEmail := make(map[string]struct{}, len(items))
		seenSubID := make(map[string]string, len(items))
		now := time.Now().UnixMilli()

		for i := range attached {
			origIdx := attachedSrc[i]
			item := items[origIdx]
			client := item.Client
			email := strings.TrimSpace(client.Email)
			if email == "" {
				skip("", "client email is required")
				continue
			}
			if verr := validateClientEmail(email); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientSubID(client.SubID); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientRenewal(client); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientResetMax(client.ResetMax); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientTrafficReset(client.TrafficReset, client.TrafficResetDay); verr != nil {
				skip(email, verr.Error())
				continue
			}

			ibIDs := uniqueInts(item.InboundIds)
			if len(ibIDs) == 0 {
				skip(email, "at least one inbound is required")
				continue
			}

			client.Email = email
			if client.SubID == "" {
				client.SubID = uuid.NewString()
			}
			if client.CreatedAt == 0 {
				client.CreatedAt = now
			}
			client.UpdatedAt = now

			le := strings.ToLower(email)
			if _, dup := seenEmail[le]; dup {
				skip(email, "email already in use: "+email)
				continue
			}
			if owner, ok := seenSubID[client.SubID]; ok && owner != le {
				skip(email, "subId already in use: "+client.SubID)
				continue
			}
			seenEmail[le] = struct{}{}
			seenSubID[client.SubID] = le

			reused := false
			if rec, exists := existingByEmail[le]; exists {
				if rec.SubID == "" || rec.SubID != client.SubID {
					skip(email, "email already in use: "+email)
					continue
				}
				reused = true
				if client.ID == "" {
					client.ID = rec.UUID
				}
				if client.Password == "" {
					client.Password = rec.Password
				}
				if client.Auth == "" {
					client.Auth = rec.Auth
				}
				if client.Secret == "" {
					client.Secret = rec.Secret
				}
			} else {
				if err := validateClientAttributionRestore(tx, email, nil, portableAccountName(item.Account), item.LandingTag); err != nil {
					return err
				}
			}
			if owner, ok := existingSubOwner[client.SubID]; ok && owner != le {
				skip(email, "subId already in use: "+client.SubID)
				continue
			}

			var prepErr string
			for _, ibID := range ibIDs {
				ib := inboundByID[ibID]
				if ib == nil {
					prepErr = gorm.ErrRecordNotFound.Error()
					break
				}
				if e := s.fillProtocolDefaults(&client, ib); e != nil {
					prepErr = e.Error()
					break
				}
			}
			if prepErr != "" {
				skip(email, prepErr)
				continue
			}
			for _, ibID := range ibIDs {
				c := clientWithInboundFlow(client, inboundByID[ibID])
				if _, seen := inboundSeen[ibID]; !seen {
					inboundSeen[ibID] = struct{}{}
					inboundOrder = append(inboundOrder, ibID)
				}
				byInbound[ibID] = append(byInbound[ibID], c)
			}

			prepAttached = append(prepAttached, preparedAttached{origIdx: origIdx, reused: reused})
		}

		sort.Ints(inboundOrder)
		for _, ibID := range inboundOrder {
			ibCopy := *inboundByID[ibID]
			ibClients := byInbound[ibID]
			if len(ibClients) == 0 {
				continue
			}
			if err := validateClientsRenewal(ibClients); err != nil {
				return err
			}
			existingClients, err := inboundSvc.GetClients(&ibCopy)
			if err != nil {
				return err
			}
			if err := validateClientsKeepAliveAgainstExisting(ibCopy.Protocol, ibClients, existingClients); err != nil {
				return err
			}

			var oldSettings map[string]any
			if err := json.Unmarshal([]byte(ibCopy.Settings), &oldSettings); err != nil {
				return err
			}
			var oldClients []any
			if rawClients, hasClients := oldSettings["clients"]; hasClients && rawClients != nil {
				var ok bool
				oldClients, ok = rawClients.([]any)
				if !ok {
					return common.NewError("invalid clients format in inbound settings")
				}
			}

			encodedBatch, err := json.Marshal(map[string][]model.Client{"clients": ibClients})
			if err != nil {
				return err
			}
			var wireWrap struct {
				Clients []any `json:"clients"`
			}
			if err := json.Unmarshal(encodedBatch, &wireWrap); err != nil {
				return err
			}
			interfaceClients := wireWrap.Clients
			nowTs := time.Now().Unix() * 1000
			for i := range interfaceClients {
				if cm, ok := interfaceClients[i].(map[string]any); ok {
					if _, hasCreated := cm["created_at"]; !hasCreated {
						cm["created_at"] = nowTs
					}
					cm["updated_at"] = nowTs
					if existingSub, _ := cm["subId"].(string); strings.TrimSpace(existingSub) == "" {
						cm["subId"] = random.NumLower(16)
					}
					interfaceClients[i] = cm
				}
			}

			keptClients := ibClients
			keptWire := interfaceClients
			if len(existingClients) > 0 && len(ibClients) > 0 {
				existingEmails := make(map[string]struct{}, len(existingClients))
				for _, c := range existingClients {
					if c.Email != "" {
						existingEmails[strings.ToLower(c.Email)] = struct{}{}
					}
				}
				keptClients = make([]model.Client, 0, len(ibClients))
				keptWire = make([]any, 0, len(interfaceClients))
				for i, c := range ibClients {
					if c.Email != "" {
						if _, dup := existingEmails[strings.ToLower(c.Email)]; dup {
							continue
						}
					}
					keptClients = append(keptClients, c)
					if i < len(interfaceClients) {
						keptWire = append(keptWire, interfaceClients[i])
					}
				}
				if len(keptClients) == 0 {
					continue
				}
			}

			if ibCopy.Protocol == model.WireGuard {
				selfEmails := make(map[string]struct{}, len(keptClients))
				for _, c := range keptClients {
					if c.Email != "" {
						selfEmails[strings.ToLower(c.Email)] = struct{}{}
					}
				}
				crossUsed, cErr := s.otherTunnelAllowedIPs(tx, inboundSvc, ibCopy.Id, selfEmails)
				if cErr != nil {
					return cErr
				}
				if dErr := defaultWireguardClients(ibCopy.Settings, existingClients, keptClients, keptWire, crossUsed); dErr != nil {
					return dErr
				}
				crossAddrs := make([]string, 0, len(crossUsed))
				for addr := range crossUsed {
					crossAddrs = append(crossAddrs, addr)
				}
				for i := range keptClients {
					if entry, taken := wireguardAllowedIPsOverlap(keptClients[i].AllowedIPs, crossAddrs); taken != "" {
						return common.NewError("allowedIPs entry", entry, "overlaps", taken, "used by a client on", crossUsed[taken])
					}
				}
			}

			for _, client := range keptClients {
				if strings.TrimSpace(client.Email) == "" {
					return common.NewError("client email is required")
				}
				switch ibCopy.Protocol {
				case "trojan", "masque":
					if client.Password == "" {
						return common.NewError("empty client ID")
					}
				case "shadowsocks":
					if client.Email == "" {
						return common.NewError("empty client ID")
					}
				case "hysteria":
					if client.Auth == "" {
						return common.NewError("empty client ID")
					}
				case "wireguard":
					if client.PublicKey == "" {
						return common.NewError("wireguard client requires a key")
					}
				default:
					if client.ID == "" {
						return common.NewError("empty client ID")
					}
				}
			}

			cipher := ""
			if ibCopy.Protocol == model.Shadowsocks {
				applyShadowsocksClientMethod(keptWire, oldSettings)
				cipher, _ = oldSettings["method"].(string)
			}

			oldClients = compactOrphans(tx, oldClients)
			oldClients = append(oldClients, keptWire...)
			oldSettings["clients"] = oldClients

			newSettings, err := json.MarshalIndent(oldSettings, "", "  ")
			if err != nil {
				return err
			}
			prevSettings := ibCopy.Settings
			ibCopy.Settings = string(newSettings)

			addedClients, err := settingsEntriesToClients(keptWire)
			if err != nil {
				return err
			}

			for i := range keptClients {
				if len(keptClients[i].Email) == 0 {
					continue
				}
				if e := inboundSvc.AddClientStat(tx, ibCopy.Id, &keptClients[i]); e != nil {
					return e
				}
			}
			if e := commitInboundClientSettings(tx, &ibCopy, prevSettings); e != nil {
				return e
			}
			if err := s.ApplyInboundClientDelta(tx, ibCopy.Id, addedClients, nil); err != nil {
				return err
			}
			if ibCopy.NodeID != nil {
				if err := (&NodeService{}).MarkNodeDirtyTx(tx, *ibCopy.NodeID); err != nil {
					return err
				}
			}

			postCommitPushes = append(postCommitPushes, committedInboundPush{
				ib:           ibCopy,
				prevSettings: prevSettings,
				newSettings:  string(newSettings),
				clients:      keptClients,
				cipher:       cipher,
			})
		}

		attachedInsertedIdx := make([]int, 0, len(prepAttached))
		for _, p := range prepAttached {
			txResult.Created++
			if !p.reused {
				attachedInsertedIdx = append(attachedInsertedIdx, p.origIdx)
			}
		}

		if testHookImportInTxAfterAttach != nil {
			testHookImportInTxAfterAttach()
		}

		for _, idx := range attachedInsertedIdx {
			item := items[idx]
			email := strings.TrimSpace(item.Client.Email)
			if err := validateClientAttributionRestore(tx, email, nil, portableAccountName(item.Account), item.LandingTag); err != nil {
				return err
			}
		}

		orphanInserted := make([]int, 0, len(orphans))
		for i := range orphans {
			client := orphans[i].Client
			email := strings.TrimSpace(client.Email)
			if email == "" {
				skip("", "client email is required")
				continue
			}
			if verr := validateClientEmail(email); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientSubID(client.SubID); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientRenewal(client); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientResetMax(client.ResetMax); verr != nil {
				skip(email, verr.Error())
				continue
			}
			if verr := validateClientTrafficReset(client.TrafficReset, client.TrafficResetDay); verr != nil {
				skip(email, verr.Error())
				continue
			}

			// An existing record (in the DB or just created from the attached set
			// above) always wins — import never clobbers a live client.
			var taken int64
			if err := tx.Model(&model.ClientRecord{}).Where("LOWER(email) = LOWER(?)", email).Count(&taken).Error; err != nil {
				return err
			}
			if taken > 0 {
				skip(email, "email already in use: "+email)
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
					skip(email, "subId already in use: "+client.SubID)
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
				return err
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
			txResult.Created++
			orphanInserted = append(orphanInserted, orphanSrc[i])
		}

		allInserted := make([]int, 0, len(attachedInsertedIdx)+len(orphanInserted))
		allInserted = append(allInserted, attachedInsertedIdx...)
		allInserted = append(allInserted, orphanInserted...)

		if err := applyPortableAccountsTx(tx, items, allInserted); err != nil {
			return err
		}
		return applyPortableTrafficsTx(tx, inboundSvc, items, allInserted)
	}); txErr != nil {
		return BulkCreateResult{}, false, txErr
	}

	needRestart := pushCommittedInboundClients(inboundSvc, postCommitPushes)
	return txResult, needRestart, nil
}

func pushCommittedInboundClients(inboundSvc *InboundService, pushes []committedInboundPush) bool {
	needRestart := false
	for i := range pushes {
		p := &pushes[i]
		rt, push, _, perr := inboundSvc.nodePushPlan(&p.ib)
		if perr != nil {
			logger.Warning("ImportClients: node runtime lookup after commit failed:", perr)
			if p.ib.NodeID == nil {
				needRestart = true
			}
			continue
		}
		if p.ib.NodeID == nil {
			if !push {
				needRestart = true
				continue
			}
			for _, client := range p.clients {
				if len(client.Email) == 0 || !client.Enable {
					if len(client.Email) == 0 {
						needRestart = true
					}
					continue
				}
				if err1 := rt.AddUser(context.Background(), &p.ib, map[string]any{
					"email":        client.Email,
					"id":           client.ID,
					"auth":         client.Auth,
					"security":     client.Security,
					"flow":         client.Flow,
					"password":     client.Password,
					"cipher":       p.cipher,
					"publicKey":    client.PublicKey,
					"allowedIPs":   client.AllowedIPs,
					"preSharedKey": client.PreSharedKey,
					"keepAlive":    keepAliveStr(client.KeepAliveSeconds()),
					"reverse":      client.Reverse,
				}); err1 != nil {
					logger.Debug("Error in adding client on", rt.Name(), ":", err1)
					needRestart = true
				}
			}
			continue
		}
		if push && len(p.clients) > nodeBulkPushThreshold {
			push = false
		}
		for _, client := range p.clients {
			if !client.Enable {
				push = false
				continue
			}
			if push {
				ctx, cancel := nodePushContext()
				err1 := rt.AddClient(ctx, &p.ib, client)
				cancel()
				if err1 != nil {
					logger.Warning("Error in adding client on", rt.Name(), ":", err1)
					push = false
				}
			}
		}
		if push {
			advancePushedInbound(rt, p.prevSettings, p.newSettings, &p.ib)
		}
	}
	return needRestart
}

func applyPortableAccountsTx(tx *gorm.DB, items []ClientCreatePayload, inserted []int) error {
	if len(inserted) == 0 {
		return nil
	}
	type importedAccount struct {
		id   int
		name string
	}
	// Exported names are exact-unique, so a second spelling of one key is a
	// distinct historical account; binding it to the first would merge them.
	importedByKey := make(map[string]importedAccount)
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
			key := accountNameKey(name)
			prior, ok := importedByKey[key]
			if ok && prior.name != name {
				return common.NewError("account name", name, "conflicts with account", prior.name, "earlier in this import; rename one account first")
			}
			accID := prior.id
			if !ok {
				matches, err := accountsWithNameKeyTx(tx, key, 0)
				if err != nil {
					return err
				}
				if len(matches) > 1 {
					ids := make([]int, len(matches))
					for i, m := range matches {
						ids[i] = m.Id
					}
					return common.NewError("account name", name, "is ambiguous: matches", formatAccountIDList(ids)+"; rename one account first")
				}
				if len(matches) == 1 {
					accID = matches[0].Id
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
				importedByKey[key] = importedAccount{id: accID, name: name}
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

// applyPortableTrafficsTx restores counters only for items that inserted a record,
// inside the single pre-commit serialized transaction so failures roll back atomically.
func applyPortableTrafficsTx(tx *gorm.DB, inboundSvc *InboundService, items []ClientCreatePayload, inserted []int) error {
	withTraffic := make([]int, 0, len(inserted))
	for _, i := range inserted {
		if items[i].Traffic != nil {
			withTraffic = append(withTraffic, i)
		}
	}
	if len(withTraffic) == 0 {
		return nil
	}
	emails := make([]string, 0, len(withTraffic))
	for _, i := range withTraffic {
		if err := applyPortableTraffic(tx, inboundSvc, items[i]); err != nil {
			return err
		}
		emails = append(emails, strings.TrimSpace(items[i].Client.Email))
	}
	return adjustGroupBaselinesForRestoredTraffic(tx, emails)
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
	if err := guardManagedClient(emails); err != nil {
		return 0, err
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
