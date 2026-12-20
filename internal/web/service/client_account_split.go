package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/common"
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// ClientAccountSplitRequest atomically retags one client on one inbound while
// preserving its exact Shadowsocks password or VLESS UUID without restarting Xray.
type ClientAccountSplitRequest struct {
	InboundId          int    `json:"inboundId" example:"1"`
	SourceEmail        string `json:"sourceEmail" example:"alice"`
	TargetEmail        string `json:"targetEmail" example:"alice__exit-a"`
	AccountId          *int   `json:"accountId,omitempty" example:"1"`
	LandingTag         string `json:"landingTag,omitempty" example:"to-exit-a"`
	BindSourceAsLegacy bool   `json:"bindSourceAsLegacy,omitempty" example:"false"`
}

// ClientAccountSplitResult summarizes the outcome of an atomic inbound client split.
type ClientAccountSplitResult struct {
	InboundId       int    `json:"inboundId" example:"1"`
	SourceEmail     string `json:"sourceEmail" example:"alice"`
	TargetEmail     string `json:"targetEmail" example:"alice__exit-a"`
	AccountId       *int   `json:"accountId,omitempty" example:"1"`
	LandingTag      string `json:"landingTag,omitempty" example:"to-exit-a"`
	HotApplied      bool   `json:"hotApplied" example:"true"`
	ConfigPersisted bool   `json:"configPersisted" example:"true"`
}

// inferLandingTagForInboundTag looks up an unambiguous inboundTag -> outboundTag
// routing rule in xrayTemplateConfig; returns "" when absent or ambiguous.
func inferLandingTagForInboundTag(inboundTag string) string {
	if strings.TrimSpace(inboundTag) == "" {
		return ""
	}
	raw, err := (&XraySettingService{}).GetXrayConfigTemplate()
	if err != nil || strings.TrimSpace(raw) == "" {
		return ""
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(UnwrapXrayTemplateConfig(raw)), &cfg); err != nil {
		return ""
	}
	found := ""
	for _, rule := range routingRulesFromCfg(cfg) {
		if ruleHasNonInboundMatchers(rule) {
			continue
		}
		tags := readInboundTags(rule["inboundTag"])
		matched := false
		for _, t := range tags {
			if t == inboundTag {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		ob, _ := rule["outboundTag"].(string)
		ob = strings.TrimSpace(ob)
		if ob == "" {
			continue
		}
		if found != "" && found != ob {
			return ""
		}
		found = ob
	}
	return found
}

type inboundRetagger interface {
	RetagInboundClient(ctx context.Context, ib *model.Inbound, sourceEmail, targetEmail, landingTag string) error
}

// applyRetagHotSwap enforces RemoveUser strictly before AddUser: xray's SS-2022 and
// VLESS validators delete the shared key index on RemoveUser, so reversing breaks auth.
func applyRetagHotSwap(
	ctx context.Context,
	rt runtime.Runtime,
	ib *model.Inbound,
	sourceEmail string,
	targetEmail string,
	landingTag string,
	sourceUserMap map[string]any,
	targetUserMap map[string]any,
) error {
	if ib.NodeID != nil {
		retagger, ok := rt.(inboundRetagger)
		if !ok {
			return fmt.Errorf("remote runtime %s does not support atomic inbound retagging", rt.Name())
		}
		if err := retagger.RetagInboundClient(ctx, ib, sourceEmail, targetEmail, landingTag); err != nil {
			return fmt.Errorf("remote retag %q -> %q: %w", sourceEmail, targetEmail, err)
		}
		return nil
	}

	if err := rt.RemoveUser(ctx, ib, sourceEmail); err != nil && !xray.IsMissingUserErr(err) {
		return fmt.Errorf("remove source user %q: %w", sourceEmail, err)
	}
	if err := rt.AddUser(ctx, ib, targetUserMap); err != nil {
		if rbErr := rt.AddUser(ctx, ib, sourceUserMap); rbErr != nil {
			logger.Warning("split rollback local AddUser failed:", rbErr)
		}
		return fmt.Errorf("add target user %q: %w", targetEmail, err)
	}
	return nil
}

// SplitInboundClient replaces sourceEmail with targetEmail on one inbound using the
// exact same SS-2022 password or VLESS UUID, preserving sourceEmail history and other inbounds.
func (s *AccountService) SplitInboundClient(
	inboundSvc *InboundService,
	xraySvc *XrayService,
	req ClientAccountSplitRequest,
) (*ClientAccountSplitResult, error) {
	if err := guardManagedClient([]string{req.SourceEmail, req.TargetEmail}, int64(req.InboundId)); err != nil {
		return nil, err
	}
	if req.AccountId != nil {
		if err := guardManagedAccount(*req.AccountId, nil); err != nil {
			return nil, err
		}
	}

	defer InvalidateSubData()

	req.SourceEmail = strings.TrimSpace(req.SourceEmail)
	req.TargetEmail = strings.TrimSpace(req.TargetEmail)
	req.LandingTag = strings.TrimSpace(req.LandingTag)

	if req.InboundId <= 0 {
		return nil, common.NewError("valid inboundId is required")
	}
	if req.SourceEmail == "" || req.TargetEmail == "" {
		return nil, common.NewError("sourceEmail and targetEmail are required")
	}
	if strings.EqualFold(req.SourceEmail, req.TargetEmail) {
		return nil, common.NewError("targetEmail must differ from sourceEmail")
	}
	if err := validateClientEmail(req.TargetEmail); err != nil {
		return nil, err
	}

	defer lockInbound(req.InboundId).Unlock()

	db := database.GetDB()
	ib, err := inboundSvc.GetInbound(req.InboundId)
	if err != nil {
		return nil, err
	}
	if ib.Protocol != model.Shadowsocks && ib.Protocol != model.VLESS {
		return nil, common.NewError("atomic split only supports shadowsocks and vless inbounds, got:", string(ib.Protocol))
	}

	var sourceRec model.ClientRecord
	if err := db.Where("email = ?", req.SourceEmail).First(&sourceRec).Error; err != nil {
		return nil, common.NewError("source client not found:", req.SourceEmail)
	}
	var attachedCount int64
	if err := db.Model(&model.ClientInbound{}).
		Where("client_id = ? AND inbound_id = ?", sourceRec.Id, req.InboundId).
		Count(&attachedCount).Error; err != nil {
		return nil, err
	}
	if attachedCount == 0 {
		return nil, common.NewError("source client is not attached to inbound:", req.SourceEmail)
	}

	accountID := req.AccountId
	if accountID == nil && sourceRec.AccountID != nil {
		v := *sourceRec.AccountID
		accountID = &v
	}
	if accountID != nil {
		var acc model.ClientAccount
		if err := db.First(&acc, *accountID).Error; err != nil {
			return nil, common.NewError("account not found:", *accountID)
		}
	}

	var settings map[string]any
	if err := json.Unmarshal([]byte(ib.Settings), &settings); err != nil {
		return nil, err
	}
	rawClients, ok := settings["clients"].([]any)
	if !ok {
		return nil, common.NewError("inbound has no clients array")
	}

	sourceIdx := -1
	var sourceMap map[string]any
	for i := range rawClients {
		cm, ok := rawClients[i].(map[string]any)
		if !ok {
			continue
		}
		email, _ := cm["email"].(string)
		if strings.EqualFold(email, req.TargetEmail) {
			return nil, common.NewError("targetEmail already exists on inbound:", req.TargetEmail)
		}
		if email == req.SourceEmail {
			sourceIdx = i
			sourceMap = cm
		}
	}
	if sourceIdx < 0 {
		return nil, common.NewError("source client missing from inbound settings:", req.SourceEmail)
	}

	cipher := ""
	if ib.Protocol == model.Shadowsocks {
		cipher, _ = settings["method"].(string)
		pwd, _ := sourceMap["password"].(string)
		if strings.TrimSpace(pwd) == "" {
			return nil, common.NewError("source shadowsocks client has empty password")
		}
	} else {
		uid, _ := sourceMap["id"].(string)
		if strings.TrimSpace(uid) == "" {
			return nil, common.NewError("source vless client has empty uuid")
		}
	}

	var existingTarget model.ClientRecord
	targetExists := false
	if err := db.Where("LOWER(email) = LOWER(?)", req.TargetEmail).First(&existingTarget).Error; err == nil {
		targetExists = true
		if existingTarget.Email != req.TargetEmail {
			return nil, common.NewError("Duplicate email:", req.TargetEmail)
		}
		if accountID != nil && existingTarget.AccountID != nil && *existingTarget.AccountID != *accountID {
			return nil, common.NewError("target client belongs to another account:", req.TargetEmail)
		}
		if ib.Protocol == model.Shadowsocks {
			srcPwd, _ := sourceMap["password"].(string)
			if existingTarget.Password != "" && existingTarget.Password != srcPwd {
				return nil, common.NewError("target shadowsocks client has mismatched password")
			}
		} else {
			srcUUID, _ := sourceMap["id"].(string)
			if existingTarget.UUID != "" && existingTarget.UUID != srcUUID {
				return nil, common.NewError("target vless client has mismatched uuid")
			}
		}
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}

	landingTag := req.LandingTag
	if landingTag == "" {
		landingTag = inferLandingTagForInboundTag(ib.Tag)
	}
	targetAccountMarker := ""
	if accountID != nil {
		targetAccountMarker = fmt.Sprintf("account/%d", *accountID)
	}
	if targetExists {
		if landingTag != "" {
			if err := validateLandingTagTransition(db, req.TargetEmail, existingTarget.LandingTag, landingTag); err != nil {
				return nil, err
			}
		}
	} else {
		if err := validateClientAttributionRestore(db, req.TargetEmail, nil, targetAccountMarker, landingTag); err != nil {
			return nil, err
		}
	}
	if req.BindSourceAsLegacy && accountID != nil && sourceRec.AccountID == nil {
		if err := validateLandingTagTransition(db, sourceRec.Email, sourceRec.LandingTag, "legacy"); err != nil {
			return nil, err
		}
	}

	now := time.Now().UnixMilli()
	targetMap := maps.Clone(sourceMap)
	targetMap["email"] = req.TargetEmail
	targetMap["created_at"] = now
	targetMap["updated_at"] = now
	if targetExists && existingTarget.SubID != "" {
		targetMap["subId"] = existingTarget.SubID
	} else {
		targetMap["subId"] = uuid.NewString()
	}
	if accountID != nil {
		// Parent account governs shared quota and expiry once bound.
		targetMap["totalGB"] = int64(0)
		targetMap["expiryTime"] = int64(0)
		targetMap["reset"] = 0
		targetMap["resetDay"] = 0
		targetMap["resetWeekday"] = 0
		targetMap["resetMax"] = 0
	}

	sourceEnable, _ := sourceMap["enable"].(bool)
	newRawClients := make([]any, len(rawClients))
	copy(newRawClients, rawClients)
	newRawClients[sourceIdx] = targetMap
	settings["clients"] = newRawClients
	newSettingsBytes, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		return nil, err
	}

	prevSettings := ib.Settings
	updatedIb := *ib
	updatedIb.Settings = string(newSettingsBytes)

	targetParsed, err := settingsEntriesToClients([]any{targetMap})
	if err != nil || len(targetParsed) == 0 {
		return nil, fmt.Errorf("parse target client: %w", err)
	}
	targetClient := targetParsed[0]

	rt, push, _, perr := inboundSvc.nodePushPlan(&updatedIb)
	if perr != nil {
		return nil, perr
	}

	var prevSourceFlow string
	var createdTargetID int
	var origTargetTraffic xray.ClientTraffic
	origTargetTrafficExists := false
	prevSourceAccountID := sourceRec.AccountID
	prevSourceLanding := sourceRec.LandingTag

	if txErr := runSerializedTx(func(tx *gorm.DB) error {
		var link model.ClientInbound
		if err := tx.Where("client_id = ? AND inbound_id = ?", sourceRec.Id, req.InboundId).First(&link).Error; err != nil {
			return err
		}
		prevSourceFlow = link.FlowOverride

		if targetExists {
			if err := tx.Where("email = ?", req.TargetEmail).First(&origTargetTraffic).Error; err == nil {
				origTargetTrafficExists = true
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}

		if err := commitInboundClientSettings(tx, &updatedIb, prevSettings); err != nil {
			return err
		}
		if err := tx.Where("client_id = ? AND inbound_id = ?", sourceRec.Id, req.InboundId).Delete(&model.ClientInbound{}).Error; err != nil {
			return err
		}

		var targetID int
		if targetExists {
			var curTarget model.ClientRecord
			if err := tx.First(&curTarget, existingTarget.Id).Error; err != nil {
				return err
			}
			if landingTag != "" {
				if err := validateLandingTagTransition(tx, curTarget.Email, curTarget.LandingTag, landingTag); err != nil {
					return err
				}
			}
			targetID = curTarget.Id
			recUpdates := map[string]any{"updated_at": now}
			if accountID != nil {
				recUpdates["account_id"] = *accountID
			}
			if landingTag != "" {
				recUpdates["landing_tag"] = landingTag
			}
			if ib.Protocol == model.Shadowsocks && curTarget.Password == "" {
				recUpdates["password"] = targetClient.Password
			}
			if ib.Protocol == model.VLESS && curTarget.UUID == "" {
				recUpdates["uuid"] = targetClient.ID
			}
			if err := tx.Model(&model.ClientRecord{}).Where("id = ?", targetID).Updates(recUpdates).Error; err != nil {
				return err
			}
		} else {
			if err := validateClientAttributionRestore(tx, req.TargetEmail, nil, targetAccountMarker, landingTag); err != nil {
				return err
			}
			rec := targetClient.ToRecord()
			rec.AccountID = accountID
			rec.LandingTag = landingTag
			if err := tx.Create(rec).Error; err != nil {
				return err
			}
			if !targetClient.Enable {
				if err := tx.Model(&model.ClientRecord{}).Where("id = ?", rec.Id).
					UpdateColumn("enable", false).Error; err != nil {
					return err
				}
			}
			targetID = rec.Id
			createdTargetID = rec.Id
		}

		if err := tx.Create(&model.ClientInbound{
			ClientId:     targetID,
			InboundId:    req.InboundId,
			FlowOverride: prevSourceFlow,
			CreatedAt:    now,
		}).Error; err != nil {
			return err
		}
		if err := inboundSvc.AddClientStat(tx, req.InboundId, &targetClient); err != nil {
			return err
		}
		if req.BindSourceAsLegacy && accountID != nil && sourceRec.AccountID == nil {
			var curSource model.ClientRecord
			if err := tx.First(&curSource, sourceRec.Id).Error; err != nil {
				return err
			}
			if err := validateLandingTagTransition(tx, curSource.Email, curSource.LandingTag, "legacy"); err != nil {
				return err
			}
			if err := tx.Model(&model.ClientRecord{}).Where("id = ?", sourceRec.Id).Updates(map[string]any{
				"account_id":  *accountID,
				"landing_tag": "legacy",
				"updated_at":  now,
			}).Error; err != nil {
				return err
			}
		}
		if updatedIb.NodeID != nil {
			return (&NodeService{}).MarkNodeDirtyTx(tx, *updatedIb.NodeID)
		}
		return nil
	}); txErr != nil {
		return nil, txErr
	}

	rollbackDB := func() {
		if rbErr := runSerializedTx(func(tx *gorm.DB) error {
			restoredIb := updatedIb
			restoredIb.Settings = prevSettings
			if err := commitInboundClientSettings(tx, &restoredIb, updatedIb.Settings); err != nil {
				return err
			}
			if err := tx.Where("client_id = ? AND inbound_id = ?", func() int {
				if createdTargetID > 0 {
					return createdTargetID
				}
				return existingTarget.Id
			}(), req.InboundId).Delete(&model.ClientInbound{}).Error; err != nil {
				return err
			}
			if createdTargetID > 0 {
				if err := tx.Where("email = ?", req.TargetEmail).Delete(&xray.ClientTraffic{}).Error; err != nil {
					return err
				}
				if err := tx.Delete(&model.ClientRecord{}, createdTargetID).Error; err != nil {
					return err
				}
			} else if targetExists {
				if err := tx.Model(&model.ClientRecord{}).Where("id = ?", existingTarget.Id).Updates(map[string]any{
					"account_id":  existingTarget.AccountID,
					"landing_tag": existingTarget.LandingTag,
					"password":    existingTarget.Password,
					"uuid":        existingTarget.UUID,
					"updated_at":  existingTarget.UpdatedAt,
				}).Error; err != nil {
					return err
				}
				if origTargetTrafficExists {
					if err := tx.Model(&xray.ClientTraffic{}).Where("id = ?", origTargetTraffic.Id).Updates(map[string]any{
						"inbound_id":    origTargetTraffic.InboundId,
						"total":         origTargetTraffic.Total,
						"expiry_time":   origTargetTraffic.ExpiryTime,
						"enable":        origTargetTraffic.Enable,
						"reset":         origTargetTraffic.Reset,
						"reset_day":     origTargetTraffic.ResetDay,
						"reset_weekday": origTargetTraffic.ResetWeekday,
						"reset_max":     origTargetTraffic.ResetMax,
					}).Error; err != nil {
						return err
					}
				} else if err := tx.Where("email = ?", req.TargetEmail).Delete(&xray.ClientTraffic{}).Error; err != nil {
					return err
				}
			}
			if err := tx.Create(&model.ClientInbound{
				ClientId:     sourceRec.Id,
				InboundId:    req.InboundId,
				FlowOverride: prevSourceFlow,
				CreatedAt:    now,
			}).Error; err != nil {
				return err
			}
			if req.BindSourceAsLegacy && prevSourceAccountID == nil {
				if err := tx.Model(&model.ClientRecord{}).Where("id = ?", sourceRec.Id).Updates(map[string]any{
					"account_id":  nil,
					"landing_tag": prevSourceLanding,
				}).Error; err != nil {
					return err
				}
			}
			return nil
		}); rbErr != nil {
			logger.Error("SplitInboundClient DB rollback failed:", rbErr)
		}
	}

	hotApplied := false
	configPersisted := false
	if (updatedIb.NodeID != nil || (sourceEnable && updatedIb.Enable)) && push && rt != nil {
		// Same-credential retag keeps the user active; never trigger restartXrayOnClientDisable.
		sourceUserMap := apiUserFromClient(sourceMap, cipher)
		targetUserMap := apiUserFromClient(targetMap, cipher)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		hotErr := applyRetagHotSwap(ctx, rt, &updatedIb, req.SourceEmail, targetClient.Email, landingTag, sourceUserMap, targetUserMap)
		cancel()
		if hotErr != nil {
			rollbackDB()
			return nil, hotErr
		}
		hotApplied = true
		if updatedIb.NodeID != nil {
			advancePushedInbound(rt, prevSettings, updatedIb.Settings, &updatedIb)
		}
	}

	if updatedIb.NodeID == nil && xraySvc != nil {
		configPersisted = xraySvc.PersistRunningConfig()
	}

	return &ClientAccountSplitResult{
		InboundId:       req.InboundId,
		SourceEmail:     req.SourceEmail,
		TargetEmail:     req.TargetEmail,
		AccountId:       accountID,
		LandingTag:      landingTag,
		HotApplied:      hotApplied,
		ConfigPersisted: configPersisted,
	}, nil
}
