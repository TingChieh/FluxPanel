package service

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// EnforceRuntime is the runtime surface enforcement needs. A granted link is
// never removed and re-added, so a sibling edit cannot drop a live session.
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

	timerOnce sync.Once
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
	work, err := e.store.Pending()
	if err != nil {
		return err
	}
	for _, w := range work {
		plan, err := e.store.Plan(w.AuthorityID, w.TargetID, w.InboundID, nowMS)
		if err != nil {
			return err
		}
		if err = e.enforceOne(ctx, plan, nowMS); err != nil {
			logger.Warningf("lifecycle enforcement failed for %s/%s: %v", w.TargetID, w.InboundID, err)
			return err
		}
	}
	return nil
}

func (e *ReplicaEnforcer) enforceOne(ctx context.Context, plan replica.InboundPlan, nowMS int64) error {
	ib, err := e.localInbound(plan)
	if err != nil {
		return err
	}
	granted := map[string]bool{}
	for _, l := range plan.Links {
		if l.Granted {
			granted[l.Email] = true
		}
	}
	settings, clients, err := installedSettings(plan.Apply.Inbound.Settings, granted)
	if err != nil {
		return err
	}
	ib.Settings = settings
	ib.Enable = plan.Enabled && !plan.Deleted
	if err = e.db.Model(&model.Inbound{}).Where("id=?", ib.Id).Updates(map[string]any{
		"settings": ib.Settings, "enable": ib.Enable, "protocol": ib.Protocol, "port": ib.Port,
		"listen": ib.Listen, "stream_settings": ib.StreamSettings, "sniffing": ib.Sniffing,
		"remark": ib.Remark, "traffic_reset": ib.TrafficReset, "traffic_reset_day": ib.TrafficResetDay,
	}).Error; err != nil {
		return err
	}
	running, present := e.runningEmails(ib.Tag)
	statuses := make([]lc.LifecycleStatus, 0, len(plan.Links))
	withdrawn := map[string]bool{}
	switch {
	case plan.Deleted || !plan.Enabled:
		if present {
			if err = e.rt.DelInbound(ctx, ib); err != nil {
				return err
			}
		}
		for _, l := range plan.Links {
			withdrawn[l.Email] = true
		}
	case !present:
		if err = e.rt.AddInbound(ctx, ib); err != nil {
			return err
		}
	default:
		for _, l := range plan.Links {
			if granted[l.Email] || !running[l.Email] {
				continue
			}
			if err = e.rt.RemoveUser(ctx, ib, l.Email); err != nil {
				return err
			}
			withdrawn[l.Email] = true
		}
		for _, l := range plan.Links {
			if !granted[l.Email] || running[l.Email] {
				continue
			}
			client, ok := clients[l.Email]
			if !ok {
				return lc.ErrInvalid
			}
			if err = e.rt.AddUser(ctx, ib, client); err != nil {
				return err
			}
		}
	}
	// Verify against the running core, never against the request we sent.
	after, _ := e.runningEmails(ib.Tag)
	runtime := "denied"
	serving, awaiting := false, false
	for _, l := range plan.Links {
		status := lc.LifecycleStatus{
			InboundID: plan.InboundID, ClientID: l.ClientID, MemberRevision: l.MemberRevision,
			Reason: reasonOrGranted(l.Reason), CredentialRemoved: !after[l.Email], DrainState: "unknown",
		}
		if !after[l.Email] {
			// The credential is gone, so nothing remains to drain.
			status.DrainState = "complete"
		}
		if l.Granted && after[l.Email] {
			serving = true
		}
		if !l.Granted && !l.Withdraw && plan.Enabled && !plan.Deleted {
			awaiting = true
		}
		if l.Withdraw || withdrawn[l.Email] {
			deadline := e.teardown.Withdraw(plan.InboundID+"/"+l.ClientID, nowMS)
			status.DrainDueMS = decimalInt(deadline)
			status.DrainState = "pending"
			e.armTeardown()
		}
		if after[l.Email] && !granted[l.Email] {
			status.CredentialRemoved = false
			status.DrainState = "unknown"
			runtime = "pending"
		}
		statuses = append(statuses, status)
	}
	if runtime != "pending" {
		switch {
		case serving && !awaiting:
			runtime = "serving"
		case awaiting:
			runtime = "ready"
		}
	}
	// An immediate deadline restarts now; a coalesced one is left to the
	// dedicated timer.
	if _, err := e.teardown.Run(ctx, nowMS); err != nil {
		logger.Warning("lifecycle teardown failed:", err)
	}
	return e.store.Confirm(plan.AuthorityID, plan.TargetID, plan.InboundID, plan.Generation, runtime, statuses)
}

// armTeardown starts the dedicated D7 timer. It is independent of the
// 30 second restart cron and never postpones an outstanding deadline.
func (e *ReplicaEnforcer) armTeardown() {
	e.timerOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for range ticker.C {
				if _, err := e.teardown.Run(context.Background(), time.Now().UnixMilli()); err != nil {
					logger.Warning("lifecycle teardown failed:", err)
					return
				}
			}
		}()
	})
}

func (e *ReplicaEnforcer) runningEmails(tag string) (map[string]bool, bool) {
	emails := map[string]bool{}
	for _, in := range e.rt.RunningInbounds() {
		if in.Tag != tag {
			continue
		}
		var settings struct {
			Clients []struct {
				Email string `json:"email"`
			} `json:"clients"`
		}
		if json.Unmarshal(in.Settings, &settings) != nil {
			return emails, true
		}
		for _, c := range settings.Clients {
			emails[c.Email] = true
		}
		return emails, true
	}
	return emails, false
}

// localInbound resolves the row that carries an adopted incarnation and
// creates it on first adoption. An unrelated inbound with the same tag is
// never hijacked.
func (e *ReplicaEnforcer) localInbound(plan replica.InboundPlan) (*model.Inbound, error) {
	if plan.LocalInboundID != nil {
		var ib model.Inbound
		if err := e.db.First(&ib, *plan.LocalInboundID).Error; err != nil {
			return nil, lc.ErrConflict
		}
		return &ib, nil
	}
	b := plan.Apply.Inbound
	var existing int64
	if err := e.db.Model(&model.Inbound{}).Where("tag=?", b.Tag).Count(&existing).Error; err != nil {
		return nil, err
	}
	if existing != 0 {
		return nil, lc.ErrConflict
	}
	ib := &model.Inbound{
		Remark: b.Remark, Enable: b.Enable, ExpiryTime: parseInt(b.ExpiryTime), Total: parseInt(b.Total),
		Port: b.Port, Protocol: model.Protocol(b.Protocol), Settings: b.Settings, StreamSettings: b.StreamSettings,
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

func decimalInt(n int64) string { return strconv.FormatInt(n, 10) }

func reasonOrGranted(reason string) string {
	if reason == "" {
		return "granted"
	}
	return reason
}

func parseInt(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
