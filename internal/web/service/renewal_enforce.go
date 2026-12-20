package service

import (
	"context"
	"encoding/json"
	"errors"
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
	return errors.Join(append(failures, e.runTeardown(ctx, nowMS))...)
}

func (e *ReplicaEnforcer) enforceOne(ctx context.Context, plan replica.InboundPlan, nowMS int64) error {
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
	ib, err := e.localInbound(plan, settings)
	if err != nil {
		return err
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
	hashes := map[string]string{}
	rotated := map[string]bool{}
	for _, l := range plan.Links {
		if l.Granted {
			raw, err := json.Marshal(clients[l.Email])
			if err != nil {
				return err
			}
			hashes[l.ClientID] = wirecodec.Sha256Hex(raw)
			rotated[l.Email] = running[l.Email] && hashes[l.ClientID] != l.CredentialHash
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
		if err = e.rt.AddInbound(ctx, ib); err != nil {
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
			if !granted[l.Email] || running[l.Email] {
				continue
			}
			client, ok := clients[l.Email]
			if !ok {
				return lc.ErrInvalid
			}
			if err = e.rt.AddUser(ctx, ib, client); err != nil {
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
		if l.Granted && !after[l.Email] {
			runtime = "pending"
		}
		if l.Eligible && !l.Granted {
			awaiting = true
		}
		if l.Withdraw || withdrawn[l.Email] || (l.DrainDueMS > 0 && !l.Granted) {
			deadline := e.teardown.Withdraw(plan.InboundID+"/"+l.ClientID, nowMS)
			status.DrainDueMS = decimalInt(deadline)
			status.DrainState = "pending"
		}
		if after[l.Email] && !granted[l.Email] {
			status.CredentialRemoved = false
			status.DrainState = "unknown"
			runtime = "pending"
		}
		delete(withdrawn, l.Email)
		statuses = append(statuses, status)
	}
	for email, removed := range withdrawn {
		if removed {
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
	return e.store.ConfirmPlan(plan, runtime, statuses, hashes)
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
	return e.store.CompleteDrains()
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
			emails[email] = true
		}
		return emails, true
	}
	return emails, false
}

// localInbound resolves the row that carries an adopted incarnation and
// creates it on first adoption. An unrelated inbound with the same tag is
// never hijacked.
func (e *ReplicaEnforcer) localInbound(plan replica.InboundPlan, settings string) (*model.Inbound, error) {
	var emails []string
	for _, m := range plan.Apply.Lifecycle.Members {
		emails = append(emails, strings.ToLower(m.Email))
	}
	if len(emails) > 0 {
		var collision bool
		if err := e.db.Raw("SELECT EXISTS(SELECT 1 FROM clients WHERE lower(email) IN (?) UNION ALL SELECT 1 FROM client_traffics WHERE lower(email) IN (?))", emails, emails).Scan(&collision).Error; err != nil {
			return nil, err
		}
		if collision {
			return nil, lc.ErrConflict
		}
	}
	if plan.LocalInboundID != nil {
		var ib model.Inbound
		if err := e.db.First(&ib, *plan.LocalInboundID).Error; err != nil {
			return nil, lc.ErrConflict
		}
		if ib.Tag != plan.Apply.Inbound.Tag {
			var count int64
			if err := e.db.Model(&model.Inbound{}).Where("tag=?", plan.Apply.Inbound.Tag).Count(&count).Error; err != nil {
				return nil, err
			}
			if count > 0 {
				return nil, lc.ErrConflict
			}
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

func decimalInt(n int64) string { return strconv.FormatInt(n, 10) }

func reasonOrGranted(reason string) string {
	if reason == "" {
		return "granted"
	}
	return reason
}

func parseInt(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
