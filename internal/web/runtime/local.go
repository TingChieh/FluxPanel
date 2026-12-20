package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

type LocalDeps struct {
	APIPort          func() int
	SetNeedRestart   func()
	RequestReconcile func()
	// InboundApplied and InboundRemoved report what an op changed in the running
	// core, so the config snapshot a reconcile diffs against stays true.
	InboundApplied func(*xray.InboundConfig)
	InboundRemoved func(tag string)
	// RunningInbounds is what the running core serves now, nil while it is down.
	RunningInbounds func() []xray.InboundConfig
}

// CoreInbounds is a runtime whose core this panel runs, so it can show what that core serves.
type CoreInbounds interface {
	RunningInbounds() []xray.InboundConfig
}

type Local struct {
	DisabledLifecycle
	deps LocalDeps
	mu   sync.Mutex
}

func NewLocal(deps LocalDeps) *Local {
	return &Local{deps: deps}
}

func (l *Local) Name() string { return "local" }

func (l *Local) RunningInbounds() []xray.InboundConfig {
	if l.deps.RunningInbounds == nil {
		return nil
	}
	return l.deps.RunningInbounds()
}

func (l *Local) withAPI(fn func(api *xray.XrayAPI) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	port := l.deps.APIPort()
	if port <= 0 {
		return errors.New("local xray is not running")
	}
	api, err := localAPIForPort(port)
	if err != nil {
		return err
	}
	err = fn(api)
	if status.Code(err) != codes.Unavailable {
		return err
	}
	// A pooled channel keeps grpc-go's reconnect backoff after a core restart and fails fast for
	// seconds; drop it and dial again, as a client per call did.
	evictLocalAPIClient(api)
	api, err = localAPIForPort(port)
	if err != nil {
		return err
	}
	return fn(api)
}

func (l *Local) AddInbound(_ context.Context, ib *model.Inbound) error {
	config := ib.GenXrayInboundConfig()
	body, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return err
	}
	err = l.withAPI(func(api *xray.XrayAPI) error {
		return api.AddInbound(body)
	})
	if err == nil && l.deps.InboundApplied != nil {
		l.deps.InboundApplied(config)
	}
	return err
}

func (l *Local) DelInbound(_ context.Context, ib *model.Inbound) error {
	err := l.withAPI(func(api *xray.XrayAPI) error {
		return api.DelInbound(ib.Tag)
	})
	if err == nil && l.deps.InboundRemoved != nil {
		l.deps.InboundRemoved(ib.Tag)
	}
	return err
}

func (l *Local) UpdateInbound(ctx context.Context, oldIb, newIb *model.Inbound) error {
	_ = l.DelInbound(ctx, oldIb)
	if !newIb.Enable {
		return nil
	}
	return l.AddInbound(ctx, newIb)
}

func (l *Local) AddUser(_ context.Context, ib *model.Inbound, userMap map[string]any) error {
	return l.withAPI(func(api *xray.XrayAPI) error {
		return api.AddUser(string(ib.Protocol), ib.Tag, userMap)
	})
}

func (l *Local) RemoveUser(_ context.Context, ib *model.Inbound, email string) error {
	return l.withAPI(func(api *xray.XrayAPI) error {
		return api.RemoveUser(ib.Tag, email)
	})
}

func (l *Local) AddClient(ctx context.Context, ib *model.Inbound, client model.Client) error {
	if !client.Enable {
		return nil
	}
	user := map[string]any{
		"email":        client.Email,
		"id":           client.ID,
		"security":     client.Security,
		"flow":         client.Flow,
		"auth":         client.Auth,
		"password":     client.Password,
		"publicKey":    client.PublicKey,
		"allowedIPs":   client.AllowedIPs,
		"preSharedKey": client.PreSharedKey,
		"keepAlive":    wgKeepAlive(client.KeepAliveSeconds()),
	}
	return l.AddUser(ctx, ib, user)
}

func (l *Local) DeleteUser(ctx context.Context, ib *model.Inbound, email string) error {
	if email == "" {
		return nil
	}
	if err := l.RemoveUser(ctx, ib, email); err != nil {
		if strings.Contains(err.Error(), "not found") {
			return nil
		}
		return err
	}
	return nil
}

func (l *Local) DeleteClient(context.Context, string) error {
	return nil
}

func (l *Local) UpdateUser(ctx context.Context, ib *model.Inbound, oldEmail string, payload model.Client) error {
	if oldEmail != "" {
		if err := l.RemoveUser(ctx, ib, oldEmail); err != nil && !strings.Contains(err.Error(), "not found") {
			return err
		}
	}
	if !payload.Enable {
		return nil
	}
	user := map[string]any{
		"email":        payload.Email,
		"id":           payload.ID,
		"security":     payload.Security,
		"flow":         payload.Flow,
		"auth":         payload.Auth,
		"password":     payload.Password,
		"publicKey":    payload.PublicKey,
		"allowedIPs":   payload.AllowedIPs,
		"preSharedKey": payload.PreSharedKey,
		"keepAlive":    wgKeepAlive(payload.KeepAliveSeconds()),
	}
	return l.AddUser(ctx, ib, user)
}

func wgKeepAlive(seconds int) string {
	if seconds <= 0 {
		return ""
	}
	return strconv.Itoa(seconds)
}

func (l *Local) RestartXray(_ context.Context) error {
	if l.deps.SetNeedRestart != nil {
		l.deps.SetNeedRestart()
	}
	return nil
}

func (l *Local) ResetClientTraffic(_ context.Context, _ *model.Inbound, _ string) error {
	return nil
}

func (l *Local) ResetAllTraffics(_ context.Context) error {
	return nil
}

func (l *Local) ResetInboundTraffic(_ context.Context, _ *model.Inbound) error {
	return nil
}

// RecordLifecycleInbound updates the running snapshot after all user RPCs succeeded.
func (l *Local) RecordLifecycleInbound(ib *model.Inbound) {
	if l.deps.InboundApplied != nil {
		l.deps.InboundApplied(ib.GenXrayInboundConfig())
	}
}
