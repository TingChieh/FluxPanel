package service

import (
	"errors"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// ErrPanelStateUnreadable marks a check this panel could not run, which says
// nothing about the payload it was given.
var ErrPanelStateUnreadable = errors.New("panel state is unreadable")

// Passive readers have no installed V1 incarnation to grandfather.
func ValidateLifecycleInbound(b lifecycle.LifecycleInbound) error {
	ib := &model.Inbound{Protocol: model.Protocol(b.Protocol), Port: b.Port, Tag: b.Tag, Listen: b.Listen, Settings: b.Settings, Sniffing: b.Sniffing, StreamSettings: b.StreamSettings}
	for _, check := range []func(*model.Inbound) error{validateInboundEnvRefs, validateInboundBuildInput} {
		if err := check(ib); err != nil {
			return err
		}
	}
	if err := validatePushedInbound(ib, nil); err != nil {
		return err
	}
	reaches, _, err := localReaches(ib)
	if err != nil {
		return errors.Join(ErrPanelStateUnreadable, err)
	}
	if len(reaches) > 0 {
		return pushedReachError(reaches[0], "no lifecycle reach evidence")
	}
	clients, err := ParseInboundSettingsClients(ib.Settings)
	if err != nil {
		return err
	}
	for _, client := range clients {
		if err = validateClientEmail(client.Email); err != nil {
			return err
		}
	}
	if err = validateClientsKeepAlive(ib.Protocol, clients); err != nil {
		return err
	}
	if err = validateClientsRenewal(clients); err != nil {
		return err
	}
	return validateShadowsocks2022Inbound(ib.Protocol, ib.Settings)
}
