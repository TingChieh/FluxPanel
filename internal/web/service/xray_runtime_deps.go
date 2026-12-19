package service

import (
	"github.com/TingChieh/FluxPanel/internal/web/runtime"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// LocalRuntimeDeps bridges the local runtime to the core this service owns.
func (s *XrayService) LocalRuntimeDeps() runtime.LocalDeps {
	return runtime.LocalDeps{
		APIPort:          s.GetXrayAPIPort,
		SetNeedRestart:   s.SetToNeedRestart,
		RequestReconcile: s.SetToNeedReconcile,
		InboundApplied: func(inbound *xray.InboundConfig) {
			if process := currentXrayProcess(); process != nil {
				process.PutInbound(inbound)
			}
		},
		InboundRemoved: func(tag string) {
			if process := currentXrayProcess(); process != nil {
				process.DropInbound(tag)
			}
		},
		RunningInbounds: func() []xray.InboundConfig {
			process := currentXrayProcess()
			if process == nil || !process.IsRunning() || process.GetConfig() == nil {
				return nil
			}
			return process.GetConfig().InboundConfigs
		},
	}
}
