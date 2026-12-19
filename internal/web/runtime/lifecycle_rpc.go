package runtime

import (
	"context"

	"github.com/TingChieh/FluxPanel/internal/lifecycle"
)

// LifecycleRPC is transport only. No legacy operation negotiates or issues V1.
type LifecycleRPC interface {
	LifecycleEnroll(ctx context.Context, e lifecycle.LifecycleEnroll) (lifecycle.LifecycleEnrollment, error)
	LifecycleApply(ctx context.Context, a lifecycle.LifecycleApply) (lifecycle.LifecycleSnapshot, error)
	LifecycleChunk(ctx context.Context, c lifecycle.LifecycleChunk) (LifecycleChunkResult, error)
	LifecycleLease(ctx context.Context, l lifecycle.LifecycleLease) (lifecycle.LifecycleLease, error)
	LifecycleSnapshot(ctx context.Context, p lifecycle.LifecyclePeer, next string) (lifecycle.LifecycleSnapshot, error)
	LifecycleReceipts(ctx context.Context, r lifecycle.LifecycleReceipts) (lifecycle.LifecycleReceipts, error)
}

// DisabledLifecycle refuses node protocol operations on a local runtime.
type DisabledLifecycle struct{}

func (DisabledLifecycle) LifecycleEnroll(ctx context.Context, e lifecycle.LifecycleEnroll) (lifecycle.LifecycleEnrollment, error) {
	return lifecycle.LifecycleEnrollment{}, lifecycle.ErrDisabled
}

func (DisabledLifecycle) LifecycleApply(ctx context.Context, a lifecycle.LifecycleApply) (lifecycle.LifecycleSnapshot, error) {
	return lifecycle.LifecycleSnapshot{}, lifecycle.ErrDisabled
}

func (DisabledLifecycle) LifecycleChunk(ctx context.Context, c lifecycle.LifecycleChunk) (LifecycleChunkResult, error) {
	return LifecycleChunkResult{}, lifecycle.ErrDisabled
}

func (DisabledLifecycle) LifecycleLease(ctx context.Context, l lifecycle.LifecycleLease) (lifecycle.LifecycleLease, error) {
	return lifecycle.LifecycleLease{}, lifecycle.ErrDisabled
}

func (DisabledLifecycle) LifecycleSnapshot(ctx context.Context, p lifecycle.LifecyclePeer, next string) (lifecycle.LifecycleSnapshot, error) {
	return lifecycle.LifecycleSnapshot{}, lifecycle.ErrDisabled
}

func (DisabledLifecycle) LifecycleReceipts(ctx context.Context, r lifecycle.LifecycleReceipts) (lifecycle.LifecycleReceipts, error) {
	return lifecycle.LifecycleReceipts{}, lifecycle.ErrDisabled
}
