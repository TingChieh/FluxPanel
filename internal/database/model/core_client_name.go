package model

// CoreClientName records a per-inbound name the local core has carried, so its access-log
// lines still decode after a restart when the client is disabled or gone.
type CoreClientName struct {
	Email      string `gorm:"primaryKey;size:255"`
	InboundTag string `gorm:"primaryKey;size:255"`
}
