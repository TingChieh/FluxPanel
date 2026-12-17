package model

// LandingAlias folds one routing exit into another landing in traffic reports only;
// Xray never reads it, and the ledger keeps the raw exit tag.
type LandingAlias struct {
	OutboundTag string `json:"outboundTag" gorm:"primaryKey;size:255;not null" example:"to-relay-exit-a"`
	LandingTag  string `json:"landingTag" gorm:"size:255;not null" example:"to-exit-a"`
	Label       string `json:"label,omitempty" gorm:"size:255;not null;default:''" example:"Exit A"`
}
