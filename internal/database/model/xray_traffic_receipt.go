package model

// XrayTrafficReceipt names the last committed sample of the one Xray poller, so a
// retry after a lost commit response is not counted again.
type XrayTrafficReceipt struct {
	ID       int    `gorm:"primaryKey;autoIncrement:false"`
	SampleID string `gorm:"not null"`
}
