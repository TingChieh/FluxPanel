package model

// ClientAccount represents a logical user that groups one or more child client
// emails for shared quota, expiry, renewal, and per-landing traffic attribution.
type ClientAccount struct {
	Id              int    `json:"id" gorm:"primaryKey;autoIncrement" example:"1"`
	Name            string `json:"name" gorm:"uniqueIndex;not null" example:"alice"`
	Enable          bool   `json:"enable" gorm:"default:true" example:"true"`
	TotalGB         int64  `json:"totalGB" gorm:"column:total_gb;default:0" example:"10737418240"`
	ExpiryTime      int64  `json:"expiryTime" gorm:"column:expiry_time;default:0" example:"1735689600000"`
	Reset           int    `json:"reset" gorm:"default:0" example:"0"`
	ResetDay        int    `json:"resetDay" gorm:"column:reset_day;default:0" example:"0"`
	ResetWeekday    int    `json:"resetWeekday" gorm:"column:reset_weekday;default:0" example:"0"`
	ResetMax        int    `json:"resetMax" gorm:"column:reset_max;default:0" example:"0"`
	ResetCount      int    `json:"resetCount" gorm:"column:reset_count;default:0" example:"0"`
	TrafficReset    string `json:"trafficReset" gorm:"column:traffic_reset;default:never;index:idx_client_accounts_traffic_reset" example:"never"`
	TrafficResetDay int    `json:"trafficResetDay" gorm:"column:traffic_reset_day;default:1" example:"1"`
	LimitIP         int    `json:"limitIp" gorm:"column:limit_ip;default:0" example:"0"`
	Group           string `json:"group" gorm:"column:group_name;default:'';index:idx_client_accounts_group" example:"vip"`
	SubID           string `json:"subId" gorm:"column:sub_id;default:'';index:idx_client_accounts_sub_id" example:"acc-sub-001"`
	Comment         string `json:"comment" gorm:"default:''" example:"Primary account"`
	CreatedAt       int64  `json:"createdAt" gorm:"autoCreateTime:milli" example:"1735680000000"`
	UpdatedAt       int64  `json:"updatedAt" gorm:"autoUpdateTime:milli" example:"1735680000000"`
}

func (ClientAccount) TableName() string { return "client_accounts" }
