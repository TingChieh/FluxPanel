package entity

// TrafficLandingExport is a panel's own per-landing client traffic from SinceHour on,
// pulled by a master to split the node traffic it booked as unattributed.
type TrafficLandingExport struct {
	SinceHour int64                     `json:"sinceHour" example:"1764000000"`
	Rows      []TrafficLandingExportRow `json:"rows"`
}

// TrafficLandingExportRow is one UTC hour of one client's traffic on one landing exit;
// an empty LandingTag is traffic the panel could not attribute.
type TrafficLandingExportRow struct {
	HourBucket int64  `json:"hourBucket" example:"1764000000"`
	Email      string `json:"email" example:"alice"`
	LandingTag string `json:"landingTag" example:"to-exit-a"`
	Up         int64  `json:"up" example:"1048576"`
	Down       int64  `json:"down" example:"2097152"`
}
