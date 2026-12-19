// Package lifecycle defines the passive V1 node protocol. No DTO authorizes a write.
package lifecycle

const (
	Capability  = "client-lifecycle-v1"
	MaxBody     = 8 << 20
	MaxPage     = 4 << 20
	MaxEntries  = 512
	MaxTransfer = 64 << 20
)

type StopReason string

const (
	MigrationLegacy  StopReason = "migration_legacy"
	Manual           StopReason = "manual"
	Account          StopReason = "account"
	TruncatedCatchUp StopReason = "truncated_catch_up"
	CapExhausted     StopReason = "cap_exhausted"
	Expiry           StopReason = "expiry"
	Quota            StopReason = "quota"
)

type LifecyclePeer struct {
	V           int    `json:"v" wire:"version" validate:"gte=1,lte=1" example:"1"`
	AuthorityID string `json:"authorityId" wire:"id"`
	Epoch       string `json:"epoch" wire:"positive"`
	TargetID    string `json:"targetId" wire:"id"`
	BootID      string `json:"bootId" wire:"id"`
}

type LifecycleEnroll struct {
	V           int    `json:"v" wire:"version" validate:"gte=1,lte=1" example:"1"`
	AuthorityID string `json:"authorityId" wire:"id"`
	Epoch       string `json:"epoch" wire:"positive"`
	TargetID    string `json:"targetId" wire:"id"`
	RequestID   string `json:"requestId" wire:"id"`
	Nonce       string `json:"nonce" wire:"id"`
	Capability  string `json:"capability" wire:"cap" validate:"oneof=client-lifecycle-v1" example:"client-lifecycle-v1"`
}

type LifecycleEnrollment struct {
	LifecyclePeer `json:",inline"`
	RequestID     string `json:"requestId" wire:"id"`
	Capability    string `json:"capability" wire:"cap" validate:"oneof=client-lifecycle-v1" example:"client-lifecycle-v1"`
	MeasurementID string `json:"measurementId" wire:"id"`
	ReceiveMS     string `json:"receiveMs" wire:"positive"`
	ReplyMS       string `json:"replyMs" wire:"positive"`
}

type LifecyclePolicy struct {
	Mode       string `json:"mode" wire:"id" validate:"oneof=none interval week month" example:"none"`
	Value      int    `json:"value"`
	Zone       string `json:"zone" wire:"id"`
	Cap        string `json:"cap" wire:"uint"`
	Spent      string `json:"spent" wire:"uint"`
	QuotaBytes string `json:"quotaBytes" wire:"uint"`
}

type LifecycleStop struct {
	Reason StopReason `json:"reason" validate:"oneof=migration_legacy manual account truncated_catch_up cap_exhausted expiry quota"`
	Scope  string     `json:"scope" wire:"id" validate:"oneof=contract member parent" example:"contract"`
	Since  string     `json:"since" wire:"positive"`
	Window string     `json:"window,omitempty" wire:"uint"`
	Period string     `json:"period,omitempty" wire:"positive"`
}

type LifecycleChild struct {
	EndMS             string  `json:"endMs" wire:"uint"`
	DelayedMS         string  `json:"delayedMs" wire:"uint"`
	ActivationPeriod  *string `json:"activationPeriod" wire:"positive" validate:"required"`
	ActivationVersion string  `json:"activationVersion" wire:"uint"`
	QuotaBytes        string  `json:"quotaBytes" wire:"uint"`
	Spent             string  `json:"spent" wire:"uint"`
}

type LifecycleMember struct {
	ClientID          string          `json:"clientId" wire:"id"`
	Email             string          `json:"email" wire:"id"`
	Membership        string          `json:"membership" wire:"positive"`
	ContractID        string          `json:"contractId" wire:"id"`
	Kind              string          `json:"kind" wire:"id" validate:"oneof=standalone account" example:"standalone"`
	Owner             string          `json:"owner" wire:"id" validate:"oneof=master" example:"master"`
	Revision          string          `json:"revision" wire:"positive"`
	MemberRevision    string          `json:"memberRevision" wire:"positive"`
	Period            string          `json:"period" wire:"positive"`
	Window            string          `json:"window" wire:"uint"`
	EndMS             string          `json:"endMs" wire:"uint"`
	DelayedMS         string          `json:"delayedMs" wire:"uint"`
	ActivationPeriod  *string         `json:"activationPeriod" wire:"positive" validate:"required"`
	ActivationVersion string          `json:"activationVersion" wire:"uint"`
	Armed             bool            `json:"armed"`
	Policy            LifecyclePolicy `json:"policy"`
	Child             *LifecycleChild `json:"child" validate:"required"`
	Allow             bool            `json:"allow"`
	Stops             []LifecycleStop `json:"stops"`
}

type LifecycleRemoval struct {
	ClientID            string `json:"clientId" wire:"id"`
	RemovedAtGeneration string `json:"removedAtGeneration" wire:"positive"`
}

type LifecycleGrant struct {
	ClientID       string `json:"clientId" wire:"id"`
	Membership     string `json:"membership" wire:"positive"`
	MemberRevision string `json:"memberRevision" wire:"positive"`
	EnableEpoch    string `json:"enableEpoch" wire:"positive"`
	Window         string `json:"window" wire:"uint"`
	LeaseSeq       string `json:"leaseSeq" wire:"positive"`
	MeasurementID  string `json:"measurementId" wire:"id"`
	OffsetMinMS    string `json:"offsetMinMs" wire:"offset"`
	OffsetMaxMS    string `json:"offsetMaxMs" wire:"offset"`
	IssuedMS       string `json:"issuedMs" wire:"positive"`
	UntilMS        string `json:"untilMs" wire:"positive"`
}

type LifecycleConfig struct {
	LifecyclePeer `json:",inline"`
	InboundID     string             `json:"inboundId" wire:"id"`
	Generation    string             `json:"generation" wire:"positive"`
	Operation     string             `json:"operation" wire:"id" validate:"oneof=replace delete" example:"replace"`
	Enabled       bool               `json:"enabled"`
	EnableEpoch   string             `json:"enableEpoch" wire:"positive"`
	Members       []LifecycleMember  `json:"members"`
	Removed       []LifecycleRemoval `json:"removed"`
	InitialLeases []LifecycleGrant   `json:"initialLeases"`
}

type LifecycleInbound struct {
	Total                 string `json:"total" wire:"uint"`
	Remark                string `json:"remark" wire:"text"`
	SubSortIndex          int    `json:"subSortIndex"`
	ExcludeFromSub        bool   `json:"excludeFromSub"`
	Enable                bool   `json:"enable"`
	ExpiryTime            string `json:"expiryTime" wire:"uint"`
	Listen                string `json:"listen" wire:"text"`
	Port                  int    `json:"port"`
	Protocol              string `json:"protocol" wire:"id" validate:"oneof=vless vmess trojan shadowsocks hysteria wireguard masque" example:"vless"`
	Settings              string `json:"settings" wire:"text"`
	StreamSettings        string `json:"streamSettings" wire:"text"`
	Tag                   string `json:"tag" wire:"id"`
	Sniffing              string `json:"sniffing" wire:"text"`
	ShareAddrStrategy     string `json:"shareAddrStrategy" wire:"id" validate:"oneof=node listen custom" example:"node"`
	ShareAddr             string `json:"shareAddr" wire:"text"`
	DisableFlow           bool   `json:"disableFlow"`
	TrafficReset          string `json:"trafficReset" wire:"id" validate:"oneof=never hourly daily weekly monthly" example:"never"`
	TrafficResetDay       int    `json:"trafficResetDay"`
	PreserveClientTraffic bool   `json:"preserveClientTraffic"`
}

type LifecycleApply struct {
	Inbound   LifecycleInbound `json:"inbound"`
	Lifecycle LifecycleConfig  `json:"lifecycle"`
	Digest    string           `json:"digest" wire:"digest"`
}

type LifecycleChunk struct {
	LifecyclePeer `json:",inline"`
	InboundID     string `json:"inboundId" wire:"id"`
	Generation    string `json:"generation" wire:"positive"`
	Digest        string `json:"digest" wire:"digest"`
	TransferID    string `json:"transferId" wire:"id"`
	TransferHash  string `json:"transferHash" wire:"digest"`
	Index         int    `json:"index"`
	Count         int    `json:"count"`
	TotalLength   int    `json:"totalLength"`
	Data          string `json:"data" wire:"text"`
}

type LifecycleMissing struct {
	LifecyclePeer `json:",inline"`
	TransferID    string `json:"transferId" wire:"id"`
	Missing       []int  `json:"missing"`
}

type LifecycleLease struct {
	LifecyclePeer `json:",inline"`
	InboundID     string           `json:"inboundId" wire:"id"`
	Grants        []LifecycleGrant `json:"grants"`
}

type LifecycleApplied struct {
	InboundID  string `json:"inboundId" wire:"id"`
	Generation string `json:"generation" wire:"positive"`
	Digest     string `json:"digest" wire:"digest"`
	Runtime    string `json:"runtime" wire:"id" validate:"oneof=pending ready serving denied" example:"pending"`
}

type LifecycleStatus struct {
	InboundID         string `json:"inboundId" wire:"id"`
	ClientID          string `json:"clientId" wire:"id"`
	MemberRevision    string `json:"memberRevision" wire:"positive"`
	Reason            string `json:"reason" wire:"id"`
	CredentialRemoved bool   `json:"credentialRemoved"`
	DrainDueMS        string `json:"drainDueMs" wire:"uint"`
	DrainState        string `json:"drainState" wire:"id" validate:"oneof=pending complete unknown" example:"pending"`
}

type LifecycleFinalAck struct {
	ClientID          string `json:"clientId" wire:"id"`
	SourceID          string `json:"sourceId" wire:"id"`
	StreamID          string `json:"streamId" wire:"id"`
	Window            string `json:"window" wire:"uint"`
	CommittedFinalSeq string `json:"committedFinalSeq" wire:"positive"`
}

type LifecycleReceipt struct {
	ClientID string `json:"clientId" wire:"id"`
	SourceID string `json:"sourceId" wire:"id"`
	StreamID string `json:"streamId" wire:"id"`
	Window   string `json:"window" wire:"uint"`
	Seq      string `json:"seq" wire:"positive"`
}

type LifecycleReceipts struct {
	LifecyclePeer `json:",inline"`
	Receipts      []LifecycleReceipt `json:"receipts"`
}

type LifecycleHour struct {
	StartMS    string  `json:"startMs" wire:"uint"`
	InboundID  *string `json:"inboundId" wire:"text" validate:"required"`
	LandingTag string  `json:"landingTag" wire:"text"`
	Up         string  `json:"up" wire:"uint"`
	Down       string  `json:"down" wire:"uint"`
}

type LifecycleUsage struct {
	ClientID          string          `json:"clientId" wire:"id"`
	Membership        string          `json:"membership" wire:"positive"`
	SourceID          string          `json:"sourceId" wire:"id"`
	StreamID          string          `json:"streamId" wire:"id"`
	Window            string          `json:"window" wire:"uint"`
	BaseSeq           string          `json:"baseSeq" wire:"uint"`
	Seq               string          `json:"seq" wire:"positive"`
	Up                string          `json:"up" wire:"uint"`
	Down              string          `json:"down" wire:"uint"`
	CollectedMS       string          `json:"collectedMs" wire:"positive"`
	FirstUseMS        string          `json:"firstUseMs" wire:"uint"`
	ActivationPeriod  *string         `json:"activationPeriod" wire:"positive" validate:"required"`
	ActivationVersion string          `json:"activationVersion" wire:"uint"`
	NoUseThroughMS    string          `json:"noUseThroughMs" wire:"uint"`
	Final             bool            `json:"final"`
	Hours             []LifecycleHour `json:"hours"`
}

type LifecycleSnapshot struct {
	LifecyclePeer `json:",inline"`
	MeasurementID string              `json:"measurementId" wire:"id"`
	ReceiveMS     string              `json:"receiveMs" wire:"positive"`
	ReplyMS       string              `json:"replyMs" wire:"positive"`
	Applied       []LifecycleApplied  `json:"applied"`
	FinalAcks     []LifecycleFinalAck `json:"finalAcks"`
	Usage         []LifecycleUsage    `json:"usage"`
	Statuses      []LifecycleStatus   `json:"statuses,omitempty"`
	Next          string              `json:"next,omitempty" wire:"id"`
}

type LifecycleConflict struct {
	LifecyclePeer  `json:",inline"`
	InboundID      string `json:"inboundId" wire:"id"`
	Generation     string `json:"generation" wire:"positive"`
	ClientID       string `json:"clientId" wire:"id"`
	MemberRevision string `json:"memberRevision" wire:"positive"`
}
