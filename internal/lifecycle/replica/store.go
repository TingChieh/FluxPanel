// Package replica is the durable V1 node state machine. It persists what an
// enrolled authority sent, keeps per-link grant identity and reports what this
// panel enforced. It performs no network I/O and decides no policy.
package replica

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"maps"
	"strconv"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

var (
	ErrNotEnrolled = errors.New("lifecycle target is not enrolled")
	ErrFenced      = errors.New("lifecycle target is fenced")
	ErrMode        = errors.New("lifecycle unit mode refuses this operation")
	ErrLocalDeny   = errors.New("lifecycle member is denied locally")
)

const (
	// D3: 30 second leases, 2 second clock uncertainty budget.
	LeaseBudgetMS   = 30000
	UncertaintyMS   = 2000
	MeasurementTTL  = 10000
	maxNonceLifeMS  = 600000
	MaxStatusReport = lc.MaxEntries - 1

	denyLease    = "lease_expired"
	denyDeadline = "deadline_expired"
)

// Fence mirrors one replica_fence row.
type Fence struct {
	AuthorityID      string  `gorm:"column:authority_id"`
	TargetID         string  `gorm:"column:target_id"`
	AuthKind         string  `gorm:"column:auth_kind"`
	APITokenID       *int64  `gorm:"column:api_token_id"`
	MtlsCertSha256   *string `gorm:"column:mtls_cert_sha256"`
	PairingState     string  `gorm:"column:pairing_state"`
	NonceHash        *string `gorm:"column:nonce_hash"`
	NonceDeadlineMS  int64   `gorm:"column:nonce_deadline_ms"`
	Epoch            int64   `gorm:"column:epoch"`
	Mode             string  `gorm:"column:mode"`
	Protocol         string  `gorm:"column:protocol"`
	BootID           string  `gorm:"column:boot_id"`
	HighestVersions  string  `gorm:"column:highest_versions"`
	EnrollmentResult *string `gorm:"column:enrollment_result"`
}

// Measurement is one boot-scoped clock exchange answer.
type Measurement struct {
	ID        string
	ReceiveMS int64
	ReplyMS   int64
}

type peerKey struct{ authority, target string }

// Clock holds the boot-scoped identity and each peer's newest measurement. It
// outlives a single database handle so a restart still withdraws every grant.
type Clock struct {
	bootID string

	mu           sync.Mutex
	measurements map[peerKey]Measurement
	sequence     int64
	anchor       time.Time
	wallMS       int64
}

func NewClock(bootID string) (*Clock, error) {
	if !lc.ValidID(bootID) {
		return nil, lc.ErrInvalid
	}
	return &Clock{bootID: bootID, measurements: map[peerKey]Measurement{}}, nil
}

func (c *Clock) BootID() string { return c.bootID }

// measure records a fresh answer for one peer. Every grant must echo its own
// peer's newest one, so an old or foreign measurement cannot extend access.
func (c *Clock) measure(p lc.LifecyclePeer, receiveMS, replyMS int64) Measurement {
	c.mu.Lock()
	defer c.mu.Unlock()
	// An answer past its TTL can no longer back a grant, so silent peers cost nothing.
	maps.DeleteFunc(c.measurements, func(_ peerKey, old Measurement) bool { return replyMS-old.ReplyMS > MeasurementTTL })
	c.sequence++
	m := Measurement{ID: c.bootID + "-" + strconv.FormatInt(c.sequence, 10), ReceiveMS: receiveMS, ReplyMS: replyMS}
	c.measurements[peerKey{p.AuthorityID, p.TargetID}] = m
	return m
}

func (c *Clock) currentMeasurement(p lc.LifecyclePeer) (Measurement, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.measurements[peerKey{p.AuthorityID, p.TargetID}]
	return m, ok
}

type Store struct {
	db    *gorm.DB
	clock *Clock
}

func New(db *gorm.DB, clock *Clock) (*Store, error) {
	if db == nil || clock == nil {
		return nil, lc.ErrInvalid
	}
	return &Store{db: db, clock: clock}, nil
}

func (s *Store) BootID() string { return s.clock.BootID() }

// Measure records a boot-scoped clock exchange answer for a reply envelope.
// Call it only for an enrolled peer that this request has authenticated.
func (s *Store) Measure(p lc.LifecyclePeer, receiveMS, replyMS int64) Measurement {
	return s.clock.measure(p, receiveMS, replyMS)
}

// Conflict reports the versions this panel actually holds, so a sender can
// resolve against current state instead of the bytes it tried to send.
func (s *Store) Conflict(p lc.LifecyclePeer, inboundID, clientID, generation, memberRevision string) (lc.LifecycleConflict, error) {
	out := lc.LifecycleConflict{LifecyclePeer: p, InboundID: inboundID, Generation: generation, ClientID: clientID, MemberRevision: memberRevision}
	var row inboundRow
	if ok, err := found(s.db.Table("replica_inbound").Where("authority_id=? AND target_id=? AND inbound_id=?", p.AuthorityID, p.TargetID, inboundID), &row); err != nil {
		return out, err
	} else if ok {
		out.Generation = decimal(row.Generation)
	}
	var member memberRow
	if ok, err := found(s.db.Table("replica_member").Where("authority_id=? AND target_id=? AND client_id=?", p.AuthorityID, p.TargetID, clientID), &member); err != nil {
		return out, err
	} else if ok {
		out.MemberRevision = decimal(member.MemberRevision)
	}
	return out, nil
}

// found separates an absent row from a storage failure: only absence may turn
// into a protocol verdict, because a sender treats that verdict as final.
func found(query *gorm.DB, dst any) (bool, error) {
	err := query.Take(dst).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) fence(tx *gorm.DB, authority, target string) (*Fence, error) {
	return s.fenceRow(tx, authority, target, true)
}

func (s *Store) fenceRow(tx *gorm.DB, authority, target string, forUpdate bool) (*Fence, error) {
	var f Fence
	q := tx.Table("replica_fence").Where("authority_id=? AND target_id=?", authority, target)
	if forUpdate && tx.Name() == "postgres" {
		q = q.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	ok, err := found(q, &f)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrNotEnrolled
	}
	return &f, nil
}

// bound requires an enrolled, unfenced peer on the current boot and epoch.
func (s *Store) bound(tx *gorm.DB, p lc.LifecyclePeer) (*Fence, error) {
	return s.boundRow(tx, p, true)
}

func (s *Store) boundRead(tx *gorm.DB, p lc.LifecyclePeer) (*Fence, error) {
	return s.boundRow(tx, p, false)
}

func (s *Store) boundRow(tx *gorm.DB, p lc.LifecyclePeer, forUpdate bool) (*Fence, error) {
	f, err := s.fenceRow(tx, p.AuthorityID, p.TargetID, forUpdate)
	if err != nil {
		return nil, err
	}
	if f.PairingState == "fenced" {
		return nil, ErrFenced
	}
	if f.PairingState != "enrolled" || f.Protocol != lc.Capability || f.Epoch != unsigned(p.Epoch) || f.BootID != p.BootID || p.BootID != s.BootID() {
		return nil, ErrNotEnrolled
	}
	return f, nil
}

func unsigned(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }

func decimal(n int64) string { return strconv.FormatInt(n, 10) }

func sameNonce(got, want string) bool {
	return want != "" && subtle.ConstantTimeCompare([]byte(wirecodec.Sha256Hex([]byte(got))), []byte(want)) == 1
}

func marshal(v any) (string, error) {
	raw, err := json.Marshal(v)
	return string(raw), err
}

// Enforcement time advances at least as fast as the process monotonic clock.
// A backward step cannot extend a grant, even after a fresh measurement.
func (c *Clock) enforcementTime(wall int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	floor := c.wallMS + now.Sub(c.anchor).Milliseconds()
	if c.anchor.IsZero() || wall > floor {
		c.wallMS, c.anchor = wall, now
		return wall
	}
	return floor
}
