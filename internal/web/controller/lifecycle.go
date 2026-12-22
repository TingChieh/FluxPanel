package controller

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/lifecycle/replica"
	"github.com/TingChieh/FluxPanel/internal/logger"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/web/service"
)

const lifecyclePath = "/node/lifecycle/v1/"

func lifecycleRoutes(g *gin.RouterGroup) {
	g.POST("/enroll", validateLifecycle)
	g.POST("/apply", validateLifecycle)
	g.POST("/lease", validateLifecycle)
	g.GET("/snapshot", validateLifecycle)
	g.POST("/receipts", validateLifecycle)
}

type lifecyclePrincipal struct {
	AuthKind        string
	APITokenID      int
	MtlsCertSha256  string
	PairingState    string
	NonceHash       string
	NonceDeadlineMS int64
	Epoch           int64
	BootID          string
	Protocol        string
}

func (f lifecyclePrincipal) matches(c *gin.Context) bool {
	auth := c.Request.Header.Values("Authorization")
	leaf := c.GetString("api_verified_leaf")
	switch f.AuthKind {
	case "bearer":
		return len(auth) == 1 && len(c.Request.TLS.VerifiedChains) == 0 && len(c.Request.TLS.PeerCertificates) == 0 && f.APITokenID > 0 && c.GetInt("api_token_id") == f.APITokenID && model.IsNodeSyncApiScope(c.GetString("api_original_scope"))
	case "mtls":
		return len(auth) == 0 && leaf != "" && leaf == f.MtlsCertSha256
	}
	return false
}

// Bind the live credential and tuple before reading even a compressed body.
func requireLifecyclePrincipal(c *gin.Context) {
	path := relAPIPath(c.FullPath())
	if !strings.HasPrefix(path, lifecyclePath) {
		return
	}
	r := c.Request
	deny := func() { c.AbortWithStatus(http.StatusForbidden) }
	if !scopeAllows(nodeSyncScopeAllow, path, r.Method) || r.TLS == nil || len(r.Header.Values("Cookie")) != 0 || c.GetHeader(wirecodec.CapsHeader) != lifecycle.Capability || r.URL.EscapedPath() != c.FullPath() {
		deny()
		return
	}
	for _, key := range []string{wirecodec.CapsHeader, "X-Lifecycle-Authority", "X-Lifecycle-Target", "X-Lifecycle-Epoch", "X-Lifecycle-Boot", "Content-Encoding", wirecodec.HashHeader} {
		if len(r.Header.Values(key)) > 1 {
			deny()
			return
		}
	}
	p := lifecycle.LifecyclePeer{V: 1, AuthorityID: c.GetHeader("X-Lifecycle-Authority"), TargetID: c.GetHeader("X-Lifecycle-Target"), Epoch: c.GetHeader("X-Lifecycle-Epoch"), BootID: c.GetHeader("X-Lifecycle-Boot")}
	var f lifecyclePrincipal
	row := database.GetDB().Table("replica_fence").Where("authority_id=? AND target_id=?", p.AuthorityID, p.TargetID).Take(&f)
	if row.Error != nil && !errors.Is(row.Error, gorm.ErrRecordNotFound) {
		logger.Warning("lifecycle principal lookup failed:", row.Error)
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	if row.Error != nil || !f.matches(c) || f.Protocol != lifecycle.Capability || strconv.FormatInt(f.Epoch, 10) != p.Epoch {
		deny()
		return
	}
	if path == lifecyclePath+"enroll" {
		// An enrolled fence may still answer an authenticated retry or rebind a
		// restarted boot; the state machine decides which.
		if p.BootID != "" || (f.PairingState != "prepaired" && f.PairingState != "enrolled") {
			deny()
			return
		}
		if f.PairingState == "prepaired" {
			left := f.NonceDeadlineMS - time.Now().UnixMilli()
			if left <= 0 || left > 600000 {
				deny()
				return
			}
			c.Set("lifecycle_nonce", f.NonceHash)
		}
	} else if f.PairingState != "enrolled" || p.BootID == "" || p.BootID != f.BootID {
		deny()
		return
	}
	c.Set("lifecycle_peer", p)
	if r.ContentLength >= lifecycle.MaxBody {
		c.AbortWithStatus(http.StatusRequestEntityTooLarge)
		return
	}
	if enc := c.GetHeader("Content-Encoding"); enc != "" && enc != wirecodec.EncodingZstd {
		c.AbortWithStatus(http.StatusUnsupportedMediaType)
		return
	}
	r.Body = http.MaxBytesReader(c.Writer, r.Body, lifecycle.MaxBody-1)
}

func validateLifecycle(c *gin.Context) {
	peer := c.MustGet("lifecycle_peer").(lifecycle.LifecyclePeer)
	receive := time.Now().UnixMilli()
	path := relAPIPath(c.FullPath())
	store, err := service.ReplicaStore()
	if err != nil {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	if c.Request.Method == http.MethodGet {
		if c.Request.ContentLength != 0 || c.Request.TransferEncoding != nil {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		query := c.Request.URL.Query()
		if len(query) > 1 || len(query["next"]) > 1 || len(query) == 1 && query["next"] == nil {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		reply, err := store.Snapshot(peer, receive, time.Now().UnixMilli(), c.Query("next"))
		if err != nil {
			abortLifecycle(c, path, peer, store, err, lifecycle.LifecycleApply{})
			return
		}
		writeLifecycle(c, http.StatusOK, &reply)
		return
	}
	if c.ContentType() != "application/json" || c.Request.URL.RawQuery != "" {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, lifecycle.MaxBody))
	if err != nil || len(raw) >= lifecycle.MaxBody {
		c.AbortWithStatus(http.StatusRequestEntityTooLarge)
		return
	}
	if !json.Valid(raw) {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	msg, err := decodeLifecycle(path, raw, peer, c.GetString("lifecycle_nonce"))
	if err != nil {
		abortLifecycle(c, path, peer, store, err, lifecycle.LifecycleApply{})
		return
	}
	switch m := msg.(type) {
	case *lifecycle.LifecycleEnroll:
		reply, err := store.Enroll(*m, receive, time.Now().UnixMilli())
		if err != nil {
			abortLifecycle(c, path, peer, store, err, lifecycle.LifecycleApply{})
			return
		}
		// Enrollment is committed; one broken inbound must not hide it from the peer.
		if err = service.EnforceReplicated(c.Request.Context(), time.Now().UnixMilli()); err != nil {
			logger.Warning("lifecycle enforcement after enroll failed:", err)
		}
		writeLifecycle(c, http.StatusOK, &reply)
	case *lifecycle.LifecycleApply:
		applyLifecycle(c, peer, store, *m, receive)
	case *lifecycle.LifecycleChunk:
		// Never stage bytes for a peer this panel has not adopted.
		if eerr := store.RequireEnrolled(peer); eerr != nil {
			abortLifecycle(c, path, peer, store, eerr, lifecycle.LifecycleApply{})
			return
		}
		transfers, terr := service.ReplicaTransfers()
		if terr != nil {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		missing, raw, aerr := transfers.Add(*m, receive)
		if aerr != nil {
			abortLifecycle(c, path, peer, store, aerr, lifecycle.LifecycleApply{})
			return
		}
		if len(missing) > 0 {
			reply := lifecycle.LifecycleMissing{LifecyclePeer: peer, TransferID: m.TransferID, Missing: missing}
			writeLifecycle(c, http.StatusAccepted, &reply)
			return
		}
		var assembled lifecycle.LifecycleApply
		if derr := lifecycle.DecodeTransfer(raw, &assembled); derr != nil {
			c.AbortWithStatus(http.StatusUnprocessableEntity)
			return
		}
		// The staged bytes must still be the exact generation and digest the
		// sender bound this transfer to.
		if assembled.Digest != m.Digest || assembled.Lifecycle.InboundID != m.InboundID || assembled.Lifecycle.Generation != m.Generation ||
			assembled.Lifecycle.LifecyclePeer != peer {
			c.AbortWithStatus(http.StatusUnprocessableEntity)
			return
		}
		if verr := checkLifecycleInbound(assembled.Inbound); verr != nil {
			abortLifecycle(c, path, peer, store, verr, lifecycle.LifecycleApply{})
			return
		}
		applyLifecycle(c, peer, store, assembled, receive)
	case *lifecycle.LifecycleLease:
		reply, err := store.Lease(*m, receive)
		if err != nil {
			abortLifecycle(c, path, peer, store, err, lifecycle.LifecycleApply{})
			return
		}
		// A fresh lease can make a link eligible, so install it immediately.
		if err = service.EnforceReplicated(c.Request.Context(), time.Now().UnixMilli()); err != nil {
			logger.Warning("lifecycle enforcement after lease failed:", err)
		}
		writeLifecycle(c, http.StatusOK, &reply)
	case *lifecycle.LifecycleReceipts:
		reply, err := store.Receipts(*m)
		if err != nil {
			abortLifecycle(c, path, peer, store, err, lifecycle.LifecycleApply{})
			return
		}
		writeLifecycle(c, http.StatusOK, &reply)
	default:
		c.AbortWithStatus(http.StatusUnprocessableEntity)
	}
}

// applyLifecycle commits one payload, drives the runtime and answers with the
// confirmed enforcement status.
func applyLifecycle(c *gin.Context, peer lifecycle.LifecyclePeer, store *replica.Store, a lifecycle.LifecycleApply, receive int64) {
	result, err := store.Apply(a, receive)
	if err != nil {
		abortLifecycle(c, relAPIPath(c.FullPath()), peer, store, err, a)
		return
	}
	// Drive the runtime now so the answer reports confirmed enforcement
	// separately from committed state.
	if err = service.EnforceReplicated(c.Request.Context(), time.Now().UnixMilli()); err != nil {
		logger.Warning("lifecycle enforcement after apply failed:", err)
	}
	applied, statuses := result.Applied, result.Statuses
	if confirmed, cerr := store.Applied(peer.AuthorityID, peer.TargetID, a.Lifecycle.InboundID); cerr == nil {
		applied = confirmed
	}
	if fresh, serr := store.Statuses(peer.AuthorityID, peer.TargetID, a.Lifecycle.InboundID); serr == nil {
		statuses = fresh
	}
	if len(statuses) > replica.MaxStatusReport {
		statuses = statuses[:replica.MaxStatusReport]
	}
	measurement := store.Measure(peer, receive, time.Now().UnixMilli())
	reply := lifecycle.LifecycleSnapshot{
		LifecyclePeer: peer, MeasurementID: measurement.ID,
		ReceiveMS: strconv.FormatInt(measurement.ReceiveMS, 10), ReplyMS: strconv.FormatInt(measurement.ReplyMS, 10),
		Applied: []lifecycle.LifecycleApplied{applied}, FinalAcks: []lifecycle.LifecycleFinalAck{},
		Usage: []lifecycle.LifecycleUsage{}, Statuses: statuses,
	}
	status := http.StatusOK
	if applied.Runtime == "pending" {
		status = http.StatusAccepted
	}
	writeLifecycle(c, status, &reply)
}

// A reply is only written when it satisfies the same wire contract the peer
// enforces, so a malformed answer can never settle anything.
func writeLifecycle(c *gin.Context, status int, reply lifecycle.Message) {
	raw, err := json.Marshal(reply)
	if err != nil {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	if err = lifecycle.Decode(raw, reply); err != nil {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	c.Data(status, "application/json", raw)
}

// Only a verdict on the message itself is final for the sender. Everything
// this panel failed to do answers 503, which the master retries.
func abortLifecycle(c *gin.Context, path string, peer lifecycle.LifecyclePeer, store *replica.Store, err error, applied lifecycle.LifecycleApply) {
	switch {
	case errors.Is(err, lifecycle.ErrTooLarge):
		c.AbortWithStatus(http.StatusRequestEntityTooLarge)
	case errors.Is(err, lifecycle.ErrRefused), errors.Is(err, errLifecyclePrincipal), errors.Is(err, replica.ErrNotEnrolled), errors.Is(err, replica.ErrFenced):
		c.AbortWithStatus(http.StatusForbidden)
	case errors.Is(err, replica.ErrMode), errors.Is(err, service.ErrTargetUnresolved):
		c.AbortWithStatus(http.StatusServiceUnavailable)
	case errors.Is(err, lifecycle.ErrConflict), errors.Is(err, replica.ErrLocalDeny):
		if path == lifecyclePath+"apply" {
			client, revision := "", ""
			if len(applied.Lifecycle.Members) > 0 {
				client, revision = applied.Lifecycle.Members[0].ClientID, applied.Lifecycle.Members[0].MemberRevision
			}
			conflict, cerr := store.Conflict(peer, applied.Lifecycle.InboundID, client, applied.Lifecycle.Generation, revision)
			if cerr != nil {
				logger.Warning("lifecycle conflict readback failed:", cerr)
				c.AbortWithStatus(http.StatusServiceUnavailable)
				return
			}
			if raw, merr := json.Marshal(conflict); merr == nil && lifecycle.Decode(raw, &conflict) == nil {
				c.Data(http.StatusConflict, "application/json", raw)
				c.Abort()
				return
			}
		}
		c.AbortWithStatus(http.StatusConflict)
	case errors.Is(err, lifecycle.ErrInvalid):
		c.AbortWithStatus(http.StatusUnprocessableEntity)
	default:
		logger.Warningf("lifecycle %s failed: %v", strings.TrimPrefix(path, lifecyclePath), err)
		c.AbortWithStatus(http.StatusServiceUnavailable)
	}
}

var errLifecyclePrincipal = errors.New("lifecycle principal mismatch")

func checkLifecycleInbound(b lifecycle.LifecycleInbound) error {
	err := service.ValidateLifecycleInbound(b)
	if err == nil || errors.Is(err, service.ErrPanelStateUnreadable) || errors.Is(err, service.ErrTargetUnresolved) {
		return err
	}
	return lifecycle.ErrInvalid
}

func decodeLifecycle(path string, raw []byte, peer lifecycle.LifecyclePeer, nonce string) (lifecycle.Message, error) {
	match := func(got lifecycle.LifecyclePeer) error {
		if got.AuthorityID != peer.AuthorityID || got.TargetID != peer.TargetID {
			return errLifecyclePrincipal
		}
		return peer.Match(got)
	}
	switch path {
	case lifecyclePath + "enroll":
		var e lifecycle.LifecycleEnroll
		if err := lifecycle.Decode(raw, &e); err != nil {
			return nil, err
		}
		// Only a prepaired fence still carries a nonce to consume.
		if nonce != "" && subtle.ConstantTimeCompare([]byte(wirecodec.Sha256Hex([]byte(e.Nonce))), []byte(nonce)) != 1 {
			return nil, errLifecyclePrincipal
		}
		return &e, match(lifecycle.LifecyclePeer{V: e.V, AuthorityID: e.AuthorityID, TargetID: e.TargetID, Epoch: e.Epoch})
	case lifecyclePath + "lease":
		var l lifecycle.LifecycleLease
		if err := lifecycle.Decode(raw, &l); err != nil {
			return nil, err
		}
		return &l, match(l.LifecyclePeer)
	case lifecyclePath + "receipts":
		var r lifecycle.LifecycleReceipts
		if err := lifecycle.Decode(raw, &r); err != nil {
			return nil, err
		}
		return &r, match(r.LifecyclePeer)
	case lifecyclePath + "apply":
		var kind struct {
			TransferID json.RawMessage `json:"transferId"`
		}
		if err := json.Unmarshal(raw, &kind); err != nil {
			return nil, lifecycle.ErrInvalid
		}
		if kind.TransferID != nil {
			var chunk lifecycle.LifecycleChunk
			if err := lifecycle.Decode(raw, &chunk); err != nil {
				return nil, err
			}
			if err := match(chunk.LifecyclePeer); err != nil {
				return nil, err
			}
			return &chunk, nil
		}
		var a lifecycle.LifecycleApply
		if err := lifecycle.Decode(raw, &a); err != nil {
			return nil, err
		}
		if err := match(a.Lifecycle.LifecyclePeer); err != nil {
			return nil, err
		}
		if err := checkLifecycleInbound(a.Inbound); err != nil {
			return nil, err
		}
		return &a, nil
	}
	return nil, lifecycle.ErrInvalid
}
