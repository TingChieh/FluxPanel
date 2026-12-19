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

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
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
	if row.Error != nil || !f.matches(c) || f.Protocol != lifecycle.Capability || strconv.FormatInt(f.Epoch, 10) != p.Epoch {
		deny()
		return
	}
	if path == lifecyclePath+"enroll" {
		left := f.NonceDeadlineMS - time.Now().UnixMilli()
		if f.PairingState != "prepaired" || left <= 0 || left > 600000 || p.BootID != "" {
			deny()
			return
		}
		c.Set("lifecycle_nonce", f.NonceHash)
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
	if c.Request.Method == http.MethodGet {
		if c.Request.ContentLength != 0 || c.Request.TransferEncoding != nil {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		// There are no issued continuation keys in the passive reader.
		if c.Request.URL.RawQuery != "" {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		c.AbortWithStatus(http.StatusServiceUnavailable)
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
	err = checkLifecycleBody(relAPIPath(c.FullPath()), raw, peer, c.GetString("lifecycle_nonce"))
	switch {
	case errors.Is(err, lifecycle.ErrTooLarge):
		c.AbortWithStatus(http.StatusRequestEntityTooLarge)
	case errors.Is(err, lifecycle.ErrConflict):
		c.AbortWithStatus(http.StatusConflict)
	case errors.Is(err, errLifecyclePrincipal):
		c.AbortWithStatus(http.StatusForbidden)
	case err != nil:
		c.AbortWithStatus(http.StatusUnprocessableEntity)
	default:
		// No pairing, ACK, nonce consumption or runtime mutation until adoption.
		c.AbortWithStatus(http.StatusServiceUnavailable)
	}
}

var errLifecyclePrincipal = errors.New("lifecycle principal mismatch")

func checkLifecycleBody(path string, raw []byte, peer lifecycle.LifecyclePeer, nonce string) error {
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
			return err
		}
		if subtle.ConstantTimeCompare([]byte(wirecodec.Sha256Hex([]byte(e.Nonce))), []byte(nonce)) != 1 {
			return errLifecyclePrincipal
		}
		return match(lifecycle.LifecyclePeer{V: e.V, AuthorityID: e.AuthorityID, TargetID: e.TargetID, Epoch: e.Epoch})
	case lifecyclePath + "lease":
		var l lifecycle.LifecycleLease
		if err := lifecycle.Decode(raw, &l); err != nil {
			return err
		}
		return match(l.LifecyclePeer)
	case lifecyclePath + "receipts":
		var r lifecycle.LifecycleReceipts
		if err := lifecycle.Decode(raw, &r); err != nil {
			return err
		}
		return match(r.LifecyclePeer)
	case lifecyclePath + "apply":
		var kind struct {
			TransferID json.RawMessage `json:"transferId"`
		}
		if err := json.Unmarshal(raw, &kind); err != nil {
			return err
		}
		if kind.TransferID != nil {
			var chunk lifecycle.LifecycleChunk
			if err := lifecycle.Decode(raw, &chunk); err != nil {
				return err
			}
			return match(chunk.LifecyclePeer)
		}
		var a lifecycle.LifecycleApply
		if err := lifecycle.Decode(raw, &a); err != nil {
			return err
		}
		if err := match(a.Lifecycle.LifecyclePeer); err != nil {
			return err
		}
		return service.ValidateLifecycleInbound(a.Inbound)
	}
	return lifecycle.ErrInvalid
}
