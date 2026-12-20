package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/netsafe"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

var (
	ErrLifecycleTransport  = errors.New("lifecycle requires verified HTTPS without redirects")
	ErrLifecycleCapability = errors.New("node did not negotiate client-lifecycle-v1")
)

func (r *Remote) lifecycleClient() (*http.Client, error) {
	n := r.node
	if n.Scheme != "https" || !slices.Contains([]string{"pin", "verify", "mtls"}, n.TlsVerifyMode) || (n.ApiToken == "") != (n.TlsVerifyMode == "mtls") {
		return nil, ErrLifecycleTransport
	}
	if n.TlsVerifyMode == "mtls" {
		cert, err := getMasterClientCert()
		if err != nil || len(cert.Certificate) == 0 || cert.PrivateKey == nil {
			return nil, ErrLifecycleTransport
		}
	}
	proxy := ""
	if n.OutboundTag != "" && r.egressResolver != nil {
		proxy = r.egressResolver.NodeEgressProxyURL(n.Id)
	}
	client, err := buildNodeHTTPClient(n, n.TlsVerifyMode, proxy)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLifecycleTransport, err)
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return ErrLifecycleTransport }
	return client, nil
}

func (r *Remote) lifecycleCall(ctx context.Context, path string, p lifecycle.LifecyclePeer, body lifecycle.Message, dst any) error {
	client, err := r.lifecycleClient()
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	base, err := r.baseURL()
	if err != nil {
		return err
	}
	token, err := nodetoken.Decrypt(r.node.Id, r.node.ApiToken)
	if err != nil {
		return err
	}
	method := http.MethodGet
	var raw []byte
	if body != nil {
		method = http.MethodPost
		raw, err = json.Marshal(body)
		if err != nil {
			return err
		}
		if err = lifecycle.Decode(raw, body); err != nil {
			return err
		}
	} else {
		data, err := json.Marshal(p)
		if err != nil {
			return err
		}
		if err = lifecycle.Decode(data, &p); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(netsafe.ContextWithAllowPrivate(ctx, r.node.AllowPrivateAddress), remoteHTTPTimeout)
	defer cancel()
	send := func(method, route string, data []byte) ([]byte, int, http.Header, error) {
		req, err := http.NewRequestWithContext(ctx, method, base+"panel/api/"+route, bytes.NewReader(data))
		if err != nil {
			return nil, 0, nil, err
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Accept-Encoding", "identity")
		if route != "server/status" {
			req.Header.Set(wirecodec.CapsHeader, lifecycle.Capability)
			req.Header.Set("X-Lifecycle-Authority", p.AuthorityID)
			req.Header.Set("X-Lifecycle-Target", p.TargetID)
			req.Header.Set("X-Lifecycle-Epoch", p.Epoch)
			if p.BootID != "" {
				req.Header.Set("X-Lifecycle-Boot", p.BootID)
			}
			if data != nil {
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set(wirecodec.HashHeader, wirecodec.Sha256Hex(data))
			}
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, 0, nil, err
		}
		defer resp.Body.Close()
		if resp.Header.Get("Content-Encoding") != "" {
			return nil, 0, nil, lifecycle.ErrInvalid
		}
		b, err := readCappedBody(resp.Body, lifecycle.MaxBody-1)
		if errors.Is(err, errRemoteResponseTooLarge) {
			return nil, 0, nil, lifecycle.ErrTooLarge
		}
		return b, resp.StatusCode, resp.Header, err
	}
	// Never use cached legacy caps, push fingerprints or version heuristics.
	probe, status, h, err := send(http.MethodGet, "server/status", nil)
	if err != nil {
		return err
	}
	var env envelope
	if status != http.StatusOK || json.Unmarshal(probe, &env) != nil || !env.Success || !slices.Contains(strings.Split(h.Get(wirecodec.CapsHeader), ","), lifecycle.Capability) {
		return ErrLifecycleCapability
	}
	reply, status, _, err := send(method, "node/lifecycle/v1/"+path, raw)
	if err != nil {
		return err
	}
	return lifecycleReply(status, reply, p, body, dst)
}

// Missing indices never count as an apply ACK. A final chunk may instead
// return the same correlated apply snapshot as an unchunked request.
type LifecycleChunkResult struct {
	Missing *lifecycle.LifecycleMissing
	Applied *lifecycle.LifecycleSnapshot
}

func lifecycleReply(status int, reply []byte, p lifecycle.LifecyclePeer, body lifecycle.Message, dst any) error {
	out, _ := dst.(lifecycle.Message)
	switch status {
	case http.StatusServiceUnavailable:
		return lifecycle.ErrDisabled
	case http.StatusForbidden, http.StatusNotImplemented:
		// An unpaired, fenced or legacy-mode peer refuses adoption.
		return lifecycle.ErrRefused
	case http.StatusRequestEntityTooLarge:
		return lifecycle.ErrTooLarge
	case http.StatusConflict:
		if req, ok := body.(*lifecycle.LifecycleApply); ok {
			var conflict lifecycle.LifecycleConflict
			if err := lifecycle.Decode(reply, &conflict); err != nil {
				return err
			}
			if conflict.LifecyclePeer != p || conflict.InboundID != req.Lifecycle.InboundID {
				return lifecycle.ErrInvalid
			}
		}
		return lifecycle.ErrConflict
	case http.StatusUnprocessableEntity:
		return lifecycle.ErrInvalid
	case http.StatusOK, http.StatusAccepted:
		if result, ok := dst.(*LifecycleChunkResult); ok {
			var shape struct {
				Missing json.RawMessage `json:"missing"`
			}
			if json.Unmarshal(reply, &shape) != nil {
				return lifecycle.ErrInvalid
			}
			if status == http.StatusAccepted && shape.Missing != nil {
				result.Missing = new(lifecycle.LifecycleMissing)
				out = result.Missing
			} else {
				result.Applied = new(lifecycle.LifecycleSnapshot)
				out = result.Applied
			}
		} else if _, apply := body.(*lifecycle.LifecycleApply); status == http.StatusAccepted && !apply {
			return lifecycle.ErrInvalid
		}
	default:
		return fmt.Errorf("lifecycle RPC returned HTTP %d", status)
	}
	if err := lifecycle.Decode(reply, out); err != nil {
		return err
	}
	switch got := out.(type) {
	case *lifecycle.LifecycleEnrollment:
		p.BootID = got.BootID
		if got.RequestID != body.(*lifecycle.LifecycleEnroll).RequestID {
			return lifecycle.ErrConflict
		}
		return p.Match(got.LifecyclePeer)
	case *lifecycle.LifecycleMissing:
		chunk := body.(*lifecycle.LifecycleChunk)
		if got.TransferID != chunk.TransferID || slices.Max(got.Missing) >= chunk.Count {
			return lifecycle.ErrConflict
		}
		return p.Match(got.LifecyclePeer)
	case *lifecycle.LifecycleSnapshot:
		if err := p.Match(got.LifecyclePeer); err != nil {
			return err
		}
		var id, generation, digest string
		switch req := body.(type) {
		case *lifecycle.LifecycleApply:
			id, generation, digest = req.Lifecycle.InboundID, req.Lifecycle.Generation, req.Digest
		case *lifecycle.LifecycleChunk:
			id, generation, digest = req.InboundID, req.Generation, req.Digest
		default:
			return nil
		}
		for _, ack := range got.Applied {
			if ack.InboundID == id && ack.Generation == generation && ack.Digest == digest && (status == http.StatusAccepted) == (ack.Runtime == "pending") {
				return nil
			}
		}
		return lifecycle.ErrConflict
	case *lifecycle.LifecycleLease:
		return got.CheckAck(*body.(*lifecycle.LifecycleLease))
	case *lifecycle.LifecycleReceipts:
		return got.CheckAck(*body.(*lifecycle.LifecycleReceipts))
	default:
		return lifecycle.ErrInvalid
	}
}

func (r *Remote) LifecycleEnroll(ctx context.Context, e lifecycle.LifecycleEnroll) (lifecycle.LifecycleEnrollment, error) {
	p := lifecycle.LifecyclePeer{V: e.V, AuthorityID: e.AuthorityID, Epoch: e.Epoch, TargetID: e.TargetID}
	var out lifecycle.LifecycleEnrollment
	if err := r.lifecycleCall(ctx, "enroll", p, &e, &out); err != nil {
		return lifecycle.LifecycleEnrollment{}, err
	}
	return out, nil
}

func (r *Remote) LifecycleApply(ctx context.Context, a lifecycle.LifecycleApply) (lifecycle.LifecycleSnapshot, error) {
	var out lifecycle.LifecycleSnapshot
	if err := r.lifecycleCall(ctx, "apply", a.Lifecycle.LifecyclePeer, &a, &out); err != nil {
		return lifecycle.LifecycleSnapshot{}, err
	}
	return out, nil
}

func (r *Remote) LifecycleChunk(ctx context.Context, c lifecycle.LifecycleChunk) (LifecycleChunkResult, error) {
	var out LifecycleChunkResult
	if err := r.lifecycleCall(ctx, "apply", c.LifecyclePeer, &c, &out); err != nil {
		return LifecycleChunkResult{}, err
	}
	return out, nil
}

func (r *Remote) LifecycleLease(ctx context.Context, l lifecycle.LifecycleLease) (lifecycle.LifecycleLease, error) {
	var out lifecycle.LifecycleLease
	if err := r.lifecycleCall(ctx, "lease", l.LifecyclePeer, &l, &out); err != nil {
		return lifecycle.LifecycleLease{}, err
	}
	return out, nil
}

func (r *Remote) LifecycleReceipts(ctx context.Context, b lifecycle.LifecycleReceipts) (lifecycle.LifecycleReceipts, error) {
	var out lifecycle.LifecycleReceipts
	if err := r.lifecycleCall(ctx, "receipts", b.LifecyclePeer, &b, &out); err != nil {
		return lifecycle.LifecycleReceipts{}, err
	}
	return out, nil
}

func (r *Remote) LifecycleSnapshot(ctx context.Context, p lifecycle.LifecyclePeer, next string) (lifecycle.LifecycleSnapshot, error) {
	path := "snapshot"
	if next != "" {
		if !lifecycle.ValidID(next) {
			return lifecycle.LifecycleSnapshot{}, lifecycle.ErrInvalid
		}
		path += "?next=" + url.QueryEscape(next)
	}
	var out lifecycle.LifecycleSnapshot
	if err := r.lifecycleCall(ctx, path, p, nil, &out); err != nil {
		return lifecycle.LifecycleSnapshot{}, err
	}
	return out, nil
}
