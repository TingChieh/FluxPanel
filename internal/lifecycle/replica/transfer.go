package replica

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

const transferTimeoutMS = 120000

type transferMeta struct {
	AuthorityID  string `json:"authorityId"`
	TargetID     string `json:"targetId"`
	InboundID    string `json:"inboundId"`
	Generation   string `json:"generation"`
	Digest       string `json:"digest"`
	TransferHash string `json:"transferHash"`
	Count        int    `json:"count"`
	TotalLength  int    `json:"totalLength"`
	ExpiresMS    int64  `json:"expiresMs"`
}

// TransferStore stages one chunked apply per peer on private disk. A transfer
// is applied only when every part is present and the assembled bytes match the
// bound hash, so a prefix can never install or ACK anything.
type TransferStore struct {
	dir string
	mu  sync.Mutex
}

func NewTransferStore(dir string) (*TransferStore, error) {
	if dir == "" {
		return nil, lc.ErrInvalid
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &TransferStore{dir: dir}, nil
}

// Add stages one part. It reports the missing indices and, when the transfer
// is complete, the assembled payload.
func (t *TransferStore) Add(c lc.LifecycleChunk, nowMS int64) ([]int, []byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	dir := filepath.Join(t.dir, wirecodec.Sha256Hex([]byte(c.AuthorityID+"|"+c.TargetID+"|"+c.TransferID)))
	t.sweep(nowMS)
	meta := transferMeta{
		AuthorityID: c.AuthorityID, TargetID: c.TargetID, InboundID: c.InboundID, Generation: c.Generation,
		Digest: c.Digest, TransferHash: c.TransferHash, Count: c.Count, TotalLength: c.TotalLength, ExpiresMS: nowMS + transferTimeoutMS,
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "meta.json")); err == nil {
		var existing transferMeta
		if err = json.Unmarshal(raw, &existing); err != nil {
			return nil, nil, err
		}
		// A part that disagrees with the staged transfer is never merged.
		if existing.AuthorityID != meta.AuthorityID || existing.TargetID != meta.TargetID || existing.InboundID != meta.InboundID ||
			existing.Generation != meta.Generation || existing.Digest != meta.Digest || existing.TransferHash != meta.TransferHash ||
			existing.Count != meta.Count || existing.TotalLength != meta.TotalLength {
			return nil, nil, lc.ErrConflict
		}
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, err
	}
	if err := t.write(filepath.Join(dir, "meta.json"), mustJSON(meta)); err != nil {
		return nil, nil, err
	}
	part, err := base64.StdEncoding.Strict().DecodeString(c.Data)
	if err != nil {
		return nil, nil, lc.ErrInvalid
	}
	if err = t.write(filepath.Join(dir, partName(c.Index)), part); err != nil {
		return nil, nil, err
	}
	missing := []int{}
	assembled := make([]byte, 0, c.TotalLength)
	for i := 0; i < c.Count; i++ {
		raw, err := os.ReadFile(filepath.Join(dir, partName(i)))
		if err != nil {
			missing = append(missing, i)
			continue
		}
		assembled = append(assembled, raw...)
	}
	if len(missing) > 0 {
		return missing, nil, nil
	}
	if len(assembled) != c.TotalLength || wirecodec.Sha256Hex(assembled) != c.TransferHash {
		_ = os.RemoveAll(dir)
		return nil, nil, lc.ErrInvalid
	}
	_ = os.RemoveAll(dir)
	return missing, assembled, nil
}

// Discard removes a staged transfer after a conflict or a superseded
// generation.
func (t *TransferStore) Discard(authority, target, transferID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	_ = os.RemoveAll(filepath.Join(t.dir, wirecodec.Sha256Hex([]byte(authority+"|"+target+"|"+transferID))))
}

func (t *TransferStore) write(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// sweep drops transfers that outlived their staging window.
func (t *TransferStore) sweep(nowMS int64) {
	entries, err := os.ReadDir(t.dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(t.dir, entry.Name(), "meta.json"))
		if err != nil {
			continue
		}
		var meta transferMeta
		if json.Unmarshal(raw, &meta) != nil || meta.ExpiresMS < nowMS {
			_ = os.RemoveAll(filepath.Join(t.dir, entry.Name()))
		}
	}
}

func partName(index int) string { return "part-" + decimal(int64(index)) }

func mustJSON(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		return []byte("{}")
	}
	return raw
}
