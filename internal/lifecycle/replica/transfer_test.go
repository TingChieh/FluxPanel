package replica

import (
	"encoding/base64"
	"errors"
	"os"
	"strings"
	"testing"

	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

func chunkFor(t *testing.T, payload []byte, index, count int, transferID, digest string) lc.LifecycleChunk {
	t.Helper()
	size := lc.MaxPage
	if count == 1 {
		size = len(payload)
	}
	start := index * lc.MaxPage
	end := min(start+size, len(payload))
	part := payload[start:end]
	return lc.LifecycleChunk{
		LifecyclePeer: lc.LifecyclePeer{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", BootID: "b7"},
		InboundID:     "i9", Generation: "1", Digest: digest, TransferID: transferID,
		TransferHash: wirecodec.Sha256Hex(payload), Index: index, Count: count, TotalLength: len(payload),
		Data: base64.StdEncoding.EncodeToString(part),
	}
}

func TestTransferStagesPartsAndAssemblesOnlyWhenComplete(t *testing.T) {
	store, err := NewTransferStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(strings.Repeat("a", lc.MaxPage+10))
	const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	first := chunkFor(t, payload, 0, 2, "tr", digest)
	missing, raw, err := store.Add(first, 1000)
	if err != nil || len(missing) != 1 || missing[0] != 1 || raw != nil {
		t.Fatalf("first part: missing=%v raw=%d err=%v", missing, len(raw), err)
	}
	// A prefix must never be reported as an assembled payload.
	second := chunkFor(t, payload, 1, 2, "tr", digest)
	missing, raw, err = store.Add(second, 1100)
	if err != nil || len(missing) != 0 || string(raw) != string(payload) {
		t.Fatalf("second part: missing=%v assembled=%d err=%v", missing, len(raw), err)
	}
	// An identical retry of a completed transfer stages a fresh transfer.
	if _, _, err = store.Add(first, 1200); err != nil {
		t.Fatal(err)
	}
}

func TestTransferRejectsMismatchedPartAndSweepsExpired(t *testing.T) {
	store, err := NewTransferStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(strings.Repeat("b", lc.MaxPage+10))
	const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if _, _, err = store.Add(chunkFor(t, payload, 0, 2, "tr", digest), 1000); err != nil {
		t.Fatal(err)
	}
	other := []byte(strings.Repeat("c", lc.MaxPage+10))
	if _, _, err = store.Add(chunkFor(t, other, 1, 2, "tr", digest), 1100); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("mismatched part accepted: %v", err)
	}
	// A transfer that outlived its staging window starts over: a later part
	// with different bytes is staged instead of conflicting with the stale one.
	if _, _, err = store.Add(chunkFor(t, payload, 0, 2, "tr2", digest), 1000); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("second concurrent transfer: %v", err)
	}
	duplicate := chunkFor(t, payload, 0, 2, "tr", digest)
	duplicate.Data = chunkFor(t, other, 0, 2, "tr", digest).Data
	if _, _, err = store.Add(duplicate, 1200); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("conflicting retry: %v", err)
	}
	if _, _, err = store.Add(chunkFor(t, payload, 0, 2, "tr", digest), 1300); err != nil {
		t.Fatal(err)
	}
	missing, _, err := store.Add(chunkFor(t, other, 0, 2, "tr2", digest), 1000+transferTimeoutMS+1)
	if err != nil || len(missing) != 1 {
		t.Fatalf("expired transfer was not swept: missing=%v err=%v", missing, err)
	}
}

func TestTransferRefusesCorruptAssembly(t *testing.T) {
	store, err := NewTransferStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("abc")
	chunk := chunkFor(t, payload, 0, 1, "tr", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
	chunk.TransferHash = wirecodec.Sha256Hex([]byte("different"))
	if _, _, err = store.Add(chunk, 1000); !errors.Is(err, lc.ErrInvalid) {
		t.Fatalf("assembly that fails its bound hash was accepted: %v", err)
	}
}

func TestTransferInvalidBase64LeavesPeerSlotFree(t *testing.T) {
	dir := t.TempDir()
	store, err := NewTransferStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("valid")
	valid := chunkFor(t, payload, 0, 1, "valid", wirecodec.Sha256Hex(payload))
	bad := valid
	bad.TransferID = "invalid"
	bad.Data = "!!!!"
	if _, _, err = store.Add(bad, 1000); !errors.Is(err, lc.ErrInvalid) {
		t.Fatalf("bad base64: %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("invalid chunk staged files: %v %v", entries, err)
	}
	if _, raw, err := store.Add(valid, 1001); err != nil || string(raw) != string(payload) {
		t.Fatalf("valid follow-up blocked: %q %v", raw, err)
	}
}
