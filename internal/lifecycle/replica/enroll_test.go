package replica

import (
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

func TestBootResetClearsEncryptedCredentials(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	codec, err := nodetoken.NewCodec(nodetoken.ModeRequired, &nodetoken.Keyring{ActiveID: "k1", Keys: map[string][32]byte{"k1": {1, 2, 3}}})
	if err != nil {
		t.Fatal(err)
	}
	old := nodetoken.Active()
	t.Cleanup(func() { nodetoken.Init(old) })
	nodetoken.Init(codec)
	db := database.GetDB()
	const legacy = `{"clients":[{"email":"legacy"}]}`
	adopted := &model.Inbound{Tag: "adopted", Protocol: model.VLESS, Port: 8443, Settings: `{"clients":[{"email":"cycle"}],"decryption":"none","serial":9007199254740993}`}
	unmanaged := &model.Inbound{Tag: "unmanaged", Protocol: model.VLESS, Port: 8444, Settings: legacy}
	for _, ib := range []*model.Inbound{adopted, unmanaged} {
		if err = db.Create(ib).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,'enrolled',NULL,0,4,'active','client-lifecycle-v1','old-boot','{}',NULL)`).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.Exec(`INSERT INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content,local_inbound_id)
	 VALUES('M','B','i9',1,1,1,0,'d',1,'serving',x'7b7d',?)`, adopted.Id).Error; err != nil {
		t.Fatal(err)
	}
	clock, err := NewClock("new-boot")
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.BootReset(); err != nil {
		t.Fatalf("boot reset refused an encrypted panel: %v", err)
	}
	for id, want := range map[int]string{adopted.Id: `{"clients":[],"decryption":"none","serial":9007199254740993}`, unmanaged.Id: legacy} {
		var stored string
		if err = db.Raw("SELECT settings FROM inbounds WHERE id=?", id).Scan(&stored).Error; err != nil {
			t.Fatal(err)
		}
		if !nodetoken.IsEncrypted(stored) {
			t.Fatalf("inbound %d left plaintext at rest: %s", id, stored)
		}
		if plain, err := model.DecryptInboundSettings(stored); err != nil || plain != want {
			t.Fatalf("inbound %d settings %s %v, want %s", id, plain, err, want)
		}
	}
}

// Until enrollment the local admin may edit a bound row, so a settled status proves nothing.
func TestEnrollReopensBoundInboundsOnce(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	const now = int64(1_800_000_000_000)
	for _, target := range []string{"B", "C"} {
		if err := db.Exec(`INSERT INTO replica_fence VALUES('M',?,'bearer',1,NULL,'prepaired',?,?,4,'active','client-lifecycle-v1','','{}',NULL)`,
			target, wirecodec.Sha256Hex([]byte("once")), now+60000).Error; err != nil {
			t.Fatal(err)
		}
	}
	for i, row := range []struct {
		target, inbound string
		local           any
	}{{"B", "bound", 1}, {"B", "unbound", nil}, {"C", "other", 2}} {
		if err := db.Exec(`INSERT INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content,local_inbound_id)
		 VALUES('M',?,?,3,1,1,0,?,3,'denied',x'7b7d',?)`, row.target, row.inbound, i, row.local).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec(`INSERT INTO replica_link(authority_id,target_id,inbound_id,client_id,generation,removed,grant_key,lease_seq,cutoff_ms,issued_ms,status)
	 VALUES('M','B','bound','c7',3,0,'{}',7,8,9,'{}')`).Error; err != nil {
		t.Fatal(err)
	}
	clock, err := NewClock("b7")
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	state := func() (out string) {
		t.Helper()
		if err := db.Raw(`SELECT (SELECT group_concat(inbound_id||'='||runtime_status||'/'||applied_generation) FROM (SELECT * FROM replica_inbound ORDER BY inbound_id))
		 ||' '||(SELECT lease_seq||','||cutoff_ms||','||issued_ms FROM replica_link)`).Scan(&out).Error; err != nil {
			t.Fatal(err)
		}
		return out
	}
	request := lc.LifecycleEnroll{V: 1, AuthorityID: "M", Epoch: "4", TargetID: "B", RequestID: "r1", Nonce: "once", Capability: lc.Capability}
	first, err := s.Enroll(request, now, now+5)
	if err != nil {
		t.Fatal(err)
	}
	if got := state(); got != "bound=pending/3,other=denied/3,unbound=denied/3 7,8,9" {
		t.Fatalf("after enrollment: %s", got)
	}
	if err = db.Exec("UPDATE replica_inbound SET runtime_status='denied'").Error; err != nil {
		t.Fatal(err)
	}
	again, err := s.Enroll(request, now+1000, now+1005)
	if err != nil || again != first {
		t.Fatalf("retry answered %+v %v, want %+v", again, err, first)
	}
	if got := state(); got != "bound=denied/3,other=denied/3,unbound=denied/3 7,8,9" {
		t.Fatalf("a retry reset the inbound again: %s", got)
	}
}
