package replica

import (
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/crypto/nodetoken"
	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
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
