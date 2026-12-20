package service

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func retireFixture(t *testing.T, pairing, mode string) (*ClientService, *InboundService, *model.Inbound, int) {
	t.Helper()
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	inbound := &model.Inbound{Remark: "managed", Tag: "managed-tag", Protocol: model.VLESS, Port: 8443, Enable: true, Settings: `{"clients":[]}`}
	if err := db.Create(inbound).Error; err != nil {
		t.Fatal(err)
	}
	record := model.ClientRecord{Email: "cycle"}
	if err := db.Create(&record).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&xray.ClientTraffic{Email: "cycle", InboundId: inbound.Id, Enable: true}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO client_inbounds(client_id,inbound_id) VALUES(?,?)", record.Id, inbound.Id).Error; err != nil {
		t.Fatal(err)
	}
	nonce, deadline := any(nil), int64(0)
	if pairing == "prepaired" {
		nonce, deadline = wirecodec.Sha256Hex([]byte("once")), 1_900_000_000_000
	}
	if err := db.Exec(`INSERT INTO replica_fence VALUES('M','B','bearer',1,NULL,?,?,?,4,?,'client-lifecycle-v1','b7','{}',NULL)`,
		pairing, nonce, deadline, mode).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO replica_inbound(authority_id,target_id,inbound_id,generation,enable_epoch,enabled,deleted,digest,applied_generation,runtime_status,content,local_inbound_id)
	 VALUES('M','B','i9',1,1,1,0,?,1,'serving',?,?)`, wirecodec.Sha256Hex([]byte("x")), []byte("{}"), inbound.Id).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO replica_link(authority_id,target_id,inbound_id,client_id,generation,removed,grant_key,lease_seq,cutoff_ms,issued_ms,status)
	 VALUES('M','B','i9','c7',1,0,'{}',1,0,0,?)`, `{"allow":true,"email":"cycle"}`).Error; err != nil {
		t.Fatal(err)
	}
	return &ClientService{}, &InboundService{}, inbound, record.Id
}

func TestRetirementRefusesLegacyWritersOnEnrolledSet(t *testing.T) {
	clients, inbounds, inbound, recordID := retireFixture(t, "enrolled", "active")
	if _, err := clients.Update(inbounds, recordID, model.Client{Email: "cycle", Enable: false}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("legacy client update was not retired: %v", err)
	}
	if _, err := clients.Delete(inbounds, recordID, false); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("legacy client delete was not retired: %v", err)
	}
	if _, err := clients.Attach(inbounds, recordID, []int{inbound.Id}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("legacy attach was not retired: %v", err)
	}
	if _, _, err := clients.BulkSetEnable(inbounds, []string{"cycle"}, false); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("legacy bulk enable was not retired: %v", err)
	}
	if _, _, err := inbounds.UpdateInbound(inbound); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("legacy inbound update was not retired: %v", err)
	}
	if _, err := inbounds.DelInbound(inbound.Id); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("legacy inbound delete was not retired: %v", err)
	}
	emails, err := ManagedLifecycleEmails()
	if err != nil || !emails["cycle"] {
		t.Fatalf("managed emails = %v %v", emails, err)
	}
}

func TestRetirementLeavesUnenrolledAndFencedUnitsAlone(t *testing.T) {
	for _, tc := range []struct{ pairing, mode string }{{"prepaired", "active"}, {"enrolled", "legacy"}, {"fenced", "active"}} {
		t.Run(tc.pairing+"/"+tc.mode, func(t *testing.T) {
			clients, inbounds, inbound, recordID := retireFixture(t, tc.pairing, tc.mode)
			emails, err := ManagedLifecycleEmails()
			if err != nil || len(emails) != 0 {
				t.Fatalf("managed emails = %v %v", emails, err)
			}
			if err = guardManagedClient([]string{"cycle"}, int64(inbound.Id)); err != nil {
				t.Fatalf("unenrolled unit was retired: %v", err)
			}
			if err = guardManagedInbound(int64(inbound.Id)); err != nil {
				t.Fatalf("unenrolled inbound was retired: %v", err)
			}
			if _, err := clients.Delete(inbounds, recordID, false); errors.Is(err, ErrManagedByLifecycle) {
				t.Fatal("legacy delete refused on an unenrolled unit")
			}
		})
	}
}

func TestRetirementEmptyAndCaseFolded(t *testing.T) {
	c, i, ib, _ := retireFixture(t, "enrolled", "active")
	if _, _, err := c.SetClientEnableByEmail(i, "CYCLE", false); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("enable bypass: %v", err)
	}
	if _, err := c.BulkResetTraffic(i, []string{"other", "CYCLE"}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("bulk reset bypass: %v", err)
	}
	if _, _, err := c.ImportClients(i, []ClientCreatePayload{{Client: model.Client{Email: "other"}}, {Client: model.Client{Email: "CYCLE"}}}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("email import bypass: %v", err)
	}
	if _, err := c.ResetAllTraffics(); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("reset bypass: %v", err)
	}
	if err := database.GetDB().Exec("DELETE FROM replica_link").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := i.SetInboundEnable(ib.Id, false); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("inbound enable bypass: %v", err)
	}
	if err := i.SetInboundSubSortIndex(ib.Id, 7); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("sort bypass: %v", err)
	}
	if err := (&FallbackService{}).SetByMaster(ib.Id, nil); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("fallback bypass: %v", err)
	}
	if _, _, err := c.ImportClients(i, []ClientCreatePayload{{Client: model.Client{Email: "free"}, InboundIds: []int{ib.Id + 1, ib.Id}}}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("inbound import bypass: %v", err)
	}
	var saved model.Inbound
	if err := database.GetDB().First(&saved, ib.Id).Error; err != nil || !saved.Enable || saved.SubSortIndex != ib.SubSortIndex || saved.Settings != ib.Settings {
		t.Errorf("adopted inbound mutated: %+v %v", saved, err)
	}
	if _, err := c.AddInboundClient(i, ib); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("empty adoption bypass: %v", err)
	}
	if err := database.GetDB().Exec("DROP TABLE replica_link").Error; err != nil {
		t.Fatal(err)
	}
	if err := guardManagedInbound(int64(ib.Id)); err == nil {
		t.Fatal("failed open on DB error")
	}
}

func TestRetirementRejectsAdjacentClientWriters(t *testing.T) {
	c, i, _, id := retireFixture(t, "enrolled", "seeded")
	db := database.GetDB()
	if err := i.AcceptGlobalTraffic("M", []*xray.ClientTraffic{{Email: "cycle", Down: 123}}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("global traffic bypass: %v", err)
	}
	if err := c.SetExternalLinksByEmail("cycle", nil); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("external links bypass: %v", err)
	}
	if _, err := c.AddToGroup([]string{"other", "cycle"}, "vip"); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("add group bypass: %v", err)
	}
	if err := db.Exec("UPDATE clients SET group_name='vip' WHERE id=?", id).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := c.RenameGroup("vip", "new"); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("rename group bypass: %v", err)
	}
	if _, err := c.DeleteGroup("vip"); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("delete group bypass: %v", err)
	}
	if _, err := c.RemoveFromGroup([]string{"cycle"}); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("remove group bypass: %v", err)
	}
	if err := db.Exec("DELETE FROM client_inbounds WHERE client_id=?", id).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteOrphans(); !errors.Is(err, ErrManagedByLifecycle) {
		t.Errorf("orphan delete bypass: %v", err)
	}
}

func TestRetirementRejectsPartialRenameIntoManagedEmail(t *testing.T) {
	c, i, _, _ := retireFixture(t, "enrolled", "active")
	if err := database.GetDB().Create(&model.ClientRecord{Email: "legacy"}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpdateByEmailJSON(i, "legacy", []byte(`{"email":"CYCLE"}`)); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("partial rename bypass: %v", err)
	}
}
