package service

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
)

const localUUID = "33333333-3333-4333-8333-333333333333"

func cycleMember(seq string) adoptedMember {
	return adoptedMember{id: "c7", email: "cycle", revision: "1", seq: seq, client: map[string]any{"id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000", "subId": "sub-cycle"}}
}

// localRows dumps every legacy row a re-pairing must leave alone.
func localRows(t *testing.T) []string {
	t.Helper()
	var rows []string
	if err := database.GetDB().Raw(`SELECT 'client '||email||' '||uuid||' '||password||' '||auth||' '||enable||' '||expiry_time FROM clients
	 UNION ALL SELECT 'link '||c.email||' '||ci.inbound_id FROM client_inbounds ci JOIN clients c ON c.id=ci.client_id
	 UNION ALL SELECT 'external '||c.email||' '||l.value FROM client_external_links l JOIN clients c ON c.id=l.client_id
	 UNION ALL SELECT 'usage '||email||' '||up||' '||down||' '||enable||' '||expiry_time FROM client_traffics ORDER BY 1`).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	return rows
}

func (p *adoptedPanel) createLocal(email string, inbounds ...int) {
	p.t.Helper()
	if _, err := (&ClientService{}).Create(&InboundService{}, &ClientCreatePayload{
		Client: model.Client{Email: email, Enable: true, ID: localUUID}, InboundIds: inbounds,
	}); err != nil {
		p.t.Fatal(err)
	}
}

func (p *adoptedPanel) localInbound(tag string, port int) *model.Inbound {
	p.t.Helper()
	ib := &model.Inbound{Tag: tag, Enable: true, Port: port, Protocol: model.VLESS, Settings: `{"clients":[]}`}
	if err := database.GetDB().Create(ib).Error; err != nil {
		p.t.Fatal(err)
	}
	return ib
}

func TestRepairKeepsLocalClientsOutOfService(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			p := newAdoptedPanel(t, true)
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{cycleMember("1")}})
			p.enforce(coreNow)
			p.fence()
			p.createLocal("local", p.row("t").Id)
			if err := (&ClientService{}).SetExternalLinksByEmail("local", []ExternalLinkInput{{Kind: "link", Value: "trojan://pw@example.com:443#x"}}); err != nil {
				t.Fatal(err)
			}
			p.exec("UPDATE client_traffics SET up=12345 WHERE email='local'")
			p.restartCore()
			if p.core.users["t"]["local"] == nil {
				t.Fatal("setup: the fenced panel does not serve its local client")
			}
			want := localRows(t)
			if len(want) != 4 {
				t.Fatalf("setup: local rows = %v", want)
			}
			if restart {
				p.reboot("b8")
			}
			for i, generation := range []string{"2", "3"} {
				if i > 0 {
					p.fence()
				}
				p.repair()
				p.enforce(coreNow + int64(i)*100 + 100)
				p.enforce(coreNow + int64(i)*100 + 110)
				if got := localRows(t); !slices.Equal(got, want) {
					t.Fatalf("re-pairing %d changed local rows:\n%v\nwant\n%v", i+1, got, want)
				}
				if users := p.core.users["t"]; len(users) != 0 {
					t.Fatalf("re-pairing %d left credentials without a grant: %v", i+1, users)
				}
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: generation, members: []adoptedMember{cycleMember("1")}})
				p.enforce(coreNow + int64(i)*100 + 120)
				p.restartCore()
				if users := p.core.users["t"]; len(users) != 1 || users["cycle"] == nil || p.runtime("i9") != "serving" {
					t.Fatalf("re-pairing %d serves %v (%s), want only cycle", i+1, users, p.runtime("i9"))
				}
			}
			if got := localRows(t); !slices.Equal(got, want) {
				t.Fatalf("granting the member changed local rows: %v", got)
			}
		})
	}
}

// The local client was created while no lease was live, so nothing else marks the inbound.
func TestRepairStopsALocalClientOnASettledInbound(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", denied: true}}})
	p.enforce(coreNow)
	p.fence()
	p.createLocal("local", p.row("t").Id)
	p.restartCore()
	p.repair()
	p.enforce(coreNow + 100)
	if users := p.core.users["t"]; len(users) != 0 || containsEmail(p.row("t").Settings, "local") {
		t.Fatalf("the adopted inbound still serves %v from %s", users, p.row("t").Settings)
	}
}

func TestRepairTellsTheSameIdentityFromAForeignOne(t *testing.T) {
	clients, inbounds := &ClientService{}, &InboundService{}
	record := func(t *testing.T) *model.ClientRecord {
		t.Helper()
		rec, err := clients.GetRecordByEmail(nil, "cycle")
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	update := func(t *testing.T, edit func(*model.Client)) {
		t.Helper()
		rec := record(t)
		c := rec.ToClient()
		edit(c)
		if _, err := clients.Update(inbounds, rec.Id, *c); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name     string
		fenced   func(t *testing.T, p *adoptedPanel)
		conflict bool
	}{
		{"same credential", func(*testing.T, *adoptedPanel) {}, false},
		{"case-only rename", func(t *testing.T, _ *adoptedPanel) {
			update(t, func(c *model.Client) { c.Email = "CYCLE" })
		}, false},
		{"credential changed", func(t *testing.T, _ *adoptedPanel) {
			update(t, func(c *model.Client) { c.ID = localUUID })
		}, true},
		{"attached elsewhere too", func(t *testing.T, p *adoptedPanel) {
			if _, err := clients.Attach(inbounds, record(t).Id, []int{p.localInbound("other", 8443).Id}); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"attached nowhere", func(t *testing.T, p *adoptedPanel) {
			if _, err := clients.Detach(inbounds, record(t).Id, []int{p.row("t").Id}); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"usage without a client", func(t *testing.T, p *adoptedPanel) {
			if err := inbounds.AddClientStat(database.GetDB(), p.row("t").Id, record(t).ToClient()); err != nil {
				t.Fatal(err)
			}
			if _, err := clients.Delete(inbounds, record(t).Id, true); err != nil {
				t.Fatal(err)
			}
		}, true},
	} {
		for _, order := range []string{"withdrawn first", "granted at once"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				p := newAdoptedPanel(t, true)
				stays := adoptedMember{id: "c8", email: "stays", revision: "1", seq: "1", client: map[string]any{"id": "22222222-2222-4222-8222-222222222222", "subId": "sub-stays"}}
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{cycleMember("1"), stays}})
				p.enforce(coreNow)
				p.fence()
				edited := p.row("t")
				edited.Remark = "edited"
				if _, _, err := inbounds.UpdateInbound(&edited); err != nil {
					t.Fatal(err)
				}
				tc.fenced(t, p)
				p.exec("UPDATE client_traffics SET up=500")
				want := localRows(t)

				p.repair()
				if order == "withdrawn first" {
					p.enforce(coreNow + 100)
				}
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{cycleMember("1"), stays}})
				err := p.enforcer.Enforce(t.Context(), coreNow+200)
				if errors.Is(err, lc.ErrConflict) != tc.conflict || (err != nil) != tc.conflict {
					t.Fatalf("enforcement reported %v, want conflict %v", err, tc.conflict)
				}
				p.enforce(coreNow + 210)
				users := p.core.users["t"]
				if users["stays"] == nil || (users["cycle"] == nil) != tc.conflict || len(users) > 2 {
					t.Fatalf("running users = %v, conflict %v", users, tc.conflict)
				}
				if got := p.link("i9", "c7").Reason == "email_conflict"; got != tc.conflict {
					t.Fatalf("link reports %+v", p.link("i9", "c7"))
				}
				if got := localRows(t); !slices.Equal(got, want) {
					t.Fatalf("local rows changed:\n%v\nwant\n%v", got, want)
				}
			})
		}
	}
}

// Each protocol names its credential differently; a wrong field would withhold every member or none.
func TestRepairComparesTheProtocolCredential(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	other := base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210"))
	for _, tc := range []struct {
		protocol, settings string
		client             map[string]any
		columns            []string
	}{
		{"vmess", "", map[string]any{"id": localUUID}, []string{"uuid"}},
		{"trojan", "", map[string]any{"password": "pw"}, []string{"password"}},
		{"shadowsocks", `{"method":"2022-blake3-aes-256-gcm","password":"` + key + `"}`, map[string]any{"password": key}, []string{"password"}},
		{"masque", "", map[string]any{"password": "pw"}, []string{"password"}},
		{"hysteria", "", map[string]any{"auth": "secret"}, []string{"auth"}},
		{"wireguard", "", map[string]any{"publicKey": key, "preSharedKey": key, "allowedIPs": []string{"192.0.2.2/32"}}, []string{"wg_public_key", "wg_pre_shared_key"}},
	} {
		for _, column := range append([]string{""}, tc.columns...) {
			t.Run(tc.protocol+"/"+column, func(t *testing.T) {
				p := newAdoptedPanel(t, true)
				member := adoptedMember{id: "c7", email: "cycle", revision: "1", seq: "1", client: tc.client}
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", protocol: tc.protocol, settings: tc.settings, members: []adoptedMember{member}})
				p.enforce(coreNow)
				p.fence()
				p.migratedRows("t")
				if column != "" {
					p.exec("UPDATE clients SET "+column+"=?", other)
				}
				p.repair()
				p.enforce(coreNow + 100)
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", protocol: tc.protocol, settings: tc.settings, members: []adoptedMember{member}})
				err := p.enforcer.Enforce(t.Context(), coreNow+200)
				if served := p.core.users["t"]["cycle"] != nil; served != (column == "") || errors.Is(err, lc.ErrConflict) != (column != "") {
					t.Fatalf("served=%v err=%v", served, err)
				}
			})
		}
	}
}

// A kept row still holds the old credential after the authority rotates it.
func TestRotationKeepsServingBesideAKeptRow(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{cycleMember("1")}})
	p.enforce(coreNow)
	p.fence()
	p.migratedRows("t")
	p.repair()
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{cycleMember("1")}})
	p.enforce(coreNow + 100)
	rotated := cycleMember("")
	rotated.client = map[string]any{"id": localUUID}
	for i, generation := range []string{"3", "4"} {
		p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: generation, members: []adoptedMember{rotated}})
		p.enforce(coreNow + 200 + int64(i)*100)
		if got := p.core.users["t"]["cycle"]["id"]; got != localUUID || p.runtime("i9") != "serving" {
			t.Fatalf("generation %s serves %v (%s)", generation, got, p.runtime("i9"))
		}
	}
}

func TestMigrationNeverDerivesVisionFlowForABoundInbound(t *testing.T) {
	for _, pairing := range []string{"enrolled", "fenced"} {
		t.Run(pairing, func(t *testing.T) {
			p := newAdoptedPanel(t, true)
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", settings: `{"decryption":"none"}`, members: []adoptedMember{cycleMember("1")}})
			p.enforce(coreNow)
			p.exec("UPDATE inbounds SET stream_settings=?", `{"network":"tcp","security":"tls","tlsSettings":{}}`)
			sibling := p.localInbound("sibling", 8443)
			p.exec("UPDATE inbounds SET settings=? WHERE id=?", `{"clients":[{"email":"cycle","id":"`+localUUID+`","enable":true,"flow":"xtls-rprx-vision"}]}`, sibling.Id)
			p.migratedRows("sibling")
			p.exec("UPDATE replica_fence SET pairing_state=?", pairing)
			before := p.row("t")
			(&InboundService{}).MigrationRestoreVisionFlow()
			if after := p.row("t"); after.Settings != before.Settings {
				t.Fatalf("migrate rewrote a bound inbound: %s", after.Settings)
			}
			if n := countRows(t, "SELECT count(*) FROM client_inbounds WHERE inbound_id=?", before.Id); n != 0 {
				t.Fatalf("migrate linked %d clients to a bound inbound", n)
			}
		})
	}
}
