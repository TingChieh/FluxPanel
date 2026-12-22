package service

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func countRows(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := database.GetDB().Raw(sql, args...).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEnforcementWithdrawsDespiteMigratedRows(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	p.enforce(coreNow)
	p.migratedRows("t")
	kept := localRows(t)

	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{{id: "c7", email: "cycle", revision: "2", denied: true}}})
	p.enforce(coreNow + 1000)
	if _, usable := p.core.users["t"]["cycle"]; usable {
		t.Fatal("the restarted core serves a withdrawn credential")
	}
	if got := p.runtime("i9"); got != "denied" || p.core.restarts != 1 {
		t.Fatalf("runtime = %s after %d restarts, want denied after 1", got, p.core.restarts)
	}
	if got := localRows(t); len(kept) != 3 || !slices.Equal(got, kept) {
		t.Fatalf("the withdrawal changed local rows: %v, had %v", got, kept)
	}

	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "3", members: []adoptedMember{{id: "c7", email: "cycle", revision: "3", seq: "2"}}})
	p.enforce(coreNow + 2000)
	if _, usable := p.core.users["t"]["cycle"]; !usable || p.runtime("i9") != "serving" {
		t.Fatalf("a renewed grant stayed blocked: %v %s", p.core.users, p.runtime("i9"))
	}
}

func TestEnforcementWithholdsOnlyTheForeignMember(t *testing.T) {
	p := newAdoptedPanel(t, true)
	legacy := &model.Inbound{Tag: "legacy", Enable: true, Port: 8443, Protocol: model.VLESS, Settings: `{"clients":[{"email":"Guest","id":"11111111-1111-4111-8111-111111111111","enable":true}]}`}
	if err := database.GetDB().Create(legacy).Error; err != nil {
		t.Fatal(err)
	}
	p.migratedRows("legacy")
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{
		{id: "c7", email: "cycle", revision: "1", seq: "1"}, {id: "c8", email: "stays", revision: "1", seq: "1"},
	}})
	p.enforce(coreNow)

	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{
		{id: "c7", email: "cycle", revision: "2", denied: true}, {id: "c8", email: "stays", revision: "1"}, {id: "c9", email: "guest", revision: "1", seq: "1"},
	}})
	if err := p.enforcer.Enforce(t.Context(), coreNow+1000); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("a foreign email was accepted silently: %v", err)
	}
	if users := p.core.users["t"]; len(users) != 1 || users["stays"] == nil {
		t.Fatalf("adopted users = %v, want only stays", users)
	}
	if st := p.link("i9", "c9"); st.Reason != "email_conflict" || !st.CredentialRemoved {
		t.Fatalf("withheld member reported %+v", st)
	}
	if n := countRows(t, "SELECT count(*) FROM clients c JOIN client_inbounds ci ON ci.client_id=c.id JOIN client_traffics ct ON ct.email=c.email WHERE c.email='Guest' AND ci.inbound_id=?", legacy.Id); n != 1 {
		t.Fatalf("the local client was disturbed: %d intact rows", n)
	}
	if raw, _ := restartImage(t, "legacy"); !strings.Contains(string(raw), "11111111-1111-4111-8111-111111111111") {
		t.Fatalf("the local client lost service: %s", raw)
	}
}

func TestEnforcementRefusesFirstAdoptionOverALocalClient(t *testing.T) {
	p := newAdoptedPanel(t, true)
	if err := database.GetDB().Create(&model.ClientRecord{Email: "Cycle"}).Error; err != nil {
		t.Fatal(err)
	}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	if err := p.enforcer.Enforce(t.Context(), coreNow); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("adoption took over a local client: %v", err)
	}
	if n := countRows(t, "SELECT (SELECT count(*) FROM inbounds)*10+(SELECT count(*) FROM clients)"); n != 1 {
		t.Fatalf("refused adoption changed local state: %d", n)
	}
}

func TestEnforcementRetagCollisionStillWithdraws(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	p.enforce(coreNow)
	if err := database.GetDB().Create(&model.Inbound{Tag: "taken", Port: 8443, Protocol: model.VLESS, Settings: `{"clients":[]}`}).Error; err != nil {
		t.Fatal(err)
	}
	p.apply(adoptedPayload{inbound: "i9", tag: "taken", generation: "2", members: []adoptedMember{{id: "c7", email: "cycle", revision: "2", denied: true}}})
	if err := p.enforcer.Enforce(t.Context(), coreNow+1000); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("a refused retag went unreported: %v", err)
	}
	if len(p.core.users["t"]) != 0 || p.runtime("i9") != "pending" {
		t.Fatalf("withdrawal blocked by the retag: %v %s", p.core.users, p.runtime("i9"))
	}
}

func TestMigrationLeavesAdoptedInboundsAlone(t *testing.T) {
	for _, pairing := range []string{"enrolled", "fenced"} {
		t.Run(pairing, func(t *testing.T) {
			p := newAdoptedPanel(t, true)
			p.apply(adoptedPayload{inbound: "i9", tag: "0.0.0.0:443", generation: "1", settings: `{"testseed":[900,500,900,256]}`, members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
			p.enforce(coreNow)
			p.exec("UPDATE replica_fence SET pairing_state=?", pairing)
			stream := `{"security":"tls","tlsSettings":{"settings":{"domains":[{"domain":"a.example.test"}]}}}`
			p.exec("UPDATE inbounds SET stream_settings=?", stream)
			local := &model.Inbound{Tag: "0.0.0.0:8443", Enable: true, Port: 8443, Protocol: model.VLESS, StreamSettings: stream, Settings: `{"clients":[{"email":"local","id":"11111111-1111-4111-8111-111111111111","enable":true}]}`}
			if err := database.GetDB().Create(local).Error; err != nil {
				t.Fatal(err)
			}
			before := p.row("0.0.0.0:443")
			(&InboundService{}).MigrateDB()

			after := p.row("0.0.0.0:443")
			if after.Settings != before.Settings || after.StreamSettings != before.StreamSettings {
				t.Fatalf("migrate rewrote an adopted inbound:\n%s\n%s", after.Settings, after.StreamSettings)
			}
			var emails []string
			if err := database.GetDB().Raw("SELECT email FROM clients UNION ALL SELECT email FROM client_traffics").Scan(&emails).Error; err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(emails, []string{"local", "local"}) {
				t.Fatalf("legacy rows after migrate = %v, want only the local client's", emails)
			}
			if healed := p.row("8443"); !strings.Contains(healed.StreamSettings, "externalProxy") {
				t.Fatalf("migrate skipped the local inbound: %s", healed.StreamSettings)
			}
		})
	}
}

func TestEnforcementAddsAccountsTheCoreAccepts(t *testing.T) {
	const uuid = "0b6d5c2e-7c1a-4f4e-9d3b-000000000000"
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	hexKey := fmt.Sprintf("%x", "0123456789abcdef0123456789abcdef")
	for _, tc := range []struct {
		name, protocol, settings string
		client                   map[string]any
		want                     []string
	}{
		{"shadowsocks 2022", "shadowsocks", `{"method":"2022-blake3-aes-256-gcm","password":"` + key + `"}`, map[string]any{"password": key}, []string{"shadowsocks_2022.Account", key}},
		{"shadowsocks", "shadowsocks", `{"method":"aes-256-gcm"}`, map[string]any{"password": "pw"}, []string{"shadowsocks.Account", "pw", "AES_256_GCM"}},
		{"vmess", "vmess", "", map[string]any{"id": uuid, "security": "auto"}, []string{"vmess.Account", uuid}},
		{"vless", "vless", `{"decryption":"none"}`, map[string]any{"id": uuid, "flow": "xtls-rprx-vision", "reverse": map[string]any{"tag": "back"}}, []string{"vless.Account", uuid, "xtls-rprx-vision", "back"}},
		{"trojan", "trojan", "", map[string]any{"password": "pw"}, []string{"trojan.Account", "pw"}},
		{"hysteria", "hysteria", "", map[string]any{"auth": "secret"}, []string{"account.Account", "secret"}},
		{"masque", "masque", "", map[string]any{"password": "pw"}, []string{"masque.Account", "pw"}},
		{"wireguard", "wireguard", "", map[string]any{"publicKey": key, "allowedIPs": []string{"10.0.0.2/32"}, "keepAlive": 25}, []string{"wireguard.PeerConfig", hexKey, "10.0.0.2/32", `keep_alive:"25"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newAdoptedPanel(t, true)
			member := adoptedMember{id: "c7", email: "cycle", revision: "1", client: tc.client}
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", protocol: tc.protocol, settings: tc.settings, members: []adoptedMember{member}})
			p.enforce(coreNow)
			member.revision, member.seq = "2", "1"
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", protocol: tc.protocol, settings: tc.settings, members: []adoptedMember{member}})
			p.enforce(coreNow + 1000)
			if len(p.core.accounts) != 1 || p.core.restarts != 0 || p.runtime("i9") != "serving" {
				t.Fatalf("accounts %v, %d restarts, runtime %s", p.core.accounts, p.core.restarts, p.runtime("i9"))
			}
			account := accountText(p.core)
			for _, want := range tc.want {
				if !strings.Contains(account, want) {
					t.Errorf("account %q lacks %q", account, want)
				}
			}
			// The hash covers the stored client only, so a sibling edit is no rotation.
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "3", protocol: tc.protocol, settings: tc.settings, members: []adoptedMember{member}})
			p.enforce(coreNow + 2000)
			if len(p.core.removed) != 0 {
				t.Errorf("unchanged credential was rotated: %v", p.core.removed)
			}
		})
	}
}

func accountText(c *accountCore) string { return c.accounts[len(c.accounts)-1] }

func TestEnforcementLocksEmptyShadowsocks2022Inbound(t *testing.T) {
	p := newAdoptedPanel(t, true)
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	settings := `{"method":"2022-blake3-aes-256-gcm","password":"` + key + `"}`
	member := adoptedMember{id: "c7", email: "cycle", revision: "1", client: map[string]any{"password": key}}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", protocol: "shadowsocks", settings: settings, members: []adoptedMember{member}})
	p.enforce(coreNow)
	if users := p.core.users["t"]; len(users) != 1 || users[xray.LockedShadowsocks2022Email] == nil {
		t.Fatalf("an inbound awaiting its lease serves the bare server key: %v", users)
	}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", protocol: "shadowsocks", settings: settings, members: []adoptedMember{member}})
	p.enforce(coreNow + 1000)
	if len(p.core.removed) != 0 || p.core.restarts != 0 {
		t.Fatalf("the placeholder was treated as a withdrawn client: %v, %d restarts", p.core.removed, p.core.restarts)
	}
}

func TestEnforcementSettlesAReusedEmail(t *testing.T) {
	const first, second = "0b6d5c2e-7c1a-4f4e-9d3b-000000000001", "0b6d5c2e-7c1a-4f4e-9d3b-000000000002"
	for _, tc := range []struct {
		name, oldID, newID, credential string
		immediate                      bool
	}{
		{"new credential", "c1", "c2", second, true},
		{"new credential, coalesced", "c1", "c2", second, false},
		{"same credential", "c1", "c2", first, true},
		{"successor sorts first", "c2", "c1", second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newAdoptedPanel(t, tc.immediate)
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: tc.oldID, email: "shared", revision: "1", seq: "1", client: map[string]any{"id": first}}}})
			p.enforce(coreNow)
			successor := adoptedMember{id: tc.newID, email: "shared", revision: "1", seq: "1", client: map[string]any{"id": tc.credential}}
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{successor}})
			p.enforce(coreNow + 1000)
			if !slices.Equal(p.core.removed, []string{"shared"}) || len(p.core.accounts) != 1 || !strings.Contains(p.core.accounts[0], tc.credential) {
				t.Fatalf("the old credential was not replaced: removed %v, added %v", p.core.removed, p.core.accounts)
			}
			if !tc.immediate {
				if st := p.link("i9", tc.oldID); p.core.restarts != 0 || st.DrainState != "pending" || st.DrainDueMS != itoa(coreNow+31000) {
					t.Fatalf("drain before its deadline: %d restarts, %+v", p.core.restarts, st)
				}
				if err := p.enforcer.runTeardown(t.Context(), coreNow+31000); err != nil {
					t.Fatal(err)
				}
			}
			for i, generation := range []string{"3", "4", "5"} {
				successor.seq = ""
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: generation, members: []adoptedMember{successor}})
				p.enforce(coreNow + 2000 + int64(i))
			}
			if err := p.enforcer.runTeardown(t.Context(), coreNow+90000); err != nil {
				t.Fatal(err)
			}
			st := p.link("i9", tc.oldID)
			if p.core.restarts != 1 || len(p.core.removed) != 1 || !st.CredentialRemoved || st.DrainState != "complete" {
				t.Fatalf("want one drain then settled: %d restarts, removed %v, %+v", p.core.restarts, p.core.removed, st)
			}
			if p.core.users["t"]["shared"] == nil || p.runtime("i9") != "serving" {
				t.Fatalf("the successor lost service: %v %s", p.core.users, p.runtime("i9"))
			}

			// Withdrawing the successor must not reopen the settled link.
			successor.revision, successor.denied = "2", true
			p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "6", members: []adoptedMember{successor}})
			p.enforcer.teardown.SetImmediate(false)
			p.enforce(coreNow + 3000)
			if st = p.link("i9", tc.oldID); st.DrainState != "complete" || p.link("i9", tc.newID).DrainState != "pending" {
				t.Fatalf("withdrawal charged to the settled link: %+v", st)
			}
		})
	}
}

// An unconfirmed pass keeps the old credential hash, which must not pass for the running one.
func TestEnforcementReplacesASwappedEmailAfterAnUnconfirmedPass(t *testing.T) {
	const first, second = "0b6d5c2e-7c1a-4f4e-9d3b-000000000001", "0b6d5c2e-7c1a-4f4e-9d3b-000000000002"
	p := newAdoptedPanel(t, true)
	owner := adoptedMember{id: "c2", email: "shared", revision: "1", seq: "1", client: map[string]any{"id": first}}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{owner}})
	p.enforce(coreNow)
	if err := database.GetDB().Create(&model.Inbound{Tag: "taken", Port: 8443, Protocol: model.VLESS, Settings: `{"clients":[]}`}).Error; err != nil {
		t.Fatal(err)
	}
	p.apply(adoptedPayload{inbound: "i9", tag: "taken", generation: "2", members: []adoptedMember{
		{id: "c2", email: "parked", revision: "2", denied: true, client: map[string]any{"id": first}},
		{id: "c1", email: "shared", revision: "1", seq: "1", client: map[string]any{"id": second}},
	}})
	if err := p.enforcer.Enforce(t.Context(), coreNow+1000); !errors.Is(err, lc.ErrConflict) {
		t.Fatalf("a refused retag went unreported: %v", err)
	}
	drained := p.core.restarts
	owner.revision, owner.seq = "3", "2"
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "3", members: []adoptedMember{owner}})
	p.enforce(coreNow + 2000)
	if got := p.core.users["t"]["shared"]["id"]; got != first {
		t.Fatalf("the removed client's credential still runs: %v", got)
	}
	if p.core.restarts != drained+1 {
		t.Fatalf("the removed client's sessions were never drained: %d restarts, had %d", p.core.restarts, drained)
	}
	if last := accountText(p.core); !strings.Contains(last, first) {
		t.Fatalf("the returning client was never re-added: %v", p.core.accounts)
	}
}

func TestRetirementReleasesOnlyConfirmedWithdrawals(t *testing.T) {
	p := newAdoptedPanel(t, false)
	both := []adoptedMember{{id: "c7", email: "Cycle", revision: "1", seq: "1"}, {id: "c8", email: "both", revision: "1", seq: "1"}}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: both})
	p.apply(adoptedPayload{inbound: "i10", tag: "u", generation: "1", members: []adoptedMember{both[1]}})
	p.enforce(coreNow)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2"})
	managed := func(step string, want ...string) {
		t.Helper()
		var names []string
		if err := managedEmailQuery(database.GetDB()).Scan(&names).Error; err != nil {
			t.Fatal(err)
		}
		slices.Sort(names)
		if !slices.Equal(names, want) {
			t.Fatalf("%s: legacy jobs skip %v, want %v", step, names, want)
		}
		for _, email := range []string{"cycle", "both"} {
			if got, refused := errors.Is(guardManagedClient([]string{email}), ErrManagedByLifecycle), slices.Contains(want, email); got != refused {
				t.Fatalf("%s: write to %s refused=%v, want %v", step, email, got, refused)
			}
		}
	}
	managed("removed but not enforced", "both", "cycle")
	p.enforce(coreNow + 1000)
	managed("credential gone, sessions draining", "both", "cycle")
	if err := p.enforcer.runTeardown(t.Context(), coreNow+31000); err != nil {
		t.Fatal(err)
	}
	managed("confirmed", "both")
	if err := guardManagedInbound(int64(p.row("t").Id)); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("a live adopted inbound was released: %v", err)
	}
}

func TestRetirementHandsBackADeletedInbound(t *testing.T) {
	p := newAdoptedPanel(t, false)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	p.enforce(coreNow)
	left := p.row("t")
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", deleted: true})
	p.enforce(coreNow + 1000)
	inbounds := &InboundService{}
	if _, err := inbounds.DelInbound(left.Id); !errors.Is(err, ErrManagedByLifecycle) {
		t.Fatalf("inbound released while its sessions drain: %v", err)
	}
	if err := p.enforcer.runTeardown(t.Context(), coreNow+31000); err != nil {
		t.Fatal(err)
	}
	if _, err := inbounds.DelInbound(left.Id); err != nil {
		t.Fatalf("the leftover row cannot be deleted: %v", err)
	}
	reused := &model.Inbound{Tag: "t", Enable: true, Port: 443, Protocol: model.VLESS, Settings: `{"clients":[{"email":"cycle","id":"11111111-1111-4111-8111-111111111111","enable":true}]}`}
	if err := database.GetDB().Create(reused).Error; err != nil {
		t.Fatal(err)
	}
	if reused.Id != left.Id {
		t.Fatalf("fixture did not reuse row id %d: %d", left.Id, reused.Id)
	}
	if err := p.core.AddInbound(t.Context(), reused); err != nil {
		t.Fatal(err)
	}
	// A node reboot puts every incarnation back to pending.
	p.exec("UPDATE replica_inbound SET applied_generation=0,runtime_status='pending'")
	p.enforce(coreNow + 40000)
	if got := p.row("t"); got.Settings != reused.Settings || !got.Enable || p.core.users["t"]["cycle"] == nil {
		t.Fatalf("the deleted incarnation acted on an unrelated inbound: %+v %v", got, p.core.users)
	}
	if n := countRows(t, "SELECT count(*) FROM inbounds"); n != 1 || p.runtime("i9") != "denied" {
		t.Fatalf("the deleted incarnation came back: %d rows, %s", n, p.runtime("i9"))
	}
	if err := guardManagedClient([]string{"cycle"}, int64(reused.Id)); err != nil {
		t.Fatalf("the unrelated inbound is guarded: %v", err)
	}
}

func TestRetirementForgetsARowDeletedWhileFenced(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	p.enforce(coreNow)
	left := p.row("t")
	p.exec("UPDATE replica_fence SET pairing_state='fenced'")
	if _, _, err := (&InboundService{}).DelInbounds([]int{left.Id}); err != nil {
		t.Fatal(err)
	}
	reused := &model.Inbound{Tag: "local", Enable: true, Port: 8443, Protocol: model.VLESS, Settings: `{"clients":[]}`}
	if err := database.GetDB().Create(reused).Error; err != nil {
		t.Fatal(err)
	}
	if reused.Id != left.Id {
		t.Fatalf("fixture did not reuse row id %d: %d", left.Id, reused.Id)
	}
	p.exec("UPDATE replica_fence SET pairing_state='enrolled'")
	if err := guardManagedInbound(int64(reused.Id)); err != nil {
		t.Fatalf("the unrelated inbound is guarded: %v", err)
	}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1"}}})
	p.enforce(coreNow + 1000)
	if got := p.row("local"); got.Id != reused.Id || got.Port != 8443 {
		t.Fatalf("enforcement rewrote an unrelated inbound: %+v", got)
	}
}

func TestManagedEmailQueryNeverYieldsNull(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1"}}})
	p.exec("UPDATE replica_link SET status='{}'")
	if n := countRows(t, "SELECT count(*) FROM (SELECT 'local' AS email) WHERE email NOT IN (?)", managedEmailQuery(database.GetDB())); n != 1 {
		t.Fatal("a link without an email hides every local client from the legacy jobs")
	}
}

func TestAcceptGlobalTrafficSkipsOnlyManagedClients(t *testing.T) {
	p := newAdoptedPanel(t, true)
	for _, email := range []string{"local", "Cycle"} {
		if err := database.GetDB().Create(&xray.ClientTraffic{Email: email, Enable: true}).Error; err != nil {
			t.Fatal(err)
		}
	}
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1"}}})
	if err := (&InboundService{}).AcceptGlobalTraffic("master-a", []*xray.ClientTraffic{{Email: "Cycle", Up: 5, Down: 6}, {Email: "local", Up: 7, Down: 8}}); err != nil {
		t.Fatalf("one managed client froze the batch: %v", err)
	}
	var rows []model.ClientGlobalTraffic
	if err := database.GetDB().Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Email != "local" || rows[0].Up != 7 || rows[0].Down != 8 {
		t.Fatalf("stored cross-panel usage = %+v, want only local 7/8", rows)
	}
}

func TestRestartImageFollowsAdoptedSettings(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	p.enforce(coreNow)
	granted := `{
  "clients": [
    {
      "email": "cycle/t",
      "id": "0b6d5c2e-7c1a-4f4e-9d3b-000000000000"
    }
  ]
}`
	if raw, _ := restartImage(t, "t"); string(raw) != granted {
		t.Fatalf("a restart changes the granted users: %s", raw)
	}
	p.migratedRows("t")
	p.exec("UPDATE inbounds SET settings=json_set(settings,'$.clients',json_array())")
	for _, pairing := range []string{"enrolled", "fenced"} {
		p.exec("UPDATE replica_fence SET pairing_state=?", pairing)
		if raw, _ := restartImage(t, "t"); string(raw) != "{\n  \"clients\": []\n}" {
			t.Fatalf("%s: a restart revives a withdrawn credential: %s", pairing, raw)
		}
	}
}

// Without an adopted inbound the clients table stays the source, stale settings included.
func TestRestartImageUnchangedWithoutAdoption(t *testing.T) {
	p := newAdoptedPanel(t, true)
	if err := database.GetDB().Create(&model.Inbound{
		Tag: "local", Enable: true, Port: 8443, Protocol: model.VLESS,
		Settings: `{"decryption":"none","clients":[{"email":"a","id":"11111111-1111-4111-8111-111111111111","enable":true,"subId":"s"},{"email":"spent","id":"33333333-3333-4333-8333-333333333333","enable":true,"subId":"s2"}]}`,
	}).Error; err != nil {
		t.Fatal(err)
	}
	p.migratedRows("local")
	p.exec("UPDATE clients SET uuid='22222222-2222-4222-8222-222222222222'")
	p.exec("UPDATE client_traffics SET enable=0 WHERE email='spent'")
	want := `{
  "clients": [
    {
      "email": "a/local",
      "id": "22222222-2222-4222-8222-222222222222"
    }
  ],
  "decryption": "none"
}`
	if raw, _ := restartImage(t, "local"); string(raw) != want {
		t.Fatalf("generated settings changed: %s", raw)
	}
}

func TestRestartImageFailsWhenAdoptionIsUnreadable(t *testing.T) {
	p := newAdoptedPanel(t, true)
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{{id: "c7", email: "cycle", revision: "1", seq: "1"}}})
	p.enforce(coreNow)
	p.exec("ALTER TABLE replica_inbound RENAME TO unreadable")
	if _, err := (&XrayService{}).GetXrayConfig(); err == nil || !strings.Contains(err.Error(), "no such table: replica_inbound") {
		t.Fatalf("the build fell back to the client tables: %v", err)
	}
}
