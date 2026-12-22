package service

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

func restartUsers(t *testing.T, tag string) string {
	t.Helper()
	raw, _ := restartImage(t, tag)
	return strings.Join(strings.Fields(string(raw)), "")
}

func TestRestartKeepsAGrantBesideADisabledUsageRow(t *testing.T) {
	p, ib := fencedPanel(t)
	p.exec("UPDATE client_traffics SET enable=0")
	if got := restartUsers(t, "t"); got != `{"clients":[]}` {
		t.Fatalf("fenced: a client its own quota disabled is served again: %s", got)
	}
	p.repair()
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{cycleMember("1")}})
	p.enforce(coreNow + 100)
	if got := restartUsers(t, "t"); got != `{"clients":[{"email":"cycle/t","id":"0b6d5c2e-7c1a-4f4e-9d3b-000000000000"}]}` {
		t.Fatalf("enrolled: a restart drops the granted member: %s", got)
	}
	withdrawn := cycleMember("")
	withdrawn.revision, withdrawn.denied = "2", true
	p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "3", members: []adoptedMember{withdrawn}})
	p.enforce(coreNow + 200)
	p.exec("UPDATE client_traffics SET enable=1")
	for _, pairing := range []string{"enrolled", "fenced"} {
		p.exec("UPDATE replica_fence SET pairing_state=?", pairing)
		if got := restartUsers(t, "t"); got != `{"clients":[]}` {
			t.Fatalf("%s: a restart serves a withdrawn or local client on inbound %d: %s", pairing, ib.Id, got)
		}
	}
	p.exec("ALTER TABLE replica_fence RENAME TO unreadable")
	if _, err := (&XrayService{}).GetXrayConfig(); err == nil || !strings.Contains(err.Error(), "no such table: replica_fence") {
		t.Fatalf("the build guessed who owns the inbound: %v", err)
	}
}

func TestQuotaDisableSkipsOnlyManagedUsageRows(t *testing.T) {
	for _, adopted := range []bool{true, false} {
		t.Run(fmt.Sprintf("adopted=%v", adopted), func(t *testing.T) {
			p, _ := fencedPanel(t)
			other := p.localInbound("other", 8443)
			p.createLocal("spent", other.Id)
			account := model.ClientAccount{Name: "group", Enable: true, TotalGB: 10}
			if err := database.GetDB().Create(&account).Error; err != nil {
				t.Fatal(err)
			}
			p.createLocal("child", other.Id)
			p.exec("UPDATE clients SET account_id=? WHERE email IN ('cycle','child')", account.Id)
			p.exec("UPDATE client_traffics SET total=10, up=10 WHERE email IN ('cycle','spent')")
			p.exec("UPDATE client_traffics SET up=10 WHERE email='child'")
			if adopted {
				p.repair()
			} else {
				p.exec("DELETE FROM replica_link")
				p.exec("DELETE FROM replica_inbound")
			}
			if _, _, err := (&InboundService{}).AddTraffic(nil, nil, nil); err != nil {
				t.Fatal(err)
			}
			want := "child=0/0,cycle=0/0,local=1/1,spent=0/0"
			if adopted {
				want = "child=0/0,cycle=1/1,local=1/1,spent=0/0"
			}
			var got string
			if err := database.GetDB().Raw(`SELECT group_concat(email||'='||record||'/'||usage) FROM
			 (SELECT c.email, c.enable AS record, ct.enable AS usage FROM clients c JOIN client_traffics ct ON ct.email=c.email ORDER BY c.email)`).Scan(&got).Error; err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("enable flags = %s, want %s", got, want)
			}
		})
	}
}

// A kept local client is still linked to the adopted inbound, whose settings no longer list it.
func TestTrafficJobLeavesTheAdoptedInboundAlone(t *testing.T) {
	service := &InboundService{}
	const month = int64(30 * 24 * time.Hour / time.Millisecond)
	for _, job := range []string{"delayed start", "renewal"} {
		for _, pairing := range []string{"enrolled", "fenced", "unpaired"} {
			t.Run(job+"/"+pairing, func(t *testing.T) {
				p := newAdoptedPanel(t, true)
				p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "1", members: []adoptedMember{cycleMember("1")}})
				p.enforce(coreNow)
				p.fence()
				adopted, other := p.row("t"), p.localInbound("other", 8443)
				client := model.Client{Email: "local", Enable: true, ID: localUUID, ExpiryTime: -month}
				if job == "renewal" {
					client.ExpiryTime, client.Reset = time.Now().UnixMilli()-1000, 30
				}
				if _, err := (&ClientService{}).Create(service, &ClientCreatePayload{Client: client, InboundIds: []int{adopted.Id, other.Id}}); err != nil {
					t.Fatal(err)
				}
				switch pairing {
				case "enrolled":
					p.repair()
					p.apply(adoptedPayload{inbound: "i9", tag: "t", generation: "2", members: []adoptedMember{cycleMember("1")}})
					p.enforce(coreNow + 100)
				case "unpaired":
					for _, table := range []string{"replica_link", "replica_member", "replica_inbound", "replica_fence"} {
						p.exec("DELETE FROM " + table)
					}
				}
				before := inboundRow(t, adopted.Id)
				if _, _, err := service.AddTraffic(nil, []*xray.ClientTraffic{{Email: "local", Up: 1}}, nil); err != nil {
					t.Fatal(err)
				}
				expiry := countRows(t, "SELECT expiry_time FROM client_traffics WHERE email='local'")
				if expiry <= time.Now().UnixMilli() {
					t.Fatalf("the job never moved the deadline: %d", expiry)
				}
				if got := countRows(t, "SELECT expiry_time FROM clients WHERE email='local'"); got != expiry {
					t.Errorf("client record expires at %d, its usage row at %d", got, expiry)
				}
				if raw := p.row("other").Settings; !strings.Contains(raw, fmt.Sprintf(`"expiryTime": %d`, expiry)) {
					t.Errorf("the local inbound kept the old deadline: %s", raw)
				}
				after := inboundRow(t, adopted.Id)
				if pairing != "enrolled" {
					if !strings.Contains(p.row("t").Settings, fmt.Sprintf(`"expiryTime": %d`, expiry)) {
						t.Errorf("%s: the local admin's inbound kept the old deadline: %s", pairing, after)
					}
					return
				}
				if after != before {
					t.Errorf("the job rewrote an adopted inbound:\n%s\nwas\n%s", after, before)
				}
				if got := countRows(t, "SELECT count(*)*10+(SELECT count(*) FROM clients WHERE email<>'local') FROM client_inbounds WHERE inbound_id=?", adopted.Id); got != 10 {
					t.Errorf("links*10+derived clients on the adopted inbound = %d, want only local's link", got)
				}
			})
		}
	}
}

// A deadline can only start where the client may still be served.
func TestDelayedStartWaitsForAClientLeftOnlyOnTheAdoptedInbound(t *testing.T) {
	p, ib := fencedPanel(t)
	other := p.localInbound("other", 8443)
	if _, err := (&ClientService{}).Create(&InboundService{}, &ClientCreatePayload{Client: model.Client{Email: "free", Enable: true, ID: localUUID, ExpiryTime: -5000}, InboundIds: []int{other.Id}}); err != nil {
		t.Fatal(err)
	}
	p.exec("UPDATE clients SET expiry_time=-5000 WHERE email='local'")
	p.exec("UPDATE client_traffics SET expiry_time=-5000 WHERE email='local'")
	p.repair()
	p.enforce(coreNow + 100)
	if _, _, err := (&InboundService{}).AddTraffic(nil, []*xray.ClientTraffic{{Email: "local", Up: 1}, {Email: "free", Up: 1}}, nil); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, "SELECT count(*) FROM clients c JOIN client_traffics ct ON ct.email=c.email WHERE c.email='local' AND c.expiry_time=-5000 AND ct.expiry_time=-5000 AND ct.up=1"); n != 1 {
		t.Fatalf("record and usage of the client left on inbound %d disagree: %v", ib.Id, localRows(t))
	}
	if n := countRows(t, "SELECT count(*) FROM clients c JOIN client_traffics ct ON ct.email=c.email WHERE c.email='free' AND c.expiry_time>0 AND ct.expiry_time=c.expiry_time"); n != 1 {
		t.Fatalf("the unmanaged client never started: %v", localRows(t))
	}
}

func TestDelayedStartFailsWhenAdoptionIsUnreadable(t *testing.T) {
	p, _ := fencedPanel(t)
	p.exec("UPDATE client_traffics SET expiry_time=-5000 WHERE email='local'")
	settings, rows := p.row("t").Settings, localRows(t)
	p.exec("ALTER TABLE replica_fence RENAME TO unreadable")
	_, _, err := (&InboundService{}).AddTraffic(nil, []*xray.ClientTraffic{{Email: "local", Up: 1}}, nil)
	if err == nil || !strings.Contains(err.Error(), "no such table: replica_fence") {
		t.Errorf("the job guessed who owns the inbound: %v", err)
	}
	if got := localRows(t); p.row("t").Settings != settings || !slices.Equal(got, rows) {
		t.Errorf("a failed run left changes: %v, had %v", got, rows)
	}
}
