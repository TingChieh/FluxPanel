package xray

import (
	"slices"
	"strings"
	"testing"

	statsService "github.com/xtls/xray-core/app/stats/command"
)

// A client online on two inbounds shows up under two core names; online state and
// the IP limit work per panel email, so it must come back as one user with every IP.
func TestGetOnlineUsersMergesInboundIdentitiesPerEmail(t *testing.T) {
	api := startFakeStatsServer(t, &fakeStatsServer{
		rounds: [][]*statsService.Stat{{}},
		users: []*statsService.UserStat{
			{Email: InboundIdentity("alice", "inbound-20001"), Ips: []*statsService.OnlineIPEntry{{Ip: "1.1.1.1", LastSeen: 100}, {Ip: "2.2.2.2", LastSeen: 150}}},
			{Email: InboundIdentity("alice", "inbound-20002"), Ips: []*statsService.OnlineIPEntry{{Ip: "1.1.1.1", LastSeen: 200}}},
			{Email: InboundIdentity("bob", "inbound-20001"), Ips: []*statsService.OnlineIPEntry{{Ip: "3.3.3.3", LastSeen: 90}}},
		},
	})

	users, err := api.GetOnlineUsers()
	if err != nil {
		t.Fatalf("GetOnlineUsers: %v", err)
	}
	slices.SortFunc(users, func(a, b OnlineUser) int { return strings.Compare(a.Email, b.Email) })
	want := []OnlineUser{
		{Email: "alice", IPs: []OnlineIP{{IP: "1.1.1.1", LastSeen: 200}, {IP: "2.2.2.2", LastSeen: 150}}},
		{Email: "bob", IPs: []OnlineIP{{IP: "3.3.3.3", LastSeen: 90}}},
	}
	if len(users) != len(want) {
		t.Fatalf("got %d users %+v, want %+v", len(users), users, want)
	}
	for i := range want {
		got := users[i]
		slices.SortFunc(got.IPs, func(a, b OnlineIP) int { return strings.Compare(a.IP, b.IP) })
		if got.Email != want[i].Email || !slices.Equal(got.IPs, want[i].IPs) {
			t.Fatalf("user %d = %+v, want %+v", i, got, want[i])
		}
	}
}
