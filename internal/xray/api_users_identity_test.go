package xray

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/xtls/xray-core/app/proxyman/command"
	"google.golang.org/grpc"
)

// fakeHandlerServer records the user name of every AlterInbound add or remove.
type fakeHandlerServer struct {
	command.UnimplementedHandlerServiceServer
	mu  sync.Mutex
	ops []string
}

func (f *fakeHandlerServer) AlterInbound(_ context.Context, req *command.AlterInboundRequest) (*command.AlterInboundResponse, error) {
	inst, err := req.GetOperation().GetInstance()
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch op := inst.(type) {
	case *command.AddUserOperation:
		f.ops = append(f.ops, "add "+req.GetTag()+" "+op.GetUser().GetEmail())
	case *command.RemoveUserOperation:
		f.ops = append(f.ops, "remove "+req.GetTag()+" "+op.GetEmail())
	}
	return &command.AlterInboundResponse{}, nil
}

func startFakeHandler(t *testing.T) (*XrayAPI, *fakeHandlerServer) {
	t.Helper()
	fake := &fakeHandlerServer{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	command.RegisterHandlerServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	api := &XrayAPI{}
	if err := api.Init(lis.Addr().(*net.TCPAddr).Port); err != nil {
		t.Fatalf("api init: %v", err)
	}
	t.Cleanup(api.Close)
	return api, fake
}

// Every hot add or remove must use the per-inbound name the generated config gives
// the client, or the core keeps a stale user or rejects the removal as unknown.
func TestAddRemoveUserUseInboundIdentity(t *testing.T) {
	api, fake := startFakeHandler(t)

	user := map[string]any{"email": "alice", "id": "a3482e88-686a-4a58-8126-99c9df64b7bf"}
	if err := api.AddUser("vless", "inbound-20001", user); err != nil {
		t.Fatalf("AddUser: %v", err)
	}
	if err := api.RemoveUser("inbound-20001", "alice"); err != nil {
		t.Fatalf("RemoveUser: %v", err)
	}
	// The hot diff hands back names read from the generated config, already suffixed.
	if err := api.RemoveUser("inbound-20002", "alice/inbound-20002"); err != nil {
		t.Fatalf("RemoveUser (suffixed): %v", err)
	}

	want := []string{
		"add inbound-20001 alice/inbound-20001",
		"remove inbound-20001 alice/inbound-20001",
		"remove inbound-20002 alice/inbound-20002",
	}
	if len(fake.ops) != len(want) {
		t.Fatalf("core saw %q, want %q", fake.ops, want)
	}
	for i := range want {
		if fake.ops[i] != want[i] {
			t.Fatalf("core saw %q, want %q", fake.ops, want)
		}
	}
	if user["email"] != "alice" {
		t.Fatalf("AddUser rewrote the caller's map: email = %v", user["email"])
	}
}
