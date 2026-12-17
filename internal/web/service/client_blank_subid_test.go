package service

import (
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database/model"
)

// An imported inbound may carry a client without a subId. The first edit issues one, but an
// edit limited to other inbounds leaves that entry blank, and saving the inbound wiped the subId.
func TestIssuedSubIDSurvivesSavingAnInboundWithABlankEntry(t *testing.T) {
	setupConflictDB(t)
	const email = "imported-blank-sub"
	clientSvc, inboundSvc := &ClientService{}, &InboundService{}
	add := func(tag string, port int, clients string) *model.Inbound {
		t.Helper()
		ib, _, err := inboundSvc.AddInbound(&model.Inbound{
			Tag: tag, Port: port, Protocol: model.VLESS, Enable: true, StreamSettings: `{"network":"tcp"}`,
			Settings: `{"decryption":"none","clients":[` + clients + `]}`,
		})
		if err != nil {
			t.Fatalf("add %s: %v", tag, err)
		}
		return ib
	}
	storedSubID := func() string {
		t.Helper()
		rec, err := clientSvc.GetRecordByEmail(nil, email)
		if err != nil {
			t.Fatalf("read client record: %v", err)
		}
		return rec.SubID
	}

	imported := add("imported", 41001, `{"id":"11111111-1111-4111-8111-111111111101","email":"`+email+`","subId":"","enable":true}`)
	other := add("other", 41002, "")
	if _, err := clientSvc.UpdateByEmailJSON(inboundSvc, email, []byte(`{"comment":"renewed"}`), other.Id); err != nil {
		t.Fatalf("edit limited to the other inbound: %v", err)
	}
	issued := storedSubID()
	if issued == "" {
		t.Fatal("the edit issued no subId")
	}

	imported.Remark = "renamed"
	if _, _, err := inboundSvc.UpdateInbound(imported); err != nil {
		t.Fatalf("save the imported inbound: %v", err)
	}
	if got := storedSubID(); got != issued {
		t.Fatalf("saving the imported inbound changed subId %q to %q", issued, got)
	}
}
