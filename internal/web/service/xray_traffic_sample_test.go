package service

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"
)

// trafficSampleFixture seeds one inbound and client and returns a sample builder with a check
// that reads every place a sample is booked in.
func trafficSampleFixture(t *testing.T) (*gorm.DB, func(up int64) *XrayTrafficSample, func(step string, want int64)) {
	t.Helper()
	db := initTrafficLedgerTestDB(t)
	resetTrafficWriterForTest(t)
	inbound := model.Inbound{Tag: "in-a", Protocol: model.VLESS, Enable: true, Settings: "{}"}
	if err := db.Create(&inbound).Error; err != nil {
		t.Fatal(err)
	}
	client := xray.ClientTraffic{InboundId: inbound.Id, Email: "alice", Enable: true}
	if err := db.Create(&client).Error; err != nil {
		t.Fatal(err)
	}

	// No core runs in these tests, so the landing can only come from the sample itself.
	collectedAt := time.Now().Add(-2 * time.Hour)
	landings := xray.NewLandingResolver(&xray.Config{
		OutboundConfigs: []byte(`[{"tag":"direct","protocol":"freedom"},{"tag":"to-exit-a","protocol":"vless"}]`),
		RouterConfig:    []byte(`{"rules":[{"type":"field","inboundTag":["in-a"],"outboundTag":"to-exit-a"}]}`),
	})
	sample := func(up int64) *XrayTrafficSample {
		s, err := BeginXrayTrafficSample(landings)
		if err != nil {
			t.Fatal(err)
		}
		s.Traffics = []*xray.Traffic{{IsInbound: true, Tag: "in-a", Up: up}, {IsOutbound: true, Tag: "to-exit-a", Up: up}}
		s.Clients = []*xray.ClientTraffic{{Email: "alice", Up: up}}
		s.ClientInbounds = []*xray.ClientInboundTraffic{{Email: "alice", InboundTag: "in-a", Up: up}}
		s.CollectedAt = collectedAt
		return s
	}
	assertBooked := func(step string, want int64) {
		t.Helper()
		var inboundUp, clientUp, outboundUp int64
		for _, q := range []struct {
			into       *int64
			table, key string
			value      any
		}{
			{&inboundUp, "inbounds", "tag", "in-a"},
			{&clientUp, "client_traffics", "email", "alice"},
			{&outboundUp, "outbound_traffics", "tag", "to-exit-a"},
		} {
			if err := db.Table(q.table).Where(q.key+" = ?", q.value).Select("COALESCE(SUM(up), 0)").Scan(q.into).Error; err != nil {
				t.Fatal(err)
			}
		}
		if got := [3]int64{inboundUp, clientUp, outboundUp}; got != [3]int64{want, want, want} {
			t.Fatalf("%s: inbound/client/outbound up = %v, want %d each", step, got, want)
		}
		wantLedger := map[TrafficLedgerKey]TrafficDelta{}
		if want > 0 {
			key := TrafficLedgerKey{HourBucket: collectedAt.UTC().Truncate(time.Hour).Unix(), Email: "alice", LandingTag: "to-exit-a"}
			wantLedger[key] = TrafficDelta{Up: want}
		}
		if got := SnapshotPendingTraffic(); !maps.Equal(got, wantLedger) {
			t.Fatalf("%s: ledger = %v, want %v", step, got, wantLedger)
		}
	}
	return db, sample, assertBooked
}

func TestXrayTrafficSampleSurvivesFullQueueAndWriterRestart(t *testing.T) {
	_, newSample, assertBooked := trafficSampleFixture(t)
	svc := &InboundService{}
	StartTrafficWriter()
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- submitTrafficWrite(func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	waitTrafficWriterSignal(t, entered, "writer did not pick up the blocking request")
	twMu.Lock()
	for len(twBgQueue) < cap(twBgQueue) {
		twBgQueue <- &trafficWriteRequest{apply: func() error { return nil }, done: make(chan error, 1)}
	}
	twMu.Unlock()

	sample := newSample(19)
	if _, _, err := svc.AddXrayTrafficSample(sample); err == nil || !strings.Contains(err.Error(), "traffic writer queue full") {
		t.Fatalf("saturated writer returned %v, want queue full", err)
	}
	assertBooked("refused by a full queue", 0)
	unblock()
	if err := waitTrafficWriterErr(t, writeDone); err != nil {
		t.Fatal(err)
	}
	StopTrafficWriter()
	StartTrafficWriter()
	if _, _, err := svc.AddXrayTrafficSample(sample); err != nil {
		t.Fatal(err)
	}
	assertBooked("retried", 19)

	// The writer can stop between the commit and its answer, and building a config runs the
	// maintenance path before the poller gets to repeat the sample.
	StopTrafficWriter()
	StartTrafficWriter()
	if _, _, err := svc.AddTraffic(nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.AddXrayTrafficSample(sample); err != nil {
		t.Fatal(err)
	}
	assertBooked("repeated after a lost answer", 19)
	if _, _, err := svc.AddXrayTrafficSample(newSample(19)); err != nil {
		t.Fatal(err)
	}
	assertBooked("next sample", 38)
}

// lostCommitPool commits and then reports a failure, like a driver error after the write landed.
type lostCommitPool struct{ *sql.DB }

type lostCommitTx struct{ *sql.Tx }

func (p lostCommitPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, opts)
	return &lostCommitTx{tx}, err
}

func (tx *lostCommitTx) Commit() error {
	return errors.Join(tx.Tx.Commit(), errors.New("commit response lost"))
}

func TestXrayTrafficSampleBooksOnceWhenTheCommitResponseIsLost(t *testing.T) {
	db, newSample, assertBooked := trafficSampleFixture(t)
	svc := &InboundService{}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool := db.Statement.ConnPool
	db.Statement.ConnPool = lostCommitPool{sqlDB}
	sample := newSample(19)
	_, _, err = svc.AddXrayTrafficSample(sample)
	db.Statement.ConnPool = pool
	if err == nil || err.Error() != "commit response lost" {
		t.Fatalf("first attempt returned %v, want the lost commit response", err)
	}

	if _, _, err := svc.AddXrayTrafficSample(sample); err != nil {
		t.Fatal(err)
	}
	assertBooked("repeated", 19)
}
