package store_test

import (
	"context"
	"testing"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

func TestInsertEventThenExists(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{}`),
	}

	exists, err := s.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if exists {
		t.Fatal("expected event to be absent before insert")
	}

	inserted, err := s.InsertEvent(ctx, evt)
	if err != nil {
		t.Fatalf("InsertEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected first insert to succeed")
	}

	inserted, err = s.InsertEvent(ctx, evt)
	if err != nil {
		t.Fatalf("InsertEvent duplicate: %v", err)
	}
	if inserted {
		t.Fatal("expected duplicate insert to be ignored")
	}

	exists, err = s.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected event to exist after insert")
	}
}

func TestProcessEventRollsBackOnStatsFailure(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	_, err := s.Pool().Exec(ctx, `
		CREATE OR REPLACE FUNCTION fail_account_stats_insert()
		RETURNS trigger AS $$
		BEGIN
			RAISE EXCEPTION 'forced account stats failure';
		END;
		$$ LANGUAGE plpgsql;

		CREATE TRIGGER test_fail_account_stats
		BEFORE INSERT ON account_stats
		FOR EACH ROW
		EXECUTE FUNCTION fail_account_stats_insert();
	`)
	if err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	t.Cleanup(func() {
		_, _ = s.Pool().Exec(ctx, `
			DROP TRIGGER IF EXISTS test_fail_account_stats ON account_stats;
			DROP FUNCTION IF EXISTS fail_account_stats_insert();
		`)
	})

	evt := store.Event{
		EventID:     eventID,
		CallID:      callID,
		AccountID:   accountID,
		Status:      "completed",
		DurationSec: 143,
		Payload:     []byte(`{}`),
	}

	inserted, err := s.ProcessEvent(ctx, evt)
	if err == nil {
		t.Fatal("expected ProcessEvent to fail")
	}

	if inserted {
		t.Fatal("expected event not to be committed")
	}

	var eventCount int
	err = s.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	).Scan(&eventCount)
	if err != nil {
		t.Fatalf("check event: %v", err)
	}

	if eventCount != 0 {
		t.Fatalf("got %d events after rollback, want 0", eventCount)
	}

	var callCount int
	err = s.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM calls WHERE call_id = $1`,
		callID,
	).Scan(&callCount)
	if err != nil {
		t.Fatalf("check call: %v", err)
	}

	if callCount != 0 {
		t.Fatalf("got %d calls after rollback, want 0", callCount)
	}

	var statsCount int
	err = s.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM account_stats WHERE account_id = $1`,
		accountID,
	).Scan(&statsCount)
	if err != nil {
		t.Fatalf("check stats: %v", err)
	}

	if statsCount != 0 {
		t.Fatalf("got %d account stats rows after rollback, want 0", statsCount)
	}
}

func TestIncrementAccountStatsAccumulates(t *testing.T) {
	s := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	if err := s.IncrementAccountStats(ctx, accountID, 30); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}
	if err := s.IncrementAccountStats(ctx, accountID, 12); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}

	got, err := s.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("got %+v, want CallCount=2 TotalDurationSec=42", got)
	}
}

func TestUpsertCallThenMarkRecordingProcessed(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10,
		RecordingURL: "https://example.com/a.wav", Payload: []byte(`{}`),
	}
	if err := s.UpsertCall(ctx, evt); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}
	if err := s.MarkRecordingProcessed(ctx, callID); err != nil {
		t.Fatalf("MarkRecordingProcessed: %v", err)
	}

	var processed bool
	row := s.Pool().QueryRow(ctx, `SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("expected recording_processed to be true")
	}
}
