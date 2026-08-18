package ingest_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	var n int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}
}

func TestConcurrentDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	body := eventJSON(eventID, callID, accountID)

	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			resp := post(t, srv.URL+"/webhooks/calls", body)
			if resp.StatusCode != http.StatusOK {
				t.Errorf("got %d, want 200", resp.StatusCode)
			}
		}()
	}

	wg.Wait()

	ctx := context.Background()

	var eventCount int
	err := st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	).Scan(&eventCount)
	if err != nil {
		t.Fatalf("scan event count: %v", err)
	}

	if eventCount != 1 {
		t.Fatalf("stored %d copies of %s, want 1", eventCount, eventID)
	}

	var callCount int
	err = st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM calls WHERE call_id = $1`,
		callID,
	).Scan(&callCount)
	if err != nil {
		t.Fatalf("scan call count: %v", err)
	}

	if callCount != 1 {
		t.Fatalf("stored %d calls, want 1", callCount)
	}

	var accountCallCount int64
	var totalDuration int64

	err = st.Pool().QueryRow(
		ctx,
		`SELECT call_count, total_duration_sec
		 FROM account_stats
		 WHERE account_id = $1`,
		accountID,
	).Scan(&accountCallCount, &totalDuration)
	if err != nil {
		t.Fatalf("scan account stats: %v", err)
	}

	if accountCallCount != 1 {
		t.Fatalf("got account call count %d, want 1", accountCallCount)
	}

	if totalDuration != 143 {
		t.Fatalf("got total duration %d, want 143", totalDuration)
	}
}

func TestRecordingProcessingContinuesAfterWebhookReturns(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := eventJSON(eventID, callID, accountID)
	body = strings.Replace(
		body,
		`"recording_url":""`,
		`"recording_url":"https://example.com/recording.wav"`,
		1,
	)

	resp := post(t, srv.URL+"/webhooks/calls", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	time.Sleep(2 * time.Second)

	var processed bool
	err := st.Pool().QueryRow(
		context.Background(),
		`SELECT recording_processed
		 FROM calls
		 WHERE call_id = $1`,
		callID,
	).Scan(&processed)
	if err != nil {
		t.Fatalf("check recording status: %v", err)
	}

	if !processed {
		t.Fatal("expected recording to be processed after webhook returned")
	}
}
