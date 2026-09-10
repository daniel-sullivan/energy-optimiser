package alert

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"energy-optimiser/telemetry"
	"github.com/stretchr/testify/require"
)

func TestNativeLifecyclePersistsEpisodeAndResolvesAfterRestart(t *testing.T) {
	events := make(chan telemetry.AlertEvent, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		require.Equal(t, "Bearer fixture", r.Header.Get("Authorization"))
		if r.URL.Path == "/api/v1/source" {
			_, _ = w.Write([]byte(`{"schema_version":1,"source_id":"energy-home","last_alert_revision":"0","read_sources":["ha-home"],"permissions":["source:read","states:read","decisions:write","alerts:write"]}`))
			return
		}
		require.Equal(t, "/api/v1/alerts/events", r.URL.Path)
		var batch telemetry.AlertBatch
		require.NoError(t, json.NewDecoder(r.Body).Decode(&batch))
		for _, event := range batch.Events {
			events <- event
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"schema_version": 1, "batch_id": batch.BatchID, "accepted": len(batch.Events), "duplicates": 0, "stale": 0, "committed": true})
	}))
	defer server.Close()
	client, err := telemetry.New(telemetry.Config{URL: server.URL, Token: "fixture", SourceID: "ha-home", WriterSourceID: "energy-home", AllowPlainHTTP: true})
	require.NoError(t, err)
	dir := t.TempDir()
	delivery, err := telemetry.NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	notifier := testNotifier("")
	notifier.am = &nativeSender{delivery}
	at := time.Now().UTC()
	require.NoError(t, notifier.Lifecycle(context.Background(), at, ChargeStatus{State: ChargeOn, Context: &ChargeContext{InitialSOC: .3, TargetSOC: .7}}))
	require.Equal(t, 1, delivery.Stats().Pending)
	require.Empty(t, events, "notifier must not send HTTP synchronously")
	delivery.Close()
	delivery, err = telemetry.NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	defer delivery.Close()
	notifier = testNotifier("")
	notifier.am = &nativeSender{delivery}
	require.NoError(t, notifier.Lifecycle(context.Background(), at.Add(time.Minute), ChargeStatus{State: ChargeUnknown}))
	require.NoError(t, notifier.Lifecycle(context.Background(), at.Add(2*time.Minute), ChargeStatus{State: ChargeOff}))
	delivery.Start(context.Background())
	var got []telemetry.AlertEvent
	for len(got) < 3 {
		select {
		case event := <-events:
			got = append(got, event)
		case <-time.After(3 * time.Second):
			t.Fatal("durable alert delivery did not drain")
		}
	}
	for i, event := range got {
		require.Equal(t, at, event.StartsAt)
		require.Equal(t, "EnergyOptimiserGridCharge", event.RuleID)
		require.Equal(t, "home", event.Labels["site"])
		require.NotEmpty(t, event.Revision)
		if i > 0 {
			require.Equal(t, got[0].Summary, event.Summary)
		}
	}
	require.Equal(t, "firing", got[0].State)
	require.Equal(t, "firing", got[1].State)
	require.Equal(t, "resolved", got[2].State)
	require.Equal(t, at.Add(2*time.Minute), got[2].ObservedAt)
	require.Equal(t, got[2].ObservedAt, got[2].EndsAt)
}
