package telemetry

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fixtureAPI struct {
	mu     sync.Mutex
	mode   string
	bodies [][]byte
}

func newFixture(t *testing.T) (*Client, *fixtureAPI) {
	t.Helper()
	fixture := &fixtureAPI{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "Bearer fixture", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/source" {
			_ = json.NewEncoder(w).Encode(sourceResponse{Schema: 1, SourceID: "energy-home", Permissions: []string{"source:read", "states:read", "decisions:write", "alerts:write"}, ReadSources: []string{"ha-home"}, LastRevision: "9007199254740993"})
			return
		}
		var body json.RawMessage
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		fixture.mu.Lock()
		fixture.bodies = append(fixture.bodies, append([]byte(nil), body...))
		mode := fixture.mode
		fixture.mu.Unlock()
		if mode == "auth" {
			w.WriteHeader(401)
			return
		}
		if mode == "reject" {
			w.WriteHeader(422)
			return
		}
		if mode == "lost" {
			w.WriteHeader(503)
			return
		}
		var envelope struct {
			BatchID   string       `json:"batch_id"`
			Decisions []Decision   `json:"decisions"`
			Events    []AlertEvent `json:"events"`
		}
		require.NoError(t, json.Unmarshal(body, &envelope))
		identity := envelope.BatchID
		if mode == "wrong" {
			identity = "other"
		}
		ack := map[string]any{"schema_version": 1, "batch_id": identity, "committed": true, "duplicates": 0}
		if r.URL.Path == "/api/v1/alerts/events" {
			ack["accepted"] = len(envelope.Events)
			ack["stale"] = 0
			for _, event := range envelope.Events {
				require.NotEmpty(t, event.Revision)
				require.NotEmpty(t, event.EventID)
			}
		} else {
			require.Equal(t, "/api/v1/energy/decisions", r.URL.Path)
			ack["inserted"] = len(envelope.Decisions)
		}
		_ = json.NewEncoder(w).Encode(ack)
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{URL: server.URL, Token: "fixture", SourceID: "ha-home", WriterSourceID: "energy-home", AllowPlainHTTP: true})
	require.NoError(t, err)
	return client, fixture
}
func fixtureDecision() Decision {
	now := time.Now().UTC()
	return Decision{DecidedAt: now, SlotAt: now.Truncate(30 * time.Minute), SOC: .39, BatteryFlowKW: -1}
}
func fixtureEvent() AlertEvent {
	now := time.Now().UTC()
	return AlertEvent{RuleID: "EnergyOptimiserGridCharge", Labels: map[string]string{"alertname": "EnergyOptimiserGridCharge", "site": "home", "severity": "warning", "source": "energy_optimiser"}, Summary: "Grid charging observed.", State: "firing", StartsAt: now, ObservedAt: now, EndsAt: now.Add(15 * time.Minute)}
}
func TestDecisionAckLossRestartAndExactCommit(t *testing.T) {
	client, api := newFixture(t)
	dir := t.TempDir()
	d, err := NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	require.NoError(t, d.QueueDecision(fixtureDecision()))
	require.Empty(t, api.bodies)
	key, item, err := d.next()
	require.NoError(t, err)
	api.mode = "lost"
	require.Error(t, d.send(context.Background(), key, item))
	d.Close()
	d, err = NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	defer d.Close()
	key, replay, err := d.next()
	require.NoError(t, err)
	require.Equal(t, item.ID, replay.ID)
	require.Equal(t, []byte(item.Body), []byte(replay.Body))
	api.mode = "wrong"
	require.Error(t, d.send(context.Background(), key, replay))
	require.Equal(t, 1, d.Stats().Pending)
	api.mode = ""
	require.NoError(t, d.send(context.Background(), key, replay))
	require.Zero(t, d.Stats().Pending)
}
func TestAlertRevisionRecoveryIsExactAndLifecycleStateAtomic(t *testing.T) {
	client, _ := newFixture(t)
	dir := t.TempDir()
	d, err := NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	require.NoError(t, d.QueueAlerts([]AlertEvent{fixtureEvent()}, json.RawMessage(`{"episode":"preserved"}`)))
	require.NoError(t, d.recover(context.Background()))
	_, first, err := d.next()
	require.NoError(t, err)
	var batch AlertBatch
	require.NoError(t, json.Unmarshal(first.Body, &batch))
	require.Equal(t, "9007199254740994", batch.Events[0].Revision)
	d.Close()
	d, err = NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	defer d.Close()
	require.NoError(t, d.recover(context.Background()))
	_, replay, err := d.next()
	require.NoError(t, err)
	require.Equal(t, []byte(first.Body), []byte(replay.Body))
	state, err := d.NotifierState()
	require.NoError(t, err)
	require.JSONEq(t, `{"episode":"preserved"}`, string(state))
	require.NoError(t, d.QueueAlerts([]AlertEvent{fixtureEvent()}, nil))
	require.NoError(t, d.finish(number(1), replay, ""))
	_, next, err := d.next()
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(next.Body, &batch))
	require.Equal(t, "9007199254740995", batch.Events[0].Revision)
}
func TestQueueFullAndQuarantineRetainEvidenceAcrossRestart(t *testing.T) {
	client, api := newFixture(t)
	dir := t.TempDir()
	d, err := NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	require.NoError(t, d.QueueDecision(fixtureDecision()))
	key, item, err := d.next()
	require.NoError(t, err)
	api.mode = "reject"
	require.NoError(t, d.send(context.Background(), key, item))
	require.Equal(t, 1, d.Stats().Quarantined)
	d.maxBytes = 1
	require.ErrorIs(t, d.QueueDecision(fixtureDecision()), ErrOutboxFull)
	require.EqualValues(t, 1, d.Stats().Unqueued)
	d.Close()
	d, err = NewDelivery(client, dir, 1<<20)
	require.NoError(t, err)
	defer d.Close()
	require.Equal(t, 1, d.Stats().Quarantined)
	require.EqualValues(t, 1, d.Stats().Unqueued)
	require.NotNil(t, d.Stats().LossFirst)
}
func TestAuthenticationFailurePreservesQueuedEvent(t *testing.T) {
	client, api := newFixture(t)
	d, err := NewDelivery(client, t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer d.Close()
	require.NoError(t, d.QueueDecision(fixtureDecision()))
	key, item, err := d.next()
	require.NoError(t, err)
	api.mode = "auth"
	require.Error(t, d.send(context.Background(), key, item))
	require.Equal(t, 1, d.Stats().Pending)
	require.Zero(t, d.Stats().Quarantined)
}
func TestDistinctTicksInSameSlotHaveDistinctIDs(t *testing.T) {
	client, _ := newFixture(t)
	d, err := NewDelivery(client, t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer d.Close()
	value := fixtureDecision()
	require.NoError(t, d.QueueDecision(value))
	require.NoError(t, d.QueueDecision(value))
	key, first, err := d.next()
	require.NoError(t, err)
	require.NoError(t, d.finish(key, first, ""))
	_, second, err := d.next()
	require.NoError(t, err)
	var a, b DecisionBatch
	require.NoError(t, json.Unmarshal(first.Body, &a))
	require.NoError(t, json.Unmarshal(second.Body, &b))
	require.NotEqual(t, a.Decisions[0].DecisionID, b.Decisions[0].DecisionID)
	require.Equal(t, a.Decisions[0].SlotAt, b.Decisions[0].SlotAt)
}

func TestCloseAndStartRaceRetainsQueue(t *testing.T) {
	client, _ := newFixture(t)
	for range 20 {
		d, err := NewDelivery(client, t.TempDir(), 1<<20)
		require.NoError(t, err)
		require.NoError(t, d.QueueDecision(fixtureDecision()))
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); d.Start(context.Background()) }()
		go func() { defer wg.Done(); d.Close() }()
		wg.Wait()
		require.Error(t, d.QueueDecision(fixtureDecision()))
	}
}
func TestAlertPriorityDoesNotReorderAlertEvents(t *testing.T) {
	client, _ := newFixture(t)
	d, err := NewDelivery(client, t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer d.Close()
	require.NoError(t, d.QueueDecision(fixtureDecision()))
	require.NoError(t, d.QueueAlerts([]AlertEvent{fixtureEvent()}, nil))
	require.NoError(t, d.QueueAlerts([]AlertEvent{fixtureEvent()}, nil))
	key, first, err := d.next()
	require.NoError(t, err)
	require.Equal(t, "alerts", first.Kind)
	require.NoError(t, d.finish(key, first, ""))
	key, second, err := d.next()
	require.NoError(t, err)
	require.Equal(t, "alerts", second.Kind)
	require.NoError(t, d.finish(key, second, ""))
	_, third, err := d.next()
	require.NoError(t, err)
	require.Equal(t, "decisions", third.Kind)
}

func TestEmptyForecastIsNotAnUnqueuedLoss(t *testing.T) {
	client, _ := newFixture(t)
	d, err := NewDelivery(client, t.TempDir(), 1)
	require.NoError(t, err)
	d.Close()
	require.NoError(t, d.QueueAlerts(nil, nil))
	require.Zero(t, d.Stats().Unqueued)
}
