package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

type Decision struct {
	DecisionID    string    `json:"decision_id"`
	DecidedAt     time.Time `json:"decided_at"`
	SlotAt        time.Time `json:"slot_at"`
	GridCharge    bool      `json:"grid_charge"`
	BatteryFlowKW float64   `json:"battery_flow_kw"`
	GridImportKW  float64   `json:"grid_import_kw"`
	GridExportKW  float64   `json:"grid_export_kw"`
	SOC           float64   `json:"soc"`
}
type DecisionBatch struct {
	SchemaVersion int        `json:"schema_version"`
	BatchID       string     `json:"batch_id"`
	Decisions     []Decision `json:"decisions"`
}
type AlertEvent struct {
	EventID    string            `json:"event_id"`
	Revision   string            `json:"revision"`
	RuleID     string            `json:"rule_id"`
	Labels     map[string]string `json:"labels"`
	Summary    string            `json:"summary"`
	State      string            `json:"state"`
	StartsAt   time.Time         `json:"starts_at"`
	ObservedAt time.Time         `json:"observed_at"`
	EndsAt     time.Time         `json:"ends_at"`
}
type AlertBatch struct {
	SchemaVersion int          `json:"schema_version"`
	BatchID       string       `json:"batch_id"`
	Events        []AlertEvent `json:"events"`
}
type sourceResponse struct {
	Schema       int      `json:"schema_version"`
	SourceID     string   `json:"source_id"`
	Permissions  []string `json:"permissions"`
	ReadSources  []string `json:"read_sources"`
	LastRevision string   `json:"last_alert_revision"`
}
type acknowledgement struct {
	Schema     int    `json:"schema_version"`
	BatchID    string `json:"batch_id"`
	Inserted   *int   `json:"inserted"`
	Accepted   *int   `json:"accepted"`
	Duplicates *int   `json:"duplicates"`
	Stale      *int   `json:"stale"`
	Committed  bool   `json:"committed"`
}
type pending struct {
	ID      string          `json:"id"`
	Kind    string          `json:"kind"`
	Body    json.RawMessage `json:"body"`
	Count   int             `json:"count"`
	Created time.Time       `json:"created"`
	Error   string          `json:"error,omitempty"`
}
type DeliveryStats struct {
	Pending      int        `json:"pending"`
	Quarantined  int        `json:"quarantined"`
	PayloadBytes int64      `json:"payload_bytes"`
	Unqueued     uint64     `json:"unqueued"`
	LossFirst    *time.Time `json:"loss_first,omitempty"`
	LossLast     *time.Time `json:"loss_last,omitempty"`
	LastError    string     `json:"last_error,omitempty"`
	LastCommit   *time.Time `json:"last_commit,omitempty"`
	Ready        bool       `json:"ready"`
}
type Delivery struct {
	client   *Client
	dir      string
	maxBytes int64
	mu       sync.Mutex
	db       *bolt.DB
	stats    DeliveryStats
	cancel   context.CancelFunc
	done     chan struct{}
	started  bool
	closed   bool
	ready    bool
}

var (
	pendingBucket    = []byte("pending")
	alertIndex       = []byte("alert_index")
	quarantineBucket = []byte("quarantine")
	metaBucket       = []byte("meta")
	ErrOutboxFull    = errors.New("native outbox payload budget exhausted")
)

func NewDelivery(client *Client, dir string, maxBytes int64) (*Delivery, error) {
	if client == nil || client.writerID == "" || dir == "" || maxBytes <= 0 {
		return nil, errors.New("native delivery requires source, outbox directory and explicit positive byte budget")
	}
	d := &Delivery{client: client, dir: dir, maxBytes: maxBytes}
	d.mu.Lock()
	err := d.openLocked()
	d.mu.Unlock()
	if err != nil {
		d.failure("outbox storage unavailable", false)
	}
	return d, nil
}
func (d *Delivery) openLocked() error {
	if d.closed {
		return errors.New("native outbox closed")
	}
	if d.db != nil {
		return nil
	}
	if err := os.MkdirAll(d.dir, 0700); err != nil {
		return err
	}
	if err := os.Chmod(d.dir, 0700); err != nil {
		return err
	}
	db, err := bolt.Open(filepath.Join(d.dir, "outbox.db"), 0600, &bolt.Options{Timeout: 20 * time.Millisecond})
	if err != nil {
		return err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{pendingBucket, quarantineBucket, metaBucket, alertIndex} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		m := tx.Bucket(metaBucket)
		if source := m.Get([]byte("source")); source != nil && string(source) != d.client.writerID {
			return errors.New("native outbox belongs to another source")
		}
		return m.Put([]byte("source"), []byte(d.client.writerID))
	})
	if err != nil {
		_ = db.Close()
		return err
	}
	d.db = db
	_ = db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(metaBucket).Get([]byte("health")); raw != nil {
			var saved DeliveryStats
			if json.Unmarshal(raw, &saved) == nil {
				d.stats = saved
			}
		}
		return nil
	})
	return nil
}
func newID() string {
	var v [16]byte
	if _, err := rand.Read(v[:]); err != nil {
		panic("system random source unavailable")
	}
	return fmt.Sprintf("%x", v)
}
func number(v uint64) []byte { var b [8]byte; binary.BigEndian.PutUint64(b[:], v); return b[:] }
func counter(v []byte) uint64 {
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}
func (d *Delivery) failure(reason string, loss bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stats.LastError != reason {
		slog.Warn("native delivery needs attention", "reason", reason)
	}
	d.stats.LastError = reason
	if loss {
		now := time.Now().UTC()
		d.stats.Unqueued++
		if d.stats.LossFirst == nil {
			d.stats.LossFirst = &now
		}
		d.stats.LossLast = &now
	}
	if d.db != nil {
		raw, _ := json.Marshal(d.stats)
		_ = d.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(metaBucket).Put([]byte("health"), raw) })
	}
}
func (d *Delivery) QueueDecision(value Decision) error {
	if value.DecisionID == "" {
		value.DecisionID = newID()
	}
	if value.DecidedAt.IsZero() {
		value.DecidedAt = time.Now().UTC()
	}
	batch := DecisionBatch{1, newID(), []Decision{value}}
	raw, err := json.Marshal(batch)
	if err != nil {
		d.failure("invalid decision audit", true)
		return errors.New("invalid decision audit")
	}
	return d.enqueue(pending{ID: batch.BatchID, Kind: "decisions", Body: raw, Count: 1, Created: time.Now().UTC()}, nil)
}
func (d *Delivery) QueueAlerts(events []AlertEvent, state json.RawMessage) error {
	if len(events) == 0 && state == nil {
		return nil
	}
	if len(events) > 100 {
		return errors.New("native alert batch too large")
	}
	for i := range events {
		if events[i].EventID == "" {
			events[i].EventID = newID()
		}
		events[i].Revision = "00000000000000000000"
	}
	batch := AlertBatch{1, newID(), events}
	raw, err := json.Marshal(batch)
	if err != nil {
		return errors.New("invalid alert event")
	}
	if len(raw) > 1<<20 {
		return errors.New("native alert batch too large")
	}
	item := pending{ID: batch.BatchID, Kind: "alerts", Body: raw, Count: len(events), Created: time.Now().UTC()}
	if len(events) == 0 {
		item.ID = ""
	}
	return d.enqueue(item, state)
}
func (d *Delivery) enqueue(item pending, state json.RawMessage) error {
	d.mu.Lock()
	err := d.openLocked()
	if err == nil {
		err = d.db.Update(func(tx *bolt.Tx) error {
			var used int64
			for _, name := range [][]byte{pendingBucket, quarantineBucket} {
				if err := tx.Bucket(name).ForEach(func(_, v []byte) error { used += int64(len(v)); return nil }); err != nil {
					return err
				}
			}
			raw, err := json.Marshal(item)
			if err != nil {
				return err
			}
			if item.ID != "" {
				if used+int64(len(raw)) > d.maxBytes {
					return ErrOutboxFull
				}
				bucket := tx.Bucket(pendingBucket)
				seq, err := bucket.NextSequence()
				if err != nil {
					return err
				}
				if err := bucket.Put(number(seq), raw); err != nil {
					return err
				}
				if item.Kind == "alerts" {
					if err := tx.Bucket(alertIndex).Put(number(seq), []byte{1}); err != nil {
						return err
					}
				}
			}
			if state != nil {
				return tx.Bucket(metaBucket).Put([]byte("notifier_state"), state)
			}
			return nil
		})
	}
	d.mu.Unlock()
	if err != nil {
		d.failure("native event was not persisted", true)
		return fmt.Errorf("native outbox enqueue: %w", err)
	}
	return nil
}
func (d *Delivery) NotifierState() (json.RawMessage, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.openLocked(); err != nil {
		return nil, err
	}
	var state []byte
	err := d.db.View(func(tx *bolt.Tx) error {
		state = append([]byte(nil), tx.Bucket(metaBucket).Get([]byte("notifier_state"))...)
		return nil
	})
	return state, err
}
func (d *Delivery) Start(parent context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.started || d.closed {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	d.cancel = cancel
	d.done = make(chan struct{})
	d.started = true
	go func() { defer close(d.done); d.run(ctx) }()
}
func (d *Delivery) Close() {
	d.mu.Lock()
	d.closed = true
	cancel, done := d.cancel, d.done
	d.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	if d.db != nil {
		_ = d.db.Close()
		d.db = nil
	}
}
func (d *Delivery) Stats() DeliveryStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.stats
	s.Ready = d.ready
	if d.db != nil {
		_ = d.db.View(func(tx *bolt.Tx) error {
			for _, name := range [][]byte{pendingBucket, quarantineBucket} {
				if err := tx.Bucket(name).ForEach(func(_, v []byte) error {
					if string(name) == "pending" {
						s.Pending++
					} else {
						s.Quarantined++
					}
					s.PayloadBytes += int64(len(v))
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return s
}
func (d *Delivery) recover(ctx context.Context) error {
	raw, err := d.client.request(ctx, "GET", "/api/v1/source", nil, 1<<20)
	if err != nil {
		return err
	}
	var src sourceResponse
	if json.Unmarshal(raw, &src) != nil || src.Schema != 1 || src.SourceID != d.client.writerID {
		return errors.New("native writer identity mismatch")
	}
	for _, need := range []string{"source:read", "states:read", "decisions:write", "alerts:write"} {
		ok := false
		for _, p := range src.Permissions {
			ok = ok || p == need
		}
		if !ok {
			return errors.New("native writer permissions missing")
		}
	}
	allowed := false
	for _, s := range src.ReadSources {
		allowed = allowed || s == d.client.sourceID
	}
	if !allowed {
		return errors.New("native history source permission missing")
	}
	high, err := strconv.ParseUint(src.LastRevision, 10, 64)
	if err != nil {
		return errors.New("invalid native revision high-water mark")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.openLocked(); err != nil {
		return err
	}
	err = d.db.Update(func(tx *bolt.Tx) error {
		m := tx.Bucket(metaBucket)
		local := counter(m.Get([]byte("revision")))
		if high > local {
			local = high
		}
		return m.Put([]byte("revision"), number(local))
	})
	d.ready = err == nil
	return err
}
func (d *Delivery) next() (key []byte, item pending, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err = d.openLocked(); err != nil {
		return
	}
	err = d.db.Update(func(tx *bolt.Tx) error {
		k, v := tx.Bucket(pendingBucket).Cursor().First()
		if alertKey, _ := tx.Bucket(alertIndex).Cursor().First(); alertKey != nil {
			k = alertKey
			v = tx.Bucket(pendingBucket).Get(k)
		}
		if k == nil {
			return nil
		}
		key = append([]byte(nil), k...)
		if err := json.Unmarshal(v, &item); err != nil {
			return err
		}
		if item.Kind == "alerts" {
			var batch AlertBatch
			if err := json.Unmarshal(item.Body, &batch); err != nil {
				return err
			}
			m := tx.Bucket(metaBucket)
			revision := counter(m.Get([]byte("revision")))
			changed := false
			for i := range batch.Events {
				if batch.Events[i].Revision == "00000000000000000000" {
					if revision == math.MaxUint64 {
						return errors.New("native alert revision exhausted")
					}
					revision++
					batch.Events[i].Revision = strconv.FormatUint(revision, 10)
					changed = true
				}
			}
			if changed {
				body, err := json.Marshal(batch)
				if err != nil {
					return err
				}
				item.Body = body
				raw, err := json.Marshal(item)
				if err != nil {
					return err
				}
				if err = tx.Bucket(pendingBucket).Put(key, raw); err != nil {
					return err
				}
				return m.Put([]byte("revision"), number(revision))
			}
		}
		return nil
	})
	return
}
func (d *Delivery) finish(key []byte, item pending, reason string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	updated := d.stats
	if reason == "" {
		now := time.Now().UTC()
		updated.LastCommit = &now
	}
	err := d.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(pendingBucket)
		var actual pending
		if err := json.Unmarshal(bucket.Get(key), &actual); err != nil {
			return err
		}
		if actual.ID != item.ID || string(actual.Body) != string(item.Body) {
			return errors.New("native ACK does not match queued payload")
		}
		if reason != "" {
			item.Error = reason
			raw, err := json.Marshal(item)
			if err != nil {
				return err
			}
			if err := tx.Bucket(quarantineBucket).Put([]byte(item.ID), raw); err != nil {
				return err
			}
		}
		if err := tx.Bucket(alertIndex).Delete(key); err != nil {
			return err
		}
		if reason == "" {
			raw, err := json.Marshal(updated)
			if err != nil {
				return err
			}
			if err := tx.Bucket(metaBucket).Put([]byte("health"), raw); err != nil {
				return err
			}
		}
		return bucket.Delete(key)
	})
	if err == nil {
		d.stats = updated
	}
	return err
}
func checkAck(raw []byte, item pending) error {
	var ack acknowledgement
	if json.Unmarshal(raw, &ack) != nil || ack.Schema != 1 || ack.BatchID != item.ID || !ack.Committed {
		return errors.New("invalid native commit acknowledgement")
	}
	values := []*int{ack.Inserted, ack.Duplicates}
	if item.Kind == "alerts" {
		values = []*int{ack.Accepted, ack.Duplicates, ack.Stale}
	}
	total := 0
	for _, v := range values {
		if v == nil || *v < 0 || *v > item.Count {
			return errors.New("invalid native acknowledgement counts")
		}
		total += *v
	}
	if total != item.Count {
		return errors.New("native acknowledgement count mismatch")
	}
	return nil
}
func (d *Delivery) send(ctx context.Context, key []byte, item pending) error {
	path := "/api/v1/energy/decisions"
	if item.Kind == "alerts" {
		path = "/api/v1/alerts/events"
	}
	raw, err := d.client.request(ctx, "POST", path, item.Body, 1<<20)
	if err != nil {
		var api *APIError
		if errors.As(err, &api) && (api.Status == 400 || api.Status == 409 || api.Status == 413 || api.Status == 422) {
			if qerr := d.finish(key, item, api.Error()); qerr != nil {
				return qerr
			}
			d.failure("native payload quarantined", false)
			return nil
		}
		return err
	}
	if err = checkAck(raw, item); err != nil {
		return err
	}
	if err = d.finish(key, item, ""); err != nil {
		return err
	}
	return nil
}
func (d *Delivery) run(ctx context.Context) {
	attempt := 0
	for ctx.Err() == nil {
		delay := time.Second
		d.mu.Lock()
		ready := d.ready
		d.mu.Unlock()
		var err error
		if !ready {
			err = d.recover(ctx)
		}
		if err == nil {
			var key []byte
			var item pending
			key, item, err = d.next()
			if err == nil && key != nil {
				err = d.send(ctx, key, item)
				if err == nil {
					attempt = 0
					continue
				}
			}
		}
		if err != nil {
			attempt++
			d.failure(err.Error(), false)
			delay = time.Duration(1<<min(attempt, 6)) * time.Second
			var api *APIError
			if errors.As(err, &api) {
				if api.Status == 401 || api.Status == 403 {
					d.mu.Lock()
					d.ready = false
					d.mu.Unlock()
					delay = time.Minute
				}
				delay = max(delay, api.RetryAfter)
			}
		}
		timer := time.NewTimer(delay + time.Duration(mathrand.Float64()*float64(delay)/5))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

type Status struct {
	Delivery DeliveryStats       `json:"delivery"`
	History  map[string]Coverage `json:"history"`
}
