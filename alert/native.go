package alert

import (
	"context"
	"encoding/json"
	"energy-optimiser/telemetry"
	"errors"
)

type alertSender interface {
	Send(context.Context, []Alert) error
}
type nativeSender struct{ delivery *telemetry.Delivery }

func (n *nativeSender) Send(ctx context.Context, alerts []Alert) error {
	return n.sendState(ctx, alerts, nil)
}
func (n *nativeSender) sendState(_ context.Context, alerts []Alert, state json.RawMessage) error {
	if n.delivery == nil {
		return errors.New("native alert outbox unavailable")
	}
	events := make([]telemetry.AlertEvent, 0, len(alerts))
	for _, a := range alerts {
		events = append(events, telemetry.AlertEvent{RuleID: a.Labels["alertname"], Labels: a.Labels, Summary: a.Annotations["summary"], State: a.State, StartsAt: a.StartsAt, ObservedAt: a.ObservedAt, EndsAt: a.EndsAt})
	}
	return n.delivery.QueueAlerts(events, state)
}

type persistedLifecycle struct {
	Episode           *Alert `json:"episode"`
	Pending           *Alert `json:"pending"`
	StaleClearPending bool   `json:"stale_clear_pending"`
	StaleCleared      bool   `json:"stale_cleared"`
}

func (n *Notifier) restore() error {
	if n.restored {
		return nil
	}
	sender, ok := n.am.(*nativeSender)
	if !ok {
		n.restored = true
		return nil
	}
	if sender.delivery == nil {
		return errors.New("native alert outbox unavailable")
	}
	raw, err := sender.delivery.NotifierState()
	if err != nil {
		return errors.New("native alert lifecycle state unavailable")
	}
	if len(raw) > 0 {
		var saved persistedLifecycle
		if json.Unmarshal(raw, &saved) != nil {
			return errors.New("native alert lifecycle state invalid")
		}
		n.chargeEpisode = saved.Episode
		n.pendingFiring = saved.Pending
		n.staleClearPending = saved.StaleClearPending
		n.staleCleared = saved.StaleCleared
	}
	n.restored = true
	return nil
}
func (n *Notifier) commit(ctx context.Context, snapshot lifecycleSnapshot) error {
	var alerts []Alert
	if snapshot.candidate != nil {
		alerts = []Alert{*snapshot.candidate}
	}
	if sender, ok := n.am.(*nativeSender); ok {
		saved := persistedLifecycle{snapshot.nextEpisode, snapshot.nextPendingFiring, snapshot.nextStaleClearPending, snapshot.nextStaleCleared}
		raw, err := json.Marshal(saved)
		if err != nil {
			return err
		}
		if err = sender.sendState(ctx, alerts, raw); err != nil {
			return err
		}
	} else if len(alerts) > 0 {
		if err := n.am.Send(ctx, alerts); err != nil {
			return err
		}
	}
	n.applyLifecycleSnapshot(snapshot)
	return nil
}
