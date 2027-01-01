package actuator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"
)

const (
	selectDomain = "select"

	// fullSOC is the battery percentage at which a "charge to full" request is done.
	// The inverters end the charge by themselves while the reading still says 99 (seen 2027-01-01).
	fullSOC = 99.0
	// lowBelow / lowUntil make the inverter count the battery as low until it is full.
	// The inverter refuses 99 for the lower one; 90 is measured to work.
	lowBelow = 90.0
	lowUntil = 100.0
	// blindAmps is the per-unit current allowed while the house load per leg is
	// unknown: low enough to be harmless on top of any load the service can carry.
	blindAmps = 5.0
	// raiseAfter / raiseStep damp increases: a lower limit applies at once, a higher
	// one only after the room has been there for raiseAfter and is worth raiseStep
	// amps. Keeps a cycling appliance from bouncing the setpoint.
	raiseAfter = 5 * time.Minute
	raiseStep  = 3.0
)

// pacer remembers whether this charge was cut by the limit, and if so since when,
// and to what, it could be raised again.
type pacer struct {
	cut   bool
	since time.Time
	room  float64
}

// RequestFull turns the "charge to full" request on or off. While it is on, the
// actuator charges from the grid at any hour, up to the per-leg limit, until the
// battery is full; the optimiser's plan is ignored. The request survives a restart.
func (a *Actuator) RequestFull(ctx context.Context, on bool) error {
	return a.submit(ctx, command{kind: cmdFull, on: on})
}

// FullRequested reports whether a "charge to full" request is being worked on.
func (a *Actuator) FullRequested() bool { return a.full.Load() }

// OnFullChange registers a callback for every change of the request. Set it
// before Start; it runs on the write-owning goroutine and must not block.
func (a *Actuator) OnFullChange(f func(on bool)) { a.onFull = f }

func (a *Actuator) setFull(on bool) {
	if a.full.Swap(on) == on {
		return
	}
	a.persist()
	if a.onFull != nil {
		a.onFull(on)
	}
}

func (a *Actuator) handleFull(on bool) error {
	if !on {
		if !a.full.Load() {
			return nil
		}
		return a.endFull("charge to full: cancelled")
	}
	if !a.mode.actuates() {
		return fmt.Errorf("charge to full refused: actuator mode is %v", a.mode)
	}
	slog.Info("actuator: charge to full requested")
	a.setFull(true)
	return a.driveFull()
}

// driveFull holds the inverter in the "charge from mains at any hour" state:
// timed charge off, the battery counted as low (only then does the mains charger run
// outside the timed windows), current at the most the breaker allows right now. It is called
// on every watchdog tick, so it also undoes foreign changes.
func (a *Actuator) driveFull() error {
	if !a.feedLive() {
		// Nothing can be read or confirmed; ask for zero and try again next tick.
		return errors.Join(errors.New("charge to full: inverter readings are stale"), a.stopCharge("charge to full: readings stale"))
	}
	if soc, err := strconv.ParseFloat(a.ha.State(a.cfg.BatterySOCEntity), 64); err == nil && soc >= fullSOC {
		return a.endFull("charge to full: battery is full")
	}
	a.commit = chargeCommitment{}
	if a.observeCharging() != ChargeOff {
		if err := a.setTimedCharge(false); err != nil {
			return fmt.Errorf("charge to full: disable timed charge: %w", err)
		}
		a.st.charging = false
		a.pause()
	}
	want := math.Min(a.kwToAmps(a.cfg.MaxChargeKW), a.cfg.MaxChargeCurrentA)
	if err := a.settleCurrent(want); err != nil {
		return fmt.Errorf("charge to full: set current: %w", err)
	}
	// What starts the charger comes LAST, once the current is known to be within the limit.
	if err := a.setLow(true); err != nil {
		return fmt.Errorf("charge to full: count the battery as low: %w", err)
	}
	return a.setPriority(a.cfg.MainsPriority)
}

// endFull stops charging, puts the house back on battery priority and hands
// control back to the plan. The request stays on if charging could not be
// stopped, so the next watchdog tick retries.
func (a *Actuator) endFull(reason string) error {
	if err := a.stopCharge(reason); err != nil {
		return err
	}
	a.setFull(false)
	return a.normalPriority()
}

// setLow makes the inverter count the battery as low until it is full, or puts the
// normal thresholds back. Values somebody else chose are left alone when putting back.
func (a *Actuator) setLow(low bool) error {
	mains, battery := a.cfg.SOCToMainsNumber, a.cfg.SOCToBatteryNumber
	if mains == "" || battery == "" {
		return nil
	}
	if low {
		// The upper one first: the lower may never be above it.
		if err := a.setPercent(battery, lowUntil); err != nil {
			return err
		}
		return a.setPercent(mains, lowBelow)
	}
	if a.isPercent(mains, lowBelow) {
		if err := a.setPercent(mains, a.cfg.NormalSOCToMains); err != nil {
			return err
		}
	}
	if a.isPercent(battery, lowUntil) {
		return a.setPercent(battery, a.cfg.NormalSOCToBattery)
	}
	return nil
}

func (a *Actuator) isPercent(entity string, want float64) bool {
	v, err := strconv.ParseFloat(a.ha.State(entity), 64)
	return err == nil && math.Abs(v-want) < 0.5
}

// setPercent writes one threshold, confirmed via read-back; a no-op if already there.
func (a *Actuator) setPercent(entity string, want float64) error {
	if a.isPercent(entity, want) {
		return nil
	}
	a.pause()
	slog.Info("actuator: battery threshold", "entity", entity, "percent", want)
	return a.writeConfirmed(fmt.Sprintf("%s=%.0f", entity, want), entity,
		func() error {
			return a.callAck(numberDomain, "set_value", map[string]any{"entity_id": entity, "value": want})
		},
		func() bool { return a.isPercent(entity, want) },
	)
}

// setPriority selects the inverter's output priority; a no-op if already there.
func (a *Actuator) setPriority(option string) error {
	e := a.cfg.OutputPrioritySelect
	if e == "" || option == "" || a.ha.State(e) == option {
		return nil
	}
	a.pause()
	slog.Info("actuator: output priority", "option", option)
	return a.writeConfirmed("output_priority="+option, e,
		func() error {
			return a.callAck(selectDomain, "select_option", map[string]any{"entity_id": e, "option": option})
		},
		func() bool { return a.ha.State(e) == option },
	)
}

// legLimit is the per-unit charge current that keeps every mains leg within
// LegLimitA. It is computed from the HOUSE load, never from the mains current:
// charging raises the mains current, so limiting on that would chase itself.
func (a *Actuator) legLimit() float64 {
	if len(a.cfg.LegLoadEntities) == 0 || a.cfg.LegLimitA <= 0 || a.cfg.LegAmpsPerAmp <= 0 {
		return math.Inf(1)
	}
	house := 0.0
	for _, e := range a.cfg.LegLoadEntities {
		v, err := strconv.ParseFloat(a.ha.State(e), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || !a.feedLive() {
			return blindAmps
		}
		house = math.Max(house, v)
	}
	return math.Max(0, math.Floor((a.cfg.LegLimitA-house)/a.cfg.LegAmpsPerAmp+1e-9))
}

// wholeAmps rounds down: the inverter stores whole amps, and a fraction it rounds
// up would read back as a setpoint above the limit.
func wholeAmps(v float64) float64 { return math.Floor(v + 1e-9) }

// pace returns the current to command now, given what is set and what is allowed:
// down at once; up freely until the first cut, after that only once the room has
// lasted (and then to the least room seen).
func (a *Actuator) pace(set, allowed float64) float64 {
	if allowed < set {
		a.raise = pacer{cut: true}
		return allowed
	}
	if allowed < set+raiseStep {
		a.raise.since = time.Time{}
		return set
	}
	if !a.raise.cut {
		return allowed
	}
	if a.raise.since.IsZero() {
		a.raise.since, a.raise.room = a.now(), allowed
	}
	a.raise.room = math.Min(a.raise.room, allowed)
	if a.now().Sub(a.raise.since) < raiseAfter {
		return set
	}
	a.raise.since = time.Time{}
	return a.raise.room
}

// settleCurrent moves the live setpoint towards want within the per-leg limit.
// It compares with the reading, not with what was last commanded, so a value
// changed elsewhere is corrected too.
func (a *Actuator) settleCurrent(want float64) error {
	allowed := wholeAmps(math.Min(want, a.legLimit()))
	set, err := strconv.ParseFloat(a.ha.State(a.cfg.MainsChargeCurrentNumber), 64)
	next := allowed
	if err == nil {
		next = round1(a.pace(set, allowed))
		if math.Abs(next-set) < adjustEpsilon {
			a.st.amps = next
			return nil
		}
	}
	slog.Info("actuator: charge current", "amps", next, "was", set, "wanted", round1(want), "leg_limit", a.legLimit())
	if err := a.setCurrent(next); err != nil {
		return err
	}
	a.st.amps = next
	a.persist()
	return nil
}
