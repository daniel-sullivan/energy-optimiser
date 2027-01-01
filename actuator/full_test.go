package actuator

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	socEntity  = "sensor.soc"
	leg1Entity = "sensor.house_l1"
	leg2Entity = "sensor.house_l2"
	prioEntity = "select.priority"
	lowEntity  = "number.soc_to_mains"
	highEntity = "number.soc_to_battery"
)

// fullRig is an actuator with the per-leg limit and output priority configured,
// driven tick by tick on the test goroutine.
func fullRig(t *testing.T, mode Mode, dir string, leg1, leg2 float64, soc string) (*Actuator, *fakeHA, *fakeClock) {
	t.Helper()
	fake := newFakeHA()
	fake.wholeAmps = true
	seedSafeState(fake)
	fake.setState(switchEntity, switchOff)
	fake.setState(prioEntity, "SBU")
	fake.setState(socEntity, soc)
	fake.setState(lowEntity, "15")
	fake.setState(highEntity, "30")
	house(fake, leg1, leg2)
	cfg := testCfg(t)
	if dir != "" {
		cfg.StateDir = dir
	}
	cfg.MaxChargeKW = 8
	cfg.LegLimitA, cfg.LegAmpsPerAmp = 50, 0.55
	cfg.LegLoadEntities = []string{leg1Entity, leg2Entity}
	cfg.OutputPrioritySelect, cfg.MainsPriority, cfg.NormalPriority = prioEntity, "SOL", "SBU"
	cfg.BatterySOCEntity = socEntity
	cfg.SOCToMainsNumber, cfg.SOCToBatteryNumber = lowEntity, highEntity
	cfg.NormalSOCToMains, cfg.NormalSOCToBattery = 15, 30
	a, err := New(cfg, testRates(t), fake, mode)
	require.NoError(t, err)
	clock := &fakeClock{t: outWindow}
	a.now = clock.now
	fastSettle(a)
	return a, fake, clock
}

func house(f *fakeHA, l1, l2 float64) {
	f.setState(leg1Entity, strconv.FormatFloat(l1, 'f', -1, 64))
	f.setState(leg2Entity, strconv.FormatFloat(l2, 'f', -1, 64))
}

func writesTo(f *fakeHA, entity string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.entity == entity {
			n++
		}
	}
	return n
}

func TestFullChargesOutsideCheapHoursAndHandsBack(t *testing.T) {
	a, f, _ := fullRig(t, ModeLive, "", 24, 11, "10")
	var seen []bool
	a.OnFullChange(func(on bool) { seen = append(seen, on) })

	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	assert.Equal(t, "38", f.State(ampsEntity), "8 kW over two units, 24 A house leaves room")
	assert.Equal(t, "SOL", f.State(prioEntity))
	assert.Equal(t, switchOff, f.State(switchEntity))
	assert.Equal(t, prioEntity, f.calls[len(f.calls)-1].entity, "mains priority last")

	// Neither the watchdog nor a "no charge" plan stops it outside the window.
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	require.NoError(t, a.handle(command{kind: cmdPlan, plan: ChargePlan{}}))
	assert.Equal(t, "38", f.State(ampsEntity))

	f.setState(socEntity, "100")
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "0", f.State(ampsEntity))
	assert.Equal(t, "SBU", f.State(prioEntity))
	assert.False(t, a.FullRequested())
	assert.Equal(t, []bool{true, false}, seen)
}

func TestFullTakesOverARunningTimedChargeAndCanBeCancelled(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 20, 11, "40")
	clock.set(inWindow)
	require.NoError(t, a.handle(command{kind: cmdPlan, plan: ChargePlan{
		Charging: true, GridKW: 4, CurrentSOC: 0.4, TargetSOC: 0.9, BlockEnd: inWindow.Add(time.Hour)}}))
	require.Equal(t, switchOn, f.State(switchEntity))
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	assert.Equal(t, switchOff, f.State(switchEntity))
	assert.Equal(t, "SOL", f.State(prioEntity))
	require.NoError(t, a.handle(command{kind: cmdFull, on: false}))
	assert.Equal(t, "0", f.State(ampsEntity))
	assert.Equal(t, "SBU", f.State(prioEntity))
	assert.False(t, a.FullRequested())
}

// A house load that would put about 75 A on one leg if charging went on at 40 A.
func TestLegLimitKeepsTheBreakerIn(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 24, 9, "70")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	for _, l1 := range []float64{28, 42.1, 53, 52, 51.8, 52.6} {
		house(f, l1, 22)
		clock.advance(30 * time.Second)
		require.NoError(t, a.handle(command{kind: cmdWatchdog}))
		amps := f.StateFloat(ampsEntity)
		assert.LessOrEqual(t, amps*0.55, max(0, 50-l1)+1e-9, "house %v A", l1)
	}
	assert.Equal(t, "0", f.State(ampsEntity), "no room at all")

	// The room comes back: nothing for five minutes, then up to the least room seen.
	house(f, 22.5, 9)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	clock.advance(2 * time.Minute)
	house(f, 33.5, 9)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "0", f.State(ampsEntity))
	clock.advance(3 * time.Minute)
	house(f, 22.5, 9)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "30", f.State(ampsEntity))
}

func TestLegLimitIgnoresSmallRoomAndCyclingLoad(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 39, 9, "50")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	require.Equal(t, "20", f.State(ampsEntity))
	before := writesTo(f, ampsEntity)
	for i := range 40 { // a load that comes and goes every minute for 40 minutes
		house(f, []float64{39, 25}[i%2], 9)
		clock.advance(time.Minute)
		require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	}
	assert.LessOrEqual(t, writesTo(f, ampsEntity)-before, 2)
	assert.LessOrEqual(t, f.StateFloat(ampsEntity), 45.0)
}

func TestLegLimitOnPlannedCharge(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 25, 9, "40")
	clock.set(inWindow)
	plan := ChargePlan{Charging: true, GridKW: 8, CurrentSOC: 0.4, TargetSOC: 0.9, BlockEnd: inWindow.Add(2 * time.Hour)}
	require.NoError(t, a.handle(command{kind: cmdPlan, plan: plan}))
	assert.Equal(t, "38", f.State(ampsEntity))
	assert.Equal(t, switchOn, f.State(switchEntity))
	house(f, 44.5, 9)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}), "cut between plan ticks")
	assert.Equal(t, "10", f.State(ampsEntity))
	assert.Equal(t, switchOn, f.State(switchEntity))
	house(f, 25, 9)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	clock.advance(6 * time.Minute)
	require.NoError(t, a.handle(command{kind: cmdPlan, plan: plan}))
	assert.Equal(t, "38", f.State(ampsEntity), "back to the planned rate")
}

func TestLegLimitWithoutReadingsIsSmall(t *testing.T) {
	a, f, _ := fullRig(t, ModeLive, "", 20, 9, "40")
	f.setState(leg2Entity, "unavailable")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	assert.Equal(t, "5", f.State(ampsEntity))
}

func TestFullStaysRequestedWhenTheFeedDies(t *testing.T) {
	a, f, _ := fullRig(t, ModeLive, "", 20, 9, "40")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	f.freshOK = false
	require.Error(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "0", f.State(ampsEntity))
	assert.True(t, a.FullRequested())
	f.freshOK = true
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "38", f.State(ampsEntity))
}

func TestFullSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	a, _, _ := fullRig(t, ModeLive, dir, 20, 9, "40")
	require.NoError(t, a.Start(context.Background()))
	require.NoError(t, a.RequestFull(context.Background(), true))
	a.Close()

	b, f, _ := fullRig(t, ModeLive, dir, 20, 9, "40")
	require.NoError(t, b.Start(context.Background()))
	t.Cleanup(b.Close)
	assert.True(t, b.FullRequested())
	require.NoError(t, b.submit(context.Background(), command{kind: cmdWatchdog}))
	assert.Equal(t, "38", f.State(ampsEntity))
	assert.Equal(t, "SOL", f.State(prioEntity))
}

func TestFullIsRefusedInObserveMode(t *testing.T) {
	a, f, _ := fullRig(t, ModeObserve, "", 20, 9, "40")
	require.Error(t, a.handle(command{kind: cmdFull, on: true}))
	assert.False(t, a.FullRequested())
	assert.Empty(t, f.calls)
}

func TestLeftoverMainsPriorityIsUndone(t *testing.T) {
	a, f, _ := fullRig(t, ModeLive, "", 20, 9, "80")
	f.setState(prioEntity, "SOL")
	f.setState(ampsEntity, "20")
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "SBU", f.State(prioEntity))
	assert.Equal(t, "0", f.State(ampsEntity))
}

func (c *fakeClock) advance(d time.Duration) { c.set(c.now().Add(d)) }

// Seen live: 38.8 A was stored as 39 A, which looked like a needed
// cut and held a later recovery back for five minutes.
func TestForeignCutIsUndoneAtOnce(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 26, 19, "11")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	clock.advance(30 * time.Second)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	f.setState(ampsEntity, "5")
	clock.advance(30 * time.Second)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, "38", f.State(ampsEntity))
}

// Measured 2027-01-01: outside the timed windows the mains charger starts only on solar
// first and only while the battery counts as low; on mains first it never does.
func TestFullCountsTheBatteryAsLowUntilItIsFull(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 26, 19, "66")
	f.setState(prioEntity, "UTI")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	assert.Equal(t, []string{"90", "100", "SOL"}, []string{f.State(lowEntity), f.State(highEntity), f.State(prioEntity)})
	assert.Equal(t, prioEntity, f.calls[len(f.calls)-1].entity)

	n := len(f.calls)
	clock.advance(30 * time.Second)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Len(t, f.calls, n, "nothing is written twice")

	f.setState(socEntity, "100")
	clock.advance(30 * time.Second)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.False(t, a.FullRequested())
	assert.Equal(t, []string{"15", "30", "SBU"}, []string{f.State(lowEntity), f.State(highEntity), f.State(prioEntity)})
}

func TestLeftoverThresholdsAreUndoneAndOthersKept(t *testing.T) {
	a, f, _ := fullRig(t, ModeLive, "", 20, 9, "80")
	f.setState(lowEntity, "90")
	f.setState(highEntity, "100")
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, []string{"15", "30"}, []string{f.State(lowEntity), f.State(highEntity)})
	f.setState(lowEntity, "20")
	f.setState(highEntity, "45")
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.Equal(t, []string{"20", "45"}, []string{f.State(lowEntity), f.State(highEntity)})
}

// Seen 2027-01-01: the inverters stopped charging at a reading of 99, which never became
// 100, so the request stayed on and the battery was run down again.
func TestFullEndsAtNinetyNine(t *testing.T) {
	a, f, clock := fullRig(t, ModeLive, "", 26, 19, "98")
	require.NoError(t, a.handle(command{kind: cmdFull, on: true}))
	assert.True(t, a.FullRequested())
	f.setState(socEntity, "99")
	clock.advance(30 * time.Second)
	require.NoError(t, a.handle(command{kind: cmdWatchdog}))
	assert.False(t, a.FullRequested())
	assert.Equal(t, []string{"15", "30", "SBU"}, []string{f.State(lowEntity), f.State(highEntity), f.State(prioEntity)})
}
