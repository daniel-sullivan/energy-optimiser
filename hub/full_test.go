package hub

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"energy-optimiser/serve"

	"github.com/stretchr/testify/assert"
)

type slowActuator struct {
	lifecycleActuator
	full atomic.Bool
	gate chan struct{}
}

func (a *slowActuator) FullRequested() bool { return a.full.Load() }
func (a *slowActuator) RequestFull(_ context.Context, on bool) error {
	<-a.gate
	a.full.Store(on)
	return nil
}

func TestPressShowsAtOnceWhileTheInverterIsBusy(t *testing.T) {
	act := &slowActuator{gate: make(chan struct{})}
	h := &Hub{actuator: act, decisionPub: &serve.DecisionPublisher{}, subscribers: map[*serve.Subscriber]struct{}{}}
	h.RequestFull(true)
	assert.True(t, h.FullRequested())
	h.RequestFull(false) // changed my mind before the first one was applied
	assert.False(t, h.FullRequested())
	h.RequestFull(true)
	assert.True(t, h.FullRequested())
	close(act.gate)
	assert.Eventually(t, func() bool { return h.fullPress.Load() == nil }, time.Second, time.Millisecond)
}
