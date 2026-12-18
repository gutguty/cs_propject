package circuitbreaker

import (
	"errors"
	"sync"
	"time"

	failsafe "github.com/failsafe-go/failsafe-go/circuitbreaker"
)

type State = failsafe.State

const (
	Closed   = failsafe.ClosedState
	Open     = failsafe.OpenState
	HalfOpen = failsafe.HalfOpenState
)

type Config struct {
	FailureThreshold    int
	SuccessThreshold    int
	HalfOpenMaxRequests int
	Timeout             time.Duration
}

type Permit struct {
	reservation *reservation
}

type permitState uint8

const (
	pending permitState = iota
	started
	finished
)

type reservation struct {
	breaker    *Breaker
	generation uint64
	state      permitState
}

type Breaker struct {
	mu           sync.Mutex
	core         failsafe.CircuitBreaker[struct{}]
	maxProbes    int
	probesIssued int
	generation   uint64
}

func New(cfg Config) (*Breaker, error) {
	switch {
	case cfg.FailureThreshold <= 0:
		return nil, errors.New("failure_threshold must be positive")
	case cfg.SuccessThreshold <= 0:
		return nil, errors.New("success_threshold must be positive")
	case cfg.HalfOpenMaxRequests <= 0:
		return nil, errors.New("half_open_max_requests must be positive")
	case cfg.SuccessThreshold > cfg.HalfOpenMaxRequests:
		return nil, errors.New("success_threshold must not exceed half_open_max_requests")
	case cfg.Timeout <= 0:
		return nil, errors.New("timeout must be positive")
	}

	core := failsafe.NewBuilder[struct{}]().
		WithFailureThreshold(uint(cfg.FailureThreshold)).
		WithDelay(cfg.Timeout).
		WithSuccessThresholdRatio(uint(cfg.SuccessThreshold), uint(cfg.HalfOpenMaxRequests)).
		Build()
	return &Breaker{core: core, maxProbes: cfg.HalfOpenMaxRequests}, nil
}

func (b *Breaker) Allow() (Permit, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	state := b.core.State()
	if state == Open {
		if b.core.RemainingDelay() > 0 {
			return Permit{}, false
		}
		b.core.HalfOpen()
		state = b.updateGeneration(state)
	}
	if state == HalfOpen {
		if b.probesIssued >= b.maxProbes {
			return Permit{}, false
		}
		b.probesIssued++
	}
	return Permit{reservation: &reservation{breaker: b, generation: b.generation}}, true
}

func (b *Breaker) Start(permit Permit) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	r := permit.reservation
	if r == nil || r.breaker != b || r.generation != b.generation || r.state != pending {
		return false
	}
	if !b.core.TryAcquirePermit() {
		return false
	}
	r.state = started
	return true
}

func (b *Breaker) Cancel(permit Permit) {
	b.mu.Lock()
	defer b.mu.Unlock()

	r := permit.reservation
	if r == nil || r.breaker != b || r.state != pending {
		return
	}
	r.state = finished
	if r.generation == b.generation && b.core.State() == HalfOpen {
		b.probesIssued--
	}
}

func (b *Breaker) Complete(permit Permit, success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	r := permit.reservation
	if r == nil || r.breaker != b || r.state != started {
		return
	}
	r.state = finished
	if r.generation != b.generation {
		return
	}

	before := b.core.State()
	if success {
		b.core.RecordSuccess()
	} else {
		b.core.RecordFailure()
		if before == HalfOpen && b.core.State() == HalfOpen {
			b.core.Open()
		}
	}
	b.updateGeneration(before)
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.core.State()
}

func (b *Breaker) updateGeneration(before State) State {
	after := b.core.State()
	if after != before {
		b.generation++
		b.probesIssued = 0
	}
	return after
}
