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
	generation uint64
	valid      bool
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

	before := b.core.State()
	if before == HalfOpen && b.probesIssued >= b.maxProbes {
		return Permit{}, false
	}

	allowed := b.core.TryAcquirePermit()
	after := b.updateGeneration(before)
	if !allowed {
		return Permit{}, false
	}
	if after == HalfOpen {
		b.probesIssued++
	}
	return Permit{generation: b.generation, valid: true}, true
}

func (b *Breaker) Complete(permit Permit, success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !permit.valid || permit.generation != b.generation {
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
