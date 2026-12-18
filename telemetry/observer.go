package telemetry

import (
	"context"

	"github.com/zclconf/go-cty/cty"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/coupergateway/couper/cache"
	"github.com/coupergateway/couper/internal/circuitbreaker"
	"github.com/coupergateway/couper/telemetry/instrumentation"
	"github.com/coupergateway/couper/telemetry/provider"
)

func newBackendsObserver(memStore *cache.MemoryStore) error {
	bs := memStore.GetAllWithPrefix("backend_")
	var backends []interface{ Value() cty.Value }
	var breakers []circuitBreakerBackend
	for _, b := range bs {
		if backend, ok := b.(interface{ Value() cty.Value }); ok {
			backends = append(backends, backend)
		}
		if backend, ok := b.(circuitBreakerBackend); ok {
			breakers = append(breakers, backend)
		}
	}

	meter := provider.Meter(instrumentation.BackendInstrumentationName)
	gauge, _ := meter.Int64ObservableGauge(instrumentation.BackendHealthState)

	onObserverFn := func(_ context.Context, observer metric.Observer) error {
		return backendsObserver(gauge, observer, backends)
	}

	if _, err := meter.RegisterCallback(onObserverFn, gauge); err != nil {
		return err
	}
	return registerCircuitBreakerObserver(meter, breakers)
}

type circuitBreakerBackend interface {
	CircuitBreakerSnapshot() (string, circuitbreaker.Snapshot, bool)
}

func registerCircuitBreakerObserver(meter metric.Meter, backends []circuitBreakerBackend) error {
	if len(backends) == 0 {
		return nil
	}
	stateGauge, err := meter.Int64ObservableGauge(instrumentation.BackendCircuitBreakerState)
	if err != nil {
		return err
	}
	openings, err := meter.Int64ObservableCounter(instrumentation.BackendCircuitBreakerOpenings)
	if err != nil {
		return err
	}
	duration, err := meter.Float64ObservableCounter(instrumentation.BackendCircuitBreakerStateDuration, metric.WithUnit("s"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		for _, backend := range backends {
			name, snapshot, enabled := backend.CircuitBreakerSnapshot()
			if !enabled {
				continue
			}
			backendName := attribute.String("backend_name", name)
			observer.ObserveInt64(openings, int64(snapshot.Openings), metric.WithAttributes(backendName))
			for _, entry := range []struct {
				state   circuitbreaker.State
				seconds float64
			}{
				{circuitbreaker.Closed, snapshot.ClosedFor.Seconds()},
				{circuitbreaker.Open, snapshot.OpenFor.Seconds()},
				{circuitbreaker.HalfOpen, snapshot.HalfOpenFor.Seconds()},
			} {
				var active int64
				if snapshot.State == entry.state {
					active = 1
				}
				attrs := metric.WithAttributes(backendName, attribute.String("state", entry.state.String()))
				observer.ObserveInt64(stateGauge, active, attrs)
				observer.ObserveFloat64(duration, entry.seconds, attrs)
			}
		}
		return nil
	}, stateGauge, openings, duration)
	return err
}

// ActiveKeyCounter is implemented by rate limiters to report their active key count.
type ActiveKeyCounter interface {
	Name() string
	ActiveKeyCount() int
}

func newRateLimiterObserver(memStore *cache.MemoryStore) error {
	rls := memStore.GetAllWithPrefix("rate_limiter_")
	var rateLimiters []ActiveKeyCounter
	for _, rl := range rls {
		if counter, ok := rl.(ActiveKeyCounter); ok {
			rateLimiters = append(rateLimiters, counter)
		}
	}
	if len(rateLimiters) == 0 {
		return nil
	}

	meter := provider.Meter(instrumentation.AccessControlInstrumentationName)
	gauge, _ := meter.Int64ObservableGauge(instrumentation.AccessControlRateLimiterKeys)

	_, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		for _, rl := range rateLimiters {
			attrs := metric.WithAttributes(attribute.String("ac_name", rl.Name()))
			observer.ObserveInt64(gauge, int64(rl.ActiveKeyCount()), attrs)
		}
		return nil
	}, gauge)
	return err
}

func backendsObserver(gauge metric.Int64Observable, observer metric.Observer, backends []interface{ Value() cty.Value }) error {
	for _, backend := range backends {
		v := backend.Value().AsValueMap()
		attrs := []attribute.KeyValue{
			attribute.String("backend_name", v["name"].AsString()),
			attribute.String("hostname", v["hostname"].AsString()),
			attribute.String("origin", v["origin"].AsString()),
		}
		var value int64 = 1 // default healthy due to anonymous ones
		health := v["health"].AsValueMap()
		if health["healthy"].False() {
			value = 0
		}

		option := metric.WithAttributes(attrs...)
		observer.ObserveInt64(gauge, value, option)
	}
	return nil
}
