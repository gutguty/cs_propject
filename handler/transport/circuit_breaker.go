package transport

import (
	"context"
	"net/http"
	"slices"

	"github.com/coupergateway/couper/errors"
	"github.com/coupergateway/couper/handler/throttle"
	"github.com/coupergateway/couper/internal/circuitbreaker"
)

var errCircuitBreakerRejected = errors.Backend.Message("circuit breaker rejected request").Status(http.StatusServiceUnavailable)

type circuitBreakerPermitKey struct{}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func newBackendTransport(upstream http.RoundTripper, limits throttle.Throttles, breaker *circuitbreaker.Breaker, codes []int) http.RoundTripper {
	next := upstream
	if breaker != nil {
		next = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if err := req.Context().Err(); err != nil {
				return nil, err
			}
			permit, _ := req.Context().Value(circuitBreakerPermitKey{}).(circuitbreaker.Permit)
			if !breaker.Start(permit) {
				return nil, errCircuitBreakerRejected
			}
			resp, err := upstream.RoundTrip(req)
			success := err == nil && resp != nil && !slices.Contains(codes, resp.StatusCode)
			breaker.Complete(permit, success)
			return resp, err
		})
	}
	if len(limits) > 0 {
		next = throttle.NewLimiter(next, limits)
	}
	if breaker == nil {
		return next
	}
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		permit, ok := breaker.Allow()
		if !ok {
			return nil, errCircuitBreakerRejected
		}
		defer breaker.Cancel(permit)
		ctx := context.WithValue(req.Context(), circuitBreakerPermitKey{}, permit)
		return next.RoundTrip(req.WithContext(ctx))
	})
}
