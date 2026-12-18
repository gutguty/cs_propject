package transport

import (
	"context"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/coupergateway/couper/errors"
	"github.com/coupergateway/couper/handler/throttle"
	"github.com/coupergateway/couper/internal/circuitbreaker"
)

type circuitBreakerPermitKey struct{}
type circuitBreakerBodyKey struct{}

type circuitBreakerBody struct {
	io.ReadCloser
	ctx      context.Context
	mu       sync.Mutex
	complete func(bool)
}

func (b *circuitBreakerBody) attach(body io.ReadCloser, complete func(bool)) {
	b.ReadCloser = body
	b.mu.Lock()
	defer b.mu.Unlock()
	b.complete = complete
	if b.ctx.Err() != nil {
		b.finishLocked(!backendTimedOut(b.ctx))
	}
}

func (b *circuitBreakerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.finish(!backendTimedOut(b.ctx) && (err == io.EOF || b.ctx.Err() != nil))
	}
	return n, err
}

func (b *circuitBreakerBody) Close() error {
	b.finish(!backendTimedOut(b.ctx))
	return b.ReadCloser.Close()
}

func (b *circuitBreakerBody) finish(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.finishLocked(success)
}

func (b *circuitBreakerBody) finishLocked(success bool) {
	if b.complete != nil {
		b.complete(success)
		b.complete = nil
	}
}

func backendTimedOut(ctx context.Context) bool {
	return errors.Equals(context.Cause(ctx), errors.BackendTimeout)
}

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
				return nil, errors.CircuitBreakerOpen
			}
			resp, err := upstream.RoundTrip(req)
			success := err == nil && resp != nil && !slices.Contains(codes, resp.StatusCode)
			if success && resp.Body != nil && resp.Body != http.NoBody && resp.StatusCode != http.StatusSwitchingProtocols {
				body, ok := req.Context().Value(circuitBreakerBodyKey{}).(*circuitBreakerBody)
				if !ok {
					body = &circuitBreakerBody{ctx: req.Context()}
				}
				body.attach(resp.Body, func(success bool) { breaker.Complete(permit, success) })
				resp.Body = body
			} else {
				breaker.Complete(permit, success)
			}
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
			return nil, errors.CircuitBreakerOpen
		}
		defer breaker.Cancel(permit)
		ctx := context.WithValue(req.Context(), circuitBreakerPermitKey{}, permit)
		return next.RoundTrip(req.WithContext(ctx))
	})
}
