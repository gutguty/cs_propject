package transport

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coupergateway/couper/config"
	coupererrors "github.com/coupergateway/couper/errors"
	"github.com/coupergateway/couper/handler/throttle"
	"github.com/coupergateway/couper/internal/circuitbreaker"
	"github.com/sirupsen/logrus"
)

func TestCircuitBreakerTransportResults(t *testing.T) {
	cb := newTransportBreaker(t, 2)
	var calls int
	results := []struct {
		status int
		err    error
	}{
		{status: http.StatusTeapot},
		{status: http.StatusServiceUnavailable},
		{status: http.StatusTeapot},
		{err: context.DeadlineExceeded},
	}
	next := roundTripFunc(func(*http.Request) (*http.Response, error) {
		result := results[calls]
		calls++
		if result.err != nil {
			return nil, result.err
		}
		return &http.Response{StatusCode: result.status}, nil
	})
	rt := newBackendTransport(next, nil, cb, []int{http.StatusTeapot})
	for _, result := range results {
		resp, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "/", nil))
		if !errors.Is(err, result.err) || (err == nil && (resp == nil || resp.StatusCode != result.status)) {
			t.Fatalf("Исходный результат backend должен сохраниться: ответ %v, ошибка %v", resp, err)
		}
	}
	_, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "/", nil))
	if err != errCircuitBreakerRejected || calls != len(results) {
		t.Fatalf("После двух отказов запрос должен быть отклонён без вызова backend: вызовов %d, ошибка %v", calls, err)
	}
}

func TestCircuitBreakerTransportRejectsQueuedOldGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTransportBreaker(t, 1)
		firstStarted := make(chan struct{})
		finishFirst := make(chan struct{})
		var calls atomic.Int32
		next := roundTripFunc(func(*http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				close(firstStarted)
				<-finishFirst
			}
			return &http.Response{StatusCode: http.StatusServiceUnavailable}, nil
		})
		rt := newBackendTransport(next, circuitBreakerTestThrottle(t, "wait"), cb, []int{503})
		first := roundTripAsync(rt, httptest.NewRequest(http.MethodGet, "/", nil))
		<-firstStarted
		queued := roundTripAsync(rt, httptest.NewRequest(http.MethodGet, "/", nil))
		synctest.Wait()
		select {
		case err := <-queued:
			t.Errorf("Запрос должен ждать в Rate Limiter, фактически завершился: %v", err)
		default:
		}
		close(finishFirst)
		if err := <-first; err != nil {
			t.Fatalf("Первый запрос должен вернуть HTTP-ответ, получена ошибка %v", err)
		}
		if _, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "/", nil)); err != errCircuitBreakerRejected {
			t.Errorf("При Open запрос должен отклоняться до очереди, получена ошибка %v", err)
		}

		time.Sleep(time.Minute)
		current, allowed := cb.Allow()
		if !allowed || cb.State() != circuitbreaker.HalfOpen {
			t.Fatal("После таймаута ожидается Half-Open и разрешение нового поколения")
		}
		cb.Cancel(current)
		if err := <-queued; err != errCircuitBreakerRejected {
			t.Errorf("Запрос старого поколения должен быть отклонён, получена ошибка %v", err)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("Ожидаемое количество вызовов backend — 1, фактическое — %d", got)
		}
	})
}

func TestCircuitBreakerTransportReturnsReservationBeforeDispatch(t *testing.T) {
	for _, mode := range []string{"block", "wait"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cb := newTransportBreaker(t, 1)
				var calls atomic.Int32
				next := roundTripFunc(func(*http.Request) (*http.Response, error) {
					if calls.Add(1) == 1 {
						return &http.Response{StatusCode: http.StatusServiceUnavailable}, nil
					}
					return &http.Response{StatusCode: http.StatusOK}, nil
				})
				rt := newBackendTransport(next, circuitBreakerTestThrottle(t, mode), cb, []int{503})
				req := httptest.NewRequest(http.MethodGet, "/", nil)
				if _, err := rt.RoundTrip(req); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Minute)
				for range 4 {
					ctx, cancel := context.WithCancel(context.Background())
					rejected := roundTripAsync(rt, req.WithContext(ctx))
					synctest.Wait()
					cancel()
					err := <-rejected
					if (mode == "block" && err != coupererrors.BackendThrottleExceeded) ||
						(mode == "wait" && !errors.Is(err, context.Canceled)) {
						t.Fatalf("Запрос не должен доходить до backend, получена ошибка %v", err)
					}
				}
				if cb.State() != circuitbreaker.HalfOpen || calls.Load() != 1 {
					t.Fatal("Локальные отказы должны сохранить Half-Open без новых вызовов backend")
				}
				time.Sleep(time.Hour)
				if resp, err := rt.RoundTrip(req); err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("Возвращённое разрешение должно позволить запрос к backend: ответ %v, ошибка %v", resp, err)
				}
			})
		})
	}
}

func newTransportBreaker(t *testing.T, failureThreshold int) *circuitbreaker.Breaker {
	t.Helper()
	cb, err := circuitbreaker.New(circuitbreaker.Config{
		FailureThreshold: failureThreshold, SuccessThreshold: 2, HalfOpenMaxRequests: 3, Timeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return cb
}

func circuitBreakerTestThrottle(t *testing.T, mode string) throttle.Throttles {
	t.Helper()
	limits, err := throttle.ConfigureThrottles(t.Context(), config.Throttles{
		{Mode: mode, Period: "1h", PeriodWindow: "sliding", PerPeriod: 1},
	}, logrus.NewEntry(logrus.New()))
	if err != nil {
		t.Fatal(err)
	}
	return limits
}

func roundTripAsync(rt http.RoundTripper, req *http.Request) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := rt.RoundTrip(req)
		result <- err
	}()
	return result
}
