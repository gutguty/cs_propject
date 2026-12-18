package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coupergateway/couper/config"
	"github.com/coupergateway/couper/config/request"
	coupererrors "github.com/coupergateway/couper/errors"
	"github.com/coupergateway/couper/handler/throttle"
	"github.com/coupergateway/couper/internal/circuitbreaker"
	"github.com/sirupsen/logrus"
)

func TestCircuitBreakerTransportConnectTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		const origin = "127.0.0.1:8080"
		upstream := newTransport(&Config{
			BackendName: "test", Origin: origin, Hostname: origin, Scheme: "http", NoProxyFromEnv: true,
		}, logrus.NewEntry(logrus.New()), func(ctx context.Context, _, _ string) (net.Conn, error) {
			calls.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		cb := newTransportBreaker(t, 1)
		rt := newBackendTransport(upstream, nil, cb, nil)
		ctx := context.WithValue(t.Context(), request.ConnectTimeout, time.Second)
		start := time.Now()
		_, err := rt.RoundTrip(httptest.NewRequestWithContext(ctx, http.MethodGet, "http://"+origin, nil))
		if err == nil || time.Since(start) != time.Second || cb.State() != circuitbreaker.Open {
			t.Fatalf("Таймаут подключения должен открыть breaker через 1s: ошибка %v, время %v, состояние %v", err, time.Since(start), cb.State())
		}
		_, err = rt.RoundTrip(httptest.NewRequestWithContext(ctx, http.MethodGet, "http://"+origin, nil))
		if err != coupererrors.CircuitBreakerOpen || calls.Load() != 1 {
			t.Fatalf("Второй запрос должен быть отклонён без подключения: ошибка %v, подключений %d", err, calls.Load())
		}
	})
}

func TestCircuitBreakerTransportBodyTimeoutInHalfOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := newTransportBreaker(t, 1)
		permit, ok := cb.Allow()
		if !ok || !cb.Start(permit) {
			t.Fatal("Запрос должен быть разрешён, фактически отклонён")
		}
		cb.Complete(permit, false)
		time.Sleep(time.Minute)

		backend := &Backend{name: "test", circuitBreaker: cb}
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		backend.withTimeout(req, &Config{Timeout: time.Second})
		upstream := roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("body"))}, nil
		})
		resp, err := newBackendTransport(upstream, nil, cb, nil).RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		if got := cb.State(); got != circuitbreaker.HalfOpen {
			t.Fatalf("До завершения чтения ожидается Half-Open, фактическое состояние — %v", got)
		}

		time.Sleep(time.Second)
		synctest.Wait()
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		got := cb.Snapshot()
		if got.State != circuitbreaker.Open || got.Openings != 2 || got.Failures != 1 {
			t.Fatalf("После таймаута и закрытия ожидаются Open, два открытия и одна ошибка, получено %+v", got)
		}
	})
}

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
	if err != coupererrors.CircuitBreakerOpen || calls != len(results) {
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
		if _, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "/", nil)); err != coupererrors.CircuitBreakerOpen {
			t.Errorf("При Open запрос должен отклоняться до очереди, получена ошибка %v", err)
		}

		time.Sleep(time.Minute)
		current, allowed := cb.Allow()
		if !allowed || cb.State() != circuitbreaker.HalfOpen {
			t.Fatal("После таймаута ожидается Half-Open и разрешение нового поколения")
		}
		cb.Cancel(current)
		if err := <-queued; err != coupererrors.CircuitBreakerOpen {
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
