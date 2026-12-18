package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coupergateway/couper/internal/circuitbreaker"
	"github.com/coupergateway/couper/utils"
	"github.com/sirupsen/logrus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type testCircuitBreakerBackend struct {
	name string
	cb   *circuitbreaker.Breaker
}

func (b testCircuitBreakerBackend) CircuitBreakerSnapshot() (string, circuitbreaker.Snapshot, bool) {
	if b.cb == nil {
		return b.name, circuitbreaker.Snapshot{}, false
	}
	return b.name, b.cb.Snapshot(), true
}

func TestCircuitBreakerPrometheusMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exporter, registry, err := newPromExporter(&Options{ServiceName: "test"})
		if err != nil {
			t.Fatal(err)
		}
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
		defer func() { _ = mp.Shutdown(t.Context()) }()

		cfg := circuitbreaker.Config{FailureThreshold: 1, SuccessThreshold: 1, HalfOpenMaxRequests: 2, Timeout: time.Minute}
		primary, err := circuitbreaker.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		reserve, err := circuitbreaker.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		err = registerCircuitBreakerObserver(mp.Meter("test"), []circuitBreakerBackend{
			testCircuitBreakerBackend{name: "primary", cb: primary},
			testCircuitBreakerBackend{name: "reserve", cb: reserve},
			testCircuitBreakerBackend{name: "disabled"},
		})
		if err != nil {
			t.Fatal(err)
		}
		metrics := NewMetricsServer(logrus.NewEntry(logrus.New()), registry, 0)
		scrape := func(want ...string) {
			t.Helper()
			rec := httptest.NewRecorder()
			metrics.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("Ожидается HTTP 200 от exporter, получен %d", rec.Code)
			}
			body := rec.Body.String()
			for _, line := range want {
				if !strings.Contains(body, strings.ReplaceAll(line, "VERSION", utils.VersionName)+"\n") {
					t.Errorf("В выдаче Prometheus отсутствует %q", line)
					for sample := range strings.SplitSeq(body, "\n") {
						if strings.HasPrefix(sample, "couper_backend_circuit_breaker") {
							t.Log(sample)
						}
					}
				}
			}
			if strings.Contains(body, `backend_name="disabled"`) {
				t.Error("Для backend без Circuit Breaker обнаружены метрики предохранителя")
			}
		}
		complete := func(success bool) {
			t.Helper()
			permit, ok := primary.Allow()
			if !ok || !primary.Start(permit) {
				t.Fatal("Запрос должен быть разрешён, фактически отклонён")
			}
			primary.Complete(permit, success)
		}

		time.Sleep(2 * time.Second)
		complete(false)
		time.Sleep(time.Minute)
		scrape(
			`couper_backend_circuit_breaker_state{backend_name="primary",state="open",service_name="test",service_version="VERSION"} 1`,
			`couper_backend_circuit_breaker_openings_total{backend_name="primary",service_name="test",service_version="VERSION"} 1`,
			`couper_backend_circuit_breaker_state_duration_seconds_total{backend_name="primary",state="open",service_name="test",service_version="VERSION"} 60`,
		)
		probe, ok := primary.Allow()
		if !ok || !primary.Start(probe) {
			t.Fatal("После таймаута запрос должен быть разрешён, фактически отклонён")
		}
		time.Sleep(3 * time.Second)
		primary.Complete(probe, false)
		time.Sleep(time.Minute)
		complete(true)
		scrape(
			`couper_backend_circuit_breaker_state{backend_name="primary",state="closed",service_name="test",service_version="VERSION"} 1`,
			`couper_backend_circuit_breaker_state{backend_name="primary",state="open",service_name="test",service_version="VERSION"} 0`,
			`couper_backend_circuit_breaker_openings_total{backend_name="primary",service_name="test",service_version="VERSION"} 2`,
			`couper_backend_circuit_breaker_state_duration_seconds_total{backend_name="primary",state="half-open",service_name="test",service_version="VERSION"} 3`,
			`couper_backend_circuit_breaker_openings_total{backend_name="reserve",service_name="test",service_version="VERSION"} 0`,
		)
	})
}
