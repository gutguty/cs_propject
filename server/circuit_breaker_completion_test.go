package server_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coupergateway/couper/cache"
	"github.com/coupergateway/couper/config/configload"
	"github.com/coupergateway/couper/config/runtime"
	"github.com/coupergateway/couper/server"
	"github.com/coupergateway/couper/telemetry"
	"github.com/coupergateway/couper/telemetry/provider"
	"github.com/sirupsen/logrus/hooks/test"
	"go.opentelemetry.io/otel/metric/noop"
)

func TestHTTPServer_BackendCircuitBreakerOAuthRetry(t *testing.T) {
	var tokens, calls atomic.Int32
	auth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tokens.Add(1) > 1 {
			time.Sleep(600 * time.Millisecond)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"token","token_type":"Bearer","expires_in":3600}`)
	}))
	defer auth.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "expired")
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer upstream.Close()
	base := newCircuitBreakerTestGateway(t, fmt.Sprintf(`
server {
 endpoint "/" {
  proxy { backend = "primary" }
 }
}
definitions {
 backend "primary" {
  origin = %q
  timeout = "300ms"
  beta_circuit_breaker { failure_threshold = 1 }
  oauth2 {
   backend {
    origin = %q
    timeout = "2s"
   }
   client_id = "test"
   client_secret = "test"
   grant_type = "client_credentials"
   retries = 1
  }
 }
}`, upstream.URL, auth.URL))
	client := newClient()
	defer client.CloseIdleConnections()
	for range 2 {
		resp, err := client.Get(base + "/")
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || string(body) != "ok" {
			t.Fatalf("OAuth retry must preserve healthy breaker: status=%d body=%.100q error=%v calls=%d", resp.StatusCode, body, err, calls.Load())
		}
	}
	if calls.Load() != 3 || tokens.Load() != 2 {
		t.Fatalf("calls=%d tokens=%d", calls.Load(), tokens.Load())
	}
}

func TestHTTPServer_BackendCircuitBreakerHCLRecovery(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	}))
	defer upstream.Close()
	base := newCircuitBreakerTestGateway(t, fmt.Sprintf(`
server {
 endpoint "/" {
  proxy { backend = "primary" }
 }
}
definitions {
 backend "primary" {
  origin = %q
  set_response_headers = {
   "X-State" = backend.circuit_breaker.state
   "X-Failures" = "${backend.circuit_breaker.failure_count}"
  }
  beta_circuit_breaker {
   failure_threshold = 1
   success_threshold = 2
   half_open_max_requests = 3
   timeout = "100ms"
  }
 }
}`, upstream.URL))
	client := newClient()
	defer client.CloseIdleConnections()
	check := func(status int, state, failures string) {
		t.Helper()
		resp, err := client.Get(base + "/")
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != status || resp.Header.Get("X-State") != state || resp.Header.Get("X-Failures") != failures {
			t.Fatalf("want %d/%s/%s, got %d/%s/%s", status, state, failures, resp.StatusCode, resp.Header.Get("X-State"), resp.Header.Get("X-Failures"))
		}
	}
	check(503, "open", "1")
	fail.Store(false)
	time.Sleep(150 * time.Millisecond)
	check(204, "half-open", "0")
	check(204, "closed", "0")
	check(204, "closed", "0")
}

func TestHTTPServer_BackendCircuitBreakerMetricsRegistration(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer upstream.Close()
	cfg := fmt.Sprintf(`
server {
 endpoint "/" {
  proxy { backend = "primary" }
 }
 endpoint "/disabled" {
  proxy { backend = "disabled" }
 }
}
definitions {
 backend "primary" {
  origin = %q
  beta_circuit_breaker { failure_threshold = 1 }
 }
 backend "disabled" { origin = %q }
}`, upstream.URL, upstream.URL)
	conf, err := configload.LoadBytes([]byte(cfg), "metrics.hcl")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(conf.Context)
	defer cancel()
	defer provider.SetMeterProvider(noop.NewMeterProvider())
	conf.Context = ctx
	conf.Settings.DefaultPort = 0
	conf.Settings.BindAddresses = map[string]string{"127.0.0.1:0": "tcp4"}
	logger, _ := test.NewNullLogger()
	log := logger.WithContext(ctx)
	store := cache.New(log, ctx.Done())
	hosts, err := runtime.NewServerConfiguration(conf, log, store)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	if err = telemetry.InitExporter(ctx, &telemetry.Options{Metrics: true, MetricsExporter: "prometheus", MetricsPort: port, ServiceName: "audit"}, store, log); err != nil {
		t.Fatal(err)
	}
	gateway, err := server.New(ctx, ctx, log, conf.Settings, &runtime.DefaultTimings, 0, hosts[0])
	if err != nil {
		t.Fatal(err)
	}
	if err = gateway.Listen(); err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	client := newClient()
	defer client.CloseIdleConnections()
	scrape := func(state string, openings string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
			if err == nil {
				body, readErr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if readErr != nil {
					t.Fatal(readErr)
				}
				foundState, foundOpenings := false, false
				for _, line := range strings.Split(string(body), "\n") {
					if !strings.HasPrefix(line, "couper_backend_circuit_breaker_") {
						continue
					}
					if strings.Contains(line, `backend_name="disabled"`) {
						t.Fatal("disabled backend has breaker metrics")
					}
					if strings.Contains(line, `backend_name="primary"`) {
						if strings.HasPrefix(line, "couper_backend_circuit_breaker_state{") && strings.Contains(line, `state="`+state+`"`) && strings.HasSuffix(line, " 1") {
							foundState = true
						}
						if strings.HasPrefix(line, "couper_backend_circuit_breaker_openings_total{") && strings.HasSuffix(line, " "+openings) {
							foundOpenings = true
						}
					}
				}
				if foundState && foundOpenings {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("missing registered backend metrics: state=%s openings=%s", state, openings)
				}
			} else if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	scrape("closed", "0")
	resp, err := client.Get("http://" + gateway.Addr() + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	scrape("open", "1")
}
