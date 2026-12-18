package config

import (
	"reflect"
	"testing"
	"time"

	"github.com/coupergateway/couper/internal/circuitbreaker"
	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclsyntax"
)

func TestBackendCircuitBreakerConfiguration(t *testing.T) {
	defaults := circuitbreaker.Config{FailureThreshold: 5, SuccessThreshold: 2, HalfOpenMaxRequests: 3, Timeout: time.Minute}
	for _, tt := range []struct {
		name, body string
		want       circuitbreaker.Config
		codes      []int
		invalid    bool
	}{
		{name: "disabled"},
		{name: "defaults", body: "beta_circuit_breaker {}", want: defaults, codes: []int{500, 502, 503, 504}},
		{name: "explicit", body: `beta_circuit_breaker {
			failure_threshold = 7
			success_threshold = 4
			half_open_max_requests = 4
			timeout = "3s"
			error_codes = [418, 501]
		}`, want: circuitbreaker.Config{FailureThreshold: 7, SuccessThreshold: 4, HalfOpenMaxRequests: 4, Timeout: 3 * time.Second}, codes: []int{418, 501}},
		{name: "empty statuses", body: "beta_circuit_breaker { error_codes = [] }", want: defaults, codes: []int{}},
		{name: "invalid threshold", body: "beta_circuit_breaker { success_threshold = 4 }", invalid: true},
		{name: "explicit zero", body: "beta_circuit_breaker { failure_threshold = 0 }", invalid: true},
		{name: "invalid duration", body: `beta_circuit_breaker { timeout = "not-a-duration" }`, invalid: true},
		{name: "invalid code", body: "beta_circuit_breaker { error_codes = [99, 600] }", invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			file, diags := hclsyntax.ParseConfig([]byte(tt.body), "backend.hcl", hcl.InitialPos)
			if diags.HasErrors() {
				t.Fatal(diags)
			}
			var backend Backend
			if diags := gohcl.DecodeBody(file.Body, nil, &backend); diags.HasErrors() {
				t.Fatal(diags)
			}
			if tt.body == "" {
				if backend.CircuitBreaker != nil {
					t.Fatal("Без beta_circuit_breaker предохранитель должен быть отключён")
				}
				return
			}
			if backend.CircuitBreaker == nil {
				t.Fatal("Ожидался блок beta_circuit_breaker")
			}
			got, codes, err := backend.CircuitBreaker.Settings()
			if err == nil {
				_, err = circuitbreaker.New(got)
			}
			if tt.invalid {
				if err == nil {
					t.Fatal("Ожидалась ошибка конфигурации, ошибка не получена")
				}
				return
			}
			if err != nil || got != tt.want || !reflect.DeepEqual(codes, tt.codes) {
				t.Fatalf("Ожидаемая конфигурация — %+v, коды %v; фактическая — %+v, коды %v, ошибка %v", tt.want, tt.codes, got, codes, err)
			}
		})
	}
}
