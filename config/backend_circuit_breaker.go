package config

import (
	"fmt"
	"time"

	"github.com/coupergateway/couper/internal/circuitbreaker"
)

type BackendCircuitBreaker struct {
	FailureThreshold    *int    `hcl:"failure_threshold,optional" docs:"Число последовательных ошибок, после которого Circuit Breaker открывается." default:"5"`
	SuccessThreshold    *int    `hcl:"success_threshold,optional" docs:"Число успешных запросов для закрытия Circuit Breaker из Half-Open." default:"2"`
	HalfOpenMaxRequests *int    `hcl:"half_open_max_requests,optional" docs:"Общее число запросов, разрешённых за один период Half-Open." default:"3"`
	Timeout             *string `hcl:"timeout,optional" docs:"Время до начала проверки восстановления backend." type:"duration" default:"60s"`
	ErrorCodes          []int   `hcl:"error_codes,optional" docs:"HTTP-коды ответа backend, которые учитываются как ошибки." default:"[500, 502, 503, 504]"`
}

func (c BackendCircuitBreaker) Settings() (circuitbreaker.Config, []int, error) {
	cfg := circuitbreaker.Config{
		FailureThreshold: 5, SuccessThreshold: 2, HalfOpenMaxRequests: 3, Timeout: time.Minute,
	}
	if c.FailureThreshold != nil {
		cfg.FailureThreshold = *c.FailureThreshold
	}
	if c.SuccessThreshold != nil {
		cfg.SuccessThreshold = *c.SuccessThreshold
	}
	if c.HalfOpenMaxRequests != nil {
		cfg.HalfOpenMaxRequests = *c.HalfOpenMaxRequests
	}
	if c.Timeout != nil {
		timeout, err := time.ParseDuration(*c.Timeout)
		if err != nil {
			return cfg, nil, fmt.Errorf("invalid circuit breaker timeout: %w", err)
		}
		cfg.Timeout = timeout
	}
	codes := c.ErrorCodes
	if codes == nil {
		codes = []int{500, 502, 503, 504}
	}
	for _, code := range codes {
		if code < 100 || code > 599 {
			return cfg, nil, fmt.Errorf("invalid circuit breaker HTTP status code %d", code)
		}
	}
	return cfg, codes, nil
}
