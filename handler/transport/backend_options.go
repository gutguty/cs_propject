package transport

import (
	"net/http"

	"github.com/coupergateway/couper/config"
	"github.com/coupergateway/couper/handler/validation"
	"github.com/coupergateway/couper/internal/circuitbreaker"
)

// BackendOptions represents the transport <BackendOptions> object.
type BackendOptions struct {
	CircuitBreaker           *circuitbreaker.Breaker
	CircuitBreakerErrorCodes []int
	RequestAuthz             []RequestAuthorizer
	HealthCheck              *config.HealthCheck
	OpenAPI                  *validation.OpenAPIOptions
}

type RequestAuthorizer interface {
	GetToken(req *http.Request) error
	RetryWithToken(req *http.Request, res *http.Response) (bool, error)

	value() (string, string)
}
