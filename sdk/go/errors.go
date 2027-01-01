package continuum

import "fmt"

// ContinuumError is the base type for SDK-local failures.
type ContinuumError struct {
	Message string
}

func (e *ContinuumError) Error() string { return e.Message }

// ConfigurationError means the client was not configured correctly (missing
// base URL or token, or an invalid HTTP client/timeout). It is not an API
// response.
type ConfigurationError struct {
	Message string
}

func (e *ConfigurationError) Error() string { return e.Message }

// APIError represents a non-2xx response from the Continuum admin API.
// Message is the API's {"error": "..."} string when present, otherwise the
// truncated raw body; Body retains the full response text.
type APIError struct {
	StatusCode int
	Message    string
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

// TransportError represents a network failure, invalid JSON success body, or
// request construction failure. It does not carry an HTTP status.
type TransportError struct {
	Message string
	Cause   error
}

func (e *TransportError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}
