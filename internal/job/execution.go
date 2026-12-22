package job

import (
	"strings"
	"unicode/utf8"
)

const MaxExcerpt = 8192

// Only fixed categories cross the persistence and logging boundaries.
// The empty category denotes an intact HTTP 2xx response.
type Failure string

const (
	InvalidTask   Failure = "invalid_task"
	NetworkPolicy Failure = "network_policy"
	DNS           Failure = "dns_failure"
	TLS           Failure = "tls_failure"
	Connection    Failure = "connection_failure"
	HTTPStatus    Failure = "http_status"
	ResponseRead  Failure = "response_read"
	Timeout       Failure = "timeout"
	Interrupted   Failure = "interrupted"
	LeaseBudget   Failure = "insufficient_lease"
)

type ExecutionResult struct {
	HTTPStatus int // zero when no valid HTTP status was received
	Response   string
	Failure    Failure
}

func (r ExecutionResult) Valid() bool {
	if len(r.Response) > MaxExcerpt || !utf8.ValidString(r.Response) || strings.ContainsRune(r.Response, 0) {
		return false
	}
	code := r.HTTPStatus
	if code != 0 && (code < 100 || code > 599) {
		return false
	}
	success := code >= 200 && code <= 299
	switch r.Failure {
	case "":
		return success
	case HTTPStatus:
		return code != 0 && !success
	case ResponseRead, Timeout, Interrupted:
		return true
	case InvalidTask, NetworkPolicy, DNS, TLS, Connection, LeaseBudget:
		return code == 0
	default:
		return false
	}
}
