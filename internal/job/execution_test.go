package job

import (
	"strings"
	"testing"
)

func TestExecutionResult(t *testing.T) {
	for _, r := range []ExecutionResult{{}, {HTTPStatus: 300}, {HTTPStatus: 200, Failure: HTTPStatus}, {HTTPStatus: 600, Failure: ResponseRead}, {Failure: "arbitrary remote message"}, {HTTPStatus: 200, Response: "\x00"}, {HTTPStatus: 200, Response: "\xff"}, {HTTPStatus: 200, Response: strings.Repeat("x", 8193)}} {
		if r.Valid() {
			t.Fatal("accepted invalid result")
		}
	}
	for _, f := range []Failure{InvalidTask, NetworkPolicy, DNS, TLS, Connection, ResponseRead, Timeout, Interrupted, LeaseBudget} {
		if !(ExecutionResult{Failure: f}).Valid() {
			t.Error(f)
		}
	}
}
