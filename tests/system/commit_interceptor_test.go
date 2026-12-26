package system

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

const commitResponse = "C\x00\x00\x00\x0bCOMMIT\x00"

func TestLostAckCleanupRead(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	must(t, client.SetDeadline(time.Now().Add(5*time.Second)))
	var armed, observed atomic.Bool
	armed.Store(true)
	c := &lostAck{Conn: client, armed: &armed, observed: &observed}
	const query = "Q\x00\x00\x00\x0bcommit\x00"
	go func() {
		var request [len(query)]byte
		if _, err := io.ReadFull(server, request[:]); err == nil {
			io.WriteString(server, commitResponse)
		}
	}()
	_, err := c.Write([]byte(query))
	must(t, err)
	var buf [32]byte
	if n, err := c.Read(buf[:]); n != 0 || err == nil || !observed.Load() {
		t.Fatal("missing interception")
	}
	// pgconn.asyncClose drains the connection after the original read error.
	if n, err := c.Read(buf[:]); n != 0 || err == nil || !observed.Load() {
		t.Fatal("cleanup erased commit evidence")
	}
}
func TestLostAckFraming(t *testing.T) {
	const other = "C\x00\x00\x00\x0bSELECT\x00"
	const ready = "Z\x00\x00\x00\x05I"
	for _, tc := range []struct {
		name, wire, want      string
		armed, drop, fragment bool
	}{
		{"fragmented", other + commitResponse, other, true, true, true},
		{"coalesced", other + commitResponse + ready, other, true, true, false},
		{"claim", commitResponse + ready, commitResponse + ready, false, false, false},
		{"rollback", "C\x00\x00\x00\x0dROLLBACK\x00" + ready, "C\x00\x00\x00\x0dROLLBACK\x00" + ready, true, false, false},
		{"truncated", commitResponse[:11], "", true, false, false},
		{"embedded", "d\x00\x00\x00\x10" + commitResponse, "d\x00\x00\x00\x10" + commitResponse, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			must(t, client.SetDeadline(time.Now().Add(5*time.Second)))
			var armed, observed atomic.Bool
			armed.Store(tc.armed)
			c := &lostAck{Conn: client, armed: &armed, observed: &observed}
			go func() {
				defer server.Close()
				if tc.fragment {
					for i := range len(tc.wire) {
						if _, err := io.WriteString(server, tc.wire[i:i+1]); err != nil {
							return
						}
					}
				} else {
					io.WriteString(server, tc.wire)
				}
			}()
			var got []byte
			var buf [2]byte
			for {
				n, err := c.Read(buf[:])
				got = append(got, buf[:n]...)
				if err != nil {
					if tc.drop && err != io.ErrUnexpectedEOF {
						t.Fatalf("unexpected error %v", err)
					}
					break
				}
			}
			if string(got) != tc.want || observed.Load() != tc.drop {
				t.Fatalf("forwarded %q intercepted=%v", got, observed.Load())
			}
		})
	}
}
