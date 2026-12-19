package socket_test

import (
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/refraction-networking/water/internal/socket"
)

func TestTCPConnPair(t *testing.T) {
	c1, c2, err := socket.TCPConnPair()
	if err != nil {
		if c1 == nil || c2 == nil {
			t.Fatal(err)
		} else { // likely due to Close() call errored
			t.Logf("socket.TCPConnPair returned non-fatal error: %v", err)
		}
	}

	runtime.GC()
	time.Sleep(100 * time.Microsecond)

	// test c1 -> c2
	err = testIO(c1, c2, 1000, 1024, 0)
	if err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	time.Sleep(100 * time.Microsecond)

	// test c2 -> c1
	err = testIO(c2, c1, 1000, 1024, 0)
	if err != nil {
		t.Fatal(err)
	}
}

func TestLinger(t *testing.T) {
	for name, closePeer := range map[string]bool{"peer closes": true, "peer does not close": false} {
		t.Run(name, func(t *testing.T) {
			conn, peer, err := socket.TCPConnPair()
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			defer peer.Close()
			if _, err := conn.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			if _, err := peer.Write([]byte("never read")); err != nil {
				t.Fatal(err)
			}

			timeout := time.Minute
			if !closePeer {
				timeout = 50 * time.Millisecond
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				socket.Linger(conn, timeout)
			}()

			_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
			if data, err := io.ReadAll(peer); err != nil || string(data) != "hello" {
				t.Fatalf("read %q, %v, want hello", data, err)
			}
			if closePeer {
				_ = peer.Close()
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Linger did not return")
			}
		})
	}
}
