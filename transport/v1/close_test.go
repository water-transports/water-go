package v1

import (
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/refraction-networking/water"
	"github.com/refraction-networking/water/internal/socket"
)

// dialPeer returns both ends of a connection through the WATM.
func dialPeer(t *testing.T) (*Conn, *net.TCPConn) {
	t.Helper()
	peerListener := listenTCP(t)
	d, err := NewDialerWithContext(t.Context(), &water.Config{TransportModuleBin: sharedPlain})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := d.DialContext(t.Context(), "tcp", peerListener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	peer, err := peerListener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return conn.(*Conn), peer
}

func TestConnCloseClosesCallerSocket(t *testing.T) {
	conn, _ := dialPeer(t)
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("read after Close = %v, want net.ErrClosed", err)
	}
}

func TestConnReadsRemainingDataAfterWorkerError(t *testing.T) {
	conn, peer := dialPeer(t)
	if _, err := peer.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Close(); err != nil { // this WATM returns an error then
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		for {
			conn.tmMutex.Lock()
			tm := conn.tm
			conn.tmMutex.Unlock()
			if tm == nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	waitFor(t, closed)

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if data, err := io.ReadAll(conn); err != nil || string(data) != "hello" {
		t.Fatalf("read %q, %v after the worker exited, want hello", data, err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("first Close returned %v", err)
	}
}

// startWorker runs worker in place of the WATM's worker, which reacts to the control pipe.
func startWorker(t *testing.T, tm *TransportModule, worker func() error) {
	t.Helper()
	tm.backgroundWorker._start = func() (int32, error) { return 0, worker() }
	if err := tm.StartWorker(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseEndsWorkerAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := newInitializedModule(t, t.Context())
		ctx := tm.Core().Context()
		startWorker(t, tm, func() error {
			<-ctx.Done()
			return ctx.Err()
		})
		start := time.Now()
		_ = tm.Close()
		if d := time.Since(start); d != workerTimeout {
			t.Fatalf("Close ended the worker after %v, want %v", d, workerTimeout)
		}
	})
}

func TestConnCloseLetsWorkerFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := newInitializedModule(t, t.Context())
		ctx := tm.Core().Context()
		sent := make(chan struct{})
		startWorker(t, tm, func() error {
			<-sent
			return nil
		})
		conn := &Conn{tm: tm}
		start := time.Now()
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != callerCloseDelay+closeTimeout {
			t.Fatalf("Close returned after %v, want %v", d, callerCloseDelay+closeTimeout)
		}
		time.Sleep(time.Minute)
		if err := ctx.Err(); err != nil {
			t.Fatalf("Close ended a worker that was still sending: %v", err)
		}
		close(sent)
		synctest.Wait()
		if tm.Core() != nil {
			t.Fatal("the module is not closed after its worker exited")
		}
	})
}

func TestConnCloseDiscardsUnreadData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := newInitializedModule(t, t.Context())
		callerConn, reverseCallerConn := net.Pipe()
		startWorker(t, tm, func() error {
			_, err := reverseCallerConn.Write([]byte("hello")) // blocks until somebody reads it
			return err
		})
		conn := &Conn{tm: tm, callerConn: callerConn}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if err := tm.ExitedWith(); err != nil {
			t.Fatalf("the worker could not send to the caller: %v", err)
		}
	})
}

// stopWorker must end a worker in a host function that waits for a connection.
func TestStopWorkerWaitingForConnection(t *testing.T) {
	tm := newInitializedModule(t, t.Context())
	pushed, peer, err := socket.TCPConnPair()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if _, err := tm.PushConn(pushed); err != nil {
		t.Fatal(err)
	}
	startWorker(t, tm, func() error {
		_, err := pushed.Read(make([]byte, 1))
		return err
	})
	stopped := make(chan struct{})
	go func() {
		tm.stopWorker()
		close(stopped)
	}()
	waitFor(t, stopped)
}

// pollWATM is a WATM with a worker that only waits in poll_oneoff, for the connection that was passed
// to its export subscribe. Append 1 to wait until it can read, or 2 until it can write.
const pollWATM = "" +
	"\x00asm\x01\x00\x00\x00" +
	"\x01\x12\x03`\x04\x7f\x7f\x7f\x7f\x01\x7f`\x00\x01\x7f`\x01\x7f\x01\x7f" + // types
	"\x02&\x01\x16wasi_snapshot_preview1\x0bpoll_oneoff\x00\x00" + // imports
	"\x03\x05\x04\x01\x02\x02\x01" + // functions
	"\x05\x03\x01\x00\x01" + // memory
	"\x07?\x04\x0cwatm_init_v1\x00\x01\x10watm_ctrlpipe_v1\x00\x02\x09subscribe\x00\x03\x0dwatm_start_v1\x00\x04" + // exports
	"\x0a%\x04\x04\x00A\x00\x0b\x04\x00A\x00\x0b\x0b\x00A\x10 \x006\x02\x00A\x00\x0b\x0d\x00A\x00A0A\x01A\xd0\x00\x10\x00\x0b" + // code
	"\x0b\x07\x01\x00A\x08\x0b\x01" // data: the type of the event, which is appended

// Closing a connection does not end poll_oneoff on Linux and macOS, only shutting it down does.
func TestStopPollingWorker(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("it is not known yet what ends poll_oneoff on Windows")
	}
	for mode, eventType := range map[string]byte{"read": 1, "write": 2} {
		t.Run(mode, func(t *testing.T) {
			core, err := water.NewCoreWithContext(t.Context(), &water.Config{TransportModuleBin: append([]byte(pollWATM), eventType)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = core.Close() })
			tm := UpgradeCore(core)
			if err := tm.Initialize(); err != nil {
				t.Fatal(err)
			}
			pushed, peer, err := socket.TCPConnPair()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if mode == "write" { // fill the send buffer
				_ = pushed.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
				for err == nil {
					_, err = pushed.Write(make([]byte, 64<<10))
				}
				_ = pushed.SetWriteDeadline(time.Time{})
			}
			fd, err := tm.PushConn(pushed)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := core.Invoke("subscribe", uint64(fd)); err != nil {
				t.Fatal(err)
			}
			if err := tm.StartWorker(); err != nil {
				t.Fatal(err)
			}

			stopped := make(chan struct{})
			go func() {
				time.Sleep(50 * time.Millisecond) // the worker is in poll_oneoff now
				tm.stopWorker()
				close(stopped)
			}()
			waitFor(t, stopped)
		})
	}
}

func TestConnCloseStopsWorkerSendingToCaller(t *testing.T) {
	tm := newInitializedModule(t, t.Context())
	reverseCallerConn, callerConn, err := socket.TCPConnPair()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tm.PushConn(reverseCallerConn); err != nil {
		t.Fatal(err)
	}
	startWorker(t, tm, func() error {
		for { // without looking at the control pipe
			if _, err := reverseCallerConn.Write(make([]byte, 64<<10)); err != nil {
				return err
			}
		}
	})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = tm.WaitWorker()
	}()
	conn := &Conn{tm: tm, callerConn: callerConn}
	go func() { _ = conn.Close() }()
	waitFor(t, exited)
}
