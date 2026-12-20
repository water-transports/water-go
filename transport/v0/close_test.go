package v0

import (
	"context"
	_ "embed"
	"errors"
	"io"
	"net"
	"runtime"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/refraction-networking/water"
	"github.com/refraction-networking/water/internal/socket"
)

//go:embed testdata/plain.wasm
var wasmPlainInternal []byte

func TestConnCloseClosesCallerSocket(t *testing.T) {
	conn, _ := dialPeer(t, t.Context(), t.Context())
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("read after Close = %v, want net.ErrClosed", err)
	}
}

// When the peer closes, the caller gets io.EOF after everything else, and the module is closed, but
// not earlier.
func TestConnEndsWhenPeerCloses(t *testing.T) {
	for _, role := range []string{"dialer", "listener"} {
		t.Run(role, func(t *testing.T) {
			conn, peer := connectPeer(t, role)
			tm := conn.tm
			if _, err := peer.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			if err := peer.Close(); err != nil {
				t.Fatal(err)
			}
			t.Logf("the worker exited with %v", <-tm.WorkerErrored())
			time.Sleep(50 * time.Millisecond)
			if tm.Core() == nil {
				t.Fatal("the module was closed before the caller had read everything")
			}

			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			if data, err := io.ReadAll(conn); err != nil || string(data) != "hello" {
				t.Fatalf("read %q, %v, want hello", data, err)
			}
			for deadline := time.Now().Add(5 * time.Second); tm.Core() != nil; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the module was not closed after the caller had read everything")
				}
			}
			if _, err := conn.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("another read returned %v, want io.EOF", err)
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("first Close returned %v", err)
			}
		})
	}
}

// When the peer resets the connection, the caller gets an error and not io.EOF, also if it only writes.
func TestConnFailsWhenPeerResets(t *testing.T) {
	for _, role := range []string{"dialer", "listener"} {
		t.Run(role, func(t *testing.T) {
			conn, peer := connectPeer(t, role)
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			_ = peer.SetLinger(0)
			if err := peer.Close(); err != nil {
				t.Fatal(err)
			}

			check := func(op string, err error) {
				t.Helper()
				if opErr, ok := err.(*net.OpError); !ok || opErr.Op != op || !errors.Is(err, syscall.EIO) {
					t.Fatalf("%s returned %v, want a net.OpError with EIO", op, err)
				}
			}
			var err error
			for err == nil { // until the worker has noticed
				_, err = conn.Write([]byte("x"))
			}
			check("write", err)
			for range 2 {
				_, err = conn.Read(make([]byte, 1))
				check("read", err)
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("first Close returned %v", err)
			}
		})
	}
}

// The caller gets everything that the worker sent before it exited, and then io.EOF or an error if
// the worker failed, even if it writes something that the worker did not read. Then everything is
// closed.
func TestConnReadsRemainingDataAfterWorkerExit(t *testing.T) {
	for name, test := range map[string]struct{ exitErr, want error }{
		"success":    {nil, io.EOF},
		"older WATM": {syscall.EPIPE, io.EOF}, // which returns this whenever a connection ends
		"failure":    {syscall.EIO, syscall.EIO},
	} {
		t.Run(name, func(t *testing.T) {
			tm := newInitializedModule(t)
			reverseCallerConn, callerConn, err := socket.TCPConnPair()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tm.PushConn(reverseCallerConn); err != nil {
				t.Fatal(err)
			}
			const size = 8 << 20 // a part of it is still in the buffers when the worker exits
			startWorker(t, tm, func() error {
				if _, err := reverseCallerConn.Write(make([]byte, size)); err != nil {
					return err
				}
				return test.exitErr
			})
			conn := &Conn{tm: tm, callerConn: callerConn, reverseCallerConn: reverseCallerConn, dstConn: callerConn}
			closed := make(chan struct{})
			go func() {
				conn.closeOnWorkerError()
				close(closed)
			}()

			_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
			buf := make([]byte, 64<<10)
			for read := 0; ; {
				n, err := conn.Read(buf)
				if read += n; err != nil {
					if !errors.Is(err, test.want) || read != size {
						t.Fatalf("read %d of %d bytes, then %v, want %v", read, size, err, test.want)
					}
					break
				}
				if _, err := conn.Write([]byte("x")); err != nil && !errors.Is(err, test.want) {
					t.Fatalf("write after %d of %d bytes were read: %v", read, size, err)
				}
			}
			waitFor(t, closed) // now that everything was read, and not only after Close
			if err := conn.Close(); err != nil {
				t.Fatalf("first Close returned %v", err)
			}
		})
	}
}

// If the worker exits during a write, the caller must not take what it wrote for sent. It can still read
// what is left.
func TestConnWriteFailsAfterWorkerExit(t *testing.T) {
	for name, test := range map[string]struct{ exitErr, wantWrite, wantRead error }{
		"success": {nil, syscall.EPIPE, nil},
		"failure": {syscall.EIO, syscall.EIO, syscall.EIO},
	} {
		t.Run(name, func(t *testing.T) {
			tm := newInitializedModule(t)
			reverseCallerConn, callerConn, err := socket.TCPConnPair()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tm.PushConn(reverseCallerConn); err != nil {
				t.Fatal(err)
			}
			startWorker(t, tm, func() error {
				if _, err := reverseCallerConn.Write([]byte("hello")); err != nil {
					return err
				}
				if _, err := reverseCallerConn.Read(make([]byte, 1)); err != nil { // the caller is writing
					return err
				}
				return test.exitErr
			})
			conn := &Conn{tm: tm, callerConn: callerConn, reverseCallerConn: reverseCallerConn, dstConn: callerConn}
			go conn.closeOnWorkerError()

			_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
			_, err = conn.Write(make([]byte, 64<<20))
			for err == nil && runtime.GOOS == "windows" {
				// If nothing else waits to be sent, Windows accepts a write of any size at once, also
				// with plain TCP. So the worker exits after this write, and a later one has to fail.
				time.Sleep(time.Millisecond)
				_, err = conn.Write([]byte("x"))
			}
			for range 2 { // and not only once
				if opErr, ok := err.(*net.OpError); !ok || opErr.Op != "write" || !errors.Is(err, test.wantWrite) {
					t.Fatalf("write returned %v, want a net.OpError with %v", err, test.wantWrite)
				}
				_, err = conn.Write([]byte("x"))
			}
			if data, err := io.ReadAll(conn); !errors.Is(err, test.wantRead) || string(data) != "hello" {
				t.Fatalf("read %q, then %v, want hello, then %v", data, err, test.wantRead)
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("first Close returned %v", err)
			}
		})
	}
}

func TestConnCloseSendsRemainingData(t *testing.T) {
	for range 10 {
		conn, peer := dialPeer(t, t.Context(), t.Context())
		if _, err := conn.Write([]byte("hello")); err != nil {
			t.Fatal(err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
		if data, err := io.ReadAll(peer); err != nil || string(data) != "hello" {
			t.Fatalf("the peer read %q, %v, want hello", data, err)
		}
	}
}

// halfClosingPipe is one end of a [net.Pipe] for which CloseWrite does nothing.
type halfClosingPipe struct{ net.Conn }

func (halfClosingPipe) CloseWrite() error { return nil }

// A WATM that does not exit when the caller's end is closed is told to, but not too early, because
// it may still be sending.
func TestConnCloseTellsWorkerToExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := newInitializedModule(t)
		exitR, exitW := net.Pipe()
		startWorker(t, tm, func() error {
			_, err := exitR.Read(make([]byte, 1))
			return err
		})
		_ = tm.backgroundWorker.cancelSocket.Close()
		tm.backgroundWorker.cancelSocket = exitW
		callerConn, _ := net.Pipe()
		conn := &Conn{tm: tm, callerConn: halfClosingPipe{callerConn}}
		start := time.Now()
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != closeTimeout {
			t.Fatalf("the worker was told to exit after %v, want %v", d, closeTimeout)
		}
	})
}

// If the setup fails, no worker is running that Close could wait for.
func TestSetupErrorDoesNotWaitForWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		callerConn, _ := net.Pipe()
		conn := &Conn{tm: newInitializedModule(t), callerConn: halfClosingPipe{callerConn}}
		start := time.Now()
		conn.closeOnSetupError(errors.New("setup failed"))
		if d := time.Since(start); d != 0 {
			t.Fatalf("it took %v to clean up", d)
		}
	})
}

func TestCloseEndsWorkerAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := newInitializedModule(t)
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
	t.Run("relay", func(t *testing.T) { testConnCloseLetsWorkerFinish(t, false) })
	t.Run("caller", func(t *testing.T) { testConnCloseLetsWorkerFinish(t, true) })
}

func testConnCloseLetsWorkerFinish(t *testing.T, hasCaller bool) {
	synctest.Test(t, func(t *testing.T) {
		tm := newInitializedModule(t)
		ctx := tm.Core().Context()
		sent := make(chan struct{})
		startWorker(t, tm, func() error {
			<-sent
			return nil
		})
		conn := &Conn{tm: tm}
		if hasCaller {
			callerConn, _ := net.Pipe()
			conn.callerConn = halfClosingPipe{callerConn}
		}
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
		tm := newInitializedModule(t)
		callerConn, reverseCallerConn := net.Pipe()
		startWorker(t, tm, func() error {
			_, err := reverseCallerConn.Write([]byte("hello")) // blocks until somebody reads it
			return err
		})
		conn := &Conn{tm: tm, callerConn: callerConn}
		_ = callerConn.SetDeadline(time.Now()) // the caller may have used this to end its reads
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-tm.WorkerErrored(); err != nil {
			t.Fatalf("the worker could not send to the caller: %v", err)
		}
	})
}

// stopWorker must end a worker in a host function that waits for a connection.
func TestStopWorkerWaitingForConnection(t *testing.T) {
	tm := newInitializedModule(t)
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
		_ = tm.stopWorker()
		close(stopped)
	}()
	waitFor(t, stopped)
}

// pollWATM is a WATM with a worker that only waits in poll_oneoff, for the connection that was passed
// to its export subscribe. Append 1 to wait until it can read, or 2 until it can write.
const pollWATM = "" +
	"\x00asm\x01\x00\x00\x00" +
	"\x01\x15\x04`\x04\x7f\x7f\x7f\x7f\x01\x7f`\x00\x01\x7f`\x01\x7f\x01\x7f`\x00\x00" + // types
	"\x027\x02\x16wasi_snapshot_preview1\x0bpoll_oneoff\x00\x00\x03env\x0ahost_defer\x00\x03" + // imports
	"\x03\x05\x04\x01\x02\x02\x01" + // functions
	"\x05\x03\x01\x00\x01" + // memory
	"\x07@\x04\x0b_water_init\x00\x02\x12_water_cancel_with\x00\x03\x09subscribe\x00\x04\x0d_water_worker\x00\x05" + // exports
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
			if err := tm.Worker(); err != nil {
				t.Fatal(err)
			}

			stopped := make(chan struct{})
			go func() {
				time.Sleep(50 * time.Millisecond) // the worker is in poll_oneoff now
				_ = tm.stopWorker()
				close(stopped)
			}()
			waitFor(t, stopped)
		})
	}
}

func TestConnCloseStopsWorkerSendingToCaller(t *testing.T) {
	tm := newInitializedModule(t)
	reverseCallerConn, callerConn, err := socket.TCPConnPair()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tm.PushConn(reverseCallerConn); err != nil {
		t.Fatal(err)
	}
	startWorker(t, tm, func() error {
		for { // without looking at the cancel pipe
			if _, err := reverseCallerConn.Write(make([]byte, 64<<10)); err != nil {
				return err
			}
		}
	})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		for range tm.WorkerErrored() {
		}
	}()
	conn := &Conn{tm: tm, callerConn: callerConn}
	go func() { _ = conn.Close() }()
	waitFor(t, exited)
}

func newInitializedModule(t *testing.T) *TransportModule {
	t.Helper()
	core, err := water.NewCoreWithContext(t.Context(), &water.Config{TransportModuleBin: wasmPlainInternal})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })
	tm := UpgradeCore(core)
	if err := tm.LinkNetworkInterface(NewManagedDialer("tcp", "unused", net.Dial), nil); err != nil {
		t.Fatal(err)
	}
	if err := tm.Initialize(); err != nil {
		t.Fatal(err)
	}
	return tm
}

// startWorker runs worker in place of the WATM's worker, which reacts to the cancel pipe.
func startWorker(t *testing.T, tm *TransportModule, worker func() error) {
	t.Helper()
	tm.backgroundWorker._worker = func() (int32, error) { return 0, worker() }
	if err := tm.Worker(); err != nil {
		t.Fatal(err)
	}
}

// connectPeer returns both ends of a connection through the WATM.
func connectPeer(t *testing.T, role string) (*Conn, *net.TCPConn) {
	t.Helper()
	if role == "dialer" {
		return dialPeer(t, t.Context(), t.Context())
	}
	peerListener := listenTCP(t)
	l, err := NewListenerWithContext(t.Context(), &water.Config{TransportModuleBin: wasmPlainInternal, NetworkListener: peerListener})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := net.DialTCP("tcp", nil, peerListener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	conn, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*Conn), peer
}

// dialPeer returns both ends of a connection through the WATM.
func dialPeer(t *testing.T, dialerCtx, dialCtx context.Context) (*Conn, *net.TCPConn) {
	t.Helper()
	peerListener := listenTCP(t)
	d, err := NewDialerWithContext(dialerCtx, &water.Config{TransportModuleBin: wasmPlainInternal})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := d.DialContext(dialCtx, "tcp", peerListener.Addr().String())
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

func listenTCP(t *testing.T) *net.TCPListener {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	_ = l.SetDeadline(time.Now().Add(5 * time.Second))
	return l
}

func waitFor[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
		var zero T
		return zero
	}
}
