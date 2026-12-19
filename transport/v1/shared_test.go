package v1

import (
	"context"
	_ "embed"
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/refraction-networking/water"
	"github.com/refraction-networking/water/internal/socket"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
)

//go:embed testdata/plain.wasm
var sharedPlain []byte

func TestCanceledDialDisposesSetupResult(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	ready := make(chan struct{})
	defer closeIfOpen(ready)
	conn := &closeTrackedConn{closed: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := dialWithContext(ctx, func(context.Context) (water.Conn, error) {
			close(started)
			<-ready
			return conn, nil
		})
		done <- err
	}()
	waitFor(t, started)
	cancel()
	if err := waitFor(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("dial returned %v, want context canceled", err)
	}
	close(ready)
	select {
	case <-conn.closed:
	case <-time.After(time.Second):
		t.Fatal("connection completed after cancellation was not closed")
	}
}

type closeTrackedConn struct {
	water.Conn
	closed chan struct{}
}

func (c *closeTrackedConn) Close() error {
	close(c.closed)
	return nil
}

func TestCanceledDialClosesCallerSocket(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	caller, peer := net.Pipe()
	defer caller.Close()
	defer peer.Close()
	_, err := dialWithContext(ctx, func(context.Context) (water.Conn, error) {
		cancel()
		return &Conn{callerConn: caller}, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("dial returned %v, want context canceled", err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("caller socket read after canceled dial = %v, want EOF", err)
	}
}

func TestListenerCloseReleasesRuntime(t *testing.T) {
	config := &water.Config{TransportModuleBin: sharedPlain, NetworkListener: unusedListener{}}
	l, err := water.NewListenerWithContext(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	shared := l.(*Listener).shared
	if c, err := shared.NewCore(t.Context(), config); err == nil {
		_ = c.Close()
		t.Fatal("listener close left its runtime open to new cores")
	}
}

type unusedListener struct{ net.Listener }

func (unusedListener) Close() error { return nil }

func TestDialerCleanupsReleaseRuntime(t *testing.T) {
	for _, mode := range []string{"dial", "fixed"} {
		t.Run(mode, func(t *testing.T) {
			cfg := &water.Config{TransportModuleBin: sharedPlain}
			var shared sharedRuntime
			if mode == "fixed" {
				d, err := water.NewFixedDialerWithContext(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				shared = d.(*FixedDialer).shared
			} else {
				d, err := water.NewDialerWithContext(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				shared = d.(*Dialer).shared
			}
			t.Cleanup(shared.Release)
			waitForRelease(t, shared, cfg)
		})
	}
}

func TestDialerReusesDetectionCompilation(t *testing.T) {
	config := &water.Config{TransportModuleBin: sharedPlain}
	countGuestFunctions := func() (context.Context, *int) {
		count := new(int)
		return experimental.WithFunctionListenerFactory(t.Context(), experimental.FunctionListenerFactoryFunc(func(def api.FunctionDefinition) experimental.FunctionListener {
			if def.GoFunction() == nil {
				*count = *count + 1
			}
			return nil
		})), count
	}
	directCtx, directCount := countGuestFunctions()
	direct, err := NewDialerWithContext(directCtx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.(*Dialer).shared.Release()
	detectCtx, detectCount := countGuestFunctions()
	detected, err := water.NewDialerWithContext(detectCtx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer detected.(*Dialer).shared.Release()
	if *directCount == 0 || *detectCount != *directCount {
		t.Fatalf("detected constructor compiled %d guest functions, direct constructor compiled %d", *detectCount, *directCount)
	}
}

// newFailedCancelModule returns an initialized module whose cancel write fails.
func newFailedCancelModule(t *testing.T, ctx context.Context) *TransportModule {
	t.Helper()
	tm := newInitializedModule(t, ctx)
	tm.backgroundWorker.controlPipe = &CtrlPipe{Conn: failedCancelConn{}}
	return tm
}

func newInitializedModule(t *testing.T, ctx context.Context) *TransportModule {
	t.Helper()
	cfg := &water.Config{TransportModuleBin: sharedPlain}
	shared, err := newSharedRuntime(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(shared.Release)
	core, err := shared.NewCore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })
	tm := UpgradeCore(core)
	if err := tm.linkNetworkInterface(nil, nil, shared); err != nil {
		t.Fatal(err)
	}
	if err := tm.Initialize(); err != nil {
		t.Fatal(err)
	}
	return tm
}

func TestSharedWorkerCloseWaitsAfterCancelWriteError(t *testing.T) {
	var tm *TransportModule
	ctx := experimental.WithCloseNotifier(t.Context(), experimental.CloseNotifyFunc(func(context.Context, uint32) {
		select {
		case <-tm.backgroundWorker.exited:
		default:
			t.Error("instance closed before the worker exited")
		}
	}))
	tm = newFailedCancelModule(t, ctx)
	workerCtx := tm.Core().Context()
	go func() {
		<-workerCtx.Done()
		close(tm.backgroundWorker.exited)
	}()
	if err := tm.Close(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Close returned %v, want closed control pipe error", err)
	}
}

func TestSharedWorkerCloseClosesConnsAfterCancelWriteError(t *testing.T) {
	tm := newFailedCancelModule(t, t.Context())

	// The worker exits only once its pushed connection is closed, like one
	// blocked reading that socket.
	local, peer, err := socket.TCPConnPair()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if _, err := tm.PushConn(local); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = peer.Read(make([]byte, 1))
		close(tm.backgroundWorker.exited)
	}()

	closed := make(chan struct{})
	go func() {
		_ = tm.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for a worker blocked on a pushed connection")
	}
}

func TestConstructorsLeaveConfigUnmodified(t *testing.T) {
	constructors := map[string]func(context.Context, *water.Config) (any, error){
		"dialer":       func(ctx context.Context, c *water.Config) (any, error) { return NewDialerWithContext(ctx, c) },
		"fixed dialer": func(ctx context.Context, c *water.Config) (any, error) { return NewFixedDialerWithContext(ctx, c) },
		"listener": func(ctx context.Context, c *water.Config) (any, error) {
			c.NetworkListener = unusedListener{}
			return NewListenerWithContext(ctx, c)
		},
		"detected dialer": func(ctx context.Context, c *water.Config) (any, error) { return water.NewDialerWithContext(ctx, c) },
		"detected fixed dialer": func(ctx context.Context, c *water.Config) (any, error) {
			return water.NewFixedDialerWithContext(ctx, c)
		},
		"detected listener": func(ctx context.Context, c *water.Config) (any, error) {
			c.NetworkListener = unusedListener{}
			return water.NewListenerWithContext(ctx, c)
		},
	}
	for name, construct := range constructors {
		t.Run(name, func(t *testing.T) {
			cfg := &water.Config{TransportModuleBin: sharedPlain}
			transport, err := construct(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			if l, ok := transport.(water.Listener); ok {
				t.Cleanup(func() { _ = l.Close() })
			}
			if cfg.RuntimeConfigFactory != nil || cfg.ModuleConfigFactory != nil {
				t.Fatal("constructor modified the caller's config")
			}
		})
	}
}

type failedCancelConn struct{ net.Conn }

func (failedCancelConn) Write([]byte) (int, error) { return 0, net.ErrClosed }
func (failedCancelConn) Close() error              { return nil }

func TestCanceledDialClosesLateConnection(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		mode := "dial"
		if fixed {
			mode = "fixed"
		}
		t.Run(mode, func(t *testing.T) {
			peerListener := listenTCP(t)
			entered := make(chan struct{})
			unblock := make(chan struct{})
			defer closeIfOpen(unblock)
			cfg := &water.Config{
				TransportModuleBin:     sharedPlain,
				DialedAddressValidator: func(string, string) error { return nil },
				NetworkDialerFunc: func(_, _ string) (net.Conn, error) {
					close(entered)
					<-unblock
					return net.Dial("tcp", peerListener.Addr().String())
				},
			}
			cfg.RuntimeConfig().SetCloseOnContextDone(false)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var dial func() (water.Conn, error)
			if fixed {
				d, err := water.NewFixedDialerWithContext(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				dial = func() (water.Conn, error) { return d.DialFixedContext(ctx) }
			} else {
				d, err := water.NewDialerWithContext(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				dial = func() (water.Conn, error) { return d.DialContext(ctx, "tcp", peerListener.Addr().String()) }
			}
			done := make(chan error, 1)
			go func() {
				conn, err := dial()
				if conn != nil {
					_ = conn.Close()
				}
				done <- err
			}()
			waitFor(t, entered)
			cancel()
			if err := waitFor(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("dial returned %v, want context canceled", err)
			}
			close(unblock)
			peer, err := peerListener.AcceptTCP()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("peer read after canceled dial = %v, want EOF", err)
			}
		})
	}
}

func TestListenerCloseDuringAccept(t *testing.T) {
	underlying := listenTCP(t)
	peer, err := net.Dial("tcp", underlying.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	accepted := make(chan struct{})
	unblock := make(chan struct{})
	defer closeIfOpen(unblock)
	cfg := &water.Config{
		TransportModuleBin: sharedPlain,
		NetworkListener: &pausedListener{
			Listener: underlying, accepted: accepted, unblock: unblock,
		},
	}
	listener, err := water.NewListenerWithContext(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	type result struct {
		conn water.Conn
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := listener.AcceptWATER()
		done <- result{conn, err}
	}()
	waitFor(t, accepted)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	l := listener.(*Listener)
	if core, err := l.shared.NewCore(t.Context(), cfg); err == nil {
		_ = core.Close()
		t.Fatal("listener close left its runtime open to new cores")
	}
	if _, err := listener.AcceptWATER(); err == nil {
		t.Fatal("AcceptWATER succeeded after listener close")
	}
	close(unblock)
	got := waitFor(t, done)
	if got.err != nil {
		t.Fatalf("accept already holding a connection failed: %v", got.err)
	}
	defer got.conn.Close()
	checkTransfer(t, peer, got.conn)
}

func TestDialContextsAndOwnerLifetime(t *testing.T) {
	peerListener := listenTCP(t)
	peerAddress := peerListener.Addr().String()
	constructorCtx, cancelConstructor := context.WithCancel(t.Context())
	defer cancelConstructor()
	cfg := &water.Config{TransportModuleBin: sharedPlain}
	dialer, err := water.NewDialerWithContext(constructorCtx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	shared := dialer.(*Dialer).shared
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()

	dial := func(ctx context.Context) (water.Conn, net.Conn) {
		t.Helper()
		conn, err := dialer.DialContext(ctx, "tcp", peerAddress)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		peer, err := peerListener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peer.Close() })
		return conn, peer
	}
	first, firstPeer := dial(firstCtx)
	firstModuleCtx := first.(*Conn).tm.Core().Context()
	cancelConstructor()
	checkTransfer(t, firstPeer, first)
	second, secondPeer := dial(t.Context())
	cancelFirst()
	if err := firstModuleCtx.Err(); err != nil {
		t.Fatalf("first core's context after dial cancellation = %v, want nil", err)
	}
	checkTransfer(t, firstPeer, first)
	_ = first.Close()
	dialer = nil
	waitForRelease(t, shared, cfg)
	checkTransfer(t, secondPeer, second)
}

func waitForRelease(t *testing.T, shared sharedRuntime, cfg *water.Config) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		runtime.GC()
		core, err := shared.NewCore(t.Context(), cfg)
		if err != nil {
			break
		}
		_ = core.Close()
		if time.Now().After(deadline) {
			t.Fatal("garbage collecting the dialer did not release its runtime")
		}
	}
}

type pausedListener struct {
	net.Listener
	accepted chan<- struct{}
	unblock  <-chan struct{}
}

func (l *pausedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		close(l.accepted)
		<-l.unblock
	}
	return conn, err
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

func checkTransfer(t *testing.T, peer, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := peer.Write([]byte{'x'}); err != nil {
		t.Fatal(err)
	}
	var data [1]byte
	if _, err := io.ReadFull(conn, data[:]); err != nil || data[0] != 'x' {
		t.Fatalf("read = %q, %v; want x", data[:], err)
	}
}

func waitFor[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for connection setup")
		var zero T
		return zero
	}
}

func closeIfOpen(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// pausedRuntime pauses NewCore before the core is counted.
type pausedRuntime struct {
	sharedRuntime
	loading, resume chan struct{}
}

func (r *pausedRuntime) NewCore(ctx context.Context, cfg *water.Config) (water.Core, error) {
	close(r.loading)
	<-r.resume
	return r.sharedRuntime.NewCore(ctx, cfg)
}

func TestOwnerStaysAliveDuringCoreAcquisition(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		mode := "dial"
		if fixed {
			mode = "fixed"
		}
		t.Run(mode, func(t *testing.T) {
			cfg := &water.Config{TransportModuleBin: []byte("\x00asm\x01\x00\x00\x00")}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			shared, err := newSharedRuntime(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			paused := &pausedRuntime{sharedRuntime: shared, loading: make(chan struct{}), resume: make(chan struct{})}
			defer close(paused.resume)
			done := make(chan error, 1)
			func() {
				if fixed {
					d, err := newFixedDialer(t.Context(), cfg, paused)
					if err != nil {
						t.Fatal(err)
					}
					go func(d water.FixedDialer) {
						_, err := d.DialFixedContext(ctx)
						done <- err
					}(d)
					return
				}
				d, err := newDialer(t.Context(), cfg, paused)
				if err != nil {
					t.Fatal(err)
				}
				go func(d water.Dialer) {
					_, err := d.DialContext(ctx, "tcp", "unused")
					done <- err
				}(d)
			}()
			waitFor(t, paused.loading)
			cancel()
			if err := waitFor(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("dial returned %v, want context canceled", err)
			}
			for range 10 {
				runtime.GC()
				core, err := shared.NewCore(t.Context(), cfg)
				if err != nil {
					t.Fatalf("dialer released its runtime before acquiring a core: %v", err)
				}
				_ = core.Close()
			}
		})
	}
}

func TestRelayCloseBeforeStartReleasesRuntime(t *testing.T) {
	config := &water.Config{TransportModuleBin: sharedPlain}
	r, err := water.NewRelayWithContext(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	shared := r.(*Relay).pending
	if shared == nil {
		t.Fatal("relay built by version detection has no shared runtime")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if core, err := shared.NewCore(t.Context(), config); err == nil {
		_ = core.Close()
		t.Fatal("closing an unstarted relay left its runtime open to new cores")
	}
}
