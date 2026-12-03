package water_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/refraction-networking/water"
	"github.com/refraction-networking/water/internal/socket"
	"github.com/refraction-networking/water/transport/v0"
	"github.com/refraction-networking/water/transport/v1"
)

const (
	setupAddress = "127.0.0.1:0"
	setupHeader  = "\x00asm\x01\x00\x00\x00"
)

type setupVersion struct {
	name, prefix, suffix, control, worker string
	imports                               []string
	dialer                                func(context.Context, *water.Config) (water.Dialer, error)
	listener                              func(context.Context, *water.Config) (water.Listener, error)
	fixedDialer                           func(context.Context, *water.Config) (water.FixedDialer, error)
	relay                                 func(context.Context, *water.Config) (water.Relay, error)
	module                                func(water.Core) (setupWorker, error)
}

type setupWorker struct {
	initialize, start, close func() error
	core                     func() water.Core
}

var setupVersions = []setupVersion{
	{
		name:     "v0",
		prefix:   "_water_",
		control:  "cancel_with",
		worker:   "worker",
		imports:  []string{"host_dial", "host_accept"},
		dialer:   v0.NewDialerWithContext,
		listener: v0.NewListenerWithContext,
		relay:    v0.NewRelayWithContext,
		module: func(core water.Core) (setupWorker, error) {
			m := v0.UpgradeCore(core)
			return setupWorker{m.Initialize, m.Worker, m.Close, m.Core},
				m.LinkNetworkInterface(nil, nil)
		},
	},
	{
		name:    "v1",
		prefix:  "watm_",
		suffix:  "_v1",
		control: "ctrlpipe",
		worker:  "start",
		// Dialer uses water_dial_fixed (dial calls import 0), and FixedDialer uses water_dial (dial_fixed calls import 2).
		imports:     []string{"water_dial_fixed", "water_accept", "water_dial"},
		dialer:      v1.NewDialerWithContext,
		listener:    v1.NewListenerWithContext,
		fixedDialer: v1.NewFixedDialerWithContext,
		relay:       v1.NewRelayWithContext,
		module: func(core water.Core) (setupWorker, error) {
			m := v1.UpgradeCore(core)
			return setupWorker{m.Initialize, m.StartWorker, m.Close, m.Core},
				m.LinkNetworkInterface(nil, nil)
		},
	},
}

func TestConnSetupClosesNetworkSockets(t *testing.T) {
	for _, v := range setupVersions {
		ctx := t.Context()
		calls := []struct {
			name string
			run  func(*water.Config) error
		}{
			{"dial", func(cfg *water.Config) error {
				d, err := v.dialer(ctx, cfg)
				if err != nil {
					return err
				}
				_, err = d.DialContext(ctx, "tcp", setupAddress)
				return err
			}},
			{"accept", func(cfg *water.Config) error {
				return setupCall(ctx, cfg, v.listener, water.Listener.AcceptWATER)
			}},
			{"dial_fixed", func(cfg *water.Config) error {
				return setupCall(ctx, cfg, v.fixedDialer, water.FixedDialer.DialFixed)
			}},
		}
		if v.fixedDialer == nil {
			calls = calls[:2]
		}
		for _, tc := range calls {
			t.Run(v.name+"/"+tc.name, func(t *testing.T) {
				conn, peer := setupTCP(t)
				cfg := setupConfig(v, conn)
				cfg.NetworkListener = setupListener{accept: func() (net.Conn, error) { return conn, nil }}
				cfg.DialedAddressValidator = func(string, string) error { return nil }
				// Disable GC so finalizers can't close a leaked socket before the descriptor count.
				previous := debug.SetGCPercent(-1)
				defer debug.SetGCPercent(previous)
				before := setupFDCount(t)
				setupFailedConn(t, v, conn, tc.run(cfg))
				if after := setupFDCount(t); before >= 0 && after != before-1 {
					t.Errorf("open descriptors after failed setup = %d, want %d", after, before-1)
				}
				setupRead(t, peer)
			})
		}
	}
}

func setupCall[T any](ctx context.Context, cfg *water.Config, create func(context.Context, *water.Config) (T, error), call func(T) (water.Conn, error)) error {
	value, err := create(ctx, cfg)
	if err == nil {
		_, err = call(value)
	}
	return err
}

func setupConfig(v setupVersion, conn net.Conn) *water.Config {
	return &water.Config{
		TransportModuleBin: setupWASM(v, setupTrap),
		NetworkDialerFunc:  func(string, string) (net.Conn, error) { return conn, nil },
	}
}

func TestConnSetupClosesRejectedSocket(t *testing.T) {
	for _, v := range setupVersions {
		t.Run(v.name, func(t *testing.T) {
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			cfg := setupConfig(v, conn)
			cfg.NetworkListener = setupListener{}
			r, err := v.relay(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			err = r.RelayTo("tcp", setupAddress)
			if !errors.Is(err, syscall.EBADF) {
				t.Fatalf("RelayTo = %v, want EBADF", err)
			}
			setupRead(t, peer)
		})
	}
}

func TestListenAndRelayToClosesListenerOnError(t *testing.T) {
	for _, v := range setupVersions {
		t.Run(v.name, func(t *testing.T) {
			conn, _ := setupTCP(t)
			r, err := v.relay(t.Context(), setupConfig(v, conn))
			if err != nil {
				t.Fatal(err)
			}
			err = r.ListenAndRelayTo("tcp4", setupAddress, "tcp", setupAddress)
			setupFailedConn(t, v, conn, err)
			setupRebind(t, r)
		})
	}
}

func setupRebind(t *testing.T, r water.Relay) {
	t.Helper()
	addr := r.Addr()
	if addr == nil {
		t.Fatal("relay did not record the listener address")
	}
	lis, err := net.Listen("tcp4", addr.String())
	// Keep r reachable: it holds the listener, whose fd finalizer would otherwise close a leaked listener before the rebind.
	runtime.KeepAlive(r)
	if err != nil {
		t.Fatalf("binding %s again: %v", addr, err)
	}
	lis.Close()
}

func TestTransportModuleCloseAfterFailedInitialize(t *testing.T) {
	for _, v := range setupVersions {
		t.Run(v.name, func(t *testing.T) {
			m := newSetupWorker(t, v, &water.Config{TransportModuleBin: setupWASM(v, nil)}, nil)
			if err := m.initialize(); err == nil {
				t.Fatal("Initialize succeeded without an init export")
			}
			ctx := m.core().Context()
			_ = m.close()
			if m.core() != nil {
				t.Fatal("Close did not release the core")
			}
			if err := ctx.Err(); err != context.Canceled {
				t.Errorf("core context error after Close = %v, want context.Canceled", err)
			}
		})
	}
}

func TestWorkerControlSocket(t *testing.T) {
	for _, v := range setupVersions {
		t.Run(v.name+"/push_failure", func(t *testing.T) {
			var peer net.Conn
			core := &setupCore{
				insertErr: errors.New("insert failed"),
				onInsert:  func(conn net.Conn) { peer = setupCopyControl(t, conn) },
			}
			cfg := &water.Config{TransportModuleBin: setupWASM(v, setupOK)}
			m := newSetupWorker(t, v, cfg, core)
			if err := m.initialize(); err != nil {
				t.Fatal(err)
			}

			setupWantError(t, m.start(), "pushing cancel pipe failed: insert failed")
			if err := core.control.SetDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
				t.Errorf("guest control socket SetDeadline = %v, want net.ErrClosed", err)
			}
			if setupRead(t, peer) {
				setupWantError(t, m.close(), "water: Transport Module is cancelled")
			}
		})

		t.Run(v.name+"/registration_failure", func(t *testing.T) {
			core := new(setupCore)
			cfg := &water.Config{TransportModuleBin: setupWASM(v, setupTrap)}
			m := newSetupWorker(t, v, cfg, core)
			if err := m.initialize(); err != nil {
				t.Fatal(err)
			}
			setupWantError(t, m.start(), "unreachable")
			if !setupRead(t, core.control) {
				return
			}
			setupWantError(t, m.close(), "water: Transport Module is cancelled")
			if err := core.control.SetDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
				t.Errorf("guest control socket SetDeadline after Close = %v, want net.ErrClosed", err)
			}
		})
	}
}

func setupCopyControl(t *testing.T, control net.Conn) net.Conn {
	t.Helper()
	// Keep a guest-side handle readable after a rejected push closes the original.
	file, err := control.(*net.TCPConn).File()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	conn, err := net.FileConn(file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type setupListener struct {
	net.Listener
	accept func() (net.Conn, error)
}

func (l setupListener) Accept() (net.Conn, error) { return l.accept() }

type setupCore struct {
	water.Core
	control   net.Conn
	insertErr error
	onInsert  func(net.Conn)
}

func (c *setupCore) InsertConn(conn net.Conn) (int32, error) {
	c.control = conn
	if c.onInsert != nil {
		c.onInsert(conn)
	}
	if c.insertErr != nil {
		return 0, c.insertErr
	}
	return c.Core.InsertConn(conn)
}

func newSetupWorker(t *testing.T, v setupVersion, cfg *water.Config, record *setupCore) setupWorker {
	t.Helper()
	core, err := water.NewCoreWithContext(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })
	if record != nil {
		record.Core = core
		core = record
	}
	m, err := v.module(core)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func setupWantError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("setup error = %v, want %q", err, want)
	}
}

func setupRead(t *testing.T, conn net.Conn) bool {
	t.Helper()
	if conn == nil {
		t.Fatal("socket was not inserted")
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := conn.Read(b[:]); !errors.Is(err, io.EOF) {
		t.Errorf("socket read = %v, want EOF", err)
		return false
	}
	return true
}

func setupTCP(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	conn, peer, err := socket.TCPConnPair(setupAddress)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	t.Cleanup(func() { _ = peer.Close() })
	return conn, peer
}

func setupFailedConn(t *testing.T, v setupVersion, conn net.Conn, err error) {
	t.Helper()
	setupWantError(t, err, "calling "+v.prefix+v.control+v.suffix)
	if err := conn.SetDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
		t.Errorf("network socket SetDeadline = %v, want net.ErrClosed", err)
	}
}

func setupFDCount(t *testing.T) int {
	t.Helper()
	dir, ok := map[string]string{"linux": "/proc/self/fd", "darwin": "/dev/fd"}[runtime.GOOS]
	if !ok {
		return -1
	}
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Readdirnames skips the per-entry stat that fails for /dev/fd on darwin.
	names, err := f.Readdirnames(-1)
	if err != nil {
		t.Fatal(err)
	}
	return len(names)
}

const (
	setupOpUnreachable = 0x00
	setupOpEnd         = 0x0b
	setupOpCall        = 0x10
	setupOpI32Const    = 0x41
)

var (
	setupOK   = []byte{setupOpI32Const, 0}
	setupTrap = []byte{setupOpUnreachable}
)

func setupWASM(v setupVersion, control []byte) []byte {
	wasm := []byte(setupHeader)
	section := func(id byte, data []byte) {
		wasm = binary.AppendUvarint(append(wasm, id), uint64(len(data)))
		wasm = append(wasm, data...)
	}
	section(1, []byte{3, // Type section.
		0x60, 0, 1, 0x7f,
		0x60, 1, 0x7f, 1, 0x7f,
		0x60, 4, 0x7f, 0x7f, 0x7f, 0x7f, 1, 0x7f,
	})
	imports := []byte{byte(len(v.imports))}
	for i, name := range v.imports {
		imports = append(imports, 3, 'e', 'n', 'v', byte(len(name)))
		imports = append(imports, name...)
		imports = append(imports, 0, []byte{0, 0, 2}[i]) // Only water_dial takes four arguments.
	}
	section(2, imports) // Import section.

	functions, exports, code := []byte{0}, []byte{0}, []byte{0}
	export := func(name string, sig byte, body []byte) {
		name = v.prefix + name + v.suffix
		exports = append(exports, byte(len(name)))
		exports = append(exports, name...)
		exports = append(exports, 0, byte(len(v.imports))+functions[0])
		functions = append(functions, sig)
		code = append(code, byte(len(body)+2), 0)
		code = append(append(code, body...), setupOpEnd)
		functions[0]++
		exports[0]++
		code[0]++
	}
	if control != nil {
		export("init", 0, setupOK)
		export(v.control, 1, control)
	}
	export("dial", 1, []byte{setupOpCall, 0})
	export("accept", 1, []byte{setupOpCall, 1})
	export("associate", 0, []byte{setupOpCall, 0})
	export(v.worker, 0, setupOK)
	if v.fixedDialer != nil {
		export("dial_fixed", 1, []byte{
			setupOpI32Const, 0, setupOpI32Const, 0, setupOpI32Const, 0, setupOpI32Const, 0,
			setupOpCall, 2,
		})
	}
	section(3, functions)       // Function section.
	section(5, []byte{1, 0, 1}) // Memory section.
	section(7, exports)         // Export section.
	section(10, code)           // Code section.
	return wasm
}
