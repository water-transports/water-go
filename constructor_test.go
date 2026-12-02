package water_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/refraction-networking/water"
	_ "github.com/refraction-networking/water/transport/v1"
	"github.com/tetratelabs/wazero"
)

var constructors = []struct {
	name        string
	construct   func(context.Context, *water.Config) error
	notFoundErr error
}{
	{"dialer", constructAndClose(water.NewDialerWithContext), water.ErrDialerVersionNotFound},
	{"fixed_dialer", constructAndClose(water.NewFixedDialerWithContext), water.ErrFixedDialerVersionNotFound},
	{"listener", constructAndClose(water.NewListenerWithContext), water.ErrListenerVersionNotFound},
	{"relay", constructAndClose(water.NewRelayWithContext), water.ErrRelayVersionNotFound},
}

func TestConstructorsReleaseDetectionContext(t *testing.T) {
	for _, ctor := range constructors {
		for _, tc := range []struct {
			name           string
			wasm           []byte
			wantErr        error
			wantCompileErr bool
		}{
			{"v1", wasmPlain, nil, false},
			{"unrecognized", wasmWithExport("unrecognized"), ctor.notFoundErr, false},
			{"malformed", []byte("not wasm"), nil, true},
		} {
			t.Run(ctor.name+"/"+tc.name, func(t *testing.T) {
				parent := &constructorParentContext{Context: t.Context()}
				cfg := constructorConfig(t, tc.wasm)
				err := ctor.construct(parent, cfg)
				if tc.wantCompileErr {
					const want = "water: (*Runtime).CompileModule returned error: invalid magic number"
					cause := errors.Unwrap(err)
					if cause == nil || cause.Error() != "invalid magic number" || err.Error() != want {
						t.Errorf("constructor returned %v, want wrapped compile error %q", err, want)
					}
				} else if !errors.Is(err, tc.wantErr) {
					t.Fatalf("constructor returned %v, want %v", err, tc.wantErr)
				}
				if pending := parent.registrations.Load() - parent.stopped.Load(); pending != 0 {
					t.Errorf("parent still holds %d child context registration(s), want 0", pending)
				}
			})
		}
	}
}

func TestVersionDetectionPreservesCompiledCore(t *testing.T) {
	ctx := t.Context()
	cfg := constructorConfig(t, wasmWithExport("unrecognized"))
	core, err := water.NewCoreWithContext(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}

	if err := constructAndClose(water.NewDialerWithContext)(ctx, cfg); !errors.Is(err, water.ErrDialerVersionNotFound) {
		t.Errorf("detecting the dialer version returned %v, want %v", err, water.ErrDialerVersionNotFound)
	}
	if err := core.Instantiate(); err != nil {
		t.Fatalf("instantiating the previously compiled core: %v", err)
	}
	// Register cleanup only after Instantiate succeeds because a failed instantiation
	// leaves a typed-nil instance that panics on Close.
	t.Cleanup(func() { _ = core.Close() })
}

type constructorParentContext struct {
	context.Context
	registrations atomic.Int64
	stopped       atomic.Int64
}

// Hiding the embedded context's values makes context.WithCancel use AfterFunc.
func (*constructorParentContext) Value(any) any { return nil }

func (p *constructorParentContext) AfterFunc(f func()) func() bool {
	stop := context.AfterFunc(p.Context, f)
	p.registrations.Add(1)
	return func() bool {
		if !stop() {
			return false
		}
		p.stopped.Add(1)
		return true
	}
}

func constructAndClose[T any](construct func(context.Context, *water.Config) (T, error)) func(context.Context, *water.Config) error {
	return func(ctx context.Context, cfg *water.Config) error {
		transport, err := construct(ctx, cfg)
		if closer, ok := any(transport).(interface{ Close() error }); ok {
			return errors.Join(err, closer.Close())
		}
		return err
	}
}

type constructorTestListener struct{ net.Listener }

func (constructorTestListener) Close() error { return nil }

func constructorConfig(t *testing.T, wasm []byte) *water.Config {
	t.Helper()
	cache := wazero.NewCompilationCache()
	ctx := t.Context()
	t.Cleanup(func() { _ = cache.Close(ctx) })
	cfg := &water.Config{TransportModuleBin: wasm, NetworkListener: constructorTestListener{}}
	cfg.RuntimeConfig().Interpreter()
	cfg.RuntimeConfig().SetCompilationCache(cache)
	return cfg
}

// wasmWithExport uses a single-byte export section length, limiting names to 123 bytes.
func wasmWithExport(name string) []byte {
	wasm := []byte("\x00asm\x01\x00\x00\x00" +
		"\x01\x04\x01\x60\x00\x00" +
		"\x03\x02\x01\x00")
	wasm = append(wasm, 7, byte(len(name)+4), 1, byte(len(name)))
	wasm = append(wasm, name...)
	return append(wasm, "\x00\x00\x0a\x04\x01\x02\x00\x0b"...)
}
