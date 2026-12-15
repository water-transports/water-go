package water

import (
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental/sys"
)

const emptyCoreTestWASM = "\x00asm\x01\x00\x00\x00"

func TestCoreCloseContinuesAfterErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		closeErrors int
	}{
		{name: "instance error", closeErrors: 1},
		{name: "instance and runtime errors", closeErrors: 2},
		{name: "successful close"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created, err := NewCoreWithContext(t.Context(), testCoreConfig(t, emptyCoreTestWASM))
			if err != nil {
				t.Fatal(err)
			}
			c := created.(*core)
			ctx, rt := c.Context(), c.runtime
			t.Cleanup(c.ctxCancel)
			t.Cleanup(func() { _ = rt.Close(ctx) })
			if err := c.Instantiate(); err != nil {
				t.Fatal(err)
			}
			other, err := rt.InstantiateModule(ctx, c.module, wazero.NewModuleConfig().WithName("other"))
			if err != nil {
				t.Fatal(err)
			}

			if tc.closeErrors > 0 {
				dir := t.TempDir()
				insertClosedCoreTestFile(t, dir, c.instance)
				if tc.closeErrors == 2 {
					insertClosedCoreTestFile(t, dir, other)
				}
			}

			err = c.Close()
			if !other.IsClosed() {
				t.Error("second module is still open after Core.Close")
			}
			if ctx.Err() != context.Canceled {
				t.Errorf("core context error = %v, want context canceled", ctx.Err())
			}
			if err := c.Close(); err != nil {
				t.Errorf("second Core.Close() error = %v, want nil", err)
			}
			switch tc.closeErrors {
			case 0:
				if err != nil {
					t.Errorf("Core.Close() error = %v, want nil", err)
				}
			case 1:
				if got := errors.Unwrap(err); got != sys.EBADF {
					t.Errorf("errors.Unwrap(Core.Close()) = %v, want %v", got, sys.EBADF)
				}
			case 2:
				joined, ok := err.(interface{ Unwrap() []error })
				if !ok || len(joined.Unwrap()) != 2 {
					t.Fatalf("Core.Close() = %v, want two joined close errors", err)
				}
				for i, prefix := range []string{"water: (*wazero/api.Module).Close", "water: (*wazero.Runtime).Close"} {
					err := joined.Unwrap()[i]
					if !errors.Is(err, sys.EBADF) || !strings.HasPrefix(err.Error(), prefix) {
						t.Errorf("close error %d = %v, want bad file descriptor from %s", i, err, prefix)
					}
				}
			}
		})
	}
}

func TestCoreCloseReleasesParentContextValue(t *testing.T) {
	type key struct{}
	type payload [32]byte

	for _, tc := range coreCloseCases {
		t.Run(tc.name, func(t *testing.T) {
			c, ref := func() (Core, weak.Pointer[payload]) {
				value := new(payload)
				parent := context.WithValue(t.Context(), key{}, value)
				return newCoreForCloseTest(t, parent, tc.wantErr != nil), weak.Make(value)
			}()

			if err := c.Close(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Core.Close() error = %v, want %v", err, tc.wantErr)
			}
			runtime.GC()
			retained := ref.Value() != nil
			runtime.KeepAlive(c)
			if retained {
				t.Error("closed core still retains a value from its parent context")
			}
		})
	}
}

func TestCoreContextCancelAfterClose(t *testing.T) {
	for _, tc := range coreCloseCases {
		t.Run(tc.name, func(t *testing.T) {
			c := newCoreForCloseTest(t, t.Context(), tc.wantErr != nil)
			if err := c.Close(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Core.Close() error = %v, want %v", err, tc.wantErr)
			}
			c.ContextCancel()
		})
	}
}

func TestCoreCloseConcurrentWithContextCancel(t *testing.T) {
	c, err := NewCoreWithContext(t.Context(), testCoreConfig(t, emptyCoreTestWASM))
	if err != nil {
		t.Fatal(err)
	}
	ctx := c.Context()
	done := ctx.Done()
	start := make(chan struct{})
	stop := make(chan struct{})
	var closeWorkers, cancelWorkers sync.WaitGroup
	defer cancelWorkers.Wait()
	for range 4 {
		closeWorkers.Go(func() {
			<-start
			if err := c.Close(); err != nil {
				t.Errorf("Core.Close() error = %v, want nil", err)
			}
		})
		cancelWorkers.Go(func() {
			// Waiting for Close to return would hide the race.
			select {
			case <-done:
				c.ContextCancel()
			case <-stop:
			}
		})
	}
	close(start)
	closeWorkers.Wait()
	if err := ctx.Err(); err != context.Canceled {
		close(stop)
		t.Fatalf("core context error = %v, want context canceled", err)
	}
}

func TestNewCoreCompileErrorReleasesChildContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	parent := &coreTestParentContext{Context: ctx}

	_, err := NewCoreWithContext(parent, testCoreConfig(t, "invalid wasm"))
	if err == nil || !strings.HasPrefix(err.Error(), "water: (*Runtime).CompileModule returned error:") {
		t.Fatalf("NewCoreWithContext() error = %v, want a compile error", err)
	}
	if pending := parent.registrations - parent.stopped; pending != 0 {
		t.Errorf("parent still holds %d child context registration(s) after compile error", pending)
	}
}

func TestNewCoreEmptyBinaryPanicLeavesNoChildContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	parent := &coreTestParentContext{Context: ctx}

	const want = "water: WebAssembly Transport Module binary is not provided in config"
	config := testCoreConfig(t, "")
	func() {
		defer func() {
			if got := recover(); got != want {
				t.Errorf("NewCoreWithContext() panic = %v, want %q", got, want)
			}
		}()
		_, _ = NewCoreWithContext(parent, config)
	}()

	if pending := parent.registrations - parent.stopped; pending != 0 {
		t.Errorf("parent still holds %d child context registration(s) after empty binary panic", pending)
	}
}

var coreCloseCases = []struct {
	name    string
	wantErr error
}{
	{name: "instance error", wantErr: sys.EBADF},
	{name: "successful close"},
}

func newCoreForCloseTest(t *testing.T, parent context.Context, failClose bool) Core {
	t.Helper()
	created, err := NewCoreWithContext(parent, testCoreConfig(t, emptyCoreTestWASM))
	if err != nil {
		t.Fatal(err)
	}
	c := created.(*core)
	t.Cleanup(func() {
		if c.runtime != nil {
			_ = c.runtime.Close(c.Context())
		}
		if c.ctxCancel != nil {
			c.ContextCancel()
		}
	})
	if err := c.Instantiate(); err != nil {
		t.Fatal(err)
	}
	if failClose {
		insertClosedCoreTestFile(t, t.TempDir(), c.instance)
	}
	return c
}

type coreTestParentContext struct {
	context.Context
	registrations int
	stopped       int
}

// Hiding the embedded context's values makes context.WithCancel use AfterFunc.
func (*coreTestParentContext) Value(any) any { return nil }

func (p *coreTestParentContext) AfterFunc(f func()) func() bool {
	stop := context.AfterFunc(p.Context, f)
	p.registrations++
	return func() bool {
		if !stop() {
			return false
		}
		p.stopped++
		return true
	}
}

func testCoreConfig(t *testing.T, wasm string) *Config {
	t.Helper()
	cache := wazero.NewCompilationCache()
	ctx := t.Context()
	t.Cleanup(func() { _ = cache.Close(ctx) })
	config := &Config{TransportModuleBin: []byte(wasm)}
	config.RuntimeConfig().SetCompilationCache(cache)
	return config
}

func insertClosedCoreTestFile(t *testing.T, dir string, instance api.Module) {
	t.Helper()
	file, err := os.CreateTemp(dir, "file")
	if err != nil {
		t.Fatal(err)
	}
	_, inserted := instance.InsertOSFile(file)
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if !inserted {
		t.Fatal("could not insert file into module")
	}
}

func TestCoreCollectedAfterClose(t *testing.T) {
	ref := func() weak.Pointer[core] {
		created, err := NewCoreWithContext(t.Context(), testCoreConfig(t, emptyCoreTestWASM))
		if err != nil {
			t.Fatal(err)
		}
		c := created.(*core)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		return weak.Make(c)
	}()

	for i := 0; i < 10 && ref.Value() != nil; i++ {
		runtime.GC()
	}
	if ref.Value() != nil {
		t.Error("closed core is never collected")
	}
}

func TestCoreFinalizerClosesUnreachableCore(t *testing.T) {
	ctx := func() context.Context {
		c, err := NewCoreWithContext(t.Context(), testCoreConfig(t, emptyCoreTestWASM))
		if err != nil {
			t.Fatal(err)
		}
		return c.Context() // canceled when the core is closed
	}()

	for i := 0; i < 100 && ctx.Err() == nil; i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if ctx.Err() == nil {
		t.Error("finalizer did not close an unreachable core")
	}
}
