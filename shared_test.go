package water

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/refraction-networking/water/internal/shared"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/experimental"
)

var emptyWASM = []byte("\x00asm\x01\x00\x00\x00")

func newTestSharedRuntime(t *testing.T) (*sharedRuntime, *Config) {
	t.Helper()
	cache := wazero.NewCompilationCache()
	t.Cleanup(func() { _ = cache.Close(t.Context()) })
	config := &Config{TransportModuleBin: emptyWASM}
	config.RuntimeConfig().Interpreter()
	config.RuntimeConfig().SetCompilationCache(cache)
	shared, err := compileSharedRuntime(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(shared.Release)
	return shared, config
}

func acquireTestCore(t *testing.T, shared *sharedRuntime, config *Config) Core {
	t.Helper()
	c, err := shared.NewCore(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestSharedRuntimeReleaseWaitsForEveryCore(t *testing.T) {
	shared, config := newTestSharedRuntime(t)
	rt := shared.runtime
	first := acquireTestCore(t, shared, config)
	second := acquireTestCore(t, shared, config)
	if err := first.Instantiate(); err != nil {
		t.Fatal(err)
	}
	shared.Release()
	if c, err := shared.NewCore(t.Context(), config); !errors.Is(err, errSharedRuntimeReleased) {
		if c != nil {
			_ = c.Close()
		}
		t.Fatalf("NewCore after Release returned %v, want %v", err, errSharedRuntimeReleased)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if rt.Module("env") == nil {
		t.Fatal("runtime closed with an uninstantiated core outstanding")
	}
	if err := second.Instantiate(); err != nil {
		t.Fatalf("instantiate after Release: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if rt.Module("env") != nil {
		t.Fatal("runtime stayed open after its last core closed")
	}
}

func TestSharedCoreCloseKeepsRuntimeAndCompiledModule(t *testing.T) {
	shared, config := newTestSharedRuntime(t)
	first := acquireTestCore(t, shared, config)
	if err := first.Instantiate(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := acquireTestCore(t, shared, config)
	if err := second.Instantiate(); err != nil {
		t.Fatalf("instantiate after closing a core: %v", err)
	}
}

func TestSharedRuntimeReleasePreservesOtherCompiledHandle(t *testing.T) {
	shared, config := newTestSharedRuntime(t)
	other, err := NewCoreWithContext(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	shared.Release()
	if shared.runtime.Module("env") != nil {
		t.Fatal("idle runtime stayed open after Release")
	}
	if err := other.Instantiate(); err != nil {
		t.Fatalf("instantiate on another runtime after Release: %v", err)
	}
}

func TestSharedCoreRejectsImportFunction(t *testing.T) {
	shared, config := newTestSharedRuntime(t)
	c := acquireTestCore(t, shared, config)
	if err := c.ImportFunction("env", "water_accept", func() int32 { return 0 }); !errors.Is(err, errSharedImportFunction) {
		t.Fatalf("ImportFunction on a shared core returned %v, want %v", err, errSharedImportFunction)
	}
}

func TestSharedRuntimeClosesAfterInstance(t *testing.T) {
	shared, config := newTestSharedRuntime(t)
	notified := false
	ctx := experimental.WithCloseNotifier(t.Context(), experimental.CloseNotifyFunc(func(_ context.Context, _ uint32) {
		notified = true
		if _, err := shared.runtime.CompileModule(t.Context(), nil); err == nil || strings.Contains(err.Error(), "runtime closed") {
			t.Error("runtime closed before its guest instance")
		}
	}))
	c, err := shared.NewCore(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Instantiate(); err != nil {
		t.Fatal(err)
	}
	shared.Release()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if !notified {
		t.Fatal("instance was not closed")
	}
	if shared.runtime.Module("env") != nil {
		t.Fatal("runtime stayed open after the instance closed")
	}
}

func TestSharedRuntimeRoutesHooksByInstance(t *testing.T) {
	ctx := t.Context()
	config := &Config{TransportModuleBin: []byte("\x00asm\x01\x00\x00\x00" +
		"\x01\x05\x01\x60\x00\x01\x7f" +
		"\x02\x14\x01\x03env\x0cwater_accept\x00\x00" +
		"\x03\x02\x01\x00\x07\x08\x01\x04call\x00\x01\x0a\x06\x01\x04\x00\x10\x00\x0b")}
	shared, err := compileSharedRuntime(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(shared.Release)
	for _, value := range []int32{42, 84} {
		c := acquireTestCore(t, shared, config)
		if err := shared.SetHostFuncs(c, nil, nil, func() int32 { return value }); err != nil {
			t.Fatal(err)
		}
		if err := c.Instantiate(); err != nil {
			t.Fatal(err)
		}
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			t.Parallel()
			results, err := c.Invoke("call")
			if err != nil || len(results) != 1 || results[0] != uint64(value) {
				t.Fatalf("guest returned %v, %v, want [%d]", results, err, value)
			}
		})
	}
}

func TestSharedRuntimeIsolatesCoreContexts(t *testing.T) {
	ctx := t.Context()
	config := &Config{TransportModuleBin: []byte("\x00asm\x01\x00\x00\x00" +
		"\x01\x04\x01\x60\x00\x00\x03\x02\x01\x00" +
		"\x07\x08\x01\x04call\x00\x00\x0a\x04\x01\x02\x00\x0b")}
	constructorCtx, cancelConstructor := context.WithCancel(ctx)
	defer cancelConstructor()
	shared, err := compileSharedRuntime(constructorCtx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Release()
	cancelConstructor()

	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	first, err := shared.NewCore(firstCtx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second := acquireTestCore(t, shared, config)
	for _, c := range []Core{first, second} {
		if err := c.Instantiate(); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Invoke("call"); err != nil {
			t.Fatalf("call after constructor cancellation: %v", err)
		}
	}
	cancelFirst()
	if _, err := first.Invoke("call"); err == nil {
		t.Fatal("call succeeded on the canceled core")
	}
	if _, err := second.Invoke("call"); err != nil {
		t.Fatalf("call on a different core after cancellation: %v", err)
	}
}

func TestSharedRuntimeReleaseKeepsModuleCached(t *testing.T) {
	cache := wazero.NewCompilationCache()
	t.Cleanup(func() { _ = cache.Close(t.Context()) })
	config := &Config{TransportModuleBin: emptyWASM}
	config.RuntimeConfig().Interpreter()
	config.RuntimeConfig().SetCompilationCache(cache)
	shared, err := compileSharedRuntime(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	shared.Release()

	rt := wazero.NewRuntimeWithConfig(t.Context(), config.RuntimeConfig().GetConfig())
	t.Cleanup(func() { _ = rt.Close(t.Context()) })
	if _, err := rt.InstantiateModule(t.Context(), shared.module, wazero.NewModuleConfig()); err != nil {
		t.Fatalf("compiled module evicted from the cache by Release: %v", err)
	}
}

func TestRegisterSharedChecksFactory(t *testing.T) {
	var dialer shared.Factory[Config, Core, Dialer] = func(context.Context, *Config, shared.Runtime[Config, Core]) (Dialer, error) {
		return nil, nil
	}
	if err := shared.Register("test_register_shared", dialer); err != nil {
		t.Fatalf("Register returned %v", err)
	}
	t.Cleanup(func() { delete(knownDialerVersions, "test_register_shared") })
	if err := shared.Register("test_register_shared", dialer); !errors.Is(err, ErrDialerAlreadyRegistered) {
		t.Fatalf("second Register returned %v, want %v", err, ErrDialerAlreadyRegistered)
	}

	var unsupported shared.Factory[Config, Core, Conn] = func(context.Context, *Config, shared.Runtime[Config, Core]) (Conn, error) {
		return nil, nil
	}
	if err := shared.Register("test_register_unsupported", unsupported); err == nil {
		t.Fatal("Register accepted a factory for an unsupported transport type")
	}
}

func TestSharedCoreInstantiateLeavesModuleConfigUnmodified(t *testing.T) {
	shared, config := newTestSharedRuntime(t)
	config.TransportModuleConfig = TransportModuleConfigFromBytes([]byte("{}"))
	before := config.ModuleConfig().GetFSConfig()
	c := acquireTestCore(t, shared, config)
	if err := c.Instantiate(); err != nil {
		t.Fatal(err)
	}
	if config.ModuleConfig().GetFSConfig() != before {
		t.Fatal("instantiating a shared core changed the config other cores share")
	}
}

func TestCoreInstantiateLeavesConfigUnmodified(t *testing.T) {
	config := &Config{
		TransportModuleBin:    emptyWASM,
		TransportModuleConfig: TransportModuleConfigFromBytes([]byte("{}")),
	}
	c, err := NewCoreWithContext(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Instantiate(); err != nil {
		t.Fatal(err)
	}
	if config.RuntimeConfigFactory != nil || config.ModuleConfigFactory != nil {
		t.Fatal("creating and instantiating a core filled in the caller's config")
	}
}
