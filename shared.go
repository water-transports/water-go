package water

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"

	"github.com/refraction-networking/water/internal/shared"
	"github.com/refraction-networking/water/internal/wasip1"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

// sharedRuntime gives each connection a guest instance of one compiled v1 transport module.
//
// Its env host module implements the WATM v1 imports water_dial,
// water_dial_fixed and water_accept.
type sharedRuntime struct {
	runtime wazero.Runtime
	module  wazero.CompiledModule

	mu       sync.RWMutex
	released bool
	cores    int
	hosts    map[api.Module]hostFuncs
}

type hostFuncs struct {
	dial      func(int32, int32, int32, int32) int32
	dialFixed func() int32
	accept    func() int32
}

var (
	errSharedRuntimeReleased = errors.New("water: shared runtime is released")
	errSharedImportFunction  = errors.New("water: ImportFunction is unavailable on a shared runtime")
)

func init() {
	shared.SetHooks(newSharedRuntimeHook, registerShared)
}

type watmFactory[T any] struct {
	legacy func(context.Context, *Config) (T, error)
	shared shared.Factory[Config, Core, T]
}

func registerShared(version string, factory any) error {
	switch f := factory.(type) {
	case shared.Factory[Config, Core, Dialer]:
		return registerFactory(knownDialerVersions, version, watmFactory[Dialer]{shared: f}, ErrDialerAlreadyRegistered)
	case shared.Factory[Config, Core, FixedDialer]:
		return registerFactory(knownFixedDialerVersions, version, watmFactory[FixedDialer]{shared: f}, ErrFixedDialerAlreadyRegistered)
	case shared.Factory[Config, Core, Listener]:
		return registerFactory(knownListenerVersions, version, watmFactory[Listener]{shared: f}, ErrListenerAlreadyRegistered)
	case shared.Factory[Config, Core, Relay]:
		return registerFactory(knownRelayVersions, version, watmFactory[Relay]{shared: f}, ErrRelayAlreadyRegistered)
	default:
		return fmt.Errorf("water: unsupported shared transport factory %T", factory)
	}
}

func registerFactory[T any](versions map[string]watmFactory[T], version string, factory watmFactory[T], registered error) error {
	if _, ok := versions[version]; ok {
		return registered
	}
	versions[version] = factory
	return nil
}

func newVersionedTransport[T any](ctx context.Context, config *Config, versions map[string]watmFactory[T], notFound error) (T, error) {
	var zero T
	rt, module, err := compileWATM(ctx, config)
	if err != nil {
		return zero, err
	}
	for name := range module.AllExports() {
		factory, ok := versions[name]
		if !ok {
			continue
		}
		if factory.shared == nil {
			_ = rt.Close(ctx)
			return factory.legacy(ctx, config)
		}
		srt, err := newSharedRuntime(ctx, rt, module)
		if err != nil {
			_ = rt.Close(ctx)
			return zero, err
		}
		transport, err := factory.shared(ctx, config, srt)
		if err != nil {
			srt.Release()
		}
		return transport, err
	}
	_ = rt.Close(ctx)
	return zero, notFound
}

func newSharedRuntimeHook(ctx context.Context, config *Config) (shared.Runtime[Config, Core], error) {
	srt, err := compileSharedRuntime(ctx, config)
	if err != nil {
		return nil, err
	}
	return srt, nil
}

// compileSharedRuntime compiles config's transport module and instantiates the
// WASI and v1 env host modules. The caller must call Release.
func compileSharedRuntime(ctx context.Context, config *Config) (*sharedRuntime, error) {
	if config == nil {
		return nil, errors.New("water: nil config is not allowed")
	}
	rt, module, err := compileWATM(ctx, config)
	if err != nil {
		return nil, err
	}
	s, err := newSharedRuntime(ctx, rt, module)
	if err != nil {
		_ = rt.Close(ctx)
	}
	return s, err
}

func newSharedRuntime(ctx context.Context, rt wazero.Runtime, module wazero.CompiledModule) (*sharedRuntime, error) {
	s := &sharedRuntime{runtime: rt, module: module, hosts: make(map[api.Module]hostFuncs)}
	if _, err := wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
		return nil, fmt.Errorf("water: instantiate WASI: %w", err)
	}
	if _, err := rt.NewHostModuleBuilder("env").
		NewFunctionBuilder().WithFunc(s.dial).Export("water_dial").
		NewFunctionBuilder().WithFunc(s.dialFixed).Export("water_dial_fixed").
		NewFunctionBuilder().WithFunc(s.accept).Export("water_accept").
		Instantiate(ctx); err != nil {
		return nil, fmt.Errorf("water: instantiate env: %w", err)
	}
	return s, nil
}

func (s *sharedRuntime) NewCore(ctx context.Context, config *Config) (Core, error) {
	if config == nil {
		return nil, errors.New("water: nil config is not allowed")
	}
	ctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		cancel()
		return nil, errSharedRuntimeReleased
	}
	s.cores++
	s.mu.Unlock()

	return &core{
		config: config, ctx: ctx, ctxCancel: sync.OnceFunc(cancel),
		runtime: s.runtime, module: s.module, shared: s,
	}, nil
}

func (s *sharedRuntime) SetHostFuncs(c Core, dial func(int32, int32, int32, int32) int32, dialFixed, accept func() int32) error {
	cc, ok := c.(*core)
	if !ok || cc.shared != s || cc.runtime == nil || cc.instance != nil {
		return errors.New("water: host functions require an uninstantiated core from this shared runtime")
	}
	cc.hosts = hostFuncs{dial: dial, dialFixed: dialFixed, accept: accept}
	return nil
}

func (s *sharedRuntime) Release() {
	s.mu.Lock()
	idle := !s.released && s.cores == 0
	s.released = true
	s.mu.Unlock()
	if idle {
		s.closeRuntime()
	}
}

func (s *sharedRuntime) coreClosed() {
	s.mu.Lock()
	s.cores--
	idle := s.released && s.cores == 0
	s.mu.Unlock()
	if idle {
		s.closeRuntime()
	}
}

func (s *sharedRuntime) hooks(mod api.Module) hostFuncs {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.hosts[mod]
}

func (s *sharedRuntime) dial(_ context.Context, mod api.Module, ni, nn, ai, an int32) int32 {
	if f := s.hooks(mod).dial; f != nil {
		return f(ni, nn, ai, an)
	}
	return wasip1.EncodeWATERError(syscall.ENODEV)
}

func (s *sharedRuntime) dialFixed(_ context.Context, mod api.Module) int32 {
	if f := s.hooks(mod).dialFixed; f != nil {
		return f()
	}
	return wasip1.EncodeWATERError(syscall.ENODEV)
}

func (s *sharedRuntime) accept(_ context.Context, mod api.Module) int32 {
	if f := s.hooks(mod).accept; f != nil {
		return f()
	}
	return wasip1.EncodeWATERError(syscall.ENODEV)
}

// closeRuntime leaves the compiled module open: closing its last reference
// evicts it from the compilation cache, so the next transport built from the
// same binary would compile it again.
func (s *sharedRuntime) closeRuntime() {
	_ = s.runtime.Close(context.Background())
}
