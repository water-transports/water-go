package water

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"

	"github.com/refraction-networking/water/internal/wasip1"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

// SharedRuntime gives each connection a guest instance of one compiled v1 transport module.
//
// Its env host module implements the WATM v1 imports water_dial,
// water_dial_fixed and water_accept.
type SharedRuntime struct {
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

type watmFactory[T any] struct {
	legacy func(context.Context, *Config) (T, error)
	shared func(context.Context, *Config, *SharedRuntime) (T, error)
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
		shared, err := newSharedRuntime(ctx, rt, module)
		if err != nil {
			_ = rt.Close(ctx)
			return zero, err
		}
		transport, err := factory.shared(ctx, config, shared)
		if err != nil {
			shared.Release()
		}
		return transport, err
	}
	_ = rt.Close(ctx)
	return zero, notFound
}

// NewSharedRuntime compiles config's transport module and instantiates the WASI
// and v1 env host modules.
// The caller owns the runtime and must call [SharedRuntime.Release]; until then it stays open.
func NewSharedRuntime(ctx context.Context, config *Config) (*SharedRuntime, error) {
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

func newSharedRuntime(ctx context.Context, rt wazero.Runtime, module wazero.CompiledModule) (*SharedRuntime, error) {
	s := &SharedRuntime{runtime: rt, module: module, hosts: make(map[api.Module]hostFuncs)}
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

// NewCore returns an uninstantiated core with its own context and module config.
// It returns an error after Release.
// The caller owns the core and must close it after its guest calls have returned,
// including when instantiation fails.
func (s *SharedRuntime) NewCore(ctx context.Context, config *Config) (Core, error) {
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

// SetHostFuncs sets the v1 network hooks on a core from s before instantiation.
// A nil hook returns ENODEV to the guest.
func (s *SharedRuntime) SetHostFuncs(c Core, dial func(int32, int32, int32, int32) int32, dialFixed, accept func() int32) error {
	cc, ok := c.(*core)
	if !ok || cc.shared != s || cc.runtime == nil || cc.instance != nil {
		return errors.New("water: host functions require an uninstantiated core from this shared runtime")
	}
	cc.hosts = hostFuncs{dial: dial, dialFixed: dialFixed, accept: accept}
	return nil
}

// Release gives up the owner's hold on the runtime.
// The runtime closes once all cores finish closing. Repeated calls have no effect.
func (s *SharedRuntime) Release() {
	s.mu.Lock()
	idle := !s.released && s.cores == 0
	s.released = true
	s.mu.Unlock()
	if idle {
		s.closeRuntime()
	}
}

func (s *SharedRuntime) coreClosed() {
	s.mu.Lock()
	s.cores--
	idle := s.released && s.cores == 0
	s.mu.Unlock()
	if idle {
		s.closeRuntime()
	}
}

func (s *SharedRuntime) hooks(mod api.Module) hostFuncs {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.hosts[mod]
}

func (s *SharedRuntime) dial(_ context.Context, mod api.Module, ni, nn, ai, an int32) int32 {
	if f := s.hooks(mod).dial; f != nil {
		return f(ni, nn, ai, an)
	}
	return wasip1.EncodeWATERError(syscall.ENODEV)
}

func (s *SharedRuntime) dialFixed(_ context.Context, mod api.Module) int32 {
	if f := s.hooks(mod).dialFixed; f != nil {
		return f()
	}
	return wasip1.EncodeWATERError(syscall.ENODEV)
}

func (s *SharedRuntime) accept(_ context.Context, mod api.Module) int32 {
	if f := s.hooks(mod).accept; f != nil {
		return f()
	}
	return wasip1.EncodeWATERError(syscall.ENODEV)
}

// closeRuntime leaves the compiled module open: closing it would evict it from
// the compilation cache, so the next transport built from the same binary would
// compile it again.
func (s *SharedRuntime) closeRuntime() {
	_ = s.runtime.Close(context.Background())
}
