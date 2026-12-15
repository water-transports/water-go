// Package shared lets transport packages use package water's shared runtime
// without it being part of water's public API.
//
// Package water sets the hooks during its initialization, which completes
// before any package importing water initializes.
package shared

import "context"

// Runtime gives each connection a guest instance of one compiled transport
// module. C is water.Config and K is water.Core.
type Runtime[C, K any] interface {
	// NewCore returns an uninstantiated core with its own context.
	// It returns an error after Release. The caller must close the core after
	// its guest calls have returned, including when instantiation fails.
	NewCore(ctx context.Context, config *C) (K, error)

	// SetHostFuncs sets the v1 network hooks of an uninstantiated core from
	// this runtime. A nil hook returns ENODEV to the guest.
	SetHostFuncs(core K, dial func(int32, int32, int32, int32) int32, dialFixed, accept func() int32) error

	// Release gives up the owner's hold. The runtime closes once every core
	// it handed out has closed. Repeated calls have no effect.
	Release()
}

// Factory builds a transport that takes ownership of rt when it returns no error.
type Factory[C, K, T any] func(ctx context.Context, config *C, rt Runtime[C, K]) (T, error)

var (
	newRuntime any
	register   func(version string, factory any) error
)

// SetHooks installs package water's implementations of [NewRuntime] and [Register].
func SetHooks[C, K any](newRT func(context.Context, *C) (Runtime[C, K], error), reg func(version string, factory any) error) {
	newRuntime = newRT
	register = reg
}

// NewRuntime compiles config's transport module into a runtime owned by the
// caller, who must call [Runtime.Release].
func NewRuntime[C, K any](ctx context.Context, config *C) (Runtime[C, K], error) {
	return newRuntime.(func(context.Context, *C) (Runtime[C, K], error))(ctx, config)
}

// Register registers factory for the transport module version whose
// detection export is version.
func Register[C, K, T any](version string, factory Factory[C, K, T]) error {
	return register(version, factory)
}
