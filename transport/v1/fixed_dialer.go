package v1

import (
	"context"
	"errors"
	"runtime"

	"github.com/refraction-networking/water"
)

func init() {
	registerShared("watm_dial_fixed_v1", newFixedDialer)
}

// FixedDialer implements [water.FixedDialer] using WATM API v1.
type FixedDialer struct {
	config *water.Config
	ctx    context.Context
	shared sharedRuntime

	water.UnimplementedFixedDialer // embedded to ensure forward compatibility
}

// NewFixedDialerWithContext creates a fixed dialer with ctx as its default dial context. ctx does
// not affect a Conn once it is returned.
func NewFixedDialerWithContext(ctx context.Context, c *water.Config) (water.FixedDialer, error) {
	shared, err := newSharedRuntime(ctx, c)
	if err != nil {
		return nil, err
	}
	return newFixedDialer(ctx, c, shared)
}

func newFixedDialer(ctx context.Context, c *water.Config, shared sharedRuntime) (water.FixedDialer, error) {
	f := &FixedDialer{config: c.Clone(), ctx: ctx, shared: shared}
	runtime.AddCleanup(f, sharedRuntime.Release, shared)
	return f, nil
}

func (f *FixedDialer) DialFixed() (conn water.Conn, err error) {
	return f.DialFixedContext(f.ctx)
}

// DialFixedContext dials the network address provided by the WATM.
//
// The context only limits how long dialing may take. Once a Conn is returned, it is not
// affected if the context is canceled or reaches its deadline, and has to be closed.
//
// Implements [water.FixedDialer].
func (f *FixedDialer) DialFixedContext(ctx context.Context) (conn water.Conn, err error) {
	if f.shared == nil {
		return nil, errors.New("water: dialing with nil config is not allowed")
	}
	return dialWithContext(ctx, func(ctx context.Context) (water.Conn, error) {
		shared := f.shared
		core, err := shared.NewCore(ctx, f.config)
		runtime.KeepAlive(f)
		if err != nil {
			return nil, err
		}
		return dialFixed(core, shared)
	})
}
