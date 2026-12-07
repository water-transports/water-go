package v1

import (
	"context"
	"errors"
	"runtime"

	"github.com/refraction-networking/water"
)

func init() {
	err := water.RegisterWATMSharedFixedDialer("watm_dial_fixed_v1", newFixedDialer)
	if err != nil {
		panic(err)
	}
}

// FixedDialer implements [water.FixedDialer] using WATM API v1.
type FixedDialer struct {
	config *water.Config
	ctx    context.Context
	shared *water.SharedRuntime

	water.UnimplementedFixedDialer // embedded to ensure forward compatibility
}

// NewFixedDialerWithContext creates a fixed dialer with ctx as its default dial context.
func NewFixedDialerWithContext(ctx context.Context, c *water.Config) (water.FixedDialer, error) {
	shared, err := water.NewSharedRuntime(ctx, c)
	if err != nil {
		return nil, err
	}
	return newFixedDialer(ctx, c, shared)
}

func newFixedDialer(ctx context.Context, c *water.Config, shared *water.SharedRuntime) (water.FixedDialer, error) {
	f := &FixedDialer{config: c.Clone(), ctx: ctx, shared: shared}
	runtime.AddCleanup(f, (*water.SharedRuntime).Release, shared)
	return f, nil
}

func (f *FixedDialer) DialFixed() (conn water.Conn, err error) {
	return f.DialFixedContext(f.ctx)
}

func (f *FixedDialer) DialFixedContext(ctx context.Context) (conn water.Conn, err error) {
	if f.shared == nil {
		return nil, errors.New("water: dialing with nil config is not allowed")
	}
	return dialWithContext(ctx, func() (water.Conn, error) {
		shared := f.shared
		core, err := shared.NewCore(ctx, f.config)
		runtime.KeepAlive(f)
		if err != nil {
			return nil, err
		}
		return dialFixed(core, shared)
	})
}
