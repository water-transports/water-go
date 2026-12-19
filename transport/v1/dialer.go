package v1

import (
	"context"
	"errors"
	"runtime"

	"github.com/refraction-networking/water"
)

func init() {
	registerShared("watm_dial_v1", newDialer)
}

// Dialer implements [water.Dialer] utilizing Water WATM API v1.
type Dialer struct {
	config *water.Config
	ctx    context.Context
	shared sharedRuntime

	water.UnimplementedDialer // embedded to ensure forward compatibility
}

// NewDialer creates a new [water.Dialer] from the given [water.Config].
//
// Deprecated: use [NewDialerWithContext] instead.
func NewDialer(c *water.Config) (water.Dialer, error) {
	return NewDialerWithContext(context.Background(), c)
}

// NewDialerWithContext creates a new [water.Dialer] from the given [water.Config]
// with the given [context.Context].
//
// The context is used as the default context for call to [Dialer.Dial]. It does not affect a
// Conn once it is returned.
func NewDialerWithContext(ctx context.Context, c *water.Config) (water.Dialer, error) {
	shared, err := newSharedRuntime(ctx, c)
	if err != nil {
		return nil, err
	}
	return newDialer(ctx, c, shared)
}

func newDialer(ctx context.Context, c *water.Config, shared sharedRuntime) (water.Dialer, error) {
	d := &Dialer{config: c.Clone(), ctx: ctx, shared: shared}
	runtime.AddCleanup(d, sharedRuntime.Release, shared)
	return d, nil
}

// Dial dials the network address using the dialerFunc specified in config.
//
// Implements [water.Dialer].
func (d *Dialer) Dial(network, address string) (conn water.Conn, err error) {
	return d.DialContext(d.ctx, network, address)
}

// DialContext dials the network address using the dialerFunc specified in config.
//
// The context only limits how long dialing may take. Once a Conn is returned, it is not
// affected if the context is canceled or reaches its deadline, and has to be closed.
//
// Implements [water.Dialer].
func (d *Dialer) DialContext(ctx context.Context, network, address string) (conn water.Conn, err error) {
	if d.shared == nil {
		return nil, errors.New("water: dialing with nil config is not allowed")
	}
	return dialWithContext(ctx, func(ctx context.Context) (water.Conn, error) {
		shared := d.shared
		core, err := shared.NewCore(ctx, d.config)
		// The owner must remain reachable until the core is counted.
		runtime.KeepAlive(d)
		if err != nil {
			return nil, err
		}
		return dial(core, shared, network, address)
	})
}

// dialWithContext returns the Conn that setup creates. Like with [net.Dialer.DialContext], ctx
// only limits how long this may take.
func dialWithContext(ctx context.Context, setup func(context.Context) (water.Conn, error)) (water.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	type result struct {
		conn water.Conn
		err  error
	}
	ready := make(chan result)
	go func() {
		// The Conn outlives ctx, so setup gets a context of its own. ctx cancels it until setup
		// has returned.
		setupCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		detach := context.AfterFunc(ctx, cancel)
		conn, err := setup(setupCtx)
		if detach() {
			select {
			case ready <- result{conn, err}:
				return
			case <-ctx.Done():
			}
		}
		// ctx was done first. Nobody else gets to close conn.
		if conn != nil {
			_ = conn.Close()
		}
	}()
	select {
	case result := <-ready:
		return result.conn, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
