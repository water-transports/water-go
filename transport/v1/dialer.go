package v1

import (
	"context"
	"errors"
	"runtime"

	"github.com/refraction-networking/water"
)

func init() {
	err := water.RegisterWATMSharedDialer("watm_dial_v1", newDialer)
	if err != nil {
		panic(err)
	}
}

// Dialer implements [water.Dialer] utilizing Water WATM API v1.
type Dialer struct {
	config *water.Config
	ctx    context.Context
	shared *water.SharedRuntime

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
// The context is used as the default context for call to [Dialer.Dial].
func NewDialerWithContext(ctx context.Context, c *water.Config) (water.Dialer, error) {
	shared, err := water.NewSharedRuntime(ctx, c)
	if err != nil {
		return nil, err
	}
	return newDialer(ctx, c, shared)
}

func newDialer(ctx context.Context, c *water.Config, shared *water.SharedRuntime) (water.Dialer, error) {
	d := &Dialer{config: c.Clone(), ctx: ctx, shared: shared}
	runtime.AddCleanup(d, (*water.SharedRuntime).Release, shared)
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
// The context controls calls into this connection's WebAssembly module.
// If the context is canceled or reaches its deadline, any current and future
// function call will return with an error.
// Call [water.WazeroRuntimeConfigFactory.SetCloseOnContextDone] with false to
// disable this behavior.
//
// Implements [water.Dialer].
func (d *Dialer) DialContext(ctx context.Context, network, address string) (conn water.Conn, err error) {
	if d.shared == nil {
		return nil, errors.New("water: dialing with nil config is not allowed")
	}
	return dialWithContext(ctx, func() (water.Conn, error) {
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

func dialWithContext(ctx context.Context, setup func() (water.Conn, error)) (water.Conn, error) {
	type result struct {
		conn water.Conn
		err  error
	}
	ready := make(chan result)
	go func() {
		conn, err := setup()
		select {
		case ready <- result{conn, err}:
		case <-ctx.Done():
			if conn != nil {
				if c, ok := conn.(*Conn); ok && c.callerConn != nil {
					_ = c.callerConn.Close()
				}
				_ = conn.Close()
			}
		}
	}()
	select {
	case result := <-ready:
		return result.conn, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
