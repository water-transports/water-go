package v1

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"

	"github.com/refraction-networking/water"
)

func init() {
	err := water.RegisterWATMSharedListener("watm_accept_v1", newListener)
	if err != nil {
		panic(err)
	}
}

// Listener implements [water.Listener] utilizing Water WATM API v1.
type Listener struct {
	config *water.Config
	closed atomic.Bool
	ctx    context.Context
	shared *water.SharedRuntime

	water.UnimplementedListener // embedded to ensure forward compatibility
}

// NewListener creates a new [water.Listener] from the given [water.Config].
//
// Deprecated: use [NewListenerWithContext] instead.
func NewListener(c *water.Config) (water.Listener, error) {
	return NewListenerWithContext(context.Background(), c)
}

// NewListenerWithContext creates a new [water.Listener] from the [water.Config] with
// the given [context.Context].
//
// The context controls calls into each accepted connection's WebAssembly module.
// If the context is canceled or reaches its deadline, any current and future
// function call will return with an error.
// Call [water.WazeroRuntimeConfigFactory.SetCloseOnContextDone] with false to
// disable this behavior.
func NewListenerWithContext(ctx context.Context, c *water.Config) (water.Listener, error) {
	shared, err := water.NewSharedRuntime(ctx, c)
	if err != nil {
		return nil, err
	}
	return newListener(ctx, c, shared)
}

func newListener(ctx context.Context, c *water.Config, shared *water.SharedRuntime) (water.Listener, error) {
	return &Listener{
		config: c.Clone(),
		ctx:    ctx,
		shared: shared,
	}, nil
}

// Accept waits for and returns the next connection after processing
// the data with the WASM module.
//
// The returned net.Conn implements net.Conn and could be seen as
// the inbound connection with a wrapping transport protocol handled
// by the WASM module.
//
// Implements [net.Listener].
func (l *Listener) Accept() (net.Conn, error) {
	return l.AcceptWATER()
}

// Close closes the listener.
//
// Implements [net.Listener].
func (l *Listener) Close() error {
	if l.closed.CompareAndSwap(false, true) {
		l.shared.Release()
		return l.config.NetworkListener.Close()
	}
	return nil
}

// Addr returns the listener's network address.
//
// Implements [net.Listener].
func (l *Listener) Addr() net.Addr {
	return l.config.NetworkListener.Addr()
}

// AcceptWATER waits for and returns the next connection to the listener
// as a water.Conn.
//
// Implements [water.Listener].
func (l *Listener) AcceptWATER() (water.Conn, error) {
	if l.closed.Load() {
		return nil, fmt.Errorf("water: listener is closed")
	}

	core, err := l.shared.NewCore(l.ctx, l.config)
	if err != nil {
		return nil, err
	}

	return accept(core, l.shared)
}
