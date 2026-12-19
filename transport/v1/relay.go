package v1

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/refraction-networking/water"
)

func init() {
	registerShared("watm_associate_v1", newRelay)
}

// Relay implements [water.Relay] utilizing Water WATM API v1.
type Relay struct {
	config   *water.Config
	configMu sync.RWMutex // guards config: ListenAndRelayTo replaces it while Addr/Close may read it
	ctx      context.Context
	running  *atomic.Bool

	pending sharedRuntime

	water.UnimplementedRelay // embedded to ensure forward compatibility
}

// NewRelay creates a new [water.Relay] from the given [water.Config] without starting
// it. To start the relay, call [Relay.RelayTo] or [Relay.ListenAndRelayTo].
//
// Deprecated: use [NewRelayWithContext] instead.
func NewRelay(c *water.Config) (water.Relay, error) {
	return NewRelayWithContext(context.Background(), c)
}

// NewRelayWithContext creates a new [water.Relay] from the [water.Config] with the given
// [context.Context] without starting it. To start the relay, call [Relay.RelayTo]
// or [Relay.ListenAndRelayTo].
//
// The context controls calls into each relayed connection's WebAssembly module.
// If the context is canceled or reaches its deadline, any current and future
// function call will return with an error.
// Call [water.WazeroRuntimeConfigFactory.SetCloseOnContextDone] with false to
// disable this behavior.
func NewRelayWithContext(ctx context.Context, c *water.Config) (water.Relay, error) {
	return newRelay(ctx, c, nil)
}

func newRelay(ctx context.Context, c *water.Config, shared sharedRuntime) (water.Relay, error) {
	r := &Relay{config: c.Clone(), ctx: ctx, running: new(atomic.Bool), pending: shared}
	if shared != nil {
		runtime.AddCleanup(r, sharedRuntime.Release, shared)
	}
	return r, nil
}

// RelayTo implements [water.Relay].
func (r *Relay) RelayTo(network, address string) error {
	if !r.running.CompareAndSwap(false, true) {
		return water.ErrRelayAlreadyStarted
	}

	r.configMu.RLock()
	config := r.config
	r.configMu.RUnlock()
	return r.run(config, network, address)
}

// ListenAndRelayTo implements [water.Relay].
func (r *Relay) ListenAndRelayTo(lnetwork, laddress, rnetwork, raddress string) (err error) {
	if !r.running.CompareAndSwap(false, true) {
		return water.ErrRelayAlreadyStarted
	}
	defer r.running.CompareAndSwap(true, false)

	lis, err := net.Listen(lnetwork, laddress)
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			_ = lis.Close()
		}
	}()

	r.configMu.Lock()
	config := r.config.Clone()
	if config == nil {
		r.configMu.Unlock()
		return fmt.Errorf("water: relaying with nil config is not allowed")
	}
	// Close reads the config under this lock, so exactly one side closes lis.
	if !r.running.Load() {
		r.configMu.Unlock()
		_ = lis.Close()
		return nil
	}
	config.NetworkListener = lis
	r.config = config
	r.configMu.Unlock()
	return r.run(config, rnetwork, raddress)
}

func (r *Relay) run(config *water.Config, network, address string) error {
	if config == nil {
		return fmt.Errorf("water: relaying with nil config is not allowed")
	}
	shared := r.takePendingRuntime()
	if shared == nil {
		var err error
		shared, err = newSharedRuntime(r.ctx, config)
		if err != nil {
			return err
		}
	}
	defer shared.Release()

	for r.running.Load() {
		core, err := shared.NewCore(r.ctx, config)
		if err != nil {
			return err
		}
		if _, err := relay(core, shared, network, address); err != nil {
			if r.running.Load() {
				return err
			}
			break
		}
	}
	return nil
}

func (r *Relay) takePendingRuntime() sharedRuntime {
	r.configMu.Lock()
	defer r.configMu.Unlock()
	shared := r.pending
	r.pending = nil
	return shared
}

func (r *Relay) releasePendingRuntime() {
	if shared := r.takePendingRuntime(); shared != nil {
		shared.Release()
	}
}

// Close implements [water.Relay].
func (r *Relay) Close() error {
	r.releasePendingRuntime()
	if !r.running.CompareAndSwap(true, false) {
		return nil
	}

	r.configMu.RLock()
	config := r.config
	r.configMu.RUnlock()
	if config != nil && config.NetworkListener != nil {
		return config.NetworkListener.Close()
	}

	return fmt.Errorf("water: relay is not configured")
}

// Addr implements [water.Relay].
func (r *Relay) Addr() net.Addr {
	r.configMu.RLock()
	config := r.config
	r.configMu.RUnlock()
	if config == nil || config.NetworkListener == nil {
		return nil
	}

	return config.NetworkListener.Addr()
}
