package water

import (
	"context"
	"errors"
)

// Dialer dials a remote network address upon caller calling
// Dial() and returns a net.Conn which is upgraded by the
// WebAssembly Transport Module.
//
// The structure of a Dialer is as follows:
//
//	        dial +----------------+ dial
//	       ----->|        Upgrade |------>
//	Caller       |   WebAssembly  |        Remote
//	       <-----| Downgrade      |<------
//	             +----------------+
//	                   Dialer
type Dialer interface {
	// Dial dials the remote network address and returns a
	// superset of net.Conn.
	//
	// It is recommended to use DialContext instead of Dial. This
	// method may be removed in the future.
	Dial(network, address string) (Conn, error)

	// DialContext dials the remote network address with the given context
	// and returns a superset of net.Conn.
	//
	// The context only limits how long dialing may take. Once a Conn is
	// returned, it is not affected if the context is canceled or reaches
	// its deadline, and has to be closed.
	DialContext(ctx context.Context, network, address string) (Conn, error)

	mustEmbedUnimplementedDialer()
}

type newDialerFunc func(context.Context, *Config) (Dialer, error)

var (
	knownDialerVersions = make(map[string]watmFactory[Dialer])

	ErrDialerAlreadyRegistered = errors.New("water: dialer already registered")
	ErrDialerVersionNotFound   = errors.New("water: dialer version not found")
	ErrUnimplementedDialer     = errors.New("water: unimplemented dialer")

	_ Dialer = (*UnimplementedDialer)(nil) // type guard
)

// UnimplementedDialer is a Dialer that always returns errors.
//
// It is used to ensure forward compatibility of the Dialer interface.
type UnimplementedDialer struct{}

// Dial implements Dialer.Dial().
func (*UnimplementedDialer) Dial(_, _ string) (Conn, error) {
	return nil, ErrUnimplementedDialer
}

// DialContext implements Dialer.DialContext().
func (*UnimplementedDialer) DialContext(_ context.Context, _, _ string) (Conn, error) {
	return nil, ErrUnimplementedDialer
}

// mustEmbedUnimplementedDialer is a function that developers cannot
// manually implement. It is used to ensure forward compatibility of
// the Dialer interface.
func (*UnimplementedDialer) mustEmbedUnimplementedDialer() {} //nolint:unused

// RegisterWATMDialer is a function used by Transport Module drivers
// (e.g., `transport/v0`) to register a function that spawns a new [Dialer]
// from a given [Config] for a specific version. Renamed from RegisterDialer.
//
// This is not a part of WATER API and should not be used by developers
// wishing to integrate WATER into their applications.
func RegisterWATMDialer(version string, dialer newDialerFunc) error {
	return registerFactory(knownDialerVersions, version, watmFactory[Dialer]{legacy: dialer}, ErrDialerAlreadyRegistered)
}

// NewDialer creates a new [Dialer] from the given [Config].
//
// It automatically detects the version of the WebAssembly Transport
// Module specified in the config.
//
// Deprecated: use NewDialerWithContext instead.
func NewDialer(c *Config) (Dialer, error) {
	return NewDialerWithContext(context.Background(), c)
}

// NewDialerWithContext creates a new [Dialer] from the [Config] with
// the given [context.Context].
//
// It automatically detects the version of the WebAssembly Transport
// Module specified in the config.
//
// The context SHOULD be used as the default context for call to [Dialer.Dial]
// by the dialer implementation. It does not affect a Conn once it is returned.
func NewDialerWithContext(ctx context.Context, c *Config) (Dialer, error) {
	return newVersionedTransport(ctx, c, knownDialerVersions, ErrDialerVersionNotFound)
}

// FixedDialer acts like a dialer, despite the fact that the destination is managed by
// the WebAssembly Transport Module (WATM) instead of specified by the caller.
//
// In other words, FixedDialer is a dialer that does not take network or address as input
// but returns a connection to a remote network address specified by the WATM.
type FixedDialer interface {
	// DialFixed dials a remote network address provided by the WATM
	// and returns a superset of net.Conn.
	//
	// It is recommended to use DialFixedContext instead of Connect. This
	// method may be removed in the future.
	DialFixed() (Conn, error)

	// DialFixedContext dials a remote network address provided by the WATM
	// with the given context and returns a superset of net.Conn.
	//
	// The context only limits how long dialing may take. Once a Conn is
	// returned, it is not affected if the context is canceled or reaches
	// its deadline, and has to be closed.
	DialFixedContext(ctx context.Context) (Conn, error)

	mustEmbedUnimplementedFixedDialer()
}

type newFixedDialerFunc func(context.Context, *Config) (FixedDialer, error)

var (
	knownFixedDialerVersions = make(map[string]watmFactory[FixedDialer])

	ErrFixedDialerAlreadyRegistered = errors.New("water: free dialer already registered")
	ErrFixedDialerVersionNotFound   = errors.New("water: free dialer version not found")
	ErrUnimplementedFixedDialer     = errors.New("water: unimplemented free dialer")

	_ FixedDialer = (*UnimplementedFixedDialer)(nil) // type guard
)

// UnimplementedFixedDialer is a FixedDialer that always returns errors.
//
// It is used to ensure forward compatibility of the FixedDialer interface.
type UnimplementedFixedDialer struct{}

// Connect implements FixedDialer.DialFixed().
func (*UnimplementedFixedDialer) DialFixed() (Conn, error) {
	return nil, ErrUnimplementedFixedDialer
}

// DialFixedContext implements FixedDialer.DialFixedContext().
func (*UnimplementedFixedDialer) DialFixedContext(_ context.Context) (Conn, error) {
	return nil, ErrUnimplementedFixedDialer
}

func (*UnimplementedFixedDialer) mustEmbedUnimplementedFixedDialer() {} //nolint:unused

func RegisterWATMFixedDialer(name string, dialer newFixedDialerFunc) error {
	return registerFactory(knownFixedDialerVersions, name, watmFactory[FixedDialer]{legacy: dialer}, ErrFixedDialerAlreadyRegistered)
}

// NewFixedDialerWithContext detects the WebAssembly module version and calls the
// registered fixed-dialer constructor.
//
// The context SHOULD be used as the default context for call to
// [FixedDialer.DialFixed] by the fixed-dialer implementation. It does not affect
// a Conn once it is returned.
func NewFixedDialerWithContext(ctx context.Context, cfg *Config) (FixedDialer, error) {
	return newVersionedTransport(ctx, cfg, knownFixedDialerVersions, ErrFixedDialerVersionNotFound)
}
