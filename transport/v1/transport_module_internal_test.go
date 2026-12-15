package v1

import (
	_ "embed"
	"io"
	"log/slog"
	"net"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/refraction-networking/water"
	"github.com/tetratelabs/wazero"
)

//go:embed testdata/plain.wasm
var wasmPlainInternal []byte

// A closed Conn must release its TransportModule, and with it the WebAssembly instance and
// its memory.
func TestConnCloseReleasesTransportModule(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close() // skipcq: GO-S2307
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(io.Discard, c)
				_ = c.Close()
			}()
		}
	}()

	// A compilation cache of its own, closed before the check: wazero's cache sometimes keeps
	// the most recent connection reachable until the cache is closed.
	cache := wazero.NewCompilationCache()
	config := &water.Config{
		TransportModuleBin: wasmPlainInternal,
		OverrideLogger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	config.RuntimeConfig().SetCompilationCache(cache)
	dialer, err := NewDialerWithContext(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}

	ref := func() weak.Pointer[TransportModule] {
		conn, err := dialer.DialContext(t.Context(), "tcp", lis.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		ref := weak.Make(conn.(*Conn).tm)
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		return ref
	}()
	if err := cache.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	// The worker goroutine lets go of the TransportModule shortly after Close.
	for i := 0; i < 100 && ref.Value() != nil; i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if ref.Value() != nil {
		t.Error("TransportModule of a closed Conn is never collected")
	}
}
