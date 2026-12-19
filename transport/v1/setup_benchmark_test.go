package v1_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	"github.com/refraction-networking/water"
)

func BenchmarkConnectionSetup(b *testing.B) {
	for _, engine := range []string{"default", "interpreter"} {
		b.Run(engine, func(b *testing.B) {
			config := &water.Config{
				TransportModuleBin:  wasmPlain,
				ModuleConfigFactory: water.NewWazeroModuleConfigFactory(),
				OverrideLogger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			if engine == "interpreter" {
				config.RuntimeConfig().Interpreter()
			}
			for _, mode := range []string{"first", "further"} {
				b.Run("dial/"+mode, func(b *testing.B) {
					benchmarkDialSetup(b, config.Clone(), mode == "first")
				})
				b.Run("listen/"+mode, func(b *testing.B) {
					benchmarkListenSetup(b, config.Clone(), mode == "first")
				})
			}
		})
	}
}

func benchmarkDialSetup(b *testing.B, config *water.Config, first bool) {
	ctx := context.Background()
	peerListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer peerListener.Close()
	address := peerListener.Addr().String()
	peers := make(chan net.Conn)
	go func() {
		defer close(peers)
		for {
			peer, err := peerListener.Accept()
			if err != nil {
				return
			}
			peers <- peer
		}
	}()
	defer func() {
		peerListener.Close()
		for peer := range peers {
			peer.Close()
		}
	}()
	create := func() water.Dialer {
		dialer, err := water.NewDialerWithContext(ctx, config)
		if err != nil {
			b.Fatal(err)
		}
		return dialer
	}
	run := func(dialer water.Dialer) {
		conn, err := dialer.DialContext(ctx, "tcp4", address)
		if err != nil {
			b.Fatal(err)
		}
		peer := <-peers
		benchmarkFirstByte(b, conn, peer)
		conn.Close()
		peer.Close()
	}
	var dialer water.Dialer
	if !first {
		dialer = create()
		run(dialer)
	}
	for b.Loop() {
		if first {
			dialer = create()
		}
		run(dialer)
	}
}

func benchmarkListenSetup(b *testing.B, config *water.Config, first bool) {
	ctx := context.Background()
	create := func() water.Listener {
		listener, err := config.ListenContext(ctx, "tcp4", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		return listener
	}
	run := func(listener water.Listener) {
		peer, err := net.Dial("tcp4", listener.Addr().String())
		if err != nil {
			b.Fatal(err)
		}
		conn, err := listener.Accept()
		if err != nil {
			peer.Close()
			b.Fatal(err)
		}
		benchmarkFirstByte(b, peer, conn)
		conn.Close()
		peer.Close()
	}
	var listener water.Listener
	if !first {
		listener = create()
		defer listener.Close()
		run(listener)
	}
	for b.Loop() {
		if first {
			listener = create()
		}
		run(listener)
		if first {
			listener.Close()
		}
	}
}

func benchmarkFirstByte(b *testing.B, writer, reader net.Conn) {
	b.Helper()
	data := []byte{'x'}
	if _, err := writer.Write(data); err != nil {
		b.Fatal(err)
	}
	if _, err := io.ReadFull(reader, data); err != nil {
		b.Fatal(err)
	}
}
