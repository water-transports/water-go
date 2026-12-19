package v0

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/refraction-networking/water"
)

func TestConnOutlivesDialContext(t *testing.T) {
	dialerCtx, cancelDialer := context.WithCancel(t.Context())
	defer cancelDialer()
	dialCtx, cancelDial := context.WithCancel(t.Context())
	defer cancelDial()
	conn, peer := dialPeer(t, dialerCtx, dialCtx)

	cancelDial()
	cancelDialer()
	time.Sleep(100 * time.Millisecond) // a canceled worker exits in the background
	checkTransfer(t, peer, conn)
	checkTransfer(t, conn, peer)
}

func TestCanceledContextDoesNotDial(t *testing.T) {
	dialed := make(chan struct{}, 1)
	cfg := &water.Config{
		TransportModuleBin: wasmPlainInternal,
		NetworkDialerFunc: func(_, _ string) (net.Conn, error) {
			dialed <- struct{}{}
			return nil, errors.New("not expected")
		},
	}
	cfg.RuntimeConfig().SetCloseOnContextDone(false) // otherwise, the WATM can't dial anyway
	d, err := NewDialerWithContext(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.DialContext(ctx, "tcp", "unused"); !errors.Is(err, context.Canceled) {
		t.Fatalf("dial returned %v, want context canceled", err)
	}
	select {
	case <-dialed:
		t.Fatal("dialed although the context was already canceled")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestCanceledDialClosesLateConnection(t *testing.T) {
	for _, closeOnContextDone := range []bool{true, false} {
		peerListener := listenTCP(t)
		entered := make(chan struct{})
		unblock := make(chan struct{})
		cfg := &water.Config{
			TransportModuleBin: wasmPlainInternal,
			NetworkDialerFunc: func(_, _ string) (net.Conn, error) {
				close(entered)
				<-unblock
				return net.Dial("tcp", peerListener.Addr().String())
			},
		}
		cfg.RuntimeConfig().SetCloseOnContextDone(closeOnContextDone)
		d, err := NewDialerWithContext(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := d.DialContext(ctx, "tcp", "unused")
			done <- err
		}()
		waitFor(t, entered)
		cancel()
		err = waitFor(t, done)
		close(unblock)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("dial returned %v, want context canceled", err)
		}
		peer, err := peerListener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		defer peer.Close()
		_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
		var netErr net.Error
		if _, err := peer.Read(make([]byte, 1)); errors.As(err, &netErr) && netErr.Timeout() {
			t.Fatalf("connection completed after cancellation was not closed (closeOnContextDone: %v)", closeOnContextDone)
		}
	}
}

func checkTransfer(t *testing.T, from, to net.Conn) {
	t.Helper()
	_ = to.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := from.Write([]byte{'x'}); err != nil {
		t.Fatal(err)
	}
	var data [1]byte
	if _, err := io.ReadFull(to, data[:]); err != nil || data[0] != 'x' {
		t.Fatalf("read = %q, %v; want x", data[:], err)
	}
}
