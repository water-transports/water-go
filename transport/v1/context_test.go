package v1

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/refraction-networking/water"
)

func TestConnOutlivesDialContext(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		mode := "dial"
		if fixed {
			mode = "fixed"
		}
		t.Run(mode, func(t *testing.T) {
			peerListener := listenTCP(t)
			cfg := &water.Config{
				TransportModuleBin:     sharedPlain,
				DialedAddressValidator: func(string, string) error { return nil },
				NetworkDialerFunc: func(_, _ string) (net.Conn, error) {
					return net.Dial("tcp", peerListener.Addr().String())
				},
			}
			dialerCtx, cancelDialer := context.WithCancel(t.Context())
			defer cancelDialer()
			dialCtx, cancelDial := context.WithCancel(t.Context())
			defer cancelDial()

			var conn water.Conn
			if fixed {
				d, err := NewFixedDialerWithContext(dialerCtx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				if conn, err = d.DialFixedContext(dialCtx); err != nil {
					t.Fatal(err)
				}
			} else {
				d, err := NewDialerWithContext(dialerCtx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				if conn, err = d.DialContext(dialCtx, "tcp", "unused"); err != nil {
					t.Fatal(err)
				}
			}
			defer conn.Close()
			peer, err := peerListener.AcceptTCP()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()

			cancelDial()
			cancelDialer()
			time.Sleep(100 * time.Millisecond) // a canceled worker exits in the background
			checkTransfer(t, peer, conn)
			checkTransfer(t, conn, peer)
		})
	}
}

func TestCanceledContextDoesNotDial(t *testing.T) {
	dialed := make(chan struct{}, 1)
	cfg := &water.Config{
		TransportModuleBin: sharedPlain,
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
