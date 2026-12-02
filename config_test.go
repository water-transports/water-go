package water_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/refraction-networking/water/internal/log"

	"github.com/refraction-networking/water"
)

const testListenerVersion = "test_listener_constructor"

type listenerCaptureKey struct{}

type listenerCapture struct {
	listener       net.Listener
	err            error
	returnListener bool
	panicValue     error
}

type testSocketListener struct {
	water.UnimplementedListener
	net.Listener
}

func init() {
	err := water.RegisterWATMListener(testListenerVersion, func(ctx context.Context, cfg *water.Config) (water.Listener, error) {
		capture := ctx.Value(listenerCaptureKey{}).(*listenerCapture)
		capture.listener = cfg.NetworkListener
		if capture.panicValue != nil {
			panic(capture.panicValue)
		}
		if capture.returnListener {
			return &testSocketListener{Listener: cfg.NetworkListener}, capture.err
		}
		return nil, capture.err
	})
	if err != nil {
		panic(err)
	}
}

func TestListenContextSocketOwnership(t *testing.T) {
	constructionErr := errors.New("listener construction failed")
	constructorPanic := errors.New("listener constructor panic")
	for _, tc := range []struct {
		name           string
		err            error
		returnListener bool
		wantPanic      error
		deadlineErr    error
	}{
		{"error", constructionErr, false, nil, net.ErrClosed},
		{"nil_listener", nil, false, nil, net.ErrClosed},
		{"listener_with_error", constructionErr, true, nil, nil},
		{"panic", nil, false, constructorPanic, net.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := &listenerCapture{err: tc.err, returnListener: tc.returnListener, panicValue: tc.wantPanic}
			ctx := context.WithValue(t.Context(), listenerCaptureKey{}, capture)
			cfg := constructorConfig(t, wasmWithExport(testListenerVersion))
			var listener water.Listener
			var err error
			func() {
				defer func() {
					if got := recover(); got != tc.wantPanic {
						t.Errorf("ListenContext recovered %v, want %v", got, tc.wantPanic)
					}
				}()
				listener, err = cfg.ListenContext(ctx, "tcp4", "127.0.0.1:0")
			}()
			if err != tc.err || (listener != nil) != tc.returnListener {
				t.Errorf("ListenContext returned listener=%v, error=%v, want listener=%t, error=%v", listener, err, tc.returnListener, tc.err)
			}
			tcp, ok := capture.listener.(*net.TCPListener)
			if !ok {
				t.Fatalf("constructor received %T, want *net.TCPListener", capture.listener)
			}
			t.Cleanup(func() { _ = tcp.Close() })
			if err := tcp.SetDeadline(time.Time{}); !errors.Is(err, tc.deadlineErr) {
				t.Errorf("setting deadline on constructor socket returned %v, want %v", err, tc.deadlineErr)
			}
		})
	}
}

func TestConfig_Clone(t *testing.T) {
	t.Run("Nil Config", testConfigCloneNil)
	t.Run("Valid Config", testConfigCloneValid)
}

func testConfigCloneNil(t *testing.T) {
	var c *water.Config = nil
	ccloned := c.Clone()
	if ccloned != nil {
		t.Errorf("Clone() = %v, want %v", ccloned, c)
	}
}

func testConfigCloneValid(t *testing.T) {
	c1 := water.Config{}
	v := reflect.ValueOf(&c1).Elem()

	typ := v.Type()
	for i := 0; i < typ.NumField(); i++ {
		f := v.Field(i)
		// testing/quick can't handle functions or interfaces and so
		// isn't used here.
		switch fn := typ.Field(i).Name; fn {
		case "TransportModuleBin":
			f.Set(reflect.ValueOf(make([]byte, 256)))
		case "TransportModuleConfig":
			f.Set(reflect.ValueOf(water.TransportModuleConfigFromBytes([]byte("foo"))))
		case "NetworkDialerFunc", "DialedAddressValidator": // functions aren't deeply equal unless nil
			continue
		case "NetworkListener":
			f.Set(reflect.ValueOf(&net.TCPListener{}))
		case "ModuleConfigFactory", "RuntimeConfigFactory":
			continue
		case "OverrideLogger":
			f.Set(reflect.ValueOf(log.DefaultLogger()))
		default:
			t.Fatalf("unhandled field: %s", fn)
		}
	}
	_, err := rand.Read(c1.TransportModuleBin)
	if err != nil {
		t.Fatalf("rand.Read error: %v", err)
	}

	c2 := c1.Clone()

	if !reflect.DeepEqual(&c1, c2) {
		t.Errorf("Clone() = %v, want %v", c2, &c1)
	}
}

func TestConfig_NetworkDialerFuncOrDefault(t *testing.T) {
	t.Run("Nil NetworkDialerFunc", testConfigNetworkDialerFuncNil)
	t.Run("Valid NetworkDialerFunc", testConfigNetworkDialerFuncValid)
}

func testConfigNetworkDialerFuncNil(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Panicked: %v", r)
		}
	}()

	c := &water.Config{}
	dialer := c.NetworkDialerFuncOrDefault()
	dialer("tcp", "localhost:0") //nolint:errcheck
}

func testConfigNetworkDialerFuncValid(t *testing.T) {
	var networkBuf, addressBuf string
	var netDialerFunc func(network, address string) (net.Conn, error) = func(network, address string) (net.Conn, error) {
		networkBuf = network
		addressBuf = address
		return nil, nil
	}

	c := &water.Config{
		NetworkDialerFunc: netDialerFunc,
	}

	dialer := c.NetworkDialerFuncOrDefault()
	_, err := dialer("tcp", "localhost:0")
	if err != nil {
		t.Errorf("NetworkDialerFuncOrDefault() error = %v, want nil", err)
	}

	if networkBuf != "tcp" || addressBuf != "localhost:0" {
		t.Errorf("NetworkDialerFuncOrDefault() = %v, want %v", &dialer, &netDialerFunc)
	}
}

func TestConfig_NetworkListenerOrPanic(t *testing.T) {
	t.Run("Nil NetworkListener", testConfigNetworkListenerNil)
	t.Run("Valid NetworkListener", testConfigNetworkListenerValid)
}

func testConfigNetworkListenerNil(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Did not panic")
		}
	}()

	c := &water.Config{}
	c.NetworkListenerOrPanic()
}

func testConfigNetworkListenerValid(t *testing.T) {
	c := &water.Config{
		NetworkListener: &net.TCPListener{},
	}

	l := c.NetworkListenerOrPanic()
	if l == nil {
		t.Errorf("NetworkListenerOrPanic() = %v, want %v", l, &net.TCPListener{})
	}
}
