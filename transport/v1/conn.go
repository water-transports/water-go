package v1

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/refraction-networking/water"
	"github.com/refraction-networking/water/internal/log"
	"github.com/refraction-networking/water/internal/socket"
)

// Conn is the first experimental version of Conn implementation.
type Conn struct {
	// callerConn is used by Dialer and Listener modes.
	// It is a connection between WATM and the caller of this library.
	callerConn net.Conn // currently, only net.TCPConn is supported. TODO: support more connection types

	// reverseCallerConn is the WATM's end of callerConn.
	reverseCallerConn *net.TCPConn

	// srcConn is used by Listener and Relay modes.
	// It is a connection from the remote dialing source to WATM.
	srcConn net.Conn // currently, only net.TCPConn is supported. TODO: support more connection types

	// dstConn is used by Dialer and Relay modes.
	// It is a connection from WATM to the remote destination.
	dstConn net.Conn // currently, only net.TCPConn is supported. TODO: support more connection types

	tm      *TransportModule // abstracted WebAssembly Transport Module (WATM)
	tmMutex sync.Mutex       // mutex to protect access to tm

	closed atomic.Bool

	// readErr is what Read returns instead of io.EOF, and writeErr is what Write returns. They are
	// only set after the WATM has exited.
	readErr, writeErr atomic.Pointer[error]

	water.UnimplementedConn // embedded to ensure forward compatibility
}

// dialFixed connects to a network address specified bv the WATM.
func dialFixed(core water.Core, shared sharedRuntime) (c water.Conn, err error) {
	tm := UpgradeCore(core)
	conn := &Conn{
		tm: tm,
	}
	var reverseCallerConn, callerConn *net.TCPConn
	defer func() { conn.closeOnSetupError(err, reverseCallerConn, callerConn) }()

	dialer := &networkDialer{
		dialerFunc:       core.Config().NetworkDialerFuncOrDefault(),
		addressValidator: core.Config().DialedAddressValidator,
	}

	if err = conn.tm.linkNetworkInterface(dialer, nil, shared); err != nil {
		return nil, err
	}

	if err = conn.tm.Initialize(); err != nil {
		return nil, err
	}

	reverseCallerConn, callerConn, err = socket.TCPConnPair()
	// wasmCallerConn, conn.uoConn, err = socket.TCPConnPair()
	if err != nil {
		if reverseCallerConn == nil || callerConn == nil {
			return nil, fmt.Errorf("water: socket.TCPConnPair returned error: %w", err)
		} else { // likely due to Close() call errored
			log.LErrorf(core.Logger(), "water: socket.TCPConnPair returned error: %v", err)
		}
	}
	conn.callerConn = callerConn
	conn.reverseCallerConn = reverseCallerConn

	conn.dstConn, err = conn.tm.DialFixedFrom(reverseCallerConn)
	if err != nil {
		return nil, err
	}

	if err := conn.tm.StartWorker(); err != nil {
		return nil, err
	}

	// safety: we need to watch for the blocking worker thread's status.
	// If it returns, no further data can be processed by the WASM module
	// and we need to close this connection in that case.
	go conn.closeOnWorkerError()

	return conn, nil
}

// dial dials the network address specified using the WATM.
func dial(core water.Core, shared sharedRuntime, network, address string) (c water.Conn, err error) {
	tm := UpgradeCore(core)
	conn := &Conn{
		tm: tm,
	}
	var reverseCallerConn, callerConn *net.TCPConn
	defer func() { conn.closeOnSetupError(err, reverseCallerConn, callerConn) }()

	dialer := &networkDialer{
		dialerFunc: core.Config().NetworkDialerFuncOrDefault(),
		overrideAddress: struct {
			network string
			address string
		}{
			network: network,
			address: address,
		},
	}

	if err = conn.tm.linkNetworkInterface(dialer, nil, shared); err != nil {
		return nil, err
	}

	if err = conn.tm.Initialize(); err != nil {
		return nil, err
	}

	reverseCallerConn, callerConn, err = socket.TCPConnPair()
	// wasmCallerConn, conn.uoConn, err = socket.TCPConnPair()
	if err != nil {
		if reverseCallerConn == nil || callerConn == nil {
			return nil, fmt.Errorf("water: socket.TCPConnPair returned error: %w", err)
		} else { // likely due to Close() call errored
			log.LErrorf(core.Logger(), "water: socket.TCPConnPair returned error: %v", err)
		}
	}
	conn.callerConn = callerConn
	conn.reverseCallerConn = reverseCallerConn

	conn.dstConn, err = conn.tm.DialFrom(reverseCallerConn)
	if err != nil {
		return nil, err
	}

	if err := conn.tm.StartWorker(); err != nil {
		return nil, err
	}

	// safety: we need to watch for the blocking worker thread's status.
	// If it returns, no further data can be processed by the WASM module
	// and we need to close this connection in that case.
	go conn.closeOnWorkerError()

	return conn, nil
}

// accept accepts the network connection using through the WASM module
// while using the net.Listener specified in core.config.
func accept(core water.Core, shared sharedRuntime) (c water.Conn, err error) {
	tm := UpgradeCore(core)
	conn := &Conn{
		tm: tm,
	}
	var reverseCallerConn, callerConn *net.TCPConn
	defer func() { conn.closeOnSetupError(err, reverseCallerConn, callerConn) }()

	if err = conn.tm.linkNetworkInterface(nil, core.Config().NetworkListenerOrPanic(), shared); err != nil {
		return nil, err
	}

	if err = conn.tm.Initialize(); err != nil {
		return nil, err
	}

	reverseCallerConn, callerConn, err = socket.TCPConnPair()
	if err != nil {
		if reverseCallerConn == nil || callerConn == nil {
			return nil, fmt.Errorf("water: socket.TCPConnPair returned error: %w", err)
		} else { // likely due to Close() call errored
			log.LErrorf(core.Logger(), "water: socket.TCPConnPair returned error: %v", err)
		}
	} else if reverseCallerConn == nil || callerConn == nil {
		return nil, errors.New("water: socket.TCPConnPair returned nil")
	}

	conn.callerConn = callerConn
	conn.reverseCallerConn = reverseCallerConn

	conn.srcConn, err = conn.tm.AcceptFor(reverseCallerConn)
	if err != nil {
		return nil, err
	}

	if err := conn.tm.StartWorker(); err != nil {
		return nil, err
	}

	// safety: we need to watch for the blocking worker thread's status.
	// If it returns, no further data can be processed by the WASM module
	// and we need to close this connection in that case.
	go conn.closeOnWorkerError()

	return conn, nil
}

func relay(core water.Core, shared sharedRuntime, network, address string) (c water.Conn, err error) {
	tm := UpgradeCore(core)
	conn := &Conn{
		tm: tm,
	}
	defer func() { conn.closeOnSetupError(err) }()

	dialer := &networkDialer{
		dialerFunc: core.Config().NetworkDialerFuncOrDefault(),
		overrideAddress: struct {
			network string
			address string
		}{
			network: network,
			address: address,
		},
	}

	if err = conn.tm.linkNetworkInterface(dialer, core.Config().NetworkListenerOrPanic(), shared); err != nil {
		return nil, err
	}

	if err = conn.tm.Initialize(); err != nil {
		return nil, err
	}

	if err := conn.tm.Associate(); err != nil {
		return nil, err
	}

	if err := conn.tm.StartWorker(); err != nil {
		return nil, err
	}

	// safety: we need to watch for the blocking worker thread's status.
	// If it returns, no further data can be processed by the WASM module
	// and we need to close this connection in that case.
	go conn.closeOnWorkerError()

	return conn, nil
}

func (c *Conn) closeOnSetupError(err error, sockets ...*net.TCPConn) {
	if err == nil {
		return
	}
	_ = c.closeTransportModule() // Close would wait for a worker that was not started
	for _, sock := range sockets {
		if sock != nil {
			_ = sock.Close()
		}
	}
}

func (c *Conn) closeOnWorkerError() {
	var tm *TransportModule
	var core water.Core

	c.tmMutex.Lock()
	if c.tm != nil {
		tm = c.tm
		core = tm.Core()
	}
	c.tmMutex.Unlock()

	if tm == nil { // the Conn was closed before this goroutine started
		return
	}

	err := tm.WaitWorker() // block until worker thread returns
	if err != nil && !c.closed.Load() {
		log.LErrorf(core.Logger(), "water: WATMv1: worker thread returned with error: %v", err)
	} else {
		log.LDebugf(core.Logger(), "water: WATMv1: worker thread returned: %v", err)
	}
	writeTimeout := lingerWriteTimeout
	if err != nil && !errors.Is(err, syscall.EPIPE) { // older WATMs return EPIPE at a normal end
		err = fmt.Errorf("WATM exited with error: %w", err)
		c.readErr.Store(&err) // before the caller can read io.EOF
		c.writeErr.Store(&err)
		writeTimeout = 0
	}
	if c.reverseCallerConn != nil { // not a relay
		socket.Linger(c.reverseCallerConn, lingerTimeout, writeTimeout, func() {
			err := error(syscall.EPIPE)
			c.writeErr.CompareAndSwap(nil, &err)
		})
	}
	_ = c.closeTransportModule()
}

// Read implements the net.Conn interface.
//
// It calls to the underlying user-oriented connection's [net.Conn.Read] method.
//
// After everything that was received, it returns io.EOF, or an error if the WATM has exited with
// one, for example because the connection was reset.
func (c *Conn) Read(b []byte) (n int, err error) {
	if c.callerConn == nil {
		return 0, errors.New("water: cannot read, (*RuntimeConn).uoConn is nil")
	}

	n, err = c.callerConn.Read(b)
	if err == io.EOF && c.reverseCallerConn != nil {
		// The caller has read everything, so closeOnWorkerError does not have to wait anymore.
		_ = c.reverseCallerConn.SetReadDeadline(time.Now())
		if readErr := c.opError("read", &c.readErr); readErr != nil {
			return n, readErr
		}
	}
	return n, err
}

// Write implements the net.Conn interface.
//
// It calls to the underlying user-oriented connection's [net.Conn.Write] method.
//
// Once the WATM has exited, nobody sends b anymore. If it has exited with an error, Write returns
// that. Otherwise, Write still succeeds until the caller has read everything, because many callers
// stop reading as soon as writing fails. But it fails after a minute at the latest, or when the
// caller has written 1 MB more than fits into the socket buffers.
func (c *Conn) Write(b []byte) (n int, err error) {
	if c.callerConn == nil {
		return 0, errors.New("water: cannot write, (*RuntimeConn).uoConn is nil")
	}

	n, err = c.callerConn.Write(b)
	if writeErr := c.opError("write", &c.writeErr); writeErr != nil {
		return n, writeErr // also if the WATM has exited in the meantime
	}
	if err != nil {
		return n, fmt.Errorf("uoConn.Write: %w", err)
	}

	if n == len(b) {
		return n, nil
	} else if n < len(b) {
		return n, io.ErrShortWrite
	} else {
		return n, errors.New("invalid write result") // io.errInvalidWrite
	}
}

// opError returns the error for op if err is set, and nil otherwise.
func (c *Conn) opError(op string, err *atomic.Pointer[error]) error {
	cause := err.Load()
	if cause == nil {
		return nil
	}
	return &net.OpError{
		Op:     op,
		Net:    "tcp",
		Source: c.LocalAddr(),
		Addr:   c.RemoteAddr(),
		Err:    *cause,
	}
}

// Close implements the net.Conn interface.
//
// It will close both the network connection AND the WASM module, then
// the user-facing net.Conn will be closed.
//
// The WATM still sends what was written before, and then exits. If that takes longer than
// about 5 seconds, Close returns and gives it up to 5 minutes to finish in the background.
func (c *Conn) Close() (err error) {
	if !c.closed.CompareAndSwap(false, true) {
		err = errors.New("water: already closed")
		return err
	}

	// Only close the writing half first. The worker then sends what is left, and exits when it
	// reaches the end. If it is told to exit, it drops what is left.
	conn, ok := c.callerConn.(interface{ CloseWrite() error })
	ended := ok && conn.CloseWrite() == nil

	var tmErr error
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		if ended && c.workerExits(closeTimeout) {
			_ = c.closeTransportModule() // some WATMs return an error at the end
		} else {
			tmErr = c.closeTransportModule()
		}
	}()
	if c.callerConn != nil {
		defer c.callerConn.Close()

		// A worker that waits for the caller to read does not notice that it has to exit. And
		// closing the caller's end with unread data resets it, which loses what is still to be sent.
		_ = c.callerConn.SetReadDeadline(time.Time{})
		go func() { _, _ = io.Copy(io.Discard, c.callerConn) }()
	}

	// Usually, the worker exits at once.
	select {
	case <-closed:
		return tmErr
	case <-time.After(callerCloseDelay):
	}

	// It may have more and more for the caller. Closing the caller's end stops that.
	if c.callerConn != nil {
		_ = c.callerConn.Close()
	}

	// It may also still be sending what the caller wrote, to a peer that reads slowly.
	select {
	case <-closed:
	case <-time.After(closeTimeout):
	}
	return nil
}

const (
	// callerCloseDelay is how long Close waits for the worker before it closes the caller's end.
	callerCloseDelay = 100 * time.Millisecond

	// closeTimeout is how long the worker has to exit by itself when the Conn is closed. After
	// that, Close returns, and the worker is told to exit.
	closeTimeout = 5 * time.Second

	// lingerTimeout is how long the caller has to read what is left after the worker has exited.
	// What it writes until then is discarded, and after lingerWriteTimeout, writing fails.
	lingerTimeout      = 5 * time.Minute
	lingerWriteTimeout = time.Minute
)

// workerExits reports whether the worker exits by itself before the timeout.
func (c *Conn) workerExits(timeout time.Duration) bool {
	c.tmMutex.Lock()
	tm := c.tm
	c.tmMutex.Unlock()
	if tm == nil { // it has exited and everything is closed
		return true
	}

	select {
	case <-tm.backgroundWorker.exited:
		return true
	case <-time.After(timeout):
		return false
	}
}

// closeTransportModule closes everything but the caller's end of the Conn, from which the caller
// may still have to read what the WATM received.
func (c *Conn) closeTransportModule() (err error) {
	c.tmMutex.Lock()
	defer c.tmMutex.Unlock()

	if c.tm != nil {
		err = c.tm.Close()
		c.tm = nil
	}
	return err
}

// LocalAddr implements the net.Conn interface.
//
// It calls to the underlying network connection's [net.Conn.LocalAddr] method.
// For Listener and Relay, the network connection of interest is the srcConn.
// And for Dialer, the network connection of interest is the dstConn.
func (c *Conn) LocalAddr() net.Addr {
	// for Listener and Relay, the srcConn is of interest
	if c.srcConn != nil {
		return c.srcConn.LocalAddr()
	}
	return c.dstConn.LocalAddr() // for dialer
}

// RemoteAddr implements the net.Conn interface.
//
// It calls to the underlying network connection's [net.Conn.RemoteAddr] method.
// For Listener and Relay, the network connection of interest is the srcConn.
// And for Dialer, the network connection of interest is the dstConn.
func (c *Conn) RemoteAddr() net.Addr {
	// for Listener and Relay, the srcConn is of interest
	if c.srcConn != nil {
		return c.srcConn.RemoteAddr()
	}
	return c.dstConn.RemoteAddr() // for dialer
}

// SetDeadline implements the net.Conn interface.
//
// It calls to the underlying connections' [net.Conn.SetDeadline] method.
func (c *Conn) SetDeadline(t time.Time) (err error) {
	// SetDeadline is only available to Dialer/Listener. But not Relay.
	if c.callerConn == nil {
		return errors.New("water: cannot set deadline, (*RuntimeConn).callerConn is nil")
	}

	// note: the deadline needs to be set on the actually pushed connection,
	// which is not necessarily the networkConn. (there would be middleware conns)

	if c.dstConn != nil {
		err = c.dstConn.SetDeadline(t)
		if err != nil {
			return err
		}
	}

	if c.srcConn != nil {
		err = c.srcConn.SetDeadline(t)
		if err != nil {
			return err
		}
	}

	return c.callerConn.SetDeadline(t)
}

// SetReadDeadline implements the net.Conn interface.
//
// It calls to the underlying user-oriented connection's [net.Conn.SetReadDeadline] method.
func (c *Conn) SetReadDeadline(t time.Time) error {
	// SetReadDeadline is only available to Dialer/Listener. But not Relay.
	if c.callerConn == nil {
		return errors.New("water: cannot set deadline, (*RuntimeConn).callerConn is nil")
	}

	return c.callerConn.SetReadDeadline(t)
}

// SetWriteDeadline implements the net.Conn interface.
//
// It calls to the underlying user-oriented connection's [net.Conn.SetWriteDeadline] method.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	// SetWriteDeadline is only available to Dialer/Listener. But not Relay.
	if c.callerConn == nil {
		return errors.New("water: cannot set deadline, (*RuntimeConn).callerConn is nil")
	}

	return c.callerConn.SetWriteDeadline(t)
}
