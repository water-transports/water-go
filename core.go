package water

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sync"

	"github.com/refraction-networking/water/internal/log"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental/sys"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"

	"github.com/gaukas/wazerofs/memfs"
	expsysfs "github.com/tetratelabs/wazero/experimental/sysfs"
)

var (
	ErrModuleNotImported = fmt.Errorf("water: importing a module not imported by the WebAssembly module")
	ErrFuncNotImported   = fmt.Errorf("water: importing a function not imported by the WebAssembly module")
)

// Core provides the low-level access to the WebAssembly runtime
// environment.
type Core interface {
	// Config returns the Config used to create the Core.
	//
	// Practically, this function is not supposed to be used
	// to retrieve the Config to be used for creating another
	// Core. Instead, it is used to retrieve the Config for
	// inspection/debugging purposes.
	Config() *Config

	// Context returns the base context used by the Core.
	Context() context.Context

	// ContextCancel cancels the base context used by the Core.
	// It is safe to call concurrently with or after Close.
	ContextCancel()

	// Close closes the Core and releases all the resources
	// associated with it.
	// It attempts every teardown step even if one fails, returns one wrapped
	// error for a single failure or joins multiple errors, and returns nil on
	// later calls.
	Close() error

	// Exports dumps all the exported functions and globals which
	// are provided by the WebAssembly module.
	//
	// This function returns a map of export name to the type of
	// the export.
	Exports() map[string]api.ExternType

	// ExportedFunction returns the exported function with the
	// given name. If no function with the given name is exported,
	// this function returns nil.
	//
	// It is caller's responsibility to ensure that the function
	// returned has the correct signature, which can be checked
	// by inspecting the returned api.Function.Definition().
	ExportedFunction(name string) api.Function

	// Imports dumps all the imported functions and globals which
	// are required to be provided by the host environment to
	// instantiate the WebAssembly module.
	//
	// This function returns a map of module name to a map of
	// import name to the type of the import.
	ImportedFunctions() map[string]map[string]api.FunctionDefinition

	// ImportFunction imports a function into the WebAssembly module.
	//
	// The f argument must be a function with the signature matching
	// the signature of the function to be imported. Otherwise, the
	// behavior of the WebAssembly Transport Module after initialization
	// is undefined.
	//
	// This function can be called ONLY BEFORE calling Instantiate().
	// It returns an error on a core whose runtime is shared between connections.
	ImportFunction(module, name string, f any) error

	// InsertConn inserts a net.Conn into the WebAssembly Transport
	// Module and returns the key of the inserted connection as a
	// file descriptor accessible from the WebAssembly instance.
	//
	// This function SHOULD be called only if the WebAssembly instance
	// execution is blocked/halted/stopped. Otherwise, race conditions
	// or undefined behaviors may occur.
	InsertConn(conn net.Conn) (fd int32, err error)

	// InsertListener inserts a net.Listener into the WebAssembly
	// Transport Module and returns the key of the inserted listener
	// as a file descriptor accessible from the WebAssembly instance.
	//
	// This function SHOULD be called only if the WebAssembly instance
	// execution is blocked/halted/stopped. Otherwise, race conditions
	// or undefined behaviors may occur.
	InsertListener(tcpListener net.Listener) (fd int32, err error)

	// InsertFile inserts a file into the WebAssembly Transport Module
	// and returns the key of the inserted file as a file descriptor
	// accessible from the WebAssembly instance.
	//
	// This function SHOULD be called only if the WebAssembly instance
	// execution is blocked/halted/stopped. Otherwise, race conditions
	// or undefined behaviors may occur.
	InsertFile(osFile *os.File) (fd int32, err error)

	// Instantiate instantiates the module into a new instance of
	// WebAssembly Transport Module.
	Instantiate() error

	// Invoke invokes a function in the WebAssembly instance.
	//
	// If the target function is not exported, this function returns an error.
	Invoke(funcName string, params ...uint64) (results []uint64, err error)

	// ReadIovs reads data from the memory pointed by iovs and writes it to buf.
	ReadIovs(iovs, iovsLen int32, buf []byte) (int, error)

	// WASIPreview1 enables the WASI preview1 API.
	//
	// It is recommended that this function only to be invoked if
	// the WATM expects the WASI preview1 API to be available.
	//
	// Note that at the time of writing, all WATM implementations
	// expect the WASI preview1 API to be available.
	WASIPreview1() error

	// Logger returns the logger used by the Core. If not set, it
	// should return the default global logger instead of nil.
	Logger() *log.Logger
}

// type guard
var _ Core = (*core)(nil)

// core provides the WASM runtime base and is an internal struct
// that every RuntimeXxx implementation will embed.
//
// core is designed to be unmanaged and version-independent,
// which means it does not provide any functionalities other
// than simply collecting all the WASM runtime-related objects
// without overwriting access on them. And core is not subject
// to breaking changes unless a severe bug needs to be fixed
// in such a breaking manner inevitably.
//
// This struct implements Core.
type core struct {
	// config
	config *Config

	ctx       context.Context
	ctxCancel context.CancelFunc
	runtime   wazero.Runtime
	module    wazero.CompiledModule
	instance  api.Module

	// saved after Exports() is called
	exportsLoadOnce sync.Once
	exports         map[string]api.ExternType

	// saved after ImportedFunctions() is called
	importedFuncsLoadOnce sync.Once
	importedFuncs         map[string]map[string]api.FunctionDefinition

	importModules map[string]wazero.HostModuleBuilder

	closeOnce sync.Once
	shared    *sharedRuntime
	hosts     hostFuncs
}

// NewCore creates a new Core with the given config.
//
// It uses the default implementation of interface.Core as
// defined in this file.
//
// Deprecated: use [NewCoreWithContext] instead.
func NewCore(config *Config) (Core, error) {
	return NewCoreWithContext(context.Background(), config)
}

// NewCoreWithContext creates a new Core with the given context and config.
//
// It uses the default implementation of interface.Core as
// defined in this file.
//
// The context is used to control the lifetime of the call to
// function calls into the WebAssembly module. If the context
// is canceled or reaches its deadline, any current and future
// function call will return with an error. Call
// [WazeroRuntimeConfigFactory.SetCloseOnContextDone] with false
// to disable this behavior.
func NewCoreWithContext(ctx context.Context, config *Config) (Core, error) {
	var err error

	wasm := config.WATMBinOrPanic()
	c := &core{
		config:        config,
		importModules: make(map[string]wazero.HostModuleBuilder),
	}

	c.runtime = wazero.NewRuntimeWithConfig(ctx, config.runtimeConfigOrDefault().GetConfig())

	if c.module, err = c.runtime.CompileModule(ctx, wasm); err != nil {
		_ = c.runtime.Close(ctx)
		return nil, fmt.Errorf("water: (*Runtime).CompileModule returned error: %w", err)
	}

	childCtx, cancel := context.WithCancel(ctx)
	c.ctx = childCtx
	c.ctxCancel = sync.OnceFunc(cancel)

	// The finalizer must use its argument: if it captured c, c would always be reachable
	// and never collected.
	runtime.SetFinalizer(c, func(core *core) {
		core.Close()
	})

	return c, nil
}

func compileWATM(ctx context.Context, config *Config) (wazero.Runtime, wazero.CompiledModule, error) {
	wasm := config.WATMBinOrPanic()
	rt := wazero.NewRuntimeWithConfig(ctx, config.runtimeConfigOrDefault().GetConfig())
	module, err := rt.CompileModule(ctx, wasm)
	if err != nil {
		_ = rt.Close(ctx)
		return nil, nil, fmt.Errorf("water: (*Runtime).CompileModule returned error: %w", err)
	}
	return rt, module, nil
}

// Config implements Core.
func (c *core) Config() *Config {
	return c.config
}

// Context implements Core.
func (c *core) Context() context.Context {
	return c.ctx
}

// ContextCancel implements Core.
func (c *core) ContextCancel() {
	c.ctxCancel()
}

func (c *core) cleanup() {
	for i := range c.importModules {
		delete(c.importModules, i)
	}

	for i := range c.exports {
		delete(c.exports, i)
	}

	for i := range c.importedFuncs {
		delete(c.importedFuncs, i)
	}
}

// Close implements Core.
func (c *core) Close() error {
	var closeErrs []error

	c.closeOnce.Do(func() {
		if c.shared != nil {
			defer c.shared.coreClosed()
		}
		if c.instance != nil {
			if err := c.instance.Close(c.ctx); err != nil {
				closeErrs = append(closeErrs, fmt.Errorf("water: (*wazero/api.Module).Close returned error: %w", err))
			}
			if c.shared != nil {
				c.shared.mu.Lock()
				delete(c.shared.hosts, c.instance)
				c.shared.mu.Unlock()
			}
			c.instance = nil // TODO: force dropped
			log.LDebugf(c.config.Logger(), "INSTANCE DROPPED")
		}

		if c.shared == nil && c.runtime != nil {
			if err := c.runtime.Close(c.ctx); err != nil {
				closeErrs = append(closeErrs, fmt.Errorf("water: (*wazero.Runtime).Close returned error: %w", err))
			}
			log.LDebugf(c.config.Logger(), "RUNTIME DROPPED")
		}

		if c.shared == nil && c.module != nil {
			if err := c.module.Close(c.ctx); err != nil {
				closeErrs = append(closeErrs, fmt.Errorf("water: (*wazero.CompiledModule).Close returned error: %w", err))
			}
			log.LDebugf(c.config.Logger(), "MODULE DROPPED")
		}
		c.runtime = nil
		c.module = nil
		c.hosts = hostFuncs{}

		if c.ctxCancel != nil {
			c.ctxCancel()
			log.LDebugf(c.config.Logger(), "CONTEXT CANCELED")
		}

		if c.ctx != nil {
			c.ctx = nil // TODO: force dropped
			log.LDebugf(c.config.Logger(), "CONTEXT DROPPED")
		}

		c.cleanup()

		// Nothing is left for the finalizer to do.
		runtime.SetFinalizer(c, nil)
	})

	if len(closeErrs) == 1 {
		return closeErrs[0]
	}
	return errors.Join(closeErrs...)
}

// Exports implements Core.
func (c *core) Exports() map[string]api.ExternType {
	c.exportsLoadOnce.Do(func() {
		c.exports = c.module.AllExports()
	})

	return c.exports
}

// ExportedFunction implements Core.
func (c *core) ExportedFunction(name string) api.Function {
	if c.instance == nil {
		return nil
	}

	return c.instance.ExportedFunction(name)
}

// ImportedFunctions implements Core.
func (c *core) ImportedFunctions() map[string]map[string]api.FunctionDefinition {
	c.importedFuncsLoadOnce.Do(func() {
		importedFuncs := c.module.ImportedFunctions()

		c.importedFuncs = make(map[string]map[string]api.FunctionDefinition)
		for _, importedFunc := range importedFuncs {
			mod, name, ok := importedFunc.Import()
			if !ok {
				continue
			}

			if _, ok := c.importedFuncs[mod]; !ok {
				c.importedFuncs[mod] = make(map[string]api.FunctionDefinition)
			}
			c.importedFuncs[mod][name] = importedFunc
		}
	})

	return c.importedFuncs
}

// ImportFunction implements Core.
func (c *core) ImportFunction(module, name string, f any) error {
	if c.shared != nil {
		return errSharedImportFunction
	}
	if c.instance != nil {
		return fmt.Errorf("water: cannot import function after instantiation")
	}

	// Unsafe: check if the WebAssembly module really imports this function under
	// the given module and name. If not, we warn and skip the import.
	if mod, ok := c.ImportedFunctions()[module]; !ok {
		log.LDebugf(c.config.Logger(), "water: module %s is not imported by the WebAssembly module.", module)
		return ErrModuleNotImported
	} else if _, ok := mod[name]; !ok {
		log.LWarnf(c.config.Logger(), "water: function %s.%s is not imported by the WebAssembly module.", module, name)
		return ErrFuncNotImported
	}

	if _, ok := c.importModules[module]; !ok {
		c.importModules[module] = c.runtime.NewHostModuleBuilder(module)
	}

	// We don't do this:
	//
	//  _, err := c.importModules[module].NewFunctionBuilder().WithFunc(f).Export(name).Instantiate(c.ctx)
	//  if err != nil {
	// 		log.LErrorf(c.config.Logger(), "water: (*wazero.HostModuleBuilder).NewFunctionBuilder returned error: %v", err)
	//  }
	//
	// Instead we do not instantiate the function here, but wait until Instantiate() is called.
	c.importModules[module] = c.importModules[module].NewFunctionBuilder().WithFunc(f).Export(name)

	// TODO: return an error if the function already exists or the
	// module/function name is invalid.
	return nil
}

// Instantiate implements Core.
func (c *core) Instantiate() (err error) {
	if c.runtime == nil {
		return errors.New("water: core is closed")
	}
	if c.instance != nil {
		return fmt.Errorf("water: double instantiation is not allowed")
	}

	// Instantiate the imported functions
	for _, moduleBuilder := range c.importModules {
		if _, err := moduleBuilder.Instantiate(c.ctx); err != nil {
			return fmt.Errorf("water: (*wazero.HostModuleBuilder).Instantiate returned error: %w", err)
		}
	}

	mc := c.config.moduleConfigCopy()
	// If TransportModuleConfig is set, we pass the config to the runtime.
	if c.config.TransportModuleConfig != nil {
		fsCfg := mc.GetFSConfig()
		if fsCfg == nil {
			fsCfg = wazero.NewFSConfig()

		}

		memFS := memfs.New()

		err := memFS.WriteFile("watm.cfg", c.config.TransportModuleConfig.AsBytes())
		if !errors.Is(err, nil) && !errors.Is(err, sys.Errno(0)) {
			return fmt.Errorf("water: memFS.WriteFile returned error: %w", err)
		}

		if expFsCfg, ok := fsCfg.(expsysfs.FSConfig); ok {
			fsCfg = expFsCfg.WithSysFSMount(memFS, "/conf/")
			mc.SetFSConfig(fsCfg)
		}
	} else {
		log.LWarnf(c.config.Logger(), "water: TransportModuleConfig is not set, skipping...")
	}

	moduleConfig := mc.GetConfig()
	if c.shared != nil {
		// Anonymous guests can coexist in the same store.
		moduleConfig = moduleConfig.WithName("")
	}
	instance, err := c.runtime.InstantiateModule(c.ctx, c.module, moduleConfig)
	if err != nil {
		return fmt.Errorf("water: (*Runtime).InstantiateWithConfig returned error: %w", err)
	}
	c.instance = instance
	if c.shared != nil {
		c.shared.mu.Lock()
		c.shared.hosts[instance] = c.hosts
		c.shared.mu.Unlock()
	}

	return nil
}

// Invoke implements Core.
func (c *core) Invoke(funcName string, params ...uint64) (results []uint64, err error) {
	if c.instance == nil {
		return nil, fmt.Errorf("water: cannot invoke function before instantiation")
	}

	expFunc := c.instance.ExportedFunction(funcName)
	if expFunc == nil {
		return nil, fmt.Errorf("water: function %q is not exported", funcName)
	}

	results, err = expFunc.Call(c.ctx, params...)
	if err != nil {
		return nil, fmt.Errorf("water: (*wazero.ExportedFunction)%q.Call returned error: %w", funcName, err)
	}

	return
}

var le = binary.LittleEndian

// adapted from fd_write implementation in wazero
func (c *core) ReadIovs(iovs, iovsLen int32, buf []byte) (n int, err error) {
	mem := c.instance.Memory()

	iovsStop := uint32(iovsLen) << 3 // iovsCount * 8
	iovsBuf, ok := mem.Read(uint32(iovs), iovsStop)
	if !ok {
		return 0, errors.New("ReadIovs: failed to read iovs from memory")
	}

	for iovsPos := uint32(0); iovsPos < iovsStop; iovsPos += 8 {
		offset := le.Uint32(iovsBuf[iovsPos:])
		l := le.Uint32(iovsBuf[iovsPos+4:])

		b, ok := mem.Read(offset, l)
		if !ok {
			return 0, errors.New("ReadIovs: failed to read iov from memory")
		}

		// Write to buf
		nCopied := copy(buf[n:], b)
		n += nCopied

		if nCopied != len(b) {
			return n, io.ErrShortBuffer
		}
	}
	return
}

// WASIPreview1 implements Core.
func (c *core) WASIPreview1() error {
	if c.shared != nil {
		return nil
	}
	if _, err := wasi_snapshot_preview1.Instantiate(c.ctx, c.runtime); err != nil {
		return fmt.Errorf("water: wazero/imports/wasi_snapshot_preview1.Instantiate returned error: %w", err)
	}
	return nil
}

// Logger implements Core.
func (c *core) Logger() *log.Logger {
	return c.config.Logger()
}
