package water

import "github.com/tetratelabs/wazero/experimental"

// If this does not compile, the go.mod of your project still replaces wazero with the fork
// that is based on v1.7.3. In that version, closing a Conn breaks other Conns that use the
// same WATM. The replace line has to be updated together with this module:
//
//	replace github.com/tetratelabs/wazero => github.com/water-transports/wazero v1.11.0-w.1
var _ = experimental.CoreFeaturesTailCall // since v1.10.0
