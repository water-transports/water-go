package v1

import (
	"context"

	"github.com/refraction-networking/water"
	"github.com/refraction-networking/water/internal/shared"
)

type sharedRuntime = shared.Runtime[water.Config, water.Core]

func newSharedRuntime(ctx context.Context, c *water.Config) (sharedRuntime, error) {
	return shared.NewRuntime[water.Config, water.Core](ctx, c)
}

func registerShared[T any](version string, factory shared.Factory[water.Config, water.Core, T]) {
	if err := shared.Register(version, factory); err != nil {
		panic(err)
	}
}
