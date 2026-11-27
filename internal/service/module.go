package service

import (
	"github.com/dionysia-dev/dionysia/internal/packaging"
	"go.uber.org/fx"
)

// NewPackagingRegistry returns the process-local registry of running packaging
// jobs. It is shared by everything that may need to stop jobs in this process.
func NewPackagingRegistry() *packaging.Registry {
	return packaging.NewRegistry()
}

// PackagingModule provides the packaging manager and its dependencies.
//
// It requires a *redis.Client (for the shared state) and a *config.Config to be
// provided by the caller. The manager is also installed as the process-wide
// default, so constructors that do not take one explicitly share the same
// state as the rest of the process.
var PackagingModule = fx.Options(
	fx.Provide(
		NewPackagingRegistry,
		NewPackagingState,
		NewConfigManager,
	),
	fx.Invoke(UsePackagingManager),
)
