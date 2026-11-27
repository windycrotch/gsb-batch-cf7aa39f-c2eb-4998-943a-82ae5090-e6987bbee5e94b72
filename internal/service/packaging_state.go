package service

import (
	"log"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/packaging"
	"github.com/redis/go-redis/v9"
)

// NewPackagingState returns the shared packaging state used by a process.
//
// When a Redis client is available it is used, which keeps the API, the workers
// and the deletion path consistent across processes. Otherwise an in-memory
// state is used, which is enough for tests and single-process deployments.
func NewPackagingState(cfg *config.Config, client *redis.Client) packaging.State {
	if client != nil {
		return packaging.NewRedisState(client)
	}

	log.Printf("No Redis client for packaging state (addr %q); using in-memory state", cfg.RedisAddr)

	return packaging.NewMemoryState()
}
