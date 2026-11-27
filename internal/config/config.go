package config

import (
	"time"

	"github.com/caarlos0/env/v9"
)

type Config struct {
	DatabaseURL        string        `env:"DATABASE_URL,notEmpty"`
	APIPort            string        `env:"API_PORT" envDefault:"8080"`
	RedisAddr          string        `env:"REDIS_ADDR" envDefault:"localhost:6379"`
	MaxConcurrentTasks int           `env:"MAX_CONCURRENT_TASKS" envDefault:"10"`
	ReadHeaderTimeout  time.Duration `env:"READ_HEADER_TIMEOUT" envDefault:"2"`
	OriginTTL          int           `env:"ORIGIN_TTL" envDefault:"10"`
	PlayoutPath        string        `env:"PLAYOUT_PATH" envDefault:"/tmp"`
	PlayoutPort        string        `env:"PLAYOUT_PORT" envDefault:"8081"`
	// GPACBinary overrides the packager executable. Empty selects the default
	// "gpac" binary found in PATH.
	GPACBinary string `env:"GPAC_BINARY"`
	// PackagingLeaseTTL bounds how long a worker owns an input packaging job
	// without refreshing it. If the worker dies, the job can be picked up again
	// after this delay.
	PackagingLeaseTTL time.Duration `env:"PACKAGING_LEASE_TTL" envDefault:"30s"`
	// PackagingHeartbeat is how often a running packing job refreshes its lease
	// and checks whether the input was deleted.
	PackagingHeartbeat time.Duration `env:"PACKAGING_HEARTBEAT" envDefault:"5s"`
}

func New() (*Config, error) {
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}
