package task

import (
	"context"
	"log"
	"time"

	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/hibiken/asynq"
	"go.uber.org/fx"
)

// shutdownTimeout bounds how long the worker waits for interrupted packaging
// jobs to stop and clean their partial output before exiting.
const shutdownTimeout = 10 * time.Second

// Run starts the asynq server and registers the packaging handler.
func Run(lc fx.Lifecycle, srv *asynq.Server, manager *service.Manager) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			mux := asynq.NewServeMux()
			mux.HandleFunc(service.TypeStreamPackage, manager.ExecuteTask)

			go func() {
				if err := srv.Run(mux); err != nil {
					log.Fatalf("Could not start server: %s\n", err)
				}
			}()

			return nil
		},
		OnStop: func(context.Context) error {
			// Stop handing out tasks, then interrupt the jobs this process is
			// running so they stop writing and remove their partial output.
			// asynq would otherwise requeue them after a timeout while the
			// half-written directory stays behind.
			srv.Stop()

			ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()

			if err := manager.InterruptAll(ctx); err != nil {
				log.Printf("Some packaging jobs did not stop before shutdown: %v", err)
			}

			srv.Shutdown()

			return nil
		},
	})
}
