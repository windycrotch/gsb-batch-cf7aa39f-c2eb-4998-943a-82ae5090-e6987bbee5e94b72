package cmd

import (
	"log"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db/redistore"
	"github.com/dionysia-dev/dionysia/internal/logging"
	"github.com/dionysia-dev/dionysia/internal/queue"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/dionysia-dev/dionysia/internal/task"
	"github.com/joho/godotenv"
	"github.com/spf13/cobra"
	"go.uber.org/fx"
)

func NewWorker() *cobra.Command {
	return &cobra.Command{
		Use:   "worker",
		Short: "Run worker server",
		Run: func(*cobra.Command, []string) {
			if err := godotenv.Load(".env"); err != nil {
				log.Println("Could not load env file")
			}

			app := fx.New(
				fx.Provide(
					config.New,
					logging.New,
					queue.NewServer,
					// The packaging state must be shared with the API so that
					// duplicates are merged and deletions are observed across
					// processes.
					redistore.NewClient,
				),
				service.PackagingModule,
				fx.Invoke(task.Run),
			)

			app.Run()
		},
	}
}
