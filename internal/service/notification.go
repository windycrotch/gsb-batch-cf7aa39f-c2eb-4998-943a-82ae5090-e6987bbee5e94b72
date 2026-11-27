package service

import (
	"context"
	"log"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/packaging"
	"github.com/dionysia-dev/dionysia/internal/queue"
	"github.com/google/uuid"
)

type NotificationHandler interface {
	// PackageStream accepts a packaging request for the given input.
	//
	// It returns nil when a packaging task was reliably accepted by the queue.
	// It returns ErrPackagingInProgress when a task for the same input is
	// already queued or running; in that case the request was merged into the
	// existing job and no new task was created.
	PackageStream(context.Context, uuid.UUID) error
	// PackagingStatus reports the last known packaging status of an input.
	PackagingStatus(context.Context, uuid.UUID) (packaging.Status, string, error)
}

type notificationHandler struct {
	client  queue.Client
	store   db.InputStore
	cfg     *config.Config
	manager *Manager
}

// NewNotificationHandler creates the notification handler using the
// process-wide packaging manager.
func NewNotificationHandler(c queue.Client, store db.InputStore, cfg *config.Config) NotificationHandler {
	return NewNotificationHandlerWithManager(c, store, cfg, DefaultManager())
}

// NewConfigNotificationHandler is the fx provider: it wires the notification
// handler to the manager provided by PackagingModule, so accepting requests
// shares state with the input deletion path.
func NewConfigNotificationHandler(c queue.Client, store db.InputStore, cfg *config.Config, manager *Manager) NotificationHandler {
	return NewNotificationHandlerWithManager(c, store, cfg, manager)
}

// NewNotificationHandlerWithManager creates the notification handler with an
// explicit packaging manager. When manager is nil, the process-wide manager is
// used.
func NewNotificationHandlerWithManager(c queue.Client, store db.InputStore, cfg *config.Config, manager *Manager) NotificationHandler {
	if manager == nil {
		manager = DefaultManager()
	}

	return &notificationHandler{
		client:  c,
		store:   store,
		cfg:     cfg,
		manager: manager,
	}
}

func (h *notificationHandler) PackageStream(ctx context.Context, id uuid.UUID) error {
	in, err := h.store.GetInput(ctx, id)
	if err != nil {
		return err
	}

	input := Input{
		ID:            in.ID,
		Name:          in.Name,
		Format:        in.Format,
		VideoProfiles: videoProfilesFromModel(in),
		AudioProfiles: audioProfilesFromModel(in),
	}

	res, admission, err := h.manager.Admit(ctx, id)
	if err != nil {
		return err
	}

	switch admission {
	case packaging.AdmissionRunning, packaging.AdmissionQueued:
		log.Printf("Packaging job for input %s already in progress; request merged", id.String())

		return ErrPackagingInProgress
	case packaging.AdmissionDeleted:
		return ErrInputDeleted
	case packaging.AdmissionAccepted:
	}

	t, err := NewReservedPackageTask(id, input, h.cfg, res)
	if err != nil {
		_ = h.manager.CancelReservation(ctx, id, res)

		return err
	}

	info, err := h.client.Enqueue(t)
	if err != nil {
		// Nothing was accepted by the queue, so release the reservation: a
		// later request must be able to try again instead of being merged into
		// a job that does not exist.
		if cancelErr := h.manager.CancelReservation(ctx, id, res); cancelErr != nil {
			log.Printf("Failed to release packaging reservation for %s: %v", id.String(), cancelErr)
		}

		return err
	}

	log.Printf("Package Stream enqueued: %s %s\n", info.ID, info.Queue)

	return nil
}

func (h *notificationHandler) PackagingStatus(ctx context.Context, id uuid.UUID) (packaging.Status, string, error) {
	return h.manager.Status(ctx, id)
}
