package service

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/google/uuid"
)

var (
	ErrFailedAuth = errors.New("input not found")
)

// deleteDrainTimeout bounds how long deletion waits for a running packager to
// stop before removing the output directory anyway.
const deleteDrainTimeout = 30 * time.Second

type Input struct {
	ID            uuid.UUID
	Name          string
	Format        string
	AudioProfiles []AudioProfile
	VideoProfiles []VideoProfile
}

type AudioProfile struct {
	InputID uuid.UUID
	Codec   string
	Bitrate int
}

type VideoProfile struct {
	InputID        uuid.UUID
	Codec          string
	Bitrate        int
	MaxKeyInterval int
	Framerate      int
	Width          int
	Height         int
}

type IngestAuth struct {
	Path   uuid.UUID
	Action string
}

type InputHandler interface {
	CreateInput(context.Context, *Input) (Input, error)
	GetInput(context.Context, uuid.UUID) (Input, error)
	DeleteInput(context.Context, uuid.UUID) error
	Authenticate(context.Context, IngestAuth) error
}

type inputHandler struct {
	store   db.InputStore
	manager *Manager
}

// NewInputHandler creates the input handler using the process-wide packaging
// manager.
func NewInputHandler(store db.InputStore) InputHandler {
	return NewInputHandlerWithManager(store, nil)
}

// NewInputHandlerWithManager creates the input handler with an explicit
// packaging manager. When manager is nil, the process-wide manager is used.
func NewInputHandlerWithManager(store db.InputStore, manager *Manager) InputHandler {
	if manager == nil {
		manager = DefaultManager()
	}

	return &inputHandler{
		store:   store,
		manager: manager,
	}
}

func (handler *inputHandler) CreateInput(ctx context.Context, in *Input) (Input, error) {
	in.ID = uuid.New()

	audioProfiles := make([]model.AudioProfile, len(in.AudioProfiles))
	for i, audio := range in.AudioProfiles {
		audioProfiles[i] = model.AudioProfile{
			InputID: in.ID,
			Codec:   audio.Codec,
			Bitrate: audio.Bitrate,
		}
	}

	videoProfiles := make([]model.VideoProfile, len(in.VideoProfiles))
	for i, video := range in.VideoProfiles {
		videoProfiles[i] = model.VideoProfile{
			InputID:        in.ID,
			Codec:          video.Codec,
			Bitrate:        video.Bitrate,
			MaxKeyInterval: video.MaxKeyInterval,
			Framerate:      video.Framerate,
			Width:          video.Width,
			Height:         video.Height,
		}
	}

	err := handler.store.CreateInput(ctx, &model.Input{
		ID:            in.ID,
		Name:          in.Name,
		Format:        in.Format,
		AudioProfiles: audioProfiles,
		VideoProfiles: videoProfiles,
	})

	return *in, err
}

func (handler *inputHandler) GetInput(ctx context.Context, id uuid.UUID) (Input, error) {
	in, err := handler.store.GetInput(ctx, id)

	return Input{
		ID:            in.ID,
		Name:          in.Name,
		Format:        in.Format,
		AudioProfiles: audioProfilesFromModel(in),
		VideoProfiles: videoProfilesFromModel(in),
	}, err
}

// DeleteInput removes the input and makes sure packaging stops for it:
//
//   - the deletion tombstone is written first, so no queued task can start the
//     packager between the DB delete and the tombstone, and a task that is
//     already running stops on its next heartbeat;
//   - jobs running in this process are canceled immediately;
//   - the per-input output directory is removed only after running jobs stopped,
//     so no unclaimed HLS segments are left behind.
func (handler *inputHandler) DeleteInput(ctx context.Context, id uuid.UUID) error {
	cleanupCtx := context.WithoutCancel(ctx)

	if err := handler.manager.MarkDeleted(cleanupCtx, id); err != nil {
		return err
	}

	handler.manager.CancelLocal(id)

	if err := handler.store.DeleteInput(ctx, id); err != nil {
		// The deletion did not take effect, so packaging must keep working.
		if unmarkErr := handler.manager.UnmarkDeleted(cleanupCtx, id); unmarkErr != nil {
			log.Printf("Failed to restore input %s after a failed deletion: %v", id.String(), unmarkErr)
		}

		return err
	}

	drainCtx, cancel := context.WithTimeout(cleanupCtx, deleteDrainTimeout)
	defer cancel()

	if err := handler.manager.WaitLocal(drainCtx, id); err != nil {
		log.Printf("Packaging for input %s did not stop before deletion cleanup: %v", id.String(), err)
	}

	if err := handler.manager.WaitIdle(drainCtx, id); err != nil {
		log.Printf("Packaging for input %s is still owned by another process: %v", id.String(), err)
	}

	if err := handler.manager.RemoveOutput(id); err != nil {
		log.Printf("Failed to remove output directory for input %s: %v", id.String(), err)
	}

	return nil
}

func (handler *inputHandler) Authenticate(ctx context.Context, authData IngestAuth) error {
	_, err := handler.store.GetInput(ctx, authData.Path)
	if errors.Is(err, db.ErrNotFound) {
		return ErrFailedAuth
	}

	return nil
}

func audioProfilesFromModel(in model.Input) []AudioProfile {
	audioProfiles := make([]AudioProfile, len(in.AudioProfiles))

	for i, audio := range in.AudioProfiles { //nolint: gocritic // Can't use pointers in models
		audioProfiles[i] = AudioProfile{
			InputID: in.ID,
			Codec:   audio.Codec,
			Bitrate: audio.Bitrate,
		}
	}

	return audioProfiles
}

func videoProfilesFromModel(in model.Input) []VideoProfile {
	videoProfiles := make([]VideoProfile, len(in.VideoProfiles))

	for i, video := range in.VideoProfiles { //nolint: gocritic // Can't use pointers in models
		videoProfiles[i] = VideoProfile{
			InputID:        in.ID,
			Codec:          video.Codec,
			Bitrate:        video.Bitrate,
			MaxKeyInterval: video.MaxKeyInterval,
			Framerate:      video.Framerate,
			Width:          video.Width,
			Height:         video.Height,
		}
	}

	return videoProfiles
}
