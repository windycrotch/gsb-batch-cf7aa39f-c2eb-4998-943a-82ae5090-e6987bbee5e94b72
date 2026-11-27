package service_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"go.uber.org/mock/gomock"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/dionysia-dev/dionysia/internal/mocks"
	"github.com/dionysia-dev/dionysia/internal/packaging"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/stretchr/testify/assert"
)

// payloadOf decodes the queue payload of an enqueued task so tests assert on
// semantics instead of on the opaque reservation token.
func payloadOf(t *testing.T, task *asynq.Task) service.StreamPayload {
	t.Helper()

	payload, err := service.DecodeStreamPayload(task.Payload())
	assert.NoError(t, err)

	return payload
}

func TestPackageStreamSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockClient := mocks.NewMockClient(ctrl)
	mockStore := mocks.NewMockInputStore(ctrl)
	cfg := &config.Config{PlayoutPath: "/tmp"}
	manager := service.NewMemoryManager("/tmp", "")
	handler := service.NewNotificationHandlerWithManager(mockClient, mockStore, cfg, manager)

	taskID := uuid.New()
	expectedInput := model.Input{ID: taskID, Name: "test", Format: "rtmp"}
	expectedInfo := &asynq.TaskInfo{ID: "1", Queue: "default"}

	mockStore.EXPECT().GetInput(gomock.Any(), taskID).Return(expectedInput, nil).Times(1)
	mockClient.EXPECT().Enqueue(gomock.Any()).DoAndReturn(
		func(task *asynq.Task, _ ...asynq.Option) (*asynq.TaskInfo, error) {
			payload := payloadOf(t, task)
			assert.Equal(t, taskID, payload.ID)
			assert.Equal(t, "test", payload.Input.Name)
			assert.NotEmpty(t, payload.Reservation, "an accepted task must carry its admission")

			return expectedInfo, nil
		}).Times(1)

	err := handler.PackageStream(context.TODO(), taskID)

	assert.NoError(t, err)

	status, _, err := manager.Status(context.TODO(), taskID)
	assert.NoError(t, err)
	assert.Equal(t, packaging.StatusPending, status)
}

func TestPackageStreamEnqueueFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockClient := mocks.NewMockClient(ctrl)
	mockStore := mocks.NewMockInputStore(ctrl)
	cfg := &config.Config{PlayoutPath: "/tmp"}
	manager := service.NewMemoryManager("/tmp", "")
	handler := service.NewNotificationHandlerWithManager(mockClient, mockStore, cfg, manager)

	taskID := uuid.New()
	expectedInput := model.Input{ID: taskID, Name: "test", Format: "rtmp"}

	mockStore.EXPECT().GetInput(gomock.Any(), taskID).Return(expectedInput, nil).Times(1)
	mockClient.EXPECT().Enqueue(gomock.Any()).Return(nil, assert.AnError).Times(1)

	err := handler.PackageStream(context.TODO(), taskID)

	assert.Error(t, err)

	// A failed enqueue must not leave the input blocked: a later request has to
	// be able to create a task again.
	mockStore.EXPECT().GetInput(gomock.Any(), taskID).Return(expectedInput, nil).Times(1)
	mockClient.EXPECT().Enqueue(gomock.Any()).Return(&asynq.TaskInfo{ID: "2"}, nil).Times(1)

	assert.NoError(t, handler.PackageStream(context.TODO(), taskID))
}

func TestPackageStreamMergesDuplicateRequest(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockClient := mocks.NewMockClient(ctrl)
	mockStore := mocks.NewMockInputStore(ctrl)
	cfg := &config.Config{PlayoutPath: "/tmp"}
	manager := service.NewMemoryManager("/tmp", "")
	handler := service.NewNotificationHandlerWithManager(mockClient, mockStore, cfg, manager)

	taskID := uuid.New()
	expectedInput := model.Input{ID: taskID, Name: "test", Format: "rtmp"}

	mockStore.EXPECT().GetInput(gomock.Any(), taskID).Return(expectedInput, nil).Times(2)
	// Exactly one task may be enqueued: the duplicate is merged into it.
	mockClient.EXPECT().Enqueue(gomock.Any()).Return(&asynq.TaskInfo{ID: "1"}, nil).Times(1)

	assert.NoError(t, handler.PackageStream(context.TODO(), taskID))
	assert.ErrorIs(t, handler.PackageStream(context.TODO(), taskID), service.ErrPackagingInProgress)
}

func TestPackageStreamMissingInput(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockClient := mocks.NewMockClient(ctrl)
	mockStore := mocks.NewMockInputStore(ctrl)
	cfg := &config.Config{PlayoutPath: "/tmp"}
	manager := service.NewMemoryManager("/tmp", "")
	handler := service.NewNotificationHandlerWithManager(mockClient, mockStore, cfg, manager)

	taskID := uuid.New()

	mockStore.EXPECT().GetInput(gomock.Any(), taskID).Return(model.Input{}, assert.AnError).Times(1)
	mockClient.EXPECT().Enqueue(gomock.Any()).Times(0)

	err := handler.PackageStream(context.TODO(), taskID)

	assert.ErrorIs(t, err, assert.AnError)
}
