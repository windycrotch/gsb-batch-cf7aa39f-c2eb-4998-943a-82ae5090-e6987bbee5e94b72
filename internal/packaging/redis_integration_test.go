//go:build integration

package packaging_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/dionysia-dev/dionysia/internal/packaging"
)

// newRedisState starts a Redis container and returns a State backed by it.
func newRedisState(t *testing.T) packaging.State {
	t.Helper()

	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "redis:latest",
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor:   wait.ForListeningPort("6379/tcp"),
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	require.NoError(t, err, "could not start redis container")

	t.Cleanup(func() {
		require.NoError(t, container.Terminate(ctx), "could not stop redis")
	})

	endpoint, err := container.Endpoint(ctx, "")
	require.NoError(t, err)

	return packaging.NewRedisStateFromAddr(endpoint)
}

func TestRedisAdmitMergesDuplicates(t *testing.T) {
	ctx := context.Background()
	state := newRedisState(t)
	id := uuid.New()

	admission, err := state.Admit(ctx, id, packaging.NewToken(), time.Hour)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionAccepted, admission)

	admission, err = state.Admit(ctx, id, packaging.NewToken(), time.Hour)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionQueued, admission)
}

func TestRedisExecutionLease(t *testing.T) {
	ctx := context.Background()
	state := newRedisState(t)
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, time.Hour)
	require.NoError(t, err)

	result, err := state.BeginExecution(ctx, id, token, time.Minute, time.Hour)
	require.NoError(t, err)
	require.Equal(t, packaging.LeaseAcquired, result)

	inUse, err := state.InUse(ctx, id)
	require.NoError(t, err)
	assert.True(t, inUse)

	// A concurrent task must not take the lease.
	result, err = state.BeginExecution(ctx, id, packaging.NewToken(), time.Minute, time.Hour)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseSuperseded, result)

	ok, err := state.Refresh(ctx, id, token, time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)

	require.NoError(t, state.EndExecution(ctx, id, token, false, time.Hour))

	inUse, err = state.InUse(ctx, id)
	require.NoError(t, err)
	assert.False(t, inUse)

	admission, err := state.Admit(ctx, id, packaging.NewToken(), time.Hour)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionAccepted, admission)
}

func TestRedisDeletedBlocksAdmissionAndExecution(t *testing.T) {
	ctx := context.Background()
	state := newRedisState(t)
	id := uuid.New()

	require.NoError(t, state.MarkDeleted(ctx, id))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), time.Hour)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionDeleted, admission)

	result, err := state.BeginExecution(ctx, id, packaging.NewToken(), time.Minute, time.Hour)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseSuperseded, result)
}

func TestRedisStatusRoundTrip(t *testing.T) {
	ctx := context.Background()
	state := newRedisState(t)
	id := uuid.New()

	require.NoError(t, state.SetStatus(ctx, id, packaging.StatusFailed, "boom"))

	status, detail, err := state.Status(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, packaging.StatusFailed, status)
	assert.Equal(t, "boom", detail)
}
