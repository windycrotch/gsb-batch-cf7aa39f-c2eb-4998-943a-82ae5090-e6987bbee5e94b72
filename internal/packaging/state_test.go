package packaging_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dionysia-dev/dionysia/internal/packaging"
)

const (
	testJobTTL   = time.Hour
	testLeaseTTL = time.Minute
)

func TestMemoryAdmitMergesDuplicates(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionAccepted, admission)

	admission, err = state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionQueued, admission)
}

func TestMemoryAdmitReportsRunning(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)

	result, err := state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseAcquired, result)

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionRunning, admission)
}

func TestMemoryAdmitRejectsDeleted(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()

	require.NoError(t, state.MarkDeleted(ctx, id))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionDeleted, admission)
}

func TestMemoryCancelAdmissionFreesInput(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)
	require.NoError(t, state.CancelAdmission(ctx, id, token))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionAccepted, admission)
}

func TestMemoryCancelAdmissionIgnoresOtherTokens(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)

	require.NoError(t, state.CancelAdmission(ctx, id, packaging.NewToken()))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionQueued, admission, "a foreign token must not release the job")
}

func TestMemorySupersededJobCannotStart(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()

	oldToken := packaging.NewToken()
	_, err := state.Admit(ctx, id, oldToken, testJobTTL)
	require.NoError(t, err)

	// Simulate the old job record expiring and a new request being admitted.
	require.NoError(t, state.CancelAdmission(ctx, id, oldToken))

	newToken := packaging.NewToken()

	admission, err := state.Admit(ctx, id, newToken, testJobTTL)
	require.NoError(t, err)
	require.Equal(t, packaging.AdmissionAccepted, admission)

	// A late task holding the old token must not take the input.
	result, err := state.BeginExecution(ctx, id, oldToken, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseSuperseded, result)
}

func TestMemoryBusyLeaseMergesOtherTask(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()

	first := packaging.NewToken()
	_, err := state.Admit(ctx, id, first, testJobTTL)
	require.NoError(t, err)

	result, err := state.BeginExecution(ctx, id, first, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	require.Equal(t, packaging.LeaseAcquired, result)

	// A task created without a reservation must merge while the lease is live.
	result, err = state.BeginExecution(ctx, id, packaging.NewToken(), testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseSuperseded, result)
}

func TestMemoryRetryKeepsJobAdmissible(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)

	result, err := state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	require.Equal(t, packaging.LeaseAcquired, result)

	// A failed attempt that will be retried keeps the job record.
	require.NoError(t, state.EndExecution(ctx, id, token, true, testJobTTL))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionQueued, admission)

	// The retry re-acquires its own job.
	result, err = state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseAcquired, result)
}

func TestMemoryFinishedJobBecomesAdmissible(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)

	result, err := state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	require.Equal(t, packaging.LeaseAcquired, result)

	require.NoError(t, state.EndExecution(ctx, id, token, false, testJobTTL))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionAccepted, admission)
}

func TestMemoryMarkDeletedDropsJob(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)

	require.NoError(t, state.MarkDeleted(ctx, id))

	deleted, err := state.IsDeleted(ctx, id)
	require.NoError(t, err)
	assert.True(t, deleted)

	// Even the same token cannot start after the deletion.
	result, err := state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.LeaseSuperseded, result)
}

func TestMemoryUnmarkDeletedRestoresAdmission(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()

	require.NoError(t, state.MarkDeleted(ctx, id))
	require.NoError(t, state.UnmarkDeleted(ctx, id))

	admission, err := state.Admit(ctx, id, packaging.NewToken(), testJobTTL)
	require.NoError(t, err)
	assert.Equal(t, packaging.AdmissionAccepted, admission)
}

func TestMemoryRefreshRequiresOwner(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	_, err := state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)
	_, err = state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)

	ok, err := state.Refresh(ctx, id, packaging.NewToken(), testLeaseTTL)
	require.NoError(t, err)
	assert.False(t, ok, "a foreign token must not refresh the lease")

	ok, err = state.Refresh(ctx, id, token, testLeaseTTL)
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestMemoryInUse(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()
	token := packaging.NewToken()

	inUse, err := state.InUse(ctx, id)
	require.NoError(t, err)
	assert.False(t, inUse)

	_, err = state.Admit(ctx, id, token, testJobTTL)
	require.NoError(t, err)
	_, err = state.BeginExecution(ctx, id, token, testLeaseTTL, testJobTTL)
	require.NoError(t, err)

	inUse, err = state.InUse(ctx, id)
	require.NoError(t, err)
	assert.True(t, inUse)

	require.NoError(t, state.EndExecution(ctx, id, token, false, testJobTTL))

	inUse, err = state.InUse(ctx, id)
	require.NoError(t, err)
	assert.False(t, inUse)
}

func TestMemoryStatusRoundTrip(t *testing.T) {
	ctx := context.Background()
	state := packaging.NewMemoryState()
	id := uuid.New()

	status, detail, err := state.Status(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, packaging.Status(""), status)
	assert.Empty(t, detail)

	require.NoError(t, state.SetStatus(ctx, id, packaging.StatusFailed, "boom"))

	status, detail, err = state.Status(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, packaging.StatusFailed, status)
	assert.Equal(t, "boom", detail)
}
