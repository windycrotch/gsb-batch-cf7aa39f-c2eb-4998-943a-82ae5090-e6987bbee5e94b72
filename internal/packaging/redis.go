package packaging

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	jobKeyPrefix     = "packaging:job:"
	leaseKeyPrefix   = "packaging:lease:"
	deletedKeyPrefix = "packaging:deleted:"
	statusKeyPrefix  = "packaging:status:"

	// deletedTTL bounds how long a deletion tombstone is kept. It only needs to
	// outlive any packaging task that might still be queued for that input.
	deletedTTL = 24 * time.Hour
	// statusTTL bounds how long packaging status is kept for inspection.
	statusTTL = 7 * 24 * time.Hour
)

// admitCmd records a job for the input when the input is neither running nor
// already owned by a live job, nor deleted.
//
// KEYS: job, lease, deleted
// ARGV: token, job TTL (ms)
// Output: 0 accepted, 1 already queued, 2 already running, 3 deleted.
var admitCmd = redis.NewScript(`
if redis.call("EXISTS", KEYS[3]) == 1 then
	return 3
end
if redis.call("EXISTS", KEYS[2]) == 1 then
	return 2
end
local owner = redis.call("GET", KEYS[1])
if owner then
	redis.call("PEXPIRE", KEYS[1], ARGV[2])
	return 1
end
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
return 0
`)

var cancelAdmissionCmd = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

// beginExecutionCmd takes the lease only when the input is not deleted and no
// different job was admitted after this one (the caller's token still owns the
// job record).
//
// KEYS: job, lease, deleted
// ARGV: token, lease TTL (ms), job TTL (ms)
// Output: 0 superseded or deleted, 1 acquired, 2 busy.
var beginExecutionCmd = redis.NewScript(`
if redis.call("EXISTS", KEYS[3]) == 1 then
	redis.call("DEL", KEYS[1])
	return 0
end
local owner = redis.call("GET", KEYS[1])
if owner and owner ~= ARGV[1] then
	return 0
end
local lease = redis.call("GET", KEYS[2])
if lease and lease ~= ARGV[1] then
	return 2
end
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[3])
redis.call("SET", KEYS[2], ARGV[1], "PX", ARGV[2])
return 1
`)

var refreshCmd = redis.NewScript(`
if redis.call("GET", KEYS[1]) ~= ARGV[1] then
	return 0
end
redis.call("PEXPIRE", KEYS[1], ARGV[2])
return 1
`)

// endExecutionCmd releases the lease and either keeps the job record (still
// queued for a retry) or drops it.
//
// KEYS: job, lease
// ARGV: token, keep job (0/1), job TTL (ms)
var endExecutionCmd = redis.NewScript(`
if redis.call("GET", KEYS[2]) == ARGV[1] then
	redis.call("DEL", KEYS[2])
end
local owner = redis.call("GET", KEYS[1])
if owner ~= ARGV[1] then
	return 1
end
if ARGV[2] == "1" then
	redis.call("PEXPIRE", KEYS[1], ARGV[3])
else
	redis.call("DEL", KEYS[1])
end
return 1
`)

// RedisState is a State implementation backed by Redis so that the API, the
// workers and the deletion path share it across processes.
type RedisState struct {
	client *redis.Client
}

// NewRedisState returns a State backed by the given Redis client.
func NewRedisState(client *redis.Client) *RedisState {
	return &RedisState{client: client}
}

// NewRedisStateFromAddr returns a State backed by a new Redis client connected
// to addr.
func NewRedisStateFromAddr(addr string) *RedisState {
	return NewRedisState(redis.NewClient(&redis.Options{Addr: addr}))
}

func jobKey(id uuid.UUID) string {
	return jobKeyPrefix + id.String()
}

func leaseKey(id uuid.UUID) string {
	return leaseKeyPrefix + id.String()
}

func deletedKey(id uuid.UUID) string {
	return deletedKeyPrefix + id.String()
}

func statusKey(id uuid.UUID) string {
	return statusKeyPrefix + id.String()
}

func (s *RedisState) Admit(ctx context.Context, id uuid.UUID, token Token, jobTTL time.Duration) (Admission, error) {
	res, err := admitCmd.Run(ctx, s.client,
		[]string{jobKey(id), leaseKey(id), deletedKey(id)},
		string(token), jobTTL.Milliseconds(),
	).Int()
	if err != nil {
		return AdmissionAccepted, fmt.Errorf("admit packaging job: %w", err)
	}

	switch res {
	case 1:
		return AdmissionQueued, nil
	case 2:
		return AdmissionRunning, nil
	case 3:
		return AdmissionDeleted, nil
	default:
		return AdmissionAccepted, nil
	}
}

func (s *RedisState) CancelAdmission(ctx context.Context, id uuid.UUID, token Token) error {
	if err := cancelAdmissionCmd.Run(ctx, s.client, []string{jobKey(id)}, string(token)).Err(); err != nil &&
		!errors.Is(err, redis.Nil) {
		return fmt.Errorf("cancel packaging admission: %w", err)
	}

	return nil
}

func (s *RedisState) BeginExecution(ctx context.Context, id uuid.UUID, token Token, ttl, jobTTL time.Duration) (LeaseResult, error) {
	res, err := beginExecutionCmd.Run(ctx, s.client,
		[]string{jobKey(id), leaseKey(id), deletedKey(id)},
		string(token), ttl.Milliseconds(), jobTTL.Milliseconds(),
	).Int()
	if err != nil {
		return LeaseBusy, fmt.Errorf("begin packaging execution: %w", err)
	}

	switch res {
	case 1:
		return LeaseAcquired, nil
	case 2:
		return LeaseBusy, nil
	default:
		return LeaseSuperseded, nil
	}
}

func (s *RedisState) Refresh(ctx context.Context, id uuid.UUID, token Token, ttl time.Duration) (bool, error) {
	res, err := refreshCmd.Run(ctx, s.client, []string{leaseKey(id)}, string(token), ttl.Milliseconds()).Int()
	if err != nil {
		return false, fmt.Errorf("refresh packaging lease: %w", err)
	}

	return res == 1, nil
}

func (s *RedisState) EndExecution(ctx context.Context, id uuid.UUID, token Token, keepJob bool, jobTTL time.Duration) error {
	keep := "0"
	if keepJob {
		keep = "1"
	}

	if err := endExecutionCmd.Run(ctx, s.client,
		[]string{jobKey(id), leaseKey(id)}, string(token), keep, jobTTL.Milliseconds(),
	).Err(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("end packaging execution: %w", err)
	}

	return nil
}

func (s *RedisState) InUse(ctx context.Context, id uuid.UUID) (bool, error) {
	n, err := s.client.Exists(ctx, leaseKey(id)).Result()
	if err != nil {
		return false, fmt.Errorf("check packaging lease: %w", err)
	}

	return n > 0, nil
}

func (s *RedisState) MarkDeleted(ctx context.Context, id uuid.UUID) error {
	pipe := s.client.TxPipeline()
	pipe.Set(ctx, deletedKey(id), "1", deletedTTL)
	pipe.Del(ctx, jobKey(id))

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("mark input deleted: %w", err)
	}

	return nil
}

func (s *RedisState) UnmarkDeleted(ctx context.Context, id uuid.UUID) error {
	if err := s.client.Del(ctx, deletedKey(id)).Err(); err != nil {
		return fmt.Errorf("unmark input deleted: %w", err)
	}

	return nil
}

func (s *RedisState) IsDeleted(ctx context.Context, id uuid.UUID) (bool, error) {
	n, err := s.client.Exists(ctx, deletedKey(id)).Result()
	if err != nil {
		return false, fmt.Errorf("check deleted input: %w", err)
	}

	return n > 0, nil
}

func (s *RedisState) SetStatus(ctx context.Context, id uuid.UUID, status Status, detail string) error {
	pipe := s.client.TxPipeline()
	pipe.HSet(ctx, statusKey(id), "status", string(status), "detail", detail)
	pipe.Expire(ctx, statusKey(id), statusTTL)

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("set packaging status: %w", err)
	}

	return nil
}

func (s *RedisState) Status(ctx context.Context, id uuid.UUID) (Status, string, error) {
	values, err := s.client.HGetAll(ctx, statusKey(id)).Result()
	if err != nil {
		return "", "", fmt.Errorf("get packaging status: %w", err)
	}

	if len(values) == 0 {
		return "", "", nil
	}

	return Status(values["status"]), values["detail"], nil
}
