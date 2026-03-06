package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	bloom "github.com/bits-and-blooms/bloom/v3"
	"github.com/redis/go-redis/v9"

	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// RedisCache handles all Redis operations:
// - Idempotency checks (SETNX)
// - Real-time counters (INCRBYFLOAT)
// - Pub/Sub for WebSocket notifications
// - API key validation
type RedisCache struct {
	client *redis.Client
	log    *logger.Logger
	ttl    time.Duration
}

// NewRedisCache creates a new Redis cache connection
func NewRedisCache(addr, password string, db int, idempotencyTTL time.Duration, log *logger.Logger) (*RedisCache, error) {
	client := redis.NewClient(&redis.Options{
		Addr:            addr,
		Password:        password,
		DB:              db,
		PoolSize:        200,
		MinIdleConns:    20,
		MaxRetries:      3,
		ConnMaxIdleTime: 5 * time.Minute,
		DialTimeout:     5 * time.Second,
		ReadTimeout:     3 * time.Second,
		WriteTimeout:    3 * time.Second,
	})

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis connection failed: %w", err)
	}

	r := &RedisCache{
		client: client,
		log:    log.WithService("redis-cache"),
		ttl:    idempotencyTTL,
	}
	// Start 4 background workers for async Redis dedup persistence.
	startAsyncDedupWorkers(r, 4)
	return r, nil
}

// --- Idempotency Operations ---

// idempotencyKey generates the Redis key for idempotency check
func idempotencyKey(eventID string) string {
	return fmt.Sprintf("idem:%s", eventID)
}

// CheckAndSetIdempotency uses SETNX to check if event was already processed
// Returns true if this is a new event (not a duplicate)
func (r *RedisCache) CheckAndSetIdempotency(ctx context.Context, eventID string) (bool, error) {
	key := idempotencyKey(eventID)
	
	// SETNX with TTL - returns true if key was set (new event)
	result, err := r.client.SetNX(ctx, key, time.Now().UnixMilli(), r.ttl).Result()
	if err != nil {
		r.log.Errorw("idempotency check failed", "event_id", eventID, "error", err)
		return false, err
	}

	if !result {
		r.log.Debugw("duplicate event detected", "event_id", eventID)
	}

	return result, nil
}

// saddBucketScript is used for async Redis persistence of new event IDs.
// KEYS[1] = daily bucket Set key, ARGV[1] = TTL secs, ARGV[2..] = event IDs.
var saddBucketScript = redis.NewScript(`
local ttl = tonumber(ARGV[1])
local results = {}
for i = 2, #ARGV do
    results[i-1] = redis.call('SADD', KEYS[1], ARGV[i])
end
redis.call('EXPIRE', KEYS[1], ttl)
return results
`)

// asyncDedupCh funnels new event IDs to a small bounded pool of Redis workers so
// background persistence never monopolises the main connection pool.
const asyncDedupChanCap = 2048

var asyncDedupCh = make(chan []string, asyncDedupChanCap)

// startAsyncDedupWorkers spawns n background workers that drain asyncDedupCh.
func startAsyncDedupWorkers(r *RedisCache, n int) {
	for i := 0; i < n; i++ {
		go func() {
			for ids := range asyncDedupCh {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				bucketKey := "dedup:bucket:" + time.Now().UTC().Format("20060102")
				ttlSecs := int64(r.ttl/time.Second) + 3600
				args := make([]interface{}, 0, len(ids)+1)
				args = append(args, ttlSecs)
				for _, id := range ids {
					args = append(args, id)
				}
				_ = saddBucketScript.Run(ctx, r.client, []string{bucketKey}, args...)
				cancel()
			}
		}()
	}
}

// --- Sharded rotating in-process Bloom filter for O(1) batch dedup ---
// 16 independent shards each with a rotating pair of filters and its own mutex.
// Sharding reduces lock contention by 16x under high concurrency.
// Each shard: 2 slots x 1M events / 1% FPR ≈ 1.2MB → total ≈ 38MB across 16 shards.

const (
	bfShards    = 16
	bfShardMask = bfShards - 1
	bfCapacity  = 1_000_000
	bfFPR       = 0.01
)

type bfShard struct {
	mu      sync.Mutex
	current *bloom.BloomFilter
	prev    *bloom.BloomFilter
	count   uint64
}

var bfShardArr [bfShards]bfShard

func init() {
	for i := range bfShardArr {
		bfShardArr[i] = bfShard{
			current: bloom.NewWithEstimates(bfCapacity, bfFPR),
			prev:    bloom.NewWithEstimates(1, 0.99),
		}
	}
}

// bfShardIndex returns the shard index for a given event ID using FNV-1a hash.
func bfShardIndex(eid string) int {
	h := uint32(2166136261)
	for i := 0; i < len(eid); i++ {
		h ^= uint32(eid[i])
		h *= 16777619
	}
	return int(h) & bfShardMask
}

// bfCheckAndSet checks an event ID against its shard's rotating bloom filter.
// Returns true if new (not seen in recent window), false if likely duplicate.
func bfCheckAndSet(eid string) bool {
	idx := bfShardIndex(eid)
	s := &bfShardArr[idx]
	b := []byte(eid)
	s.mu.Lock()
	if s.current.Test(b) || s.prev.Test(b) {
		s.mu.Unlock()
		return false
	}
	s.current.Add(b)
	s.count++
	if s.count >= bfCapacity {
		s.prev = s.current
		s.current = bloom.NewWithEstimates(bfCapacity, bfFPR)
		s.count = 0
	}
	s.mu.Unlock()
	return true
}

// CheckAndSetIdempotencyBatch checks multiple event IDs for duplicates using an
// in-process rotating bloom filter (nanosecond hot path). New IDs are enqueued
// to a bounded async worker pool for Redis persistence. Returns a map of eventID -> isNew.
func (r *RedisCache) CheckAndSetIdempotencyBatch(ctx context.Context, eventIDs []string) (map[string]bool, error) {
	if len(eventIDs) == 0 {
		return nil, nil
	}
	out := make(map[string]bool, len(eventIDs))
	var newIDs []string
	for _, eid := range eventIDs {
		isNew := bfCheckAndSet(eid)
		out[eid] = isNew
		if isNew {
			newIDs = append(newIDs, eid)
		}
	}
	// non-blocking enqueue to async worker pool — drop when channel full (best-effort).
	if len(newIDs) > 0 {
		select {
		case asyncDedupCh <- newIDs:
		default:
		}
	}
	return out, nil
}

// --- Entity Cache (Org/User existence) ---

const (
	orgCacheTTL  = 5 * time.Minute
	userCacheTTL = 5 * time.Minute
)

func orgCacheKey(orgID string) string {
	return fmt.Sprintf("org_exists:%s", orgID)
}

func userCacheKey(orgID, userID string) string {
	return fmt.Sprintf("user_exists:%s:%s", orgID, userID)
}

// CacheOrgExists stores an org existence result in Redis
func (r *RedisCache) CacheOrgExists(ctx context.Context, orgID string, exists bool) {
	val := "0"
	if exists {
		val = "1"
	}
	_ = r.client.Set(ctx, orgCacheKey(orgID), val, orgCacheTTL).Err()
}

// GetCachedOrgExists returns (exists, found) — found=false means cache miss
func (r *RedisCache) GetCachedOrgExists(ctx context.Context, orgID string) (bool, bool) {
	val, err := r.client.Get(ctx, orgCacheKey(orgID)).Result()
	if err != nil {
		return false, false
	}
	return val == "1", true
}

// CacheUserExists stores a user-in-org existence result in Redis
func (r *RedisCache) CacheUserExists(ctx context.Context, orgID, userID string, exists bool) {
	val := "0"
	if exists {
		val = "1"
	}
	_ = r.client.Set(ctx, userCacheKey(orgID, userID), val, userCacheTTL).Err()
}

// GetCachedUserExists returns (exists, found) — found=false means cache miss
func (r *RedisCache) GetCachedUserExists(ctx context.Context, orgID, userID string) (bool, bool) {
	val, err := r.client.Get(ctx, userCacheKey(orgID, userID)).Result()
	if err != nil {
		return false, false
	}
	return val == "1", true
}

// OrgUserPair represents a unique org + user combination for batch lookups
type OrgUserPair struct {
	OrgID  string
	UserID string
}

// BatchCheckOrgCache checks multiple org IDs against the Redis cache in a single pipeline.
// Returns map[orgID] -> (exists, found). found=false means cache miss.
func (r *RedisCache) BatchCheckOrgCache(ctx context.Context, orgIDs []string) map[string][2]bool {
	if len(orgIDs) == 0 {
		return nil
	}
	pipe := r.client.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(orgIDs))
	for _, orgID := range orgIDs {
		cmds[orgID] = pipe.Get(ctx, orgCacheKey(orgID))
	}
	pipe.Exec(ctx)

	results := make(map[string][2]bool, len(orgIDs))
	for orgID, cmd := range cmds {
		val, err := cmd.Result()
		if err != nil {
			results[orgID] = [2]bool{false, false}
		} else {
			results[orgID] = [2]bool{val == "1", true}
		}
	}
	return results
}

// BatchCheckUserCache checks multiple org+user pairs against the Redis cache in a single pipeline.
// Returns map["orgID:userID"] -> (exists, found). found=false means cache miss.
func (r *RedisCache) BatchCheckUserCache(ctx context.Context, pairs []OrgUserPair) map[string][2]bool {
	if len(pairs) == 0 {
		return nil
	}
	pipe := r.client.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(pairs))
	for _, p := range pairs {
		key := p.OrgID + ":" + p.UserID
		cmds[key] = pipe.Get(ctx, userCacheKey(p.OrgID, p.UserID))
	}
	pipe.Exec(ctx)

	results := make(map[string][2]bool, len(pairs))
	for key, cmd := range cmds {
		val, err := cmd.Result()
		if err != nil {
			results[key] = [2]bool{false, false}
		} else {
			results[key] = [2]bool{val == "1", true}
		}
	}
	return results
}

// BatchCacheOrgs sets multiple org existence values in a single pipeline.
func (r *RedisCache) BatchCacheOrgs(ctx context.Context, orgs map[string]bool) {
	if len(orgs) == 0 {
		return
	}
	pipe := r.client.Pipeline()
	for orgID, exists := range orgs {
		val := "0"
		if exists {
			val = "1"
		}
		pipe.Set(ctx, orgCacheKey(orgID), val, orgCacheTTL)
	}
	pipe.Exec(ctx)
}

// BatchCacheUsers sets multiple user existence values in a single pipeline.
func (r *RedisCache) BatchCacheUsers(ctx context.Context, users map[string]bool, pairs []OrgUserPair) {
	if len(users) == 0 {
		return
	}
	pipe := r.client.Pipeline()
	for _, p := range pairs {
		key := p.OrgID + ":" + p.UserID
		if exists, ok := users[key]; ok {
			val := "0"
			if exists {
				val = "1"
			}
			pipe.Set(ctx, userCacheKey(p.OrgID, p.UserID), val, userCacheTTL)
		}
	}
	pipe.Exec(ctx)
}

// --- Real-time Counter Operations ---

// usageKey generates the Redis key for org usage counter
func usageKey(orgID string) string {
	return fmt.Sprintf("usage:%s", orgID)
}

// userUsageKey generates the Redis key for user-specific usage
func userUsageKey(orgID, userID string) string {
	return fmt.Sprintf("usage:%s:%s", orgID, userID)
}

// IncrementUsage atomically increments the usage counter for an org
// Returns the new balance after increment
func (r *RedisCache) IncrementUsage(ctx context.Context, orgID string, amount float64) (float64, error) {
	key := usageKey(orgID)
	
	newBalance, err := r.client.IncrByFloat(ctx, key, amount).Result()
	if err != nil {
		r.log.Errorw("failed to increment usage", "org_id", orgID, "amount", amount, "error", err)
		return 0, err
	}

	r.log.Debugw("usage incremented", "org_id", orgID, "amount", amount, "new_balance", newBalance)
	return newBalance, nil
}

// IncrementUserUsage increments usage for a specific user within an org
func (r *RedisCache) IncrementUserUsage(ctx context.Context, orgID, userID string, amount float64) (float64, error) {
	key := userUsageKey(orgID, userID)
	return r.client.IncrByFloat(ctx, key, amount).Result()
}

// GetUsage retrieves the current usage for an org
func (r *RedisCache) GetUsage(ctx context.Context, orgID string) (float64, error) {
	key := usageKey(orgID)
	
	result, err := r.client.Get(ctx, key).Float64()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	return result, nil
}

// --- Pub/Sub Operations ---

// updateChannel generates the Redis pub/sub channel for org updates
func updateChannel(orgID string) string {
	return fmt.Sprintf("updates:%s", orgID)
}

// PublishBalanceUpdate publishes a balance update to Redis Pub/Sub
// WebSocket servers subscribe to these channels to push to clients
func (r *RedisCache) PublishBalanceUpdate(ctx context.Context, update *models.BalanceUpdate) error {
	channel := updateChannel(update.OrgID)
	
	data, err := json.Marshal(update)
	if err != nil {
		return err
	}

	if err := r.client.Publish(ctx, channel, data).Err(); err != nil {
		r.log.Errorw("failed to publish balance update", "org_id", update.OrgID, "error", err)
		return err
	}

	r.log.Debugw("balance update published", "org_id", update.OrgID, "channel", channel)
	return nil
}

// SubscribeToUpdates subscribes to balance updates for an org
// Returns a channel that receives balance updates
func (r *RedisCache) SubscribeToUpdates(ctx context.Context, orgID string) (<-chan *models.BalanceUpdate, func()) {
	channel := updateChannel(orgID)
	pubsub := r.client.Subscribe(ctx, channel)

	updates := make(chan *models.BalanceUpdate, 100)

	go func() {
		defer close(updates)
		ch := pubsub.Channel()

		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}

				var update models.BalanceUpdate
				if err := json.Unmarshal([]byte(msg.Payload), &update); err != nil {
					r.log.Warnw("failed to unmarshal update", "error", err)
					continue
				}

				select {
				case updates <- &update:
				default:
					r.log.Warnw("update channel full, dropping message", "org_id", orgID)
				}
			}
		}
	}()

	cleanup := func() {
		pubsub.Close()
	}

	return updates, cleanup
}

// --- API Key Validation ---

// apiKeyKey generates the Redis key for API key storage
func apiKeyKey(apiKey string) string {
	return fmt.Sprintf("apikey:%s", apiKey)
}

// ValidateAPIKey checks if an API key is valid and returns the org ID
func (r *RedisCache) ValidateAPIKey(ctx context.Context, apiKey string) (string, error) {
	key := apiKeyKey(apiKey)
	
	orgID, err := r.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", models.ErrInvalidAPIKey
	}
	if err != nil {
		r.log.Errorw("api key validation failed", "error", err)
		return "", err
	}

	return orgID, nil
}

// SetAPIKey stores an API key mapping to org ID
func (r *RedisCache) SetAPIKey(ctx context.Context, apiKey, orgID string) error {
	key := apiKeyKey(apiKey)
	return r.client.Set(ctx, key, orgID, 0).Err() // No expiry for API keys
}

// --- Utility ---

// Close closes the Redis connection
// Get retrieves a string value from Redis by key.
func (r *RedisCache) Get(ctx context.Context, key string) (string, error) {
	return r.client.Get(ctx, key).Result()
}

// Set stores a value in Redis with an optional expiration.
func (r *RedisCache) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	return r.client.Set(ctx, key, value, expiration).Err()
}

func (r *RedisCache) Close() error {
	return r.client.Close()
}

// Ping checks Redis connectivity
func (r *RedisCache) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}
