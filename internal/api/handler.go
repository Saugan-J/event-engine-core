package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	json "github.com/goccy/go-json"

	"github.com/gorilla/mux"

	"github.com/pente-ai/event-engine/internal/cache"
	"github.com/pente-ai/event-engine/internal/db"
	"github.com/pente-ai/event-engine/internal/kafka"
	"github.com/pente-ai/event-engine/internal/models"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// jsonBufPool reuses byte buffers for JSON response encoding, reducing GC pressure.
var jsonBufPool = sync.Pool{
	New: func() interface{} { return bytes.NewBuffer(make([]byte, 0, 512)) },
}

// localCacheEntry holds a cached entity-existence result with an expiry time.
type localCacheEntry struct {
	exists bool
	exp    time.Time
}

const localCacheTTL = 5 * time.Minute

// localOrgCache and localUserCache are process-local sync.Maps that short-circuit
// Redis round-trips for org/user existence checks on hot paths.
var (
	localOrgCache  sync.Map // orgID → localCacheEntry
	localUserCache sync.Map // "orgID:userID" → localCacheEntry
)

// jsonEncode marshals v into w using a pooled buffer.
func jsonEncode(w http.ResponseWriter, v interface{}) {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer jsonBufPool.Put(buf)
	_ = json.NewEncoder(buf).Encode(v)
	w.Write(buf.Bytes())
}

// Handler contains HTTP handlers for the Ingest API
type Handler struct {
	producer   *kafka.Producer
	cache      *cache.RedisCache
	clickhouse *db.ClickHouseDB
	postgres   *db.PostgresDB
	log        *logger.Logger
}

// NewHandler creates a new API handler
func NewHandler(producer *kafka.Producer, cache *cache.RedisCache, clickhouse *db.ClickHouseDB, postgres *db.PostgresDB, log *logger.Logger) *Handler {
	return &Handler{
		producer:   producer,
		cache:      cache,
		clickhouse: clickhouse,
		postgres:   postgres,
		log:        log.WithService("api-handler"),
	}
}

// RegisterRoutes registers all API routes
func (h *Handler) RegisterRoutes(router *mux.Router) {
	// Health endpoints
	router.HandleFunc("/health", h.HealthCheck).Methods(http.MethodGet, http.MethodOptions)
	router.HandleFunc("/ready", h.ReadyCheck).Methods(http.MethodGet, http.MethodOptions)

	// Event ingestion endpoints (v1)
	v1 := router.PathPrefix("/v1").Subrouter()
	v1.HandleFunc("/events", h.IngestEvent).Methods(http.MethodPost, http.MethodOptions)
	v1.HandleFunc("/events/batch", h.IngestBatch).Methods(http.MethodPost, http.MethodOptions)

	// Event retrieval endpoints
	v1.HandleFunc("/events/organization/{org_id}", h.GetOrganizationEvents).Methods(http.MethodGet, http.MethodOptions)
	v1.HandleFunc("/events/organization/{org_id}/customer/{customer_id}/user/{user_id}", h.GetUserEvents).Methods(http.MethodGet, http.MethodOptions)

	// Token usage endpoint
	v1.HandleFunc("/organization/{org_id}/customers/{customer_id}/token-usage", h.GetCustomerTokenUsage).Methods(http.MethodGet, http.MethodOptions)

	// User metrics endpoint (enhanced with events, cost, error rate)
	v1.HandleFunc("/organization/{org_id}/customers/{customer_id}/users/{user_id}/metrics", h.GetUserMetrics).Methods(http.MethodGet, http.MethodOptions)

	// User dashboard endpoint
	v1.HandleFunc("/organization/{org_id}/customers/{customer_id}/users/{user_id}/dashboard", h.GetUserDashboard).Methods(http.MethodGet, http.MethodOptions)

	// Customer metrics endpoint
	v1.HandleFunc("/organization/{org_id}/customers/{customer_id}/metrics", h.GetCustomerMetrics).Methods(http.MethodGet, http.MethodOptions)
}

// HealthCheck returns basic health status
func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]string{"status": "healthy"})
}

// ReadyCheck verifies all dependencies are ready
func (h *Handler) ReadyCheck(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	// Check Redis
	if err := h.cache.Ping(ctx); err != nil {
		h.log.Errorw("ready check failed - redis", "error", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		jsonEncode(w, map[string]string{"status": "unhealthy", "reason": "redis"})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]string{"status": "ready"})
}

// IngestEvent handles single event ingestion
// Target: Return 202 Accepted within <15ms
func (h *Handler) IngestEvent(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()

	// Parse request body
	var req models.IngestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	// Convert to usage event
	event := req.ToUsageEvent()

	// Validate event
	if err := event.Validate(); err != nil {
		h.respondError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Publish to Kafka asynchronously
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	// --- Duplicate detection (Redis SETNX) ---
	isNew, err := h.cache.CheckAndSetIdempotency(ctx, event.EventID)
	if err != nil {
		// Fail-open: if Redis is down, allow ingestion rather than blocking
		h.log.Warnw("idempotency check failed, allowing event", "event_id", event.EventID, "error", err)
	} else if !isNew {
		h.log.Warnw("duplicate event rejected at ingest", "event_id", event.EventID, "org_id", event.OrgID)
		h.respondError(w, http.StatusConflict, "duplicate event: event_id "+event.EventID+" was already ingested")
		return
	}

	// --- Org existence check (Redis cache → Postgres fallback) ---
	if reject := h.validateOrgExists(ctx, event.OrgID); reject != "" {
		h.respondError(w, http.StatusForbidden, reject)
		return
	}

	// --- User-in-org existence check (Redis cache → Postgres fallback) ---
	if reject := h.validateUserInOrg(ctx, event.UserID, event.OrgID); reject != "" {
		h.respondError(w, http.StatusForbidden, reject)
		return
	}

	if err := h.producer.Publish(ctx, event); err != nil {
		h.log.Errorw("failed to publish event", "event_id", event.EventID, "error", err)
		h.respondError(w, http.StatusServiceUnavailable, "failed to accept event")
		return
	}

	// Log latency
	latency := time.Since(startTime)
	h.log.Debugw("event ingested",
		"event_id", event.EventID,
		"org_id", event.OrgID,
		"latency_ms", latency.Milliseconds(),
	)

	// Return 202 Accepted
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	jsonEncode(w, models.IngestResponse{
		Accepted: true,
		EventID:  event.EventID,
		Message:  "event accepted for processing",
	})
}

// IngestBatch handles batch event ingestion
func (h *Handler) IngestBatch(w http.ResponseWriter, r *http.Request) {
	// Read raw body first
	var rawBody json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&rawBody); err != nil {
		h.respondError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	// Try to parse as array first (direct format)
	var events []models.IngestRequest
	if err := json.Unmarshal(rawBody, &events); err != nil {
		// Try wrapped format {"events": [...]}
		var req models.BatchIngestRequest
		if err := json.Unmarshal(rawBody, &req); err != nil {
			h.respondError(w, http.StatusBadRequest, "invalid request body format")
			return
		}
		events = req.Events
	}

	if len(events) == 0 {
		h.respondError(w, http.StatusBadRequest, "no events provided")
		return
	}

	n := len(events)

	// Convert and validate events — pre-allocate at capacity.
	validEvents := make([]*models.UsageEvent, 0, n)
	eventIDs := make([]string, 0, n)
	var skippedDup int
	var skippedOrg int
	var skippedUser int

	for i := range events {
		event := events[i].ToUsageEvent()
		if err := event.Validate(); err != nil {
			continue
		}
		validEvents = append(validEvents, event)
		eventIDs = append(eventIDs, event.EventID)
	}

	// Batch context — 5s is enough; Kafka write is async (non-blocking)
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if len(validEvents) == 0 {
		h.respondError(w, http.StatusBadRequest, "no valid events after validation")
		return
	}

	// --- Batch duplicate detection (in-process sharded bloom filter) ---
	{
		dupResults, err := h.cache.CheckAndSetIdempotencyBatch(ctx, eventIDs)
		if err != nil {
			h.log.Warnw("batch idempotency check failed, allowing all events", "error", err)
		} else {
			dedupedEvents := validEvents[:0]
			dedupedIDs := eventIDs[:0]
			for i, ev := range validEvents {
				if isNew, ok := dupResults[ev.EventID]; ok && !isNew {
					skippedDup++
					continue
				}
				dedupedEvents = append(dedupedEvents, ev)
				dedupedIDs = append(dedupedIDs, eventIDs[i])
			}
			validEvents = dedupedEvents
			eventIDs = dedupedIDs
		}
	}

	// --- Org & User existence checks (process-local cache → Redis → Postgres) ---
	uniqueOrgs := make(map[string]struct{})
	type orgUserKey struct{ orgID, userID string }
	uniqueUsers := make(map[orgUserKey]struct{})
	for _, ev := range validEvents {
		uniqueOrgs[ev.OrgID] = struct{}{}
		uniqueUsers[orgUserKey{ev.OrgID, ev.UserID}] = struct{}{}
	}
	orgIDs := make([]string, 0, len(uniqueOrgs))
	for id := range uniqueOrgs {
		orgIDs = append(orgIDs, id)
	}
	userPairs := make([]cache.OrgUserPair, 0, len(uniqueUsers))
	for k := range uniqueUsers {
		userPairs = append(userPairs, cache.OrgUserPair{OrgID: k.orgID, UserID: k.userID})
	}

	now := time.Now()

	// Org: local cache first; only hit Redis for misses.
	orgStatus := make(map[string]bool, len(orgIDs))
	var orgRedisCheck []string
	for _, oid := range orgIDs {
		if v, ok := localOrgCache.Load(oid); ok {
			e := v.(localCacheEntry)
			if e.exp.After(now) {
				orgStatus[oid] = e.exists
				continue
			}
		}
		orgRedisCheck = append(orgRedisCheck, oid)
	}
	if len(orgRedisCheck) > 0 {
		orgCacheResults := h.cache.BatchCheckOrgCache(ctx, orgRedisCheck)
		var orgMisses []string
		for _, oid := range orgRedisCheck {
			if res, ok := orgCacheResults[oid]; ok && res[1] {
				orgStatus[oid] = res[0]
				localOrgCache.Store(oid, localCacheEntry{res[0], now.Add(localCacheTTL)})
			} else {
				orgMisses = append(orgMisses, oid)
			}
		}
		if len(orgMisses) > 0 {
			pgOrgs, err := h.postgres.OrgsExistBatch(ctx, orgMisses)
			if err != nil {
				h.log.Warnw("batch org lookup failed, allowing all", "error", err)
				for _, oid := range orgMisses {
					orgStatus[oid] = true
				}
			} else {
				for oid, exists := range pgOrgs {
					orgStatus[oid] = exists
					localOrgCache.Store(oid, localCacheEntry{exists, now.Add(localCacheTTL)})
				}
				h.cache.BatchCacheOrgs(ctx, pgOrgs)
			}
		}
	}

	// User: local cache first; only hit Redis for misses.
	userStatus := make(map[string]bool, len(userPairs))
	var userRedisCheck []cache.OrgUserPair
	for _, p := range userPairs {
		key := p.OrgID + ":" + p.UserID
		if v, ok := localUserCache.Load(key); ok {
			e := v.(localCacheEntry)
			if e.exp.After(now) {
				userStatus[key] = e.exists
				continue
			}
		}
		userRedisCheck = append(userRedisCheck, p)
	}
	if len(userRedisCheck) > 0 {
		userCacheResults := h.cache.BatchCheckUserCache(ctx, userRedisCheck)
		var userMissPairs [][2]string
		for _, p := range userRedisCheck {
			key := p.OrgID + ":" + p.UserID
			if res, ok := userCacheResults[key]; ok && res[1] {
				userStatus[key] = res[0]
				localUserCache.Store(key, localCacheEntry{res[0], now.Add(localCacheTTL)})
			} else {
				userMissPairs = append(userMissPairs, [2]string{p.UserID, p.OrgID})
			}
		}
		if len(userMissPairs) > 0 {
			pgUsers, err := h.postgres.UsersExistInOrgBatch(ctx, userMissPairs)
			if err != nil {
				h.log.Warnw("batch user lookup failed, allowing all", "error", err)
				for _, mp := range userMissPairs {
					userStatus[mp[1]+":"+mp[0]] = true
				}
			} else {
				for key, exists := range pgUsers {
					userStatus[key] = exists
					localUserCache.Store(key, localCacheEntry{exists, now.Add(localCacheTTL)})
				}
				cachePairs := make([]cache.OrgUserPair, 0, len(userMissPairs))
				for _, mp := range userMissPairs {
					cachePairs = append(cachePairs, cache.OrgUserPair{OrgID: mp[1], UserID: mp[0]})
				}
				h.cache.BatchCacheUsers(ctx, pgUsers, cachePairs)
			}
		}
	}

	// --- Filter events based on org/user status ---
	{
		var filteredEvents []*models.UsageEvent
		for _, ev := range validEvents {
			if !orgStatus[ev.OrgID] {
				skippedOrg++
				continue
			}
			userKey := ev.OrgID + ":" + ev.UserID
			if !userStatus[userKey] {
				skippedUser++
				continue
			}
			filteredEvents = append(filteredEvents, ev)
		}
		validEvents = filteredEvents
	}

	if len(validEvents) == 0 {
		h.respondError(w, http.StatusBadRequest, "no valid events after dedup and validation")
		return
	}

	// Enqueue batch to Kafka (async — returns immediately; errors logged by writer)
	_ = h.producer.PublishBatch(ctx, validEvents)

	totalFailed := n - len(validEvents)

	// Return 202 Accepted — omit event_ids list to reduce serialization cost.
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	jsonEncode(w, struct {
		Accepted    int `json:"accepted"`
		Failed      int `json:"failed"`
	}{len(validEvents), totalFailed})

	_ = skippedDup
	_ = skippedOrg
	_ = skippedUser
}

// respondError sends an error response
func (h *Handler) respondError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	jsonEncode(w, map[string]interface{}{
		"error":   true,
		"message": message,
	})
}

// --- Validation helpers (cached via Redis, fallback to Postgres) ---

// validateOrgExists returns an error message if the org is not registered, or "" if OK.
func (h *Handler) validateOrgExists(ctx context.Context, orgID string) string {
	// 1. Check process-local cache
	if v, ok := localOrgCache.Load(orgID); ok {
		e := v.(localCacheEntry)
		if e.exp.After(time.Now()) {
			if !e.exists {
				return "organization " + orgID + " is not registered"
			}
			return ""
		}
	}
	// 2. Check Redis cache
	if exists, found := h.cache.GetCachedOrgExists(ctx, orgID); found {
		localOrgCache.Store(orgID, localCacheEntry{exists, time.Now().Add(localCacheTTL)})
		if !exists {
			return "organization " + orgID + " is not registered"
		}
		return ""
	}
	// 3. Cache miss — query Postgres
	exists, err := h.postgres.OrgExists(ctx, orgID)
	if err != nil {
		h.log.Warnw("postgres org lookup failed, allowing event", "org_id", orgID, "error", err)
		return ""
	}
	h.cache.CacheOrgExists(ctx, orgID, exists)
	localOrgCache.Store(orgID, localCacheEntry{exists, time.Now().Add(localCacheTTL)})
	if !exists {
		h.log.Warnw("event rejected: unknown org_id", "org_id", orgID)
		return "organization " + orgID + " is not registered"
	}
	return ""
}

// validateUserInOrg returns an error message if the user doesn't belong to the org, or "" if OK.
func (h *Handler) validateUserInOrg(ctx context.Context, userID, orgID string) string {
	key := orgID + ":" + userID
	// 1. Check process-local cache
	if v, ok := localUserCache.Load(key); ok {
		e := v.(localCacheEntry)
		if e.exp.After(time.Now()) {
			if !e.exists {
				return "user " + userID + " is not registered under organization " + orgID
			}
			return ""
		}
	}
	// 2. Check Redis cache
	if exists, found := h.cache.GetCachedUserExists(ctx, orgID, userID); found {
		localUserCache.Store(key, localCacheEntry{exists, time.Now().Add(localCacheTTL)})
		if !exists {
			return "user " + userID + " is not registered under organization " + orgID
		}
		return ""
	}
	// 3. Cache miss — query Postgres
	exists, err := h.postgres.UserExistsInOrg(ctx, userID, orgID)
	if err != nil {
		h.log.Warnw("postgres user lookup failed, allowing event", "user_id", userID, "org_id", orgID, "error", err)
		return ""
	}
	h.cache.CacheUserExists(ctx, orgID, userID, exists)
	localUserCache.Store(key, localCacheEntry{exists, time.Now().Add(localCacheTTL)})
	if !exists {
		h.log.Warnw("event rejected: unknown user_id in org", "user_id", userID, "org_id", orgID)
		return "user " + userID + " is not registered under organization " + orgID
	}
	return ""
}

// ExtractOrgID extracts org ID from request context (set by auth middleware)
func ExtractOrgID(r *http.Request) string {
	if orgID, ok := r.Context().Value("org_id").(string); ok {
		return orgID
	}
	return ""
}

// ExtractAPIKey extracts API key from Authorization header
func ExtractAPIKey(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimPrefix(auth, "Bearer ")
	}
	return r.Header.Get("X-API-Key")
}

// GetOrganizationEvents retrieves all events for an organization
func (h *Handler) GetOrganizationEvents(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	orgID := vars["org_id"]

	if orgID == "" {
		h.respondError(w, http.StatusBadRequest, "org_id is required")
		return
	}

	// Parse query parameters
	limit := 100 // default limit
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 && l <= 1000 {
			limit = l
		}
	}

	offset := 0
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		if o, err := strconv.Atoi(offsetStr); err == nil && o >= 0 {
			offset = o
		}
	}

	// Optional time range filters
	var startTime, endTime *time.Time
	if startStr := r.URL.Query().Get("start_time"); startStr != "" {
		if t, err := time.Parse(time.RFC3339, startStr); err == nil {
			startTime = &t
		}
	}
	if endStr := r.URL.Query().Get("end_time"); endStr != "" {
		if t, err := time.Parse(time.RFC3339, endStr); err == nil {
			endTime = &t
		}
	}

	// Optional model filter
	model := r.URL.Query().Get("model")

	// Query ClickHouse
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	events, err := h.clickhouse.GetEventsByOrganization(ctx, orgID, limit, offset, startTime, endTime, model)
	if err != nil {
		h.log.Errorw("failed to query organization events", "org_id", orgID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve events")
		return
	}

	// Return events
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]interface{}{
		"org_id": orgID,
		"count":  len(events),
		"limit":  limit,
		"offset": offset,
		"events": events,
	})
}

// GetUserEvents retrieves all events for a specific user in an organization
func (h *Handler) GetUserEvents(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	orgID := vars["org_id"]
	userID := vars["user_id"]
	customerID := strings.TrimSpace(vars["customer_id"])

	if orgID == "" || userID == "" {
		h.respondError(w, http.StatusBadRequest, "org_id and user_id are required")
		return
	}

	if customerID == "" {
		h.respondError(w, http.StatusBadRequest, "customer_id is required")
		return
	}

	// Parse query parameters
	limit := 100 // default limit
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 && l <= 1000 {
			limit = l
		}
	}

	offset := 0
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		if o, err := strconv.Atoi(offsetStr); err == nil && o >= 0 {
			offset = o
		}
	}

	// Optional time range filters
	var startTime, endTime *time.Time
	if startStr := r.URL.Query().Get("start_time"); startStr != "" {
		if t, err := time.Parse(time.RFC3339, startStr); err == nil {
			startTime = &t
		}
	}
	if endStr := r.URL.Query().Get("end_time"); endStr != "" {
		if t, err := time.Parse(time.RFC3339, endStr); err == nil {
			endTime = &t
		}
	}

	// Optional model filter
	model := r.URL.Query().Get("model")

	// Query ClickHouse
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	events, err := h.clickhouse.GetEventsByUser(ctx, orgID, userID, customerID, limit, offset, startTime, endTime, model)
	if err != nil {
		h.log.Errorw("failed to query user events", "org_id", orgID, "user_id", userID, "customer_id", customerID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve events")
		return
	}

	// Return events
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	resp := map[string]interface{}{
		"org_id":  orgID,
		"user_id": userID,
		"count":   len(events),
		"limit":   limit,
		"offset":  offset,
		"events":  events,
	}
	if customerID != "" {
		resp["customer_id"] = customerID
	}
	jsonEncode(w, resp)
}

// GetCustomerTokenUsage retrieves total token usage for all users under a customer
func (h *Handler) GetCustomerTokenUsage(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	customerID := vars["customer_id"]
	orgID := vars["org_id"]

	if customerID == "" {
		h.respondError(w, http.StatusBadRequest, "customer_id is required")
		return
	}

	if orgID == "" {
		h.respondError(w, http.StatusBadRequest, "org_id is required")
		return
	}

	// Query ClickHouse for all users under this customer
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	userTokens, err := h.clickhouse.GetTotalTokensByCustomer(ctx, orgID, customerID)
	if err != nil {
		h.log.Errorw("failed to query customer token usage", "org_id", orgID, "customer_id", customerID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve token usage")
		return
	}

	// Format the response
	users := make([]map[string]interface{}, 0, len(userTokens))
	for userID, totalTokens := range userTokens {
		formattedTokens := h.formatNumber(totalTokens)
		users = append(users, map[string]interface{}{
			"user_name":    userID, // Using user_id as user_name for now
			"total_tokens": formattedTokens,
		})
	}

	// Return response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]interface{}{
		"org_id":      orgID,
		"customer_id": customerID,
		"users":       users,
	})
}

// GetUserMetrics retrieves comprehensive usage metrics for a user including events, tokens, cost, and error rate
func (h *Handler) GetUserMetrics(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["user_id"]
	orgID := vars["org_id"]
	customerID := vars["customer_id"]

	if userID == "" {
		h.respondError(w, http.StatusBadRequest, "user_id is required")
		return
	}

	if orgID == "" {
		h.respondError(w, http.StatusBadRequest, "org_id is required")
		return
	}

	if customerID == "" {
		h.respondError(w, http.StatusBadRequest, "customer_id is required")
		return
	}

	// Query ClickHouse for all metrics
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	// Get total tokens
	totalTokens, err := h.clickhouse.GetTotalTokensByUser(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user token usage", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve token usage")
		return
	}

	// Get event count
	eventCount, err := h.clickhouse.GetUserEventCount(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user event count", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve event count")
		return
	}

	// Get total cost
	totalCost, err := h.clickhouse.GetUserTotalCost(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user total cost", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve total cost")
		return
	}

	// Get error rate
	errorRate, err := h.clickhouse.GetUserErrorRate(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user error rate", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve error rate")
		return
	}

	// Format the response with proper number formatting for tokens
	formattedTokens := h.formatNumber(totalTokens)
	formattedCost := fmt.Sprintf("$%.4f", totalCost)
	formattedErrorRate := fmt.Sprintf("%.1f%%", errorRate)

	// Return response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]interface{}{
		"org_id":       orgID,
		"customer_id":  customerID,
		"user_id":      userID,
		"events":       eventCount,
		"total_tokens": formattedTokens,
		"total_cost":   formattedCost,
		"error_rate":   formattedErrorRate,
	})
}

// formatNumber formats large numbers with k, M, B suffixes
func (h *Handler) formatNumber(n int64) string {
	if n < 1000 {
		return strconv.FormatInt(n, 10)
	}
	if n < 1000000 {
		return fmt.Sprintf("%.1fk", float64(n)/1000)
	}
	if n < 1000000000 {
		return fmt.Sprintf("%.1fM", float64(n)/1000000)
	}
	return fmt.Sprintf("%.1fB", float64(n)/1000000000)
}

// ModelUsageResponse represents token usage for a specific model
type ModelUsageResponse struct {
	Model  string `json:"model"`
	Tokens string `json:"tokens"`
}

// GetUserDashboard retrieves comprehensive dashboard data for a user
func (h *Handler) GetUserDashboard(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["user_id"]
	orgID := vars["org_id"]
	customerID := vars["customer_id"]

	if userID == "" {
		h.respondError(w, http.StatusBadRequest, "user_id is required")
		return
	}

	if orgID == "" {
		h.respondError(w, http.StatusBadRequest, "org_id is required")
		return
	}

	if customerID == "" {
		h.respondError(w, http.StatusBadRequest, "customer_id is required")
		return
	}

	// Query ClickHouse for all metrics
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	// Get total tokens
	totalTokens, err := h.clickhouse.GetTotalTokensByUser(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user token usage", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve token usage")
		return
	}

	// Get total requests (event count)
	totalRequests, err := h.clickhouse.GetUserEventCount(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user event count", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve request count")
		return
	}

	// Get tokens by model
	modelUsages, err := h.clickhouse.GetUserTokensByModel(ctx, orgID, customerID, userID)
	if err != nil {
		h.log.Errorw("failed to query user tokens by model", "org_id", orgID, "customer_id", customerID, "user_id", userID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve model usage")
		return
	}

	// Format model usages
	usageByModel := make([]ModelUsageResponse, 0, len(modelUsages))
	for _, usage := range modelUsages {
		usageByModel = append(usageByModel, ModelUsageResponse{
			Model:  usage.Model,
			Tokens: h.formatNumber(usage.Tokens),
		})
	}

	// Return response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]interface{}{
		"org_id":          orgID,
		"customer_id":     customerID,
		"total_tokens":    h.formatNumber(totalTokens),
		"total_requests":  h.formatNumber(totalRequests),
		"active_api_keys": 3, // Placeholder - to be implemented later
		"usage_by_model":  usageByModel,
	})
}

// MetricItem represents a single metric with usage and limits
type MetricItem struct {
	Key        string   `json:"key"`
	Name       string   `json:"name"`
	Used       int64    `json:"used"`
	Limit      *int64   `json:"limit"`
	Percentage *float64 `json:"percentage"`
	Status     string   `json:"status"`
}

// GetCustomerMetrics retrieves usage metrics and limits for a customer
func (h *Handler) GetCustomerMetrics(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	customerID := vars["customer_id"]
	orgID := vars["org_id"]

	if customerID == "" {
		h.respondError(w, http.StatusBadRequest, "customer_id is required")
		return
	}

	if orgID == "" {
		h.respondError(w, http.StatusBadRequest, "org_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	// Fetch limits from PostgreSQL
	limits, err := h.postgres.GetCustomerLimits(ctx, customerID)
	if err != nil {
		h.log.Errorw("failed to fetch customer limits", "customer_id", customerID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve customer limits")
		return
	}

	// Fetch usage from ClickHouse
	usage, err := h.clickhouse.GetCustomerUsageMetrics(ctx, orgID, customerID)
	if err != nil {
		h.log.Errorw("failed to fetch customer usage", "org_id", orgID, "customer_id", customerID, "error", err)
		h.respondError(w, http.StatusInternalServerError, "failed to retrieve customer usage")
		return
	}

	// Build metrics response
	metrics := []MetricItem{
		h.buildMetricItem("input_tokens", "Input Tokens", usage.InputTokens, limits.InputTokensLimit),
		h.buildMetricItem("output_tokens", "Output Tokens", usage.OutputTokens, limits.OutputTokensLimit),
		h.buildMetricItem("api_calls", "API Calls", int64(usage.APICalls), limits.APICallsLimit),
		h.buildMetricItem("cached_tokens", "Cached Tokens", usage.CachedTokens, nil),
	}

	// Return response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	jsonEncode(w, map[string]interface{}{
		"org_id":      orgID,
		"customer_id": customerID,
		"metrics":     metrics,
	})
}

// buildMetricItem constructs a MetricItem with calculated percentage and status
func (h *Handler) buildMetricItem(key, name string, used int64, limit *int64) MetricItem {
	var percentage *float64
	var status string

	if limit == nil {
		status = "unlimited"
	} else {
		pct := (float64(used) / float64(*limit)) * 100
		percentage = &pct

		if pct >= 90 {
			status = "critical"
		} else if pct >= 75 {
			status = "warning"
		} else {
			status = "ok"
		}
	}

	return MetricItem{
		Key:        key,
		Name:       name,
		Used:       used,
		Limit:      limit,
		Percentage: percentage,
		Status:     status,
	}
}
