package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"

	"github.com/pente-ai/event-engine/internal/cache"
	"github.com/pente-ai/event-engine/pkg/config"
	"github.com/pente-ai/event-engine/pkg/logger"
)

// WebSocket Server - Real-time Updates
// Responsibilities:
// 1. Manage WebSocket connections per org
// 2. Subscribe to Redis Pub/Sub channels (updates:{org_id})
// 3. Push balance updates to connected clients

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins in dev
	},
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

// ConnectionManager manages WebSocket connections
type ConnectionManager struct {
	mu    sync.RWMutex
	conns map[string]map[*websocket.Conn]bool // orgID -> connections
	log   *logger.Logger
}

func NewConnectionManager(log *logger.Logger) *ConnectionManager {
	return &ConnectionManager{
		conns: make(map[string]map[*websocket.Conn]bool),
		log:   log,
	}
}

func (m *ConnectionManager) Add(orgID string, conn *websocket.Conn) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.conns[orgID] == nil {
		m.conns[orgID] = make(map[*websocket.Conn]bool)
	}
	m.conns[orgID][conn] = true
	m.log.Debugw("connection added", "org_id", orgID, "total", len(m.conns[orgID]))
}

func (m *ConnectionManager) Remove(orgID string, conn *websocket.Conn) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.conns[orgID] != nil {
		delete(m.conns[orgID], conn)
		if len(m.conns[orgID]) == 0 {
			delete(m.conns, orgID)
		}
	}
	m.log.Debugw("connection removed", "org_id", orgID)
}

func (m *ConnectionManager) Broadcast(orgID string, message []byte) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	conns := m.conns[orgID]
	for conn := range conns {
		if err := conn.WriteMessage(websocket.TextMessage, message); err != nil {
			m.log.Warnw("failed to send message", "org_id", orgID, "error", err)
		}
	}
}

func (m *ConnectionManager) GetOrgIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	orgIDs := make([]string, 0, len(m.conns))
	for orgID := range m.conns {
		orgIDs = append(orgIDs, orgID)
	}
	return orgIDs
}

func main() {
	// Load .env file (optional, won't fail if not present)
	_ = godotenv.Load()

	// Load configuration
	cfg := config.Load()

	// Initialize logger
	log := logger.New(cfg.LogLevel).WithService("websocket-server")
	log.Info("starting websocket server")

	// Initialize Redis cache
	redisCache, err := cache.NewRedisCache(
		cfg.RedisAddr,
		cfg.RedisPassword,
		cfg.RedisDB,
		cfg.IdempotencyTTL,
		log,
	)
	if err != nil {
		log.Fatalw("failed to connect to redis", "error", err)
	}
	defer redisCache.Close()
	log.Info("connected to redis")

	// Create connection manager
	connManager := NewConnectionManager(log)

	// Setup router
	router := mux.NewRouter()

	// WebSocket endpoint
	router.HandleFunc("/ws/{org_id}", func(w http.ResponseWriter, r *http.Request) {
		handleWebSocket(w, r, connManager, redisCache, log)
	})

	// Health check
	router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
	})

	// Create HTTP server
	server := &http.Server{
		Addr:         ":" + cfg.WSPort,
		Handler:      router,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Start server in goroutine
	go func() {
		log.Infow("websocket server listening", "port", cfg.WSPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalw("server error", "error", err)
		}
	}()

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	log.Infow("received shutdown signal", "signal", sig)

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Errorw("server shutdown error", "error", err)
	}

	log.Info("websocket server shutdown complete")
}

func handleWebSocket(w http.ResponseWriter, r *http.Request, manager *ConnectionManager, redisCache *cache.RedisCache, log *logger.Logger) {
	vars := mux.Vars(r)
	orgID := vars["org_id"]

	if orgID == "" {
		http.Error(w, "org_id required", http.StatusBadRequest)
		return
	}

	// Upgrade connection
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Errorw("websocket upgrade failed", "error", err)
		return
	}
	defer conn.Close()

	// Add connection to manager
	manager.Add(orgID, conn)
	defer manager.Remove(orgID, conn)

	log.Infow("websocket connected", "org_id", orgID, "remote", r.RemoteAddr)

	// Create context for this connection
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Subscribe to Redis updates for this org
	updates, cleanup := redisCache.SubscribeToUpdates(ctx, orgID)
	defer cleanup()

	// Send updates to WebSocket
	go func() {
		for update := range updates {
			data, err := json.Marshal(update)
			if err != nil {
				log.Warnw("failed to marshal update", "error", err)
				continue
			}

			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				log.Debugw("websocket write failed", "error", err)
				cancel()
				return
			}
		}
	}()

	// Read messages (for ping/pong and close detection)
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Warnw("websocket error", "error", err)
			}
			break
		}
	}

	log.Infow("websocket disconnected", "org_id", orgID)
}

// subscriptionMessage is sent when a client connects
type subscriptionMessage struct {
	Type    string `json:"type"`
	OrgID   string `json:"org_id"`
	Message string `json:"message"`
}

func sendSubscriptionConfirmation(conn *websocket.Conn, orgID string) error {
	msg := subscriptionMessage{
		Type:    "subscribed",
		OrgID:   orgID,
		Message: "subscribed to balance updates",
	}
	data, _ := json.Marshal(msg)
	return conn.WriteMessage(websocket.TextMessage, data)
}
