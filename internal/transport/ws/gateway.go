// Package ws implements the WebSocket gateway that streams agent
// reasoning events (chain-of-thought) to connected frontend clients
// in real-time. It reads from the orchestrator's event channel and
// broadcasts JSON-encoded events to all active WebSocket connections.
package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// Allow all origins for development. In production, tighten this.
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Gateway manages WebSocket connections and routes engine events to
// connected clients.
type Gateway struct {
	engine *engine.Engine
	logger *slog.Logger
	server *http.Server

	mu      sync.RWMutex
	clients map[*websocket.Conn]context.CancelFunc
}

// NewGateway creates a WebSocket gateway wired to the engine.
func NewGateway(eng *engine.Engine, logger *slog.Logger) *Gateway {
	return &Gateway{
		engine:  eng,
		logger:  logger,
		clients: make(map[*websocket.Conn]context.CancelFunc),
	}
}

// Serve starts the WebSocket HTTP server on the given port. It blocks
// until the server is shut down.
func (g *Gateway) Serve(port int) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", g.handleConnect)
	mux.HandleFunc("/health", g.handleHealth)

	g.server = &http.Server{
		Addr:         fmt.Sprintf(":%d", port),
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	g.logger.Info("WebSocket gateway listening", "port", port)
	err := g.server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown gracefully shuts down the HTTP server and closes all
// active WebSocket connections.
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.logger.Info("WebSocket gateway shutting down")

	// Cancel all active client connections.
	g.mu.Lock()
	for conn, cancel := range g.clients {
		cancel()
		conn.Close()
	}
	g.clients = make(map[*websocket.Conn]context.CancelFunc)
	g.mu.Unlock()

	if g.server != nil {
		return g.server.Shutdown(ctx)
	}
	return nil
}

// handleHealth is a simple health check endpoint.
func (g *Gateway) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ok"}`)
}

// handleConnect upgrades an HTTP connection to a WebSocket and begins
// streaming reasoning events for the requested workflow.
//
// Client connects to: ws://host:port/ws?workflow_id=<id>
func (g *Gateway) handleConnect(w http.ResponseWriter, r *http.Request) {
	workflowID := r.URL.Query().Get("workflow_id")
	if workflowID == "" {
		http.Error(w, "workflow_id query parameter is required", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		g.logger.Error("WebSocket upgrade failed", "error", err)
		return
	}

	ctx, cancel := context.WithCancel(r.Context())

	// Track the connection.
	g.mu.Lock()
	g.clients[conn] = cancel
	g.mu.Unlock()

	g.logger.Info("WebSocket client connected",
		"workflow_id", workflowID,
		"remote", conn.RemoteAddr(),
	)

	// Subscribe to engine events for this workflow.
	ch, unsub, err := g.engine.Subscribe(workflowID)
	if err != nil {
		g.logger.Warn("subscribe failed", "error", err)
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, err.Error()))
		g.removeClient(conn)
		cancel()
		return
	}

	// Stream events to the WebSocket client.
	go g.streamToClient(ctx, conn, ch, unsub, workflowID)

	// Read loop: wait for the client to close or send a close frame.
	g.readPump(conn)
	cancel()
}

// streamToClient reads from the event channel and writes JSON frames
// to the WebSocket connection until the channel closes or the context
// is cancelled.
func (g *Gateway) streamToClient(ctx context.Context, conn *websocket.Conn, ch <-chan types.ReasoningEvent, unsub func(), workflowID string) {
	defer unsub()
	defer g.removeClient(conn)
	defer conn.Close()

	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				// Channel closed — workflow completed.
				msg := map[string]string{
					"type":        "workflow_complete",
					"workflow_id": workflowID,
				}
				data, _ := json.Marshal(msg)
				conn.WriteMessage(websocket.TextMessage, data)
				return
			}
			data, err := json.Marshal(ev)
			if err != nil {
				g.logger.Error("marshal event", "error", err)
				continue
			}
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				g.logger.Warn("write to WebSocket failed", "error", err)
				return
			}

		case <-ctx.Done():
			return
		}
	}
}

// readPump blocks reading from the WebSocket. It discards all messages
// and only returns when the connection is closed.
func (g *Gateway) readPump(conn *websocket.Conn) {
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

// removeClient removes a WebSocket connection from the tracked set.
func (g *Gateway) removeClient(conn *websocket.Conn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.clients, conn)
}
