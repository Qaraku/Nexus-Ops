// Package ws 提供 WebSocket 网关。
// 它把引擎事件通道中的执行事件实时转发给前端连接，
// 并负责连接生命周期管理与基础健康探测。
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
	// 开发环境允许任意来源；生产环境应收紧为白名单。
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Gateway 管理 WebSocket 连接，并把引擎事件路由到客户端。
type Gateway struct {
	engine *engine.Engine
	logger *slog.Logger
	server *http.Server

	mu      sync.RWMutex
	clients map[*websocket.Conn]context.CancelFunc
}

// NewGateway 创建并返回绑定引擎的 WebSocket 网关。
func NewGateway(eng *engine.Engine, logger *slog.Logger) *Gateway {
	return &Gateway{
		engine:  eng,
		logger:  logger,
		clients: make(map[*websocket.Conn]context.CancelFunc),
	}
}

// Serve 在指定端口启动 WebSocket HTTP 服务。
// 该调用会阻塞，直到服务关闭。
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

// Shutdown 优雅关闭 HTTP 服务并主动断开所有活跃连接。
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.logger.Info("WebSocket gateway shutting down")

	// 先取消上下文再关闭连接，通知后台推送协程尽快退出。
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

// handleHealth 返回网关健康状态。
func (g *Gateway) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ok"}`)
}

// handleConnect 将 HTTP 连接升级为 WebSocket，
// 并开始推送指定工作流的执行事件。
//
// 客户端连接格式：ws://host:port/ws?workflow_id=<id>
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

	// 记录连接及其取消函数，便于统一回收。
	g.mu.Lock()
	g.clients[conn] = cancel
	g.mu.Unlock()

	g.logger.Info("WebSocket client connected",
		"workflow_id", workflowID,
		"remote", conn.RemoteAddr(),
	)

	// 订阅该工作流的事件流。
	ch, unsub, err := g.engine.Subscribe(workflowID)
	if err != nil {
		g.logger.Warn("subscribe failed", "error", err)
		// 订阅失败时主动发送关闭帧，让客户端尽快感知错误。
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, err.Error()))
		g.removeClient(conn)
		cancel()
		return
	}

	// 后台协程负责推送事件，当前协程保留读循环用于感知断连。
	go g.streamToClient(ctx, conn, ch, unsub, workflowID)

	// 阻塞读取，直到客户端断开或发送 close 帧。
	g.readPump(conn)
	cancel()
}

// streamToClient 从事件通道读取数据并写入 WebSocket。
// 当通道关闭或上下文取消时退出。
func (g *Gateway) streamToClient(ctx context.Context, conn *websocket.Conn, ch <-chan types.ExecutionEvent, unsub func(), workflowID string) {
	defer unsub()
	defer g.removeClient(conn)
	defer conn.Close()

	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				// 通道关闭通常意味着工作流进入终态。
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

// readPump 持续读取客户端消息（内容丢弃），
// 仅用于感知连接关闭并触发清理流程。
func (g *Gateway) readPump(conn *websocket.Conn) {
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

// removeClient 将连接从追踪集合中移除。
func (g *Gateway) removeClient(conn *websocket.Conn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.clients, conn)
}
