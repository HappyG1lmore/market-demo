package contract

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"golang.org/x/net/websocket"
)

// wsClient tracks a WebSocket connection and its subscribed topics.
type wsClient struct {
	conn   *websocket.Conn
	topics map[string]bool // set of subscribed topic names
}

var (
	wsClients   []*wsClient
	wsClientsMu sync.Mutex
)

// StartWebSocketServer starts a WebSocket server on :36660/ws
func StartWebSocketServer() {
	mux := http.NewServeMux()
	mux.Handle("/ws", websocket.Handler(handleWS))
	go func() {
		log.Println("WebSocket server starting on :36660/ws")
		if err := http.ListenAndServe(":36660", mux); err != nil {
			log.Printf("WebSocket server error: %v", err)
		}
	}()
}

// subscribeMsg is the JSON shape clients send to manage subscriptions.
type subscribeMsg struct {
	Subscribe   string `json:"subscribe,omitempty"`
	Unsubscribe string `json:"unsubscribe,omitempty"`
}

func handleWS(ws *websocket.Conn) {
	log.Printf("WebSocket client connected: %s", ws.RemoteAddr())
	client := &wsClient{conn: ws, topics: make(map[string]bool)}

	wsClientsMu.Lock()
	wsClients = append(wsClients, client)
	wsClientsMu.Unlock()

	buf := make([]byte, 4096)
	for {
		n, err := ws.Read(buf)
		if err != nil {
			break
		}
		var msg subscribeMsg
		if json.Unmarshal(buf[:n], &msg) != nil {
			continue
		}
		wsClientsMu.Lock()
		if msg.Subscribe != "" {
			client.topics[msg.Subscribe] = true
			log.Printf("WebSocket client %s subscribed to %q", ws.RemoteAddr(), msg.Subscribe)
		}
		if msg.Unsubscribe != "" {
			delete(client.topics, msg.Unsubscribe)
			log.Printf("WebSocket client %s unsubscribed from %q", ws.RemoteAddr(), msg.Unsubscribe)
		}
		wsClientsMu.Unlock()
	}

	wsClientsMu.Lock()
	for i, c := range wsClients {
		if c == client {
			wsClients = append(wsClients[:i], wsClients[i+1:]...)
			break
		}
	}
	wsClientsMu.Unlock()
	log.Printf("WebSocket client disconnected: %s", ws.RemoteAddr())
}

// BroadcastAll sends an event to all connected WebSocket clients regardless of subscriptions.
func BroadcastAll(event interface{}) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Printf("BroadcastAll marshal error: %v", err)
		return
	}

	wsClientsMu.Lock()
	defer wsClientsMu.Unlock()

	alive := wsClients[:0]
	for _, c := range wsClients {
		if _, err := c.conn.Write(data); err != nil {
			log.Printf("WebSocket write error: %v", err)
			c.conn.Close()
			continue
		}
		alive = append(alive, c)
	}
	wsClients = alive
}

// Broadcast sends an event only to clients subscribed to the given topic.
func Broadcast(topic string, event interface{}) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Printf("Broadcast marshal error: %v", err)
		return
	}

	wsClientsMu.Lock()
	defer wsClientsMu.Unlock()

	alive := wsClients[:0]
	for _, c := range wsClients {
		if !c.topics[topic] {
			alive = append(alive, c)
			continue
		}
		if _, err := c.conn.Write(data); err != nil {
			log.Printf("WebSocket write error: %v", err)
			c.conn.Close()
			continue
		}
		alive = append(alive, c)
	}
	wsClients = alive
}
