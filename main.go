package main

import (
	"log"
	"os"
	"sync"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/websocket/v2"
)

// P2P Signaling Server

type Client struct {
	ID   string
	Conn *websocket.Conn
	Role string
}

var (
	// Map RoomID -> Map ClientID -> Client
	rooms = make(map[string]map[string]*Client)
	mutex = sync.RWMutex{}
)

func main() {
	app := fiber.New()
	app.Use(cors.New())

	app.Use("/ws", func(c *fiber.Ctx) error {
		if websocket.IsWebSocketUpgrade(c) {
			return c.Next()
		}
		return fiber.ErrUpgradeRequired
	})

	app.Get("/ws/:room", websocket.New(func(c *websocket.Conn) {
		roomCode := c.Params("room")
		clientID := c.Query("id")
		role := c.Query("role")

		if clientID == "" {
			return
		}

		client := &Client{
			ID:   clientID,
			Conn: c,
			Role: role,
		}

		// Add to Room
		mutex.Lock()
		if _, ok := rooms[roomCode]; !ok {
			rooms[roomCode] = make(map[string]*Client)
		}
		rooms[roomCode][clientID] = client
		
		// Notify others in room
		// Using a slice to hold other peers to avoid locking issues during send
		var otherPeers []*Client
		for id, p := range rooms[roomCode] {
			if id != clientID {
				otherPeers = append(otherPeers, p)
			}
		}
		mutex.Unlock()

		log.Printf("Client %s joined room %s", clientID, roomCode)

		// 1. Tell existing peers about new user
		for _, p := range otherPeers {
			p.Conn.WriteJSON(map[string]interface{}{
				"type": "user-joined",
				"id":   clientID,
				"role": role,
			})
		}

		// 2. Tell new user about existing peers
		// (Optional, usually existing peers will initiate connection upon seeing 'user-joined')

		// Message Loop
		var msg map[string]interface{}
		for {
			if err := c.ReadJSON(&msg); err != nil {
				log.Println("Read error:", err)
				break
			}

			// Signaling Routing
			// Expects: { type: "offer"|"answer"|"candidate", target: "targetIP", payload: ... }
			targetID, _ := msg["target"].(string)
			
			if targetID != "" {
				mutex.RLock()
				target, ok := rooms[roomCode][targetID]
				mutex.RUnlock()
				if ok {
					// Add sender ID to message so target knows who it's from
					msg["sender"] = clientID
					target.Conn.WriteJSON(msg)
				}
			} else if msg["type"] == "toggle_privacy" {
				// Broadcast privacy changes
				mutex.RLock()
				for id, p := range rooms[roomCode] {
					if id != clientID {
						msg["sender"] = clientID
						p.Conn.WriteJSON(msg) // Broadcast
					}
				}
				mutex.RUnlock()
			}
		}

		// Cleanup
		mutex.Lock()
		if _, ok := rooms[roomCode]; ok {
			delete(rooms[roomCode], clientID)
			if len(rooms[roomCode]) == 0 {
				delete(rooms, roomCode)
			}
		}
		mutex.Unlock()
		
		// Notify others
		mutex.RLock()
		if peers, ok := rooms[roomCode]; ok {
			for _, p := range peers {
				p.Conn.WriteJSON(map[string]interface{}{
					"type": "user-left",
					"id":   clientID,
				})
			}
		}
		mutex.RUnlock()
	}))

	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	app.Listen(":" + port)
}
