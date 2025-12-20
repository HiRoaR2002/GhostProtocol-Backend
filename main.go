package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/websocket/v2"
	"github.com/pion/webrtc/v3"
)

var (
	rooms = make(map[string]*Room)
	mutex = sync.RWMutex{}
)

func main() {
	app := fiber.New()
	
	app.Use(cors.New())

	app.Get("/ws/:room", websocket.New(func(c *websocket.Conn) {
		roomCode := c.Params("room")
		roleStr := c.Query("role")

		mutex.Lock()
		room, ok := rooms[roomCode]
		if !ok {
			room = NewRoom(roomCode)
			rooms[roomCode] = room
		}
		mutex.Unlock()

		peerID := c.Query("id")
		if peerID == "" {
			peerID = fmt.Sprintf("%d", time.Now().UnixNano())
		}
		
		role := CANDIDATE
		if roleStr == "INTERVIEWER" {
			role = INTERVIEWER
		}

		// Read Deployment Config
		publicIP := os.Getenv("PUBLIC_IP")
		udpMinStr := os.Getenv("UDP_MIN")
		udpMaxStr := os.Getenv("UDP_MAX")
		
		var udpMin, udpMax uint16
		if udpMinStr != "" && udpMaxStr != "" {
			min, _ := strconv.Atoi(udpMinStr)
			max, _ := strconv.Atoi(udpMaxStr)
			udpMin = uint16(min)
			udpMax = uint16(max)
		}

		peer, err := NewPeer(peerID, role, c, publicIP, udpMin, udpMax)
		if err != nil {
			log.Println("NewPeer error:", err)
			return
		}

		room.AddPeer(peer)
		defer room.RemovePeer(peer.ID)
		defer peer.PC.Close()

		log.Printf("Peer %s joined Room %s as %s", peerID, roomCode, role)

		// Handle Incoming Tracks
		peer.PC.OnTrack(func(remoteTrack *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
			log.Printf("Peer %s published track %s", peerID, remoteTrack.ID())
			
			// Start the Privacy Router Loop for this track
			// This logic handles fan-out to other peers in the room
			go room.BroadcastLoop(peer, remoteTrack)
		})

		// Read Signals
		var msg map[string]interface{}
		for {
			if err := c.ReadJSON(&msg); err != nil {
				log.Println("WS Read Err:", err)
				break
			}

			typ, _ := msg["type"].(string)

			switch typ {
			case "offer":
				offerStr, _ := msg["sdp"].(string)
				offer := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offerStr}
				if err := peer.PC.SetRemoteDescription(offer); err != nil {
					log.Println("SetRemoteDesc err:", err)
					continue
				}
				
				answer, err := peer.PC.CreateAnswer(nil)
				if err != nil {
					log.Println("CreateAnswer err:", err)
					continue
				}
				
				if err := peer.PC.SetLocalDescription(answer); err != nil {
					log.Println("SetLocalDesc err:", err)
					continue
				}
				
				peer.WSMutex.Lock()
				c.WriteJSON(map[string]interface{}{
					"type": "answer",
					"sdp":  answer.SDP,
				})
				peer.WSMutex.Unlock()

			case "candidate":
				candStr, _ := msg["candidate"].(map[string]interface{})
				candJSON, _ := json.Marshal(candStr)
				cand := webrtc.ICECandidateInit{}
				json.Unmarshal(candJSON, &cand)
				peer.PC.AddICECandidate(cand)

			case "toggle_privacy":
				if peer.Role == INTERVIEWER {
					isActive := room.TogglePrivacyMode(peer.ID)
					// Broadcast state to all peers
					broadcastMsg := map[string]interface{}{
						"type": "privacy_state_change",
						"is_active": isActive,
					}
					
					room.Mutex.RLock()
					for _, p := range room.Peers {
						p.WSMutex.Lock()
						p.Conn.WriteJSON(broadcastMsg)
						p.WSMutex.Unlock()
					}
					room.Mutex.RUnlock()
				}

			case "answer":
				answerStr, _ := msg["sdp"].(string)
				answer := webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answerStr}
				if err := peer.PC.SetRemoteDescription(answer); err != nil {
					log.Println("SetRemoteDesc Answer err:", err)
					continue
				}

				// If we had pending negotiations (skip due to race/glare), retry now
				if peer.NegotiationPending {
					peer.NegotiationPending = false
					peer.Negotiate()
				}
			}
		}
	}))

	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	log.Fatal(app.Listen(":" + port))
}
