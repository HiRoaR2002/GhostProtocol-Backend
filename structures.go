package main

import (
	"sync"
	"time"

	"github.com/gofiber/websocket/v2"
	"github.com/pion/webrtc/v3"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type Role string

const (
	INTERVIEWER Role = "INTERVIEWER"
	CANDIDATE   Role = "CANDIDATE"
)

// DB Schema
type Interview struct {
	ID             primitive.ObjectID   `bson:"_id,omitempty" json:"id"`
	RoomCode       string               `bson:"room_code" json:"room_code"`
	CandidateID    primitive.ObjectID   `bson:"candidate_id" json:"candidate_id"`
	Interviewers   []primitive.ObjectID `bson:"interviewers" json:"interviewers"`
	Status         string               `bson:"status" json:"status"`
	PrivacyMode    PrivacyModeState     `bson:"privacy_mode" json:"privacy_mode"`
}

type PrivacyModeState struct {
	IsActive      bool               `bson:"is_active" json:"is_active"`
	TriggeredBy   primitive.ObjectID `bson:"triggered_by,omitempty" json:"triggered_by"`
	LastToggledAt time.Time          `bson:"last_toggled_at" json:"last_toggled_at"`
}

// Runtime Structures for WebRTC/SFU
type Peer struct {
	ID        string
	Role      Role
	Conn      *websocket.Conn
	PC        *webrtc.PeerConnection
	Track     *webrtc.TrackLocalStaticRTP // Simple track for now, in real SFU this is more complex
    Tracks    map[string]*webrtc.TrackLocalStaticRTP
	Mutex     sync.RWMutex
	WSMutex            sync.Mutex
	NegotiationPending bool
}

type Room struct {
	Code              string
	Peers             map[string]*Peer
	PrivacyModeActive bool
	Mutex             sync.RWMutex
}
