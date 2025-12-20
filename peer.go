package main

import (
	"log"

	"github.com/gofiber/websocket/v2"
	"github.com/pion/webrtc/v3"
)

func NewPeer(id string, role Role, conn *websocket.Conn, publicIP string, udpMin, udpMax uint16) (*Peer, error) {
	// Create PeerConnection
	// Using Google STUN servers for demo
	config := webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{"stun:stun.l.google.com:19302"},
			},
		},
	}

	// Create MediaEngine
	m := &webrtc.MediaEngine{}
	if err := m.RegisterDefaultCodecs(); err != nil {
		return nil, err
	}

	// Configure SettingEngine for AWS/Public IP
	s := webrtc.SettingEngine{}
	
	if publicIP != "" {
		// IMPORTANT: This tells Pion to advertise this IP in SDP candidates
		// This is crucial for AWS EC2 behind 1:1 NAT
		s.SetNAT1To1IPs([]string{publicIP}, webrtc.ICECandidateTypeHost)
	}

	if udpMin > 0 && udpMax > 0 {
		if err := s.SetEphemeralUDPPortRange(udpMin, udpMax); err != nil {
			return nil, err
		}
	}

	api := webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithSettingEngine(s))

	pc, err := api.NewPeerConnection(config)
	if err != nil {
		return nil, err
	}

	peer := &Peer{
		ID:     id,
		Role:   role,
		Conn:   conn,
		PC:     pc,
		Tracks: make(map[string]*webrtc.TrackLocalStaticRTP),
	}

	// Handle ICE Candidates
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		// Send candidate to client via WebSocket
		// We'll define a simple signal structure later
		msg := map[string]interface{}{
			"type": "candidate",
			"candidate": c.ToJSON(),
		}
		
		peer.WSMutex.Lock()
		defer peer.WSMutex.Unlock()
		
		if err := conn.WriteJSON(msg); err != nil {
			log.Println("WS Write Error:", err)
		}
	})

	pc.OnConnectionStateChange(func(p webrtc.PeerConnectionState) {
		log.Printf("Peer %s Connection State: %s", id, p.String())
	})

	return peer, nil
}

func (p *Peer) Negotiate() {
	p.Mutex.Lock()
	defer p.Mutex.Unlock()

	if p.PC.SignalingState() != webrtc.SignalingStateStable {
		p.NegotiationPending = true
		return
	}

	offer, err := p.PC.CreateOffer(nil)
	if err != nil {
		log.Println("CreateOffer error:", err)
		return
	}

	if err := p.PC.SetLocalDescription(offer); err != nil {
		log.Println("SetLocalDesc error:", err)
		return
	}

	msg := map[string]interface{}{
		"type": "offer",
		"sdp":  offer.SDP,
	}

	p.WSMutex.Lock()
	if err := p.Conn.WriteJSON(msg); err != nil {
		log.Println("WS Write error in Negotiate:", err)
	}
	p.WSMutex.Unlock()

	p.NegotiationPending = false
}
