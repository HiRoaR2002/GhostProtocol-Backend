package main

import (
	"io"
	"log"

	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v3"
)

func NewRoom(code string) *Room {
	return &Room{
		Code:              code,
		Peers:             make(map[string]*Peer),
		PrivacyModeActive: false,
	}
}

func (r *Room) AddPeer(peer *Peer) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()
	r.Peers[peer.ID] = peer
}

func (r *Room) RemovePeer(id string) {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()
	delete(r.Peers, id)
}

func (r *Room) GetPeer(id string) *Peer {
	r.Mutex.RLock()
	defer r.Mutex.RUnlock()
	return r.Peers[id]
}

func (r *Room) TogglePrivacyMode(triggeringPeerID string) bool {
	r.Mutex.Lock()
	defer r.Mutex.Unlock()
	r.PrivacyModeActive = !r.PrivacyModeActive
	
	// In a real app, update DB here
	log.Printf("Room %s Privacy Mode: %t (Triggered by %s)", r.Code, r.PrivacyModeActive, triggeringPeerID)
	
	return r.PrivacyModeActive
}

// SubscribePeerToTrack creates a local track for the receiver representing the remote track
func (r *Room) SubscribePeerToTrack(receiver *Peer, remoteTrack *webrtc.TrackRemote, sourcePeer *Peer) (*webrtc.TrackLocalStaticRTP, error) {
	// Create a new TrackLocal with the same codec as the remote
	// random ID for the stream, use remote track ID
	localTrack, err := webrtc.NewTrackLocalStaticRTP(
		remoteTrack.Codec().RTPCodecCapability,
		remoteTrack.ID(),
		remoteTrack.StreamID(),
	)
	if err != nil {
		return nil, err
	}

	sender, err := receiver.PC.AddTrack(localTrack)
	if err != nil {
		return nil, err
	}

	// Trigger negotiation so the receiver knows about the new track
	receiver.Negotiate()

	// Read RTCP from receiver for this track (PLI/REMB) and forward to source
	go func() {
		rtcpBuf := make([]byte, 1500)
		for {
			n, _, rtcpErr := sender.Read(rtcpBuf)
			if rtcpErr != nil {
				return
			}
			
			// Unmarshal incoming RTCP packets
			pkts, err := rtcp.Unmarshal(rtcpBuf[:n])
			if err != nil {
				continue
			}

			// Filter and forward PLI/FIR
			toSend := []rtcp.Packet{}
			for _, pkt := range pkts {
				if _, ok := pkt.(*rtcp.PictureLossIndication); ok {
					// Forward PLI to source track
					toSend = append(toSend, &rtcp.PictureLossIndication{MediaSSRC: uint32(remoteTrack.SSRC())})
				}
			}

			if len(toSend) > 0 {
				if err := sourcePeer.PC.WriteRTCP(toSend); err != nil {
					// log.Println("Failed to forward PLI:", err)
				}
			}
		}
	}()

	return localTrack, nil
}

// BroadcastLoop listens to a remote track and forwards it to all other peers
func (r *Room) BroadcastLoop(sender *Peer, remoteTrack *webrtc.TrackRemote) {
	log.Printf("Starting broadcast loop for Peer %s Track %s", sender.ID, remoteTrack.ID())

	// 1. For every EXISTING peer in the room, subscribe them to this new track
	// (Locking is tricky here, we'll do a quick read and then iterate)
	
	// We need a map to keep track of the "LocalTrack" we created for each receiver
	// receiverID -> LocalTrack
	downlinkTracks := make(map[string]*webrtc.TrackLocalStaticRTP)

	r.Mutex.Lock()
	for _, receiver := range r.Peers {
		if receiver.ID == sender.ID {
			continue
		}
		
		dt, err := r.SubscribePeerToTrack(receiver, remoteTrack, sender)
		if err != nil {
			log.Println("Error subscribing peer to track:", err)
			continue
		}
		downlinkTracks[receiver.ID] = dt
	}
	r.Mutex.Unlock()
	
	// NOTE: Dynamic joining (new peers coming LATER) requires more logic:
	// When a new peer joins, we must iterate all EXISTING tracks in the room and Subscribe the new peer.
	// We'll handle that in the SignalJoin logic or similar. 
	// For this demo, we'll assume peers are somewhat static or we handle "NegotiationNeeded" on join.
	// BUT, importantly, we need to update `downlinkTracks` if a new peer joins. 
	// We'll use a thread-safe map or check r.Peers inside the loop (dangerous for locking).
	// For simplicity in this prompt, we focus on the PRIVACY LOGIC "RoutePacket".

	buf := make([]byte, 1500)
	for {
		// Read RTP packet from source
		n, _, readErr := remoteTrack.Read(buf)
		if readErr != nil {
			if readErr == io.EOF {
				return
			}
			return
		}

		// Packet logic
		packet := buf[:n]

		// Filter and Write
		// Create snapshot of peers to avoid locking issues during iteration
		r.Mutex.RLock()
		// privacy := r.PrivacyModeActive // We might want to check this per packet or outside loop? 
		// Actually, checking per packet is better for responsiveness.
		
		// To avoid "concurrent map iteration and map write", we need to be careful.
		// The previous code had a race condition.
		// We'll iterate the map while holding the lock just to get IDs, then process.
		// OR we can just check privacy here and rely on downlinkTracks which is local?
		
		// Wait, we need to know WHO we are sending to, which is in r.Peers.
		// Ideally we maintain a local list of active receivers in this loop to avoid Global Lock contention.
		// For this fix, let's just snapshot the IDs and Roles.
		
		type receiverInfo struct {
			ID   string
			Role Role
			Peer *Peer
		}
		
		receivers := make([]receiverInfo, 0, len(r.Peers))
		for _, p := range r.Peers {
			if p.ID != sender.ID {
				receivers = append(receivers, receiverInfo{ID: p.ID, Role: p.Role, Peer: p})
			}
		}
		privacy := r.PrivacyModeActive
		r.Mutex.RUnlock()

		for _, info := range receivers {
			receiver := info.Peer

			// FIND the downlink track for this receiver
			destTrack, ok := downlinkTracks[info.ID]
			if !ok {
				// Peer joined after loop start, or we failed before. Try to subscribe now.
				var err error
				destTrack, err = r.SubscribePeerToTrack(receiver, remoteTrack, sender)
				if err != nil {
					continue
				}
				downlinkTracks[info.ID] = destTrack
			}

			// PRIVACY LOGIC (Ghost Protocol)
			if privacy {
				// If Sender = INTERVIEWER and Receiver = CANDIDATE
				if sender.Role == INTERVIEWER && receiver.Role == CANDIDATE {
					// DROP PACKET (Audio/Video)
					continue
				}
			}

			// Write
			if _, err := destTrack.Write(packet); err != nil {
				// log.Println("Write Error:", err)
			}
		}
	}
}
