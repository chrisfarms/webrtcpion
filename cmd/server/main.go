// server/main.go
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"

	"github.com/pion/turn/v4"
	"github.com/pion/webrtc/v4"
)

type server struct {
	mu           sync.Mutex
	dataChans    map[*webrtc.DataChannel]struct{}
	webrtcConfig webrtc.Configuration
}

func newServer(cfg webrtc.Configuration) *server {
	return &server{
		dataChans:    make(map[*webrtc.DataChannel]struct{}),
		webrtcConfig: cfg,
	}
}

func main() {
	httpAddr := flag.String("http-addr", ":8080", "HTTP signalling listen address")
	turnIP := flag.String("turn-ip", "127.0.0.1", "Public IP for TURN/STUN (what clients use in iceServers)")
	turnPort := flag.Int("turn-port", 3478, "TURN/STUN UDP port")
	turnUser := flag.String("turn-user", "user", "TURN username")
	turnPass := flag.String("turn-pass", "pass", "TURN password")
	turnRealm := flag.String("turn-realm", "playmint", "TURN realm")
	flag.Parse()

	if err := startTurnServer(*turnIP, *turnPort, *turnRealm, *turnUser, *turnPass); err != nil {
		log.Fatalf("failed to start TURN server: %v", err)
	}

	webrtcCfg := webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{
					fmt.Sprintf("stun:%s:%d", *turnIP, *turnPort),
					fmt.Sprintf("turn:%s:%d?transport=udp", *turnIP, *turnPort),
				},
				Username:   *turnUser,
				Credential: *turnPass,
			},
		},
	}

	s := newServer(webrtcCfg)

	// Simple static file server so you can serve index.html from ./static
	http.Handle("/", http.FileServer(http.Dir("./static")))
	http.HandleFunc("/offer", s.handleOffer)

	log.Printf("TURN/STUN on %s:%d, HTTP on %s", *turnIP, *turnPort, *httpAddr)

	if err := http.ListenAndServe(*httpAddr, nil); err != nil {
		log.Fatal(err)
	}
}

func startTurnServer(publicIP string, port int, realm, user, pass string) error {
	udpListener, err := net.ListenPacket("udp4", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		return fmt.Errorf("create TURN UDP listener: %w", err)
	}

	usersMap := map[string][]byte{
		user: turn.GenerateAuthKey(user, realm, pass),
	}

	_, err = turn.NewServer(turn.ServerConfig{
		Realm: realm,
		AuthHandler: func(username string, realm string, srcAddr net.Addr) ([]byte, bool) {
			if key, ok := usersMap[username]; ok {
				return key, true
			}
			return nil, false
		},
		PacketConnConfigs: []turn.PacketConnConfig{
			{
				PacketConn: udpListener,
				RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{
					RelayAddress: net.ParseIP(publicIP),
					Address:      "0.0.0.0",
				},
			},
		},
	})
	if err != nil {
		return fmt.Errorf("start TURN server: %w", err)
	}
	return nil
}

func (s *server) handleOffer(w http.ResponseWriter, r *http.Request) {
	var offer webrtc.SessionDescription
	if err := json.NewDecoder(r.Body).Decode(&offer); err != nil {
		http.Error(w, "failed to decode offer: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	peerConnection, err := webrtc.NewPeerConnection(s.webrtcConfig)
	if err != nil {
		http.Error(w, "failed to create PeerConnection: "+err.Error(), http.StatusInternalServerError)
		return
	}

	peerConnection.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		log.Printf("ICE state (server): %s", state)
	})

	peerConnection.OnDataChannel(func(dc *webrtc.DataChannel) {
		log.Printf("New DataChannel from client: %q", dc.Label())

		s.mu.Lock()
		s.dataChans[dc] = struct{}{}
		s.mu.Unlock()

		dc.OnClose(func() {
			log.Printf("DataChannel closed: %q", dc.Label())
			s.mu.Lock()
			delete(s.dataChans, dc)
			s.mu.Unlock()
		})

		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			s.mu.Lock()
			defer s.mu.Unlock()

			for other := range s.dataChans {
				if err := other.Send(msg.Data); err != nil {
					log.Printf("broadcast send error: %v", err)
				}
			}
		})
	})

	if err := peerConnection.SetRemoteDescription(offer); err != nil {
		http.Error(w, "failed to set remote description: "+err.Error(), http.StatusInternalServerError)
		return
	}

	answer, err := peerConnection.CreateAnswer(nil)
	if err != nil {
		http.Error(w, "failed to create answer: "+err.Error(), http.StatusInternalServerError)
		return
	}

	gatherComplete := webrtc.GatheringCompletePromise(peerConnection)

	if err := peerConnection.SetLocalDescription(answer); err != nil {
		http.Error(w, "failed to set local description: "+err.Error(), http.StatusInternalServerError)
		return
	}

	<-gatherComplete

	local := peerConnection.LocalDescription()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(local); err != nil {
		log.Printf("failed to encode answer: %v", err)
	}
}
