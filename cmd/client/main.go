package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
)

type clientState struct {
	mu sync.Mutex
	dc *webrtc.DataChannel
}

func (c *clientState) setDataChannel(dc *webrtc.DataChannel) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dc = dc
}

func (c *clientState) clearDataChannel() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dc = nil
}

func (c *clientState) send(text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dc == nil || c.dc.ReadyState() != webrtc.DataChannelStateOpen {
		log.Println("not connected; cannot send:", text)
		return
	}
	if err := c.dc.SendText(text); err != nil {
		log.Printf("send error: %v", err)
	}
}

func main() {
	signalURL := flag.String("signal", "http://localhost:8080/offer", "Signalling URL")
	turnIP := flag.String("turn-ip", "127.0.0.1", "TURN/STUN IP (same as server -turn-ip)")
	turnPort := flag.Int("turn-port", 3478, "TURN/STUN port")
	turnUser := flag.String("turn-user", "user", "TURN username")
	turnPass := flag.String("turn-pass", "pass", "TURN password")
	flag.Parse()

	// WebRTC configuration: STUN + TURN from our embedded server
	config := webrtc.Configuration{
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

	// SettingEngine: UDP-only, tighter ICE timeouts so we don't hang forever in "checking"
	se := webrtc.SettingEngine{}

	// Only use UDP4 (add UDP6 if you care about IPv6 too)
	se.SetNetworkTypes([]webrtc.NetworkType{
		webrtc.NetworkTypeUDP4,
	})

	// Timeouts: tweak as you like
	se.SetICETimeouts(
		2*time.Second, // disconnectedTimeout
		4*time.Second, // failedTimeout
		1*time.Second, // keepaliveInterval
	)

	api := webrtc.NewAPI(webrtc.WithSettingEngine(se))

	state := &clientState{}

	// Goroutine: read stdin and send via current DataChannel (if connected)
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for {
			if !scanner.Scan() {
				if err := scanner.Err(); err != nil {
					log.Printf("stdin error: %v", err)
				}
				return
			}
			text := strings.TrimSpace(scanner.Text())
			if text == "" {
				continue
			}
			state.send(text)
		}
	}()

	// Goroutine: connection loop with exponential backoff
	go func() {
		backoff := time.Millisecond * 100
		const maxBackoff = 1 * time.Second

		for {
			log.Println("Attempting connection...")
			if err := connectOnce(api, state, config, *signalURL); err != nil {
				log.Printf("connectOnce ended with error: %v", err)
			} else {
				log.Println("connectOnce ended normally (closed).")
			}

			log.Printf("Reconnecting in %v...", backoff)
			time.Sleep(backoff)
			if backoff < maxBackoff {
				backoff += time.Millisecond * 100
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
		}
	}()

	// Keep main alive
	select {}
}

func connectOnce(api *webrtc.API, state *clientState, config webrtc.Configuration, signalURL string) error {
	peerConnection, err := api.NewPeerConnection(config)
	if err != nil {
		return fmt.Errorf("create PeerConnection: %w", err)
	}
	defer peerConnection.Close()

	ordered := false
	maxRetransmits := uint16(0)

	// Channel that signals "ICE connected"
	iceConnectedCh := make(chan struct{}, 1)

	// Channel that signals "this connection is done" (failed/closed/DC closed)
	done := make(chan struct{}, 1)

	dc, err := peerConnection.CreateDataChannel("chat", &webrtc.DataChannelInit{
		Ordered:        &ordered,
		MaxRetransmits: &maxRetransmits,
	})
	if err != nil {
		return fmt.Errorf("create DataChannel: %w", err)
	}

	dc.OnOpen(func() {
		log.Println("DataChannel opened.")
		state.setDataChannel(dc)
	})

	dc.OnClose(func() {
		log.Println("DataChannel closed.")
		state.clearDataChannel()
		select {
		case done <- struct{}{}:
		default:
		}
	})

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		fmt.Printf("<< %s\n", string(msg.Data))
	})

	peerConnection.OnICEConnectionStateChange(func(s webrtc.ICEConnectionState) {
		log.Printf("ICE state (client): %s", s.String())
		switch s {
		case webrtc.ICEConnectionStateConnected:
			select {
			case iceConnectedCh <- struct{}{}:
			default:
			}

		case webrtc.ICEConnectionStateDisconnected:
			// Optional: give it a tiny grace period instead of instant reconnect
			go func() {
				time.Sleep(500 * time.Millisecond)
				if peerConnection.ICEConnectionState() == webrtc.ICEConnectionStateDisconnected {
					select {
					case done <- struct{}{}:
					default:
					}
				}
			}()

		case webrtc.ICEConnectionStateFailed,
			webrtc.ICEConnectionStateClosed:
			select {
			case done <- struct{}{}:
			default:
			}
		}
	})

	// ---- Offer/answer ----

	offer, err := peerConnection.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("create offer: %w", err)
	}
	if err := peerConnection.SetLocalDescription(offer); err != nil {
		return fmt.Errorf("set local description: %w", err)
	}

	// Wait a bit for ICE gathering (but don't block forever)
	gatherComplete := webrtc.GatheringCompletePromise(peerConnection)
	select {
	case <-gatherComplete:
		log.Println("ICE gathering complete.")
	case <-time.After(3 * time.Second):
		log.Println("ICE gathering timeout; continuing with current candidates.")
	}

	local := peerConnection.LocalDescription()

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(local); err != nil {
		return fmt.Errorf("encode offer: %w", err)
	}

	resp, err := http.Post(signalURL, "application/json", &buf)
	if err != nil {
		return fmt.Errorf("POST offer: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("server returned %s: %s", resp.Status, string(body))
	}

	var answer webrtc.SessionDescription
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return fmt.Errorf("decode answer: %w", err)
	}

	if err := peerConnection.SetRemoteDescription(answer); err != nil {
		return fmt.Errorf("set remote description: %w", err)
	}

	// ---- Wait for ICE connected or fail/timeout ----

	const connectTimeout = 10 * time.Second
	log.Printf("Waiting up to %v for ICE to connect…", connectTimeout)

	select {
	case <-iceConnectedCh:
		log.Println("ICE connected.")
	case <-done:
		return fmt.Errorf("connection failed before ICE connected")
	case <-time.After(connectTimeout):
		return fmt.Errorf("timeout waiting for ICE to connect (state was %s)",
			peerConnection.ICEConnectionState().String())
	}

	// At this point ICE is connected; DataChannel may have just opened or will open shortly.
	log.Println("Connection established; waiting for closure or failure...")
	<-done
	return nil
}
