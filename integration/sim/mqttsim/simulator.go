// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqttsim

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
)

type subscribeCounter struct {
	mqtt.HookBase
	mu          sync.Mutex
	subscribers map[string]map[string]struct{}
}

func (h *subscribeCounter) ID() string { return "subscribe-counter" }

func (h *subscribeCounter) Provides(b byte) bool {
	return b == mqtt.OnSubscribed || b == mqtt.OnUnsubscribed
}

func (h *subscribeCounter) OnSubscribed(cl *mqtt.Client, pk packets.Packet, _ []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	clientID := mqttClientID(cl)
	for _, filter := range pk.Filters {
		if h.subscribers[filter.Filter] == nil {
			h.subscribers[filter.Filter] = make(map[string]struct{})
		}
		h.subscribers[filter.Filter][clientID] = struct{}{}
	}
}

func (h *subscribeCounter) OnUnsubscribed(cl *mqtt.Client, pk packets.Packet) {
	h.mu.Lock()
	defer h.mu.Unlock()
	clientID := mqttClientID(cl)
	for _, filter := range pk.Filters {
		delete(h.subscribers[filter.Filter], clientID)
		if len(h.subscribers[filter.Filter]) == 0 {
			delete(h.subscribers, filter.Filter)
		}
	}
}

func (h *subscribeCounter) get(topic string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subscribers[topic])
}

func mqttClientID(cl *mqtt.Client) string {
	if cl == nil {
		return ""
	}
	return cl.ID
}

// ConnectionSnapshot tracks accepted MQTT sessions for a client ID. Tests use it
// to spot reconnect loops or another client taking over the same ID.
// ActiveConnections counts sessions the broker has not reported as disconnected;
// the other fields are running totals.
type ConnectionSnapshot struct {
	Connections       int
	Disconnections    int
	Takeovers         int
	ActiveConnections int
}

type connectionState struct {
	snapshot ConnectionSnapshot
	active   map[*mqtt.Client]struct{}
}

type connectionCounter struct {
	mqtt.HookBase
	mu      sync.Mutex
	clients map[string]*connectionState
}

func (h *connectionCounter) ID() string { return "connection-counter" }

func (h *connectionCounter) Provides(b byte) bool {
	return b == mqtt.OnSessionEstablished || b == mqtt.OnDisconnect
}

func (h *connectionCounter) OnSessionEstablished(cl *mqtt.Client, _ packets.Packet) {
	h.mu.Lock()
	defer h.mu.Unlock()
	clientID := mqttClientID(cl)
	state := h.clients[clientID]
	if state == nil {
		state = &connectionState{active: make(map[*mqtt.Client]struct{})}
		h.clients[clientID] = state
	}
	state.snapshot.Connections++
	state.active[cl] = struct{}{}
	state.snapshot.ActiveConnections = len(state.active)
}

func (h *connectionCounter) OnDisconnect(cl *mqtt.Client, err error, _ bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.clients[mqttClientID(cl)]
	if state == nil {
		return
	}
	if _, established := state.active[cl]; !established {
		return
	}
	delete(state.active, cl)
	state.snapshot.Disconnections++
	state.snapshot.ActiveConnections = len(state.active)
	// Mochi closes the socket during takeover, so the hook error can be a read error.
	if errors.Is(cl.StopCause(), packets.ErrSessionTakenOver) || errors.Is(err, packets.ErrSessionTakenOver) {
		state.snapshot.Takeovers++
	}
}

func (h *connectionCounter) snapshot(clientID string) ConnectionSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	if state := h.clients[clientID]; state != nil {
		return state.snapshot
	}
	return ConnectionSnapshot{}
}

// MQTTSimulator is an in-process MQTT broker for integration testing.
type MQTTSimulator struct {
	server   *mqtt.Server
	address  string
	subHook  *subscribeCounter
	connHook *connectionCounter
}

func NewMQTTSimulator() *MQTTSimulator {
	return &MQTTSimulator{}
}

func (s *MQTTSimulator) Start(t *testing.T) (string, error) {
	s.server = mqtt.New(&mqtt.Options{
		InlineClient: true,
	})
	if err := s.server.AddHook(new(auth.AllowHook), nil); err != nil {
		return "", fmt.Errorf("failed to add auth hook: %w", err)
	}

	s.subHook = &subscribeCounter{subscribers: make(map[string]map[string]struct{})}
	if err := s.server.AddHook(s.subHook, nil); err != nil {
		return "", fmt.Errorf("failed to add subscribe counter hook: %w", err)
	}

	s.connHook = &connectionCounter{clients: make(map[string]*connectionState)}
	if err := s.server.AddHook(s.connHook, nil); err != nil {
		return "", fmt.Errorf("failed to add connection counter hook: %w", err)
	}

	tcp := listeners.NewTCP(listeners.Config{ID: "t1", Address: "127.0.0.1:0"})
	if err := s.server.AddListener(tcp); err != nil {
		return "", fmt.Errorf("failed to add TCP listener: %w", err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.server.Serve(); err != nil {
			t.Logf("MQTT broker error: %v", err)
		}
	}()
	t.Cleanup(func() {
		if err := s.server.Close(); err != nil {
			t.Logf("failed to close MQTT broker: %v", err)
		}
		<-done
	})

	s.address = "tcp://" + tcp.Address()
	return s.address, nil
}

func (s *MQTTSimulator) GetModuleConfigSnippet(address string) (string, string, error) {
	return "mqtt", fmt.Sprintf(`broker_url = %q
mqtt_client_id = "maestro-mqtt-test"
auth_method = "none"`, address), nil
}

func (s *MQTTSimulator) Publish(topic string, payload []byte) error {
	return s.server.Publish(topic, payload, false, 1)
}

// PublishRetained lets tests seed failure events before a subscriber starts,
// so retained delivery is exercised without relying on a live publisher.
func (s *MQTTSimulator) PublishRetained(topic string, payload []byte) error {
	return s.server.Publish(topic, payload, true, 1)
}

func (s *MQTTSimulator) HasSubscribers(topic string) bool {
	return s.SubscribeCount(topic) > 0
}

func (s *MQTTSimulator) SubscribeCount(topic string) int {
	return s.subHook.get(topic)
}

// ConnectionSnapshot returns the broker's counts for a client ID.
// All counts are zero if that ID has never connected.
func (s *MQTTSimulator) ConnectionSnapshot(clientID string) ConnectionSnapshot {
	return s.connHook.snapshot(clientID)
}

// Address lets acceptance-runner tests use the real publishing protocol rather
// than bypassing the broker through its in-process injection helper.
func (s *MQTTSimulator) Address() string { return s.address }
