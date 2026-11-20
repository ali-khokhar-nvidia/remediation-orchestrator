// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqttsim

import (
	"context"
	"testing"
	"time"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
)

func connectTestClient(t *testing.T, brokerURL, clientID string) pahomqtt.Client {
	t.Helper()
	client := pahomqtt.NewClient(pahomqtt.NewClientOptions().
		AddBroker(brokerURL).
		SetProtocolVersion(4).
		SetClientID(clientID).
		SetCleanSession(false).
		SetAutoReconnect(false).
		SetConnectTimeout(5 * time.Second))
	t.Cleanup(func() { client.Disconnect(100) })
	connection := client.Connect()
	if !connection.WaitTimeout(5 * time.Second) {
		t.Fatalf("timed out connecting MQTT client %q", clientID)
	}
	if err := connection.Error(); err != nil {
		t.Fatalf("connect MQTT client %q: %v", clientID, err)
	}
	return client
}

func waitForConnectionSnapshot(t *testing.T, sim *MQTTSimulator, clientID string, want ConnectionSnapshot) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if got := sim.ConnectionSnapshot(clientID); got == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("connection snapshot for %q = %+v, want %+v", clientID, sim.ConnectionSnapshot(clientID), want)
		case <-ticker.C:
		}
	}
}

func TestConnectionSnapshotSameClientIDTakeover(t *testing.T) {
	t.Parallel()
	sim := NewMQTTSimulator()
	brokerURL, err := sim.Start(t)
	if err != nil {
		t.Fatalf("start MQTT broker: %v", err)
	}
	const clientID = "same-client-id"
	connectTestClient(t, brokerURL, clientID)
	waitForConnectionSnapshot(t, sim, clientID, ConnectionSnapshot{Connections: 1, ActiveConnections: 1})

	replacement := connectTestClient(t, brokerURL, clientID)
	waitForConnectionSnapshot(t, sim, clientID, ConnectionSnapshot{
		Connections: 2, Disconnections: 1, Takeovers: 1, ActiveConnections: 1,
	})

	replacement.Disconnect(100)
	waitForConnectionSnapshot(t, sim, clientID, ConnectionSnapshot{
		Connections: 2, Disconnections: 2, Takeovers: 1,
	})
}

func TestConnectionSnapshotDistinctClientIDs(t *testing.T) {
	t.Parallel()
	sim := NewMQTTSimulator()
	brokerURL, err := sim.Start(t)
	if err != nil {
		t.Fatalf("start MQTT broker: %v", err)
	}
	const (
		firstID  = "first-client-id"
		secondID = "second-client-id"
	)
	first := connectTestClient(t, brokerURL, firstID)
	second := connectTestClient(t, brokerURL, secondID)
	connected := ConnectionSnapshot{Connections: 1, ActiveConnections: 1}
	waitForConnectionSnapshot(t, sim, firstID, connected)
	waitForConnectionSnapshot(t, sim, secondID, connected)

	first.Disconnect(100)
	waitForConnectionSnapshot(t, sim, firstID, ConnectionSnapshot{Connections: 1, Disconnections: 1})
	if got := sim.ConnectionSnapshot(secondID); got != connected {
		t.Fatalf("second client snapshot after first disconnect = %+v, want %+v", got, connected)
	}

	second.Disconnect(100)
	waitForConnectionSnapshot(t, sim, secondID, ConnectionSnapshot{Connections: 1, Disconnections: 1})
}
