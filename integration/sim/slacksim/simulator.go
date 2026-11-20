// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slacksim

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

type SlackSimulator struct {
	messageCount atomic.Uint32
	mux          *http.ServeMux
}

func NewSlackSimulator() *SlackSimulator {
	s := &SlackSimulator{}

	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		s.incrementMessageCount()
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
	mux.HandleFunc("/error", func(w http.ResponseWriter, r *http.Request) {
		s.incrementMessageCount()
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"status": "error"})
	})
	mux.HandleFunc("/timeout", func(w http.ResponseWriter, r *http.Request) {
		s.incrementMessageCount()
		time.Sleep(2 * time.Second) // Simulate a delayed response for timeout
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "timeout"})
	})
	mux.HandleFunc("/validation_error", func(w http.ResponseWriter, r *http.Request) {
		s.incrementMessageCount()
		http.Error(w, "message cannot be empty", http.StatusBadRequest)
	})
	mux.HandleFunc("/network_error", func(w http.ResponseWriter, r *http.Request) {
		s.incrementMessageCount()
		http.Error(w, "network error", http.StatusServiceUnavailable)
	})
	s.mux = mux

	return s
}

func (s *SlackSimulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *SlackSimulator) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return "", fmt.Sprintf(`
[modules.slack]
default = "http://%[1]v/ok"

[modules.slack.channels]
"#alerts" = "http://%[1]v/ok"
"#error" = "http://%[1]v/error"
"#timeout" = "http://%[1]v/timeout"
"#validation_error" = "http://%[1]v/validation_error"
"#network_error" = "http://%[1]v/network_error"
`, handlerAddress)
}

func (s *SlackSimulator) incrementMessageCount() {
	s.messageCount.Add(1)
}
