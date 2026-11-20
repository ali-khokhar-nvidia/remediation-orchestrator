// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobotsim

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nautobot"
)

type NautobotSimulator struct {
	server  *nautobot.NautobotMockServer
	handler http.Handler
	test    *testing.T
}

func NewNautobotSimulator(t *testing.T) *NautobotSimulator {
	server := nautobot.NewNautobotMockServer(t)
	return &NautobotSimulator{
		server:  server,
		handler: server.GetHandler(),
		test:    t,
	}
}

func (s *NautobotSimulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *NautobotSimulator) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return "nautobot", fmt.Sprintf(`url = "http://%s"
token = "testtoken0123456789012345678901234567890"
`, handlerAddress)
}
