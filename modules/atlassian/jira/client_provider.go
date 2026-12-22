// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

var errConnectionNotFound = errors.New("not found")

type jiraClientProvider struct {
	entries map[string]*jiraClientEntry
}

type jiraClientEntry struct {
	config *ConnectionConfig
	mu     sync.Mutex
	client *connectionImpl
}

type jiraFileSource struct {
	clients        *jiraClientProvider
	connectionName string
}

func newJiraClientProvider(configs map[string]*ConnectionConfig) *jiraClientProvider {
	entries := make(map[string]*jiraClientEntry, len(configs))
	for name, config := range configs {
		if config == nil {
			continue
		}
		configCopy := copyConnectionConfig(config)
		entries[name] = &jiraClientEntry{config: configCopy}
	}
	return &jiraClientProvider{entries: entries}
}

func copyConnectionConfig(config *ConnectionConfig) *ConnectionConfig {
	configCopy := *config
	if configCopy.Authentication.Basic != nil {
		basic := *configCopy.Authentication.Basic
		configCopy.Authentication.Basic = &basic
	}
	if configCopy.Authentication.Bearer != nil {
		bearer := *configCopy.Authentication.Bearer
		configCopy.Authentication.Bearer = &bearer
	}
	return &configCopy
}

func (p *jiraClientProvider) Client(ctx context.Context, name string) (*connectionImpl, error) {
	entry, ok := p.entries[name]
	if !ok {
		return nil, fmt.Errorf("connection %q %w", name, errConnectionNotFound)
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()

	if entry.client != nil {
		return entry.client, nil
	}

	client, err := entry.config.CreateClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create client for connection %q: %w", name, err)
	}
	entry.client = client
	return client, nil
}

func (s jiraFileSource) OpenFile(ctx context.Context, name string, internalID string) (io.ReadCloser, error) {
	client, err := s.clients.Client(ctx, s.connectionName)
	if err != nil {
		return nil, err
	}
	return client.OpenFile(ctx, name, internalID)
}
