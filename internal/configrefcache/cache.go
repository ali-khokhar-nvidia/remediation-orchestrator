// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package configrefcache keeps a costly per-tenant build until the tenant's
// config ref changes.
package configrefcache

import (
	"sync"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

type key struct {
	tenantID string
	ref      tenant.ConfigRef
}

// Cache lets callers reuse a costly per-tenant build until the tenant's
// config ref changes. It keeps only the latest ref per tenant, so memory stays
// bounded by the tenant count; a tenant whose calls alternate between two
// refs, such as a smoke test on a draft beside normal activity, rebuilds on
// each switch.
type Cache[V any] struct {
	mu              sync.Mutex
	entries         map[key]V
	currentByTenant map[string]key
}

// New returns an empty Cache.
func New[V any]() *Cache[V] {
	return &Cache[V]{
		entries:         map[key]V{},
		currentByTenant: map[string]key{},
	}
}

// Get returns the value cached for the tenant's config ref, building it on a
// miss. A zero ref has no stable identity, so its value is built and not
// cached. built reports whether the returned value came from this call's build.
func (c *Cache[V]) Get(tenantID string, ref tenant.ConfigRef, build func() (V, error)) (value V, built bool, err error) {
	if ref.IsZero() {
		value, err = build()
		return value, err == nil, err
	}

	k := key{tenantID: tenantID, ref: ref}
	c.mu.Lock()
	if cached, ok := c.entries[k]; ok {
		c.mu.Unlock()
		return cached, false, nil
	}
	c.mu.Unlock()

	value, err = build()
	if err != nil {
		return value, false, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.entries[k]; ok {
		return cached, false, nil
	}
	if previous, ok := c.currentByTenant[tenantID]; ok && previous != k {
		delete(c.entries, previous)
	}
	c.entries[k] = value
	c.currentByTenant[tenantID] = k
	return value, true, nil
}

// Reuse returns the value cached for the tenant's config ref, or builds a
// value it does not keep. A caller that reads an older ref, such as a replay
// of a run that started before the tenant's config changed, so never evicts
// the tenant's latest value.
func (c *Cache[V]) Reuse(tenantID string, ref tenant.ConfigRef, build func() (V, error)) (V, error) {
	if !ref.IsZero() {
		c.mu.Lock()
		cached, ok := c.entries[key{tenantID: tenantID, ref: ref}]
		c.mu.Unlock()
		if ok {
			return cached, nil
		}
	}
	return build()
}
