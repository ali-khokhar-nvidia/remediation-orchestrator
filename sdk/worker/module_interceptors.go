// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package worker

import "go.temporal.io/sdk/interceptor"

var moduleInterceptorFactories []func() interceptor.WorkerInterceptor

// RegisterModuleInterceptor registers a factory during package initialization.
// Each worker receives its own interceptor, after its explicit interceptors.
// A module interceptor must pass unrelated operations through unchanged.
func RegisterModuleInterceptor(factory func() interceptor.WorkerInterceptor) {
	moduleInterceptorFactories = append(moduleInterceptorFactories, factory)
}

// ModuleInterceptors makes the interceptors that the modules registered. Whatever replays
// a workflow needs them too, because they can send commands of their own or hold one back.
func ModuleInterceptors() []interceptor.WorkerInterceptor {
	interceptors := make([]interceptor.WorkerInterceptor, len(moduleInterceptorFactories))
	for i, factory := range moduleInterceptorFactories {
		interceptors[i] = factory()
	}
	return interceptors
}
