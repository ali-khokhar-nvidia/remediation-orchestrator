// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

// notModules lists packages under the modules directory that declare a
// ModuleConfig without being a module, with the reason.
var notModules = map[string]string{
	"example":       "the worked example that MODULE_DEVELOPMENT.md links to, which no loader builds",
	"lakehouse/cdc": "the CDC library whose ModuleConfig the lakehouse module aliases",
}

// linkPoints are the files that build modules through the loader, each of
// which must import modules/all. A file that misses it loses every module that
// registers itself without an error, because the loader treats an unknown
// table as an extension's.
var linkPoints = []string{
	"cmd/maestro/app/modules_link_test.go",
	"cmd/maestro/main.go",
	"cmd/maestroctl/main.go",
	"cmd/maestroctl/app/modules_link_test.go",
	"docs/cmd/genstarlarkreference/main.go",
	"docs/internal/starlarkreference/modules_link_test.go",
	"integration/modules_link.go",
	"sdk/onboarding/testmain_test.go",
	"sdk/scripttest/modules_link_test.go",
	"sdk/tenantmanager/modules_link_test.go",
	"testenv/modules_link_test.go",
	"ui-test/tests/modules_link_test.go",
}
