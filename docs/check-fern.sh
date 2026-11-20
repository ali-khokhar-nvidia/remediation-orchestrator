#!/bin/bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
export FERN_NO_VERSION_REDIRECTION=true
checker_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# A publishing run keeps these checkers outside the release checkout.
cd "${1:-$checker_root}"

python3 "$checker_root/.github/scripts/check_docs_scope.py" fern "$checker_root/MODULES.md" \
	--scope "$checker_root/docs/public-scope.json"
python3 "$checker_root/tools/check-docs-paths" fern
fern check
fern docs md check
fern docs broken-links --strict
