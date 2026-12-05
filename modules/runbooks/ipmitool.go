// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

// ipmitoolCommand runs ipmitool on the control host against a node's BMC with
// the password from REDFISH_PASSWORD. Its Args are the BMC host, the BMC user,
// then the ipmitool subcommand words.
const ipmitoolCommand = `run() { sudo ipmitool -H "$1" -U "$2" -P $REDFISH_PASSWORD -L OPERATOR "${@:3}"; }; run`
