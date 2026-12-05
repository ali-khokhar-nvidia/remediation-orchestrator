// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package shellquote

import "strings"

// Quote is value as one single-quoted shell word, so the shell reads it as
// literal data.
func Quote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

// Join is the shell text command.execute sends: the command, a space, then each
// arg as one quoted word.
func Join(command string, args []string) string {
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = Quote(arg)
	}
	return command + " " + strings.Join(quoted, " ")
}
