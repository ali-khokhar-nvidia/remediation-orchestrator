// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slacksim

func (s *SlackSimulator) GetSlackSimMessageCount() int {
	return int(s.messageCount.Load())
}
