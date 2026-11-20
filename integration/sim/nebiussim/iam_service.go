// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebiussim

import (
	"context"

	iam "github.com/nebius/gosdk/proto/nebius/iam/v1"
)

type IamServiceServer struct{}

func NewIamServiceServer() *IamServiceServer {
	return &IamServiceServer{}
}

func (s *IamServiceServer) Exchange(context.Context, *iam.ExchangeTokenRequest) (*iam.CreateTokenResponse, error) {
	return &iam.CreateTokenResponse{
		AccessToken:     "simulated-access-token",
		TokenType:       "Bearer",
		IssuedTokenType: "issued_type",
	}, nil
}
