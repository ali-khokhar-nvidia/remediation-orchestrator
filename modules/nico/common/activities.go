// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package common

import (
	"fmt"
	"reflect"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// NewActivityFunctionForStarlark preserves concrete generated types for argument
// binding and documentation while leaving protocol validation to execute.
func NewActivityFunctionForStarlark[Request, Response any](
	name string,
	requestPrototype Request,
	responsePrototype Response,
	execute func(workflow.Context, Request, string, starvalue.Value) (Response, error),
) any {
	requestType := reflect.TypeOf(requestPrototype)
	responseType := reflect.TypeOf(responsePrototype)
	functionType := reflect.FuncOf(
		[]reflect.Type{
			reflect.TypeFor[workflow.Context](),
			requestType,
			reflect.TypeFor[string](),
			reflect.TypeFor[starvalue.Value](),
		},
		[]reflect.Type{responseType, reflect.TypeFor[error]()},
		false,
	)

	return reflect.MakeFunc(functionType, func(args []reflect.Value) []reflect.Value {
		responseValue := reflect.Zero(responseType)
		errorValue := reflect.Zero(reflect.TypeFor[error]())
		if args[1].IsNil() {
			return []reflect.Value{
				responseValue,
				reflect.ValueOf(fmt.Errorf("%s: request cannot be None", name)),
			}
		}

		response, err := execute(
			args[0].Interface().(workflow.Context),
			args[1].Interface().(Request),
			args[2].String(),
			args[3].Interface().(starvalue.Value),
		)
		if err != nil {
			errorValue = reflect.ValueOf(err)
		} else {
			responseValue = reflect.ValueOf(response)
		}

		return []reflect.Value{responseValue, errorValue}
	}).Interface()
}
