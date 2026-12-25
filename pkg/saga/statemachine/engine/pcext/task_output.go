/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package pcext

import (
	"fmt"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
)

// EvaluateTaskOutput evaluates and validates all output assignments before the
// caller publishes them. Runtime routing and durable replay use the same rules.
func EvaluateTaskOutput(cfg engine.StateMachineConfig, task *state.AbstractTaskState, params any) (values map[string]any, err error) {
	if task == nil || len(task.Output()) == 0 {
		return map[string]any{}, nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			values = nil
			err = fmt.Errorf("state [%s] output evaluation failed: %v", task.Name(), recovered)
		}
	}()
	if cfg == nil {
		return nil, fmt.Errorf("state machine config is required for output mapping")
	}
	values, err = CreateOutputParams(cfg, cfg.ExpressionResolver(), task, params)
	if err != nil {
		return nil, err
	}
	for name, value := range values {
		if evaluationError := outputValueError(value); evaluationError != nil {
			return nil, fmt.Errorf("state [%s] output [%s]: %w", task.Name(), name, evaluationError)
		}
	}
	return values, nil
}

func outputValueError(value any) error {
	switch v := value.(type) {
	case error:
		return v
	case map[string]any:
		for key, entry := range v {
			if err := outputValueError(entry); err != nil {
				return fmt.Errorf("[%s]: %w", key, err)
			}
		}
	case []any:
		for index, entry := range v {
			if err := outputValueError(entry); err != nil {
				return fmt.Errorf("[%d]: %w", index, err)
			}
		}
	}
	return nil
}
