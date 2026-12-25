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

package state

import "seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"

// GetTaskState returns the common task definition, including tasks embedded in
// nested-machine states. Missing definitions and typed nils return nil.
func GetTaskState(definition statelang.State) *AbstractTaskState {
	switch s := definition.(type) {
	case *AbstractTaskState:
		return s
	case *ServiceTaskStateImpl:
		if s != nil {
			return s.AbstractTaskState
		}
	case *ScriptTaskStateImpl:
		if s != nil {
			return s.AbstractTaskState
		}
	case *SubStateMachineImpl:
		if s != nil && s.ServiceTaskStateImpl != nil {
			return s.AbstractTaskState
		}
	case *CompensateSubStateMachineStateImpl:
		if s != nil && s.ServiceTaskStateImpl != nil {
			return s.AbstractTaskState
		}
	}
	return nil
}
