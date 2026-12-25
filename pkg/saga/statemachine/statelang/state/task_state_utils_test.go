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

import (
	"testing"

	"github.com/stretchr/testify/require"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
)

func TestGetTaskState(t *testing.T) {
	service := NewServiceTaskStateImpl()
	script := NewScriptTaskStateImpl()
	child := NewSubStateMachineImpl()
	compensation := NewCompensateSubStateMachineStateImpl()
	abstract := NewAbstractTaskState()
	for _, test := range []struct {
		name       string
		definition statelang.State
		want       *AbstractTaskState
	}{
		{"service", service, service.AbstractTaskState},
		{"script", script, script.AbstractTaskState},
		{"nested", child, child.AbstractTaskState},
		{"nested compensation", compensation, compensation.AbstractTaskState},
		{"abstract", abstract, abstract},
		{"nil", nil, nil},
		{"base", statelang.NewBaseState(), nil},
		{"nil service", (*ServiceTaskStateImpl)(nil), nil},
		{"nil script", (*ScriptTaskStateImpl)(nil), nil},
		{"nil nested", (*SubStateMachineImpl)(nil), nil},
		{"nil nested compensation", (*CompensateSubStateMachineStateImpl)(nil), nil},
		{"nil abstract", (*AbstractTaskState)(nil), nil},
		{"missing service task", &SubStateMachineImpl{}, nil},
		{"missing compensation task", &CompensateSubStateMachineStateImpl{}, nil},
		{"missing abstract task", &ServiceTaskStateImpl{}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Same(t, test.want, GetTaskState(test.definition))
		})
	}
}

func TestNestedStateConstructorsAndMachineAssociation(t *testing.T) {
	for _, associateFirst := range []bool{false, true} {
		child := NewSubStateMachineImpl()
		compensation := NewCompensateSubStateMachineStateImpl()
		machine := statelang.NewStateMachineImpl()
		require.Equal(t, constant.StateTypeSubStateMachine, child.Type())
		require.Equal(t, constant.StateTypeCompensateSubMachine, compensation.Type())
		if associateFirst {
			child.SetStateMachine(machine)
			child.SetCompensateStateImpl(compensation)
		} else {
			child.SetCompensateStateImpl(compensation)
			child.SetStateMachine(machine)
		}
		require.Same(t, machine, child.StateMachine())
		require.Same(t, machine, compensation.StateMachine())
		child.SetStateMachine(nil)
		require.Nil(t, compensation.StateMachine())
	}
}
