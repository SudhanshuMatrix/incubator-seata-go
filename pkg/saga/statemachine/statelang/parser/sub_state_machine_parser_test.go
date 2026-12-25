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

package parser

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
)

func TestParseSubStateMachinePreservesNodeIdentity(t *testing.T) {
	definitions := map[string]string{
		"json": `{"Name":"Parent","StartState":"RunChild","States":{"RunChild":{"Type":"SubStateMachine","StateMachineName":"Child","Input":[{"amount":"$CEL{elContext['amount']}"}],"Output":{"answer":"$CEL{elContext['answer']}"},"Next":"Done"},"Done":{"Type":"Succeed"}}}`,
		"yaml": `Name: Parent
StartState: RunChild
States:
  RunChild:
    Type: SubStateMachine
    StateMachineName: Child
    Input:
      - amount: "$CEL{elContext['amount']}"
    Output:
      answer: "$CEL{elContext['answer']}"
    Next: Done
  Done:
    Type: Succeed
`,
	}
	for format, definition := range definitions {
		t.Run(format, func(t *testing.T) {
			machine, err := NewJSONStateMachineParser().Parse(definition)
			require.NoError(t, err)
			child, ok := machine.State("RunChild").(*state.SubStateMachineImpl)
			require.True(t, ok)
			require.Equal(t, "RunChild", child.Name())
			require.Equal(t, "Child", child.StateMachineName())
			require.Equal(t, constant.StateTypeSubStateMachine, child.Type())
			require.Equal(t, "Done", child.Next())
			require.Same(t, machine, child.StateMachine())
			compensation := child.CompensateStateImpl()
			require.NotNil(t, compensation)
			require.Equal(t, constant.StateTypeCompensateSubMachine, compensation.Type())
			require.True(t, compensation.ForCompensation())
			require.Same(t, machine, compensation.StateMachine())
			require.Equal(t, child.CompensateState(), compensation.Name())
			require.Nil(t, machine.State(compensation.Name()), "generated compensation is a temporary state")
			require.Equal(t, child.Input(), state.GetTaskState(compensation).Input())
			require.Nil(t, state.GetTaskState(compensation).Output(), "child compensation must not overwrite forward output mappings")

			reparsed, err := NewJSONStateMachineParser().Parse(definition)
			require.NoError(t, err)
			require.Equal(t, compensation.Name(), reparsed.State("RunChild").(*state.SubStateMachineImpl).CompensateState())
			child.Input()[0] = "changed"
			require.IsType(t, map[string]interface{}{}, state.GetTaskState(compensation).Input()[0], "forward and compensation mapping slices must be independent")
		})
	}
}

func TestParseSubStateMachineRejectsMalformedChildReference(t *testing.T) {
	for _, test := range []struct {
		name  string
		value interface{}
		omit  bool
	}{
		{"missing", nil, true},
		{"null", nil, false},
		{"wrong type", 12, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			definition := map[string]interface{}{"Type": constant.StateTypeSubStateMachine}
			if !test.omit {
				definition["StateMachineName"] = test.value
			}
			_, err := NewSubStateMachineParser().Parse("RunChild", definition)
			require.Error(t, err)
			require.Contains(t, err.Error(), "RunChild")
			require.Contains(t, err.Error(), "StateMachineName")
		})
	}
}

func TestParseSubStateMachineKeepsExplicitCompensation(t *testing.T) {
	definition := map[string]interface{}{
		"Name": "Parent", "StartState": "RunChild",
		"States": map[string]interface{}{
			"RunChild": map[string]interface{}{"Type": "SubStateMachine", "StateMachineName": "Child", "CompensateState": "Undo"},
			"Undo":     map[string]interface{}{"Type": "ServiceTask", "ServiceName": "service", "ServiceMethod": "Undo"},
		},
	}
	content, err := json.Marshal(definition)
	require.NoError(t, err)
	machine, err := NewJSONStateMachineParser().Parse(string(content))
	require.NoError(t, err)
	child := machine.State("RunChild").(*state.SubStateMachineImpl)
	require.Equal(t, "Undo", child.CompensateState())
	require.Nil(t, child.CompensateStateImpl())
	require.True(t, state.GetTaskState(machine.State("Undo")).ForCompensation())
}

func TestParseMissingExplicitCompensationDoesNotPanic(t *testing.T) {
	definition := `{"Name":"Parent","StartState":"RunChild","States":{"RunChild":{"Type":"SubStateMachine","StateMachineName":"Child","CompensateState":"Missing"}}}`
	require.NotPanics(t, func() {
		_, err := NewJSONStateMachineParser().Parse(definition)
		require.NoError(t, err)
	})
}

func TestParseSubStateMachinePreservesDesignerPlaceholder(t *testing.T) {
	for _, reference := range []string{"", " \t "} {
		definition, err := NewSubStateMachineParser().Parse("RunChild", map[string]interface{}{
			"Type": constant.StateTypeSubStateMachine, "StateMachineName": reference,
		})
		require.NoError(t, err)
		child := definition.(*state.SubStateMachineImpl)
		require.Equal(t, "RunChild", child.Name())
		require.Equal(t, reference, child.StateMachineName())
	}
}
