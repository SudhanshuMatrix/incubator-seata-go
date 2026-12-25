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

package pcext_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/config"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/pcext"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
)

type nestedRoutingFixture struct {
	machine  *statelang.StateMachineImpl
	instance *statelang.StateMachineInstanceImpl
	pc       process_ctrl.ProcessContext
	trigger  *state.CompensationTriggerStateImpl
	router   pcext.TaskStateRouter
}

func newNestedRoutingFixture(t *testing.T) *nestedRoutingFixture {
	t.Helper()
	cfg, err := config.NewDefaultStateMachineConfig(config.WithEnableAsync(false), config.WithStateMachineResources(nil))
	require.NoError(t, err)
	machine := statelang.NewStateMachineImpl()
	machine.SetName("NestedRouting")
	instance := statelang.NewStateMachineInstanceImpl()
	instance.SetID("parent-instance")
	instance.SetStateMachine(machine)
	instance.SetContext(map[string]interface{}{})
	instance.SetStatus(statelang.RU)
	pc := process_ctrl.NewProcessContextImpl()
	pc.SetInstruction(pcext.NewStateInstruction(machine.Name(), "tenant"))
	pc.SetVariable(constant.VarNameStateMachineInst, instance)
	pc.SetVariable(constant.VarNameStateMachine, machine)
	pc.SetVariable(constant.VarNameStateMachineConfig, cfg)
	pc.SetVariable(constant.VarNameStateMachineContext, instance.Context())
	pc.SetVariable(constant.VarNameOperationName, constant.OperationNameCompensate)
	trigger := state.NewCompensationTriggerStateImpl()
	trigger.SetName("Recover")
	trigger.SetNext("Done")
	trigger.SetStateMachine(machine)
	machine.States()[trigger.Name()] = trigger
	done := state.NewSucceedEndStateImpl()
	done.SetName("Done")
	done.SetStateMachine(machine)
	machine.States()[done.Name()] = done
	return &nestedRoutingFixture{machine: machine, instance: instance, pc: pc, trigger: trigger}
}

func (f *nestedRoutingFixture) child(name string) *state.SubStateMachineImpl {
	child := state.NewSubStateMachineImpl()
	child.SetName(name)
	child.SetStateMachineName(name + "Machine")
	child.SetNext("Done")
	compensation := state.NewCompensateSubStateMachineStateImpl()
	compensation.SetName("undo" + name)
	compensation.SetForCompensation(true)
	child.SetCompensateStateImpl(compensation)
	child.SetCompensateState(compensation.Name())
	child.SetStateMachine(f.machine)
	f.machine.States()[name] = child
	return child
}

func (f *nestedRoutingFixture) executed(definition statelang.State, id string, status statelang.ExecutionStatus) *statelang.StateInstanceImpl {
	instance := statelang.NewStateInstanceImpl()
	instance.SetID(id)
	instance.SetName(definition.Name())
	instance.SetType(definition.Type())
	instance.SetMachineInstanceID(f.instance.ID())
	instance.SetStatus(status)
	f.instance.PutState(id, instance)
	return instance
}

func (f *nestedRoutingFixture) completeCompensation(t *testing.T, instruction *pcext.StateInstruction, originalID string) {
	t.Helper()
	definition := instruction.TemporaryState()
	require.NotNil(t, definition)
	instance := f.executed(definition, "comp-"+originalID, statelang.SU)
	instance.SetStateIDCompensatedFor(originalID)
	f.pc.SetVariable(constant.VarNameStateInst, instance)
	// The process router consumes temporary states before calling TaskStateRouter.
	instruction.SetTemporaryState(nil)
	_, err := f.router.Route(context.Background(), f.pc, definition)
	require.NoError(t, err)
}

func TestNestedCompensationBuildsOneReverseOrderedStack(t *testing.T) {
	f := newNestedRoutingFixture(t)
	first := f.child("First")
	second := f.child("Second")
	firstInstance := f.executed(first, "first", statelang.SU)
	secondInstance := f.executed(second, "second", statelang.SU)
	// The persistence path may expose the same execution under name and ID keys.
	f.instance.PutState(secondInstance.ID(), secondInstance)
	failed := state.NewServiceTaskStateImpl()
	failed.SetName("Failed")
	failed.SetStateMachine(f.machine)
	failed.SetNext(f.trigger.Name())
	f.machine.States()[failed.Name()] = failed
	f.pc.SetVariable(constant.VarNameCurrentException, errors.New("later task failed"))
	f.pc.SetVariable(constant.VarNameCurrentExceptionRoute, f.trigger.Name())
	_, err := f.router.Route(context.Background(), f.pc, failed)
	require.NoError(t, err)
	holder := pcext.GetCurrentCompensationHolder(context.Background(), f.pc, true)
	require.True(t, holder.StateStackNeedCompensation().Empty(), "exception routing must not prebuild a second stack")

	next, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	instruction := next.(*pcext.StateInstruction)
	require.Equal(t, second.CompensateState(), instruction.StateName())
	require.Equal(t, "second", f.pc.GetVariable("_compensate_for_state_id_"))
	require.Equal(t, pcext.GenerateParentId(secondInstance), f.pc.GetVariable(second.CompensateState()+constant.VarNameSubMachineParentId))
	require.Equal(t, 1, holder.StateStackNeedCompensation().Len())
	require.Same(t, f.machine, instruction.TemporaryState().StateMachine())
	require.Nil(t, f.pc.GetVariable(constant.VarNameCurrentException))

	f.completeCompensation(t, instruction, "second")
	require.Equal(t, first.CompensateState(), instruction.StateName())
	require.Equal(t, pcext.GenerateParentId(firstInstance), f.pc.GetVariable(first.CompensateState()+constant.VarNameSubMachineParentId))
	f.completeCompensation(t, instruction, "first")
	require.Equal(t, "Done", instruction.StateName())
	require.True(t, holder.StateStackNeedCompensation().Empty())
	require.Nil(t, f.pc.GetVariable(constant.VarNameCurrentCompensateTriggerState))
	require.False(t, f.pc.HasVariable(constant.VarNameNoCompensation), "completed compensation is not an empty compensation path")
}

func TestNestedCompensationUsesOriginalChildAcrossRetryChain(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	original := f.executed(child, "original", statelang.FA)
	retry := f.executed(child, "retry", statelang.FA)
	retry.SetStateIDRetriedFor(original.ID())
	latest := f.executed(child, "latest", statelang.SU)
	latest.SetStateIDRetriedFor(retry.ID())
	next, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	instruction := next.(*pcext.StateInstruction)
	require.Equal(t, child.CompensateState(), instruction.StateName())
	require.Equal(t, latest.ID(), f.pc.GetVariable("_compensate_for_state_id_"))
	require.Equal(t, pcext.GenerateParentId(original), f.pc.GetVariable(child.CompensateState()+constant.VarNameSubMachineParentId))
	require.True(t, pcext.GetCurrentCompensationHolder(context.Background(), f.pc, true).StateStackNeedCompensation().Empty())
}

func TestNestedCompensationSkipsAlreadyCompensatedRetryLineage(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	original := f.executed(child, "original", statelang.SU)
	retry := f.executed(child, "retry", statelang.SU)
	retry.SetStateIDRetriedFor(original.ID())
	compensation := f.executed(child.CompensateStateImpl(), "compensated", statelang.SU)
	compensation.SetStateIDCompensatedFor(original.ID())
	next, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	require.Equal(t, "Done", next.(*pcext.StateInstruction).StateName())
	require.Nil(t, f.pc.GetVariable("_compensate_for_state_id_"))
	require.True(t, f.pc.GetVariable(constant.VarNameNoCompensation).(bool))
}

func TestNestedCompensationDoesNotSkipFailedCompensation(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	original := f.executed(child, "original", statelang.SU)
	compensation := f.executed(child.CompensateStateImpl(), "failed-compensation", statelang.FA)
	compensation.SetStateIDCompensatedFor(original.ID())
	next, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	require.Equal(t, child.CompensateState(), next.(*pcext.StateInstruction).StateName())
}

func TestNestedCompensationReportsMissingRetryAncestor(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	retry := f.executed(child, "retry", statelang.SU)
	retry.SetStateIDRetriedFor("missing")
	_, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.ErrorContains(t, err, "retried state [missing]")
}

func TestNestedCompensationHonorsExplicitServiceCompensation(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	custom := state.NewServiceTaskStateImpl()
	custom.SetName("CustomUndo")
	custom.SetStateMachine(f.machine)
	f.machine.States()[custom.Name()] = custom
	child.SetCompensateState(custom.Name())
	child.SetCompensateStateImpl(nil)
	f.executed(child, "child", statelang.SU)
	next, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	instruction := next.(*pcext.StateInstruction)
	require.Equal(t, custom.Name(), instruction.StateName())
	require.Nil(t, instruction.TemporaryState())
	require.False(t, f.pc.HasVariable(custom.Name()+constant.VarNameSubMachineParentId))
}

func TestNestedOutputMappingUsesCurrentExecution(t *testing.T) {
	for _, status := range []statelang.ExecutionStatus{statelang.SU, statelang.FA} {
		t.Run(string(status), func(t *testing.T) {
			f := newNestedRoutingFixture(t)
			child := f.child("Child")
			child.SetOutput(map[string]interface{}{"answer": "$CEL{elContext['answer']}"})
			instance := f.executed(child, "child", status)
			instance.SetOutputParams(map[string]interface{}{"answer": int64(42)})
			f.pc.SetVariable(constant.VarNameStateInst, instance)
			f.pc.SetVariable(constant.VarNameOutputParams, map[string]interface{}{"answer": int64(-1)})
			_, err := f.router.Route(context.Background(), f.pc, child)
			require.NoError(t, err)
			if status == statelang.SU {
				require.Equal(t, int64(42), f.instance.Context()["answer"])
				require.Equal(t, int64(42), f.pc.GetVariable("answer"))
				require.Equal(t, int64(42), f.pc.GetVariable(constant.VarNameStateMachineContext).(map[string]interface{})["answer"])
			} else {
				require.NotContains(t, f.instance.Context(), "answer")
				require.False(t, f.pc.HasVariable("answer"))
			}
		})
	}
}

func TestNestedOutputMappingReturnsEvaluationFailureWithoutPartialAssignments(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	child.SetOutput(map[string]interface{}{"valid": int64(3), "invalid": "$CEL{elContext['missing']}"})
	instance := f.executed(child, "child", statelang.SU)
	instance.SetOutputParams(map[string]interface{}{})
	f.pc.SetVariable(constant.VarNameStateInst, instance)
	next, err := f.router.Route(context.Background(), f.pc, child)
	require.NoError(t, err)
	require.Nil(t, next)
	require.ErrorContains(t, f.instance.Exception(), "output [invalid]")
	require.NotContains(t, f.instance.Context(), "valid")
	require.Equal(t, statelang.SU, instance.Status(), "business success must remain eligible for compensation")
	require.False(t, f.instance.IsRunning())
	require.True(t, f.pc.GetInstruction().(*pcext.StateInstruction).End())
}

func TestNestedUnhandledFailureStopsBeforeNextState(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	instance := f.executed(child, "child", statelang.FA)
	failure := errors.New("child failed")
	instance.SetError(failure)
	f.pc.SetVariable(constant.VarNameStateInst, instance)
	f.pc.SetVariable(constant.VarNameCurrentException, failure)
	f.pc.SetVariable(constant.VarNameIsExceptionNotCatch, true)
	next, err := f.router.Route(context.Background(), f.pc, child)
	require.NoError(t, err)
	require.Nil(t, next)
	require.True(t, f.pc.GetInstruction().(*pcext.StateInstruction).End())
	require.Same(t, failure, f.instance.Exception())
	require.False(t, f.instance.IsRunning())
}

func TestNestedFailureKeepsCatchRoute(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	f.executed(child, "child", statelang.FA)
	f.pc.SetVariable(constant.VarNameCurrentException, errors.New("child failed"))
	f.pc.SetVariable(constant.VarNameCurrentExceptionRoute, f.trigger.Name())
	next, err := f.router.Route(context.Background(), f.pc, child)
	require.NoError(t, err)
	require.Equal(t, f.trigger.Name(), next.(*pcext.StateInstruction).StateName())
	require.False(t, next.(*pcext.StateInstruction).End())
}

// A routing failure must escape the process router instead of being converted
// into a normal successful end, including output-evaluation failures.
type failedNestedStateRouter struct{ failure error }

func (r failedNestedStateRouter) Route(context.Context, process_ctrl.ProcessContext, statelang.State) (process_ctrl.Instruction, error) {
	return nil, r.failure
}

func TestStateMachineProcessRouterReturnsNestedRoutingFailure(t *testing.T) {
	pc := process_ctrl.NewProcessContextImpl()
	instruction := pcext.NewStateInstruction("Parent", "tenant")
	instruction.SetTemporaryState(state.NewSubStateMachineImpl())
	pc.SetInstruction(instruction)
	failure := errors.New("nested output failed")
	router := &pcext.StateMachineProcessRouter{}
	router.SetStateRouters(map[string]process_ctrl.StateRouter{
		constant.StateTypeSubStateMachine: failedNestedStateRouter{failure: failure},
	})
	next, err := router.Route(context.Background(), pc)
	require.Nil(t, next)
	require.ErrorIs(t, err, failure)
	require.False(t, instruction.End(), "routing errors must not be converted into successful ends")
}

func TestEndStateMachineUsesLatestCompensationAttempt(t *testing.T) {
	for _, test := range []struct {
		name         string
		statuses     []statelang.ExecutionStatus
		otherFailure bool
		want         statelang.ExecutionStatus
	}{
		{"retry succeeds", []statelang.ExecutionStatus{statelang.FA, statelang.SU}, false, statelang.SU},
		{"latest failure", []statelang.ExecutionStatus{statelang.SU, statelang.FA}, false, statelang.UN},
		{"unknown retry", []statelang.ExecutionStatus{statelang.FA, statelang.UN}, false, statelang.UN},
		{"other unresolved compensation", []statelang.ExecutionStatus{statelang.FA, statelang.SU}, true, statelang.UN},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newNestedRoutingFixture(t)
			child := f.child("Child")
			original := f.executed(child, "original", statelang.SU)
			for i, status := range test.statuses {
				attempt := f.executed(child.CompensateStateImpl(), fmt.Sprintf("compensation-%d", i), status)
				attempt.SetStateIDCompensatedFor(original.ID())
			}
			if test.otherFailure {
				other := f.child("Other")
				forward := f.executed(other, "other-forward", statelang.SU)
				attempt := f.executed(other.CompensateStateImpl(), "other-compensation", statelang.FA)
				attempt.SetStateIDCompensatedFor(forward.ID())
			}
			f.instance.SetCompensationStatus(statelang.RU)
			require.NoError(t, pcext.EndStateMachine(context.Background(), f.pc))
			require.Equal(t, test.want, f.instance.CompensationStatus())
		})
	}
}

func TestNestedOutputMappingFailureFollowsCatchAndCompensatesSuccessfulTask(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	child.SetOutput(map[string]interface{}{"invalid": "$CEL{elContext['missing']}"})
	catch := &state.ExceptionMatchImpl{}
	catch.SetExceptions([]string{"output [invalid]"})
	catch.SetNext(f.trigger.Name())
	child.SetCatches([]state.ExceptionMatch{catch})
	instance := f.executed(child, "child", statelang.SU)
	instance.SetOutputParams(map[string]interface{}{})
	f.pc.SetVariable(constant.VarNameStateInst, instance)
	next, err := f.router.Route(context.Background(), f.pc, child)
	require.NoError(t, err)
	instruction := next.(*pcext.StateInstruction)
	require.Equal(t, f.trigger.Name(), instruction.StateName())
	require.False(t, instruction.End())
	require.Equal(t, statelang.SU, instance.Status())

	// The failed mapping must not make the successful business operation
	// disappear from the compensation stack.
	next, err = f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	require.Equal(t, child.CompensateState(), next.(*pcext.StateInstruction).StateName())
	f.completeCompensation(t, instruction, instance.ID())
	require.Equal(t, "Done", instruction.StateName())
	done := f.machine.State("Done")
	_, err = (&pcext.EndStateRouter{}).Route(context.Background(), f.pc, done)
	require.NoError(t, err)
	require.NoError(t, pcext.EndStateMachine(context.Background(), f.pc))
	require.False(t, f.instance.IsRunning())
	require.Equal(t, statelang.SU, f.instance.CompensationStatus())
	require.ErrorContains(t, f.instance.Exception(), "output [invalid]")
}

func TestNestedCompensationRetainsCanonicalUpdateModeRetry(t *testing.T) {
	f := newNestedRoutingFixture(t)
	child := f.child("Child")
	original := f.executed(child, "canonical", statelang.FA)
	latest := f.executed(child, "canonical", statelang.SU)
	latest.SetStateIDRetriedFor(original.ID())
	require.Len(t, f.instance.StateList(), 1, "update mode replaces the original execution")

	next, err := f.router.Route(context.Background(), f.pc, f.trigger)
	require.NoError(t, err)
	instruction := next.(*pcext.StateInstruction)
	require.Equal(t, child.CompensateState(), instruction.StateName())
	require.Equal(t, "canonical", f.pc.GetVariable("_compensate_for_state_id_"))
	require.Equal(t, pcext.GenerateParentId(latest), f.pc.GetVariable(child.CompensateState()+constant.VarNameSubMachineParentId))
	require.Equal(t, "canonical", latest.StateIDRetriedFor(), "retain the retry marker for child recovery")
	f.completeCompensation(t, instruction, latest.ID())
	require.Equal(t, "Done", instruction.StateName())
}

type panickingTaskOutput struct{}

func (panickingTaskOutput) Value(any) any            { panic("expression panicked") }
func (panickingTaskOutput) SetValue(any, any)        {}
func (panickingTaskOutput) ExpressionString() string { return "panicking expression" }

func TestEvaluateTaskOutputRecoversPanicAndRejectsNestedErrors(t *testing.T) {
	for _, test := range []struct {
		name       string
		expression any
		want       string
	}{
		{"panic", panickingTaskOutput{}, "expression panicked"},
		{"map error", map[string]any{"nested": errors.New("nested evaluation failed")}, "nested evaluation failed"},
		{"list error", []any{errors.New("list evaluation failed")}, "list evaluation failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newNestedRoutingFixture(t)
			child := f.child("Child")
			child.SetOutput(map[string]any{"result": "cached expression"})
			child.SetOutputExpressions(map[string]any{"result": test.expression})
			cfg := f.pc.GetVariable(constant.VarNameStateMachineConfig).(*config.DefaultStateMachineConfig)
			values, err := pcext.EvaluateTaskOutput(cfg, child.AbstractTaskState, nil)
			require.Nil(t, values)
			require.ErrorContains(t, err, test.want)
			require.Empty(t, f.instance.Context(), "evaluation must not publish context")
		})
	}
}
