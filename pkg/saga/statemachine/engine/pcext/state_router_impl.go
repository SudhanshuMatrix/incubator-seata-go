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
	"context"
	"fmt"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/exception"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
	sagaState "seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
	"seata.apache.org/seata-go/v2/pkg/util/collection"
	seataErrors "seata.apache.org/seata-go/v2/pkg/util/errors"
	"seata.apache.org/seata-go/v2/pkg/util/log"
)

type EndStateRouter struct {
}

func (e EndStateRouter) Route(ctx context.Context, processContext process_ctrl.ProcessContext, state statelang.State) (process_ctrl.Instruction, error) {
	// mark Fail end-state to influence final machine status decision
	if state != nil && state.Type() == constant.StateTypeFail {
		processContext.SetVariable(constant.VarNameFailEndStateFlag, true)
	}
	return nil, nil
}

type TaskStateRouter struct {
}

func (t TaskStateRouter) Route(ctx context.Context, pc process_ctrl.ProcessContext, state statelang.State) (process_ctrl.Instruction, error) {
	instruction, err := currentStateInstruction(pc)
	if err != nil {
		return nil, err
	}
	if state == nil {
		return nil, fmt.Errorf("current state is required for routing")
	}
	if instruction.End() {
		return nil, nil
	}
	if isLoop, _ := pc.GetVariable(constant.VarNameIsLoopState).(bool); isLoop {
		log.Infof("StateMachine[%s] Current State[%s] is in loop async condition, skip route processing.",
			instruction.StateMachineName(), instruction.StateName())
		return nil, nil
	}
	if err := mapTaskOutput(pc, state); err != nil {
		// The business operation has succeeded, so retain its SU status for
		// compensation. Mapping failure follows the task's error route instead
		// of leaving a running machine with partially published context.
		pc.SetVariable(constant.VarNameCurrentException, err)
		HandleException(pc, sagaState.GetTaskState(state), err)
	}

	if state.Type() == constant.StateTypeCompensationTrigger {
		machine, ok := pc.GetVariable(constant.VarNameStateMachineInst).(statelang.StateMachineInstance)
		if !ok || machine == nil {
			return nil, fmt.Errorf("state machine instance is required for compensation")
		}
		if ex, _ := pc.GetVariable(constant.VarNameCurrentException).(error); ex != nil {
			machine.SetException(ex)
		}
		pc.RemoveVariable(constant.VarNameCurrentException)
		pc.RemoveVariable(constant.VarNameNoCompensation)
		pc.SetVariable(constant.VarNameCurrentCompensateTriggerState, state)
		pc.SetVariable(constant.VarNameFirstCompensationStateStarted, false)
		holder := GetCurrentCompensationHolder(ctx, pc, true)
		// Build once on entering the trigger. Prebuilding on the preceding
		// exception route used to duplicate the same successful executions.
		holder.SetStateStackNeedCompensation(compensationStack(machine))
		machine.SetCompensationStatus(statelang.RU)
		return t.compensateRoute(ctx, pc, state)
	}
	if trigger, ok := pc.GetVariable(constant.VarNameCurrentCompensateTriggerState).(statelang.State); ok && trigger != nil {
		return t.compensateRoute(ctx, pc, trigger)
	}

	var next string
	if route, _ := pc.GetVariable(constant.VarNameCurrentExceptionRoute).(string); route != "" {
		next = route
		pc.RemoveVariable(constant.VarNameCurrentExceptionRoute)
	} else {
		if currentError, _ := pc.GetVariable(constant.VarNameCurrentException).(error); currentError != nil {
			return nil, EndStateMachine(ctx, pc)
		}
		next = state.Next()
	}
	if next == "" {
		if choice, _ := pc.GetVariable(constant.VarNameCurrentChoice).(string); choice != "" {
			next = choice
			pc.RemoveVariable(constant.VarNameCurrentChoice)
		}
	}
	if next == "" {
		return nil, nil
	}
	machine := state.StateMachine()
	if machine == nil {
		return nil, fmt.Errorf("state machine definition is required for routing")
	}
	nextState := machine.State(next)
	if nextState == nil {
		return nil, exception.NewEngineExecutionException(seataErrors.ObjectNotExists,
			"Next state["+next+"] is not exits", nil)
	}
	instruction.SetStateName(next)
	pc.SetInstruction(instruction)
	if GetLoopConfig(ctx, pc, nextState) != nil {
		instruction.SetTemporaryState(sagaState.NewLoopStartStateImpl())
	}
	return instruction, nil
}

func currentStateInstruction(pc process_ctrl.ProcessContext) (*StateInstruction, error) {
	switch v := pc.GetInstruction().(type) {
	case *StateInstruction:
		if v != nil {
			return v, nil
		}
	case StateInstruction:
		return &v, nil
	}
	return nil, exception.NewEngineExecutionException(seataErrors.ObjectNotExists, "instruction is not a state instruction", nil)
}

// mapTaskOutput uses this execution's output, rather than a context variable
// that may still contain the preceding task's result.
func mapTaskOutput(pc process_ctrl.ProcessContext, definition statelang.State) (err error) {
	task := sagaState.GetTaskState(definition)
	if task == nil || len(task.Output()) == 0 {
		return nil
	}
	instance, _ := pc.GetVariable(constant.VarNameStateInst).(statelang.StateInstance)
	if instance == nil || instance.Status() != statelang.SU {
		return nil
	}
	cfg, ok := pc.GetVariable(constant.VarNameStateMachineConfig).(engine.StateMachineConfig)
	if !ok || cfg == nil {
		return fmt.Errorf("state machine config is required for output mapping")
	}
	machine, ok := pc.GetVariable(constant.VarNameStateMachineInst).(statelang.StateMachineInstance)
	if !ok || machine == nil {
		return fmt.Errorf("state machine instance is required for output mapping")
	}
	values, err := EvaluateTaskOutput(cfg, task, instance.OutputParams())
	if err != nil {
		return err
	}
	contextVariables, _ := pc.GetVariable(constant.VarNameStateMachineContext).(map[string]interface{})
	if contextVariables == nil {
		contextVariables = make(map[string]interface{})
		pc.SetVariable(constant.VarNameStateMachineContext, contextVariables)
	}
	if machine.Context() == nil {
		machine.SetContext(make(map[string]interface{}))
	}
	for name, value := range values {
		machine.PutContext(name, value)
		contextVariables[name] = value
		pc.SetVariable(name, value)
	}
	return nil
}

// compensationStack selects the latest execution in each retry chain, excluding
// duplicate records and executions that have already been compensated. Pushing
// in execution order compensates the most recently completed task first.
func compensationStack(machine statelang.StateMachineInstance) *collection.Stack {
	stack := collection.NewStack()
	states := machine.StateList()
	byID := make(map[string]statelang.StateInstance)
	superseded := make(map[string]bool)
	compensated := make(map[string]bool)
	for _, instance := range states {
		if instance == nil {
			continue
		}
		if instance.ID() != "" {
			byID[instance.ID()] = instance
		}
		if instance.StateIDRetriedFor() != "" && instance.StateIDRetriedFor() != instance.ID() && !instance.IsForCompensation() {
			superseded[instance.StateIDRetriedFor()] = true
		}
		if instance.Status() == statelang.SU && instance.IsForCompensation() {
			compensated[instance.StateIDCompensatedFor()] = true
		}
	}
	seen := make(map[string]bool)
	var selected []statelang.StateInstance
	for i := len(states) - 1; i >= 0; i-- {
		instance := states[i]
		if instance == nil || instance.IsForCompensation() || instance.Status() != statelang.SU ||
			instance.CompensationStatus() == statelang.SU || superseded[instance.ID()] {
			continue
		}
		key := instance.ID()
		if key == "" {
			key = instance.Name()
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		alreadyCompensated := false
		visited := make(map[string]bool)
		for ancestor := instance; ancestor != nil && !visited[ancestor.ID()]; ancestor = byID[ancestor.StateIDRetriedFor()] {
			visited[ancestor.ID()] = true
			if compensated[ancestor.ID()] {
				alreadyCompensated = true
				break
			}
			if ancestor.StateIDRetriedFor() == "" {
				break
			}
		}
		if alreadyCompensated || machine.StateMachine() == nil {
			continue
		}
		task := sagaState.GetTaskState(machine.StateMachine().State(GetOriginStateName(instance)))
		if task != nil && task.CompensateState() != "" {
			selected = append(selected, instance)
		}
	}
	for i := len(selected) - 1; i >= 0; i-- {
		stack.Push(selected[i])
	}
	return stack
}

func (t *TaskStateRouter) compensateRoute(ctx context.Context, pc process_ctrl.ProcessContext,
	trigger statelang.State) (process_ctrl.Instruction, error) {
	started, _ := pc.GetVariable(constant.VarNameFirstCompensationStateStarted).(bool)
	if started {
		ex, _ := pc.GetVariable(constant.VarNameCurrentException).(error)
		instance, _ := pc.GetVariable(constant.VarNameStateInst).(statelang.StateInstance)
		if ex != nil || (instance != nil && instance.Status() != statelang.SU) {
			return nil, EndStateMachine(ctx, pc)
		}
	}
	instruction, err := currentStateInstruction(pc)
	if err != nil {
		return nil, err
	}
	holder := GetCurrentCompensationHolder(ctx, pc, true)
	stack := holder.StateStackNeedCompensation()
	if stack != nil && !stack.Empty() {
		forward, ok := stack.Pop().(statelang.StateInstance)
		if !ok || forward == nil {
			return nil, fmt.Errorf("invalid compensation stack entry")
		}
		machine, _ := pc.GetVariable(constant.VarNameStateMachine).(statelang.StateMachine)
		if machine == nil {
			return nil, fmt.Errorf("state machine is required for compensation")
		}
		definition := machine.State(GetOriginStateName(forward))
		task := sagaState.GetTaskState(definition)
		if task == nil {
			return nil, fmt.Errorf("task [%s] is required for compensation", forward.Name())
		}
		compensateState := machine.State(task.CompensateState())
		if child, ok := definition.(*sagaState.SubStateMachineImpl); compensateState == nil && ok {
			compensateState = child.CompensateStateImpl()
			instruction.SetTemporaryState(compensateState)
		}
		if compensateState == nil {
			return nil, fmt.Errorf("compensation state [%s] does not exist", task.CompensateState())
		}
		instruction.SetStateName(compensateState.Name())
		holder.AddToBeCompensatedState(compensateState.Name(), forward)
		pc.SetVariable(constant.VarNameFirstCompensationStateStarted, true)
		pc.SetVariable("_compensate_for_state_id_", forward.ID())
		if compensateState.Type() == constant.StateTypeCompensateSubMachine {
			original, err := originalForwardState(pc, forward)
			if err != nil {
				return nil, err
			}
			pc.SetVariable(compensateState.Name()+constant.VarNameSubMachineParentId, GenerateParentId(original))
		}
		pc.SetInstruction(instruction)
		return instruction, nil
	}

	pc.RemoveVariable(constant.VarNameCurrentCompensateTriggerState)
	if !started {
		pc.SetVariable(constant.VarNameNoCompensation, true)
	}
	if trigger.Next() == "" {
		return nil, EndStateMachine(ctx, pc)
	}
	instruction.SetStateName(trigger.Next())
	instruction.SetTemporaryState(nil)
	pc.SetInstruction(instruction)
	return instruction, nil
}

// A successful retry reuses its original child. Its compensation must use the
// original parent ID as well, including after the parent has been reloaded.
func originalForwardState(pc process_ctrl.ProcessContext, instance statelang.StateInstance) (statelang.StateInstance, error) {
	machine, _ := pc.GetVariable(constant.VarNameStateMachineInst).(statelang.StateMachineInstance)
	cfg, _ := pc.GetVariable(constant.VarNameStateMachineConfig).(engine.StateMachineConfig)
	seen := make(map[string]bool)
	for instance.StateIDRetriedFor() != "" {
		// Update persistence mode retains the canonical execution ID. Its
		// self-link denotes a retry rather than a cyclic historical chain.
		if instance.StateIDRetriedFor() == instance.ID() {
			break
		}
		if seen[instance.ID()] {
			return nil, fmt.Errorf("cyclic retry chain for state [%s]", instance.ID())
		}
		seen[instance.ID()] = true
		previousID := instance.StateIDRetriedFor()
		var previous statelang.StateInstance
		if machine != nil {
			previous = machine.State(previousID)
		}
		if previous == nil && cfg != nil && cfg.StateLogStore() != nil {
			var err error
			previous, err = cfg.StateLogStore().GetStateInstance(previousID, instance.MachineInstanceID())
			if err != nil {
				return nil, err
			}
		}
		if previous == nil {
			return nil, fmt.Errorf("retried state [%s] does not exist", previousID)
		}
		instance = previous
	}
	return instance, nil
}
