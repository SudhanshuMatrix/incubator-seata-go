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

package handlers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/pcext"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
)

// SubStateMachineHandler waits for a child before routing its parent. Even an
// asynchronous parent uses synchronous child APIs, keeping the outer callback
// and execution lifetime attached to the whole hierarchy.
type SubStateMachineHandler struct {
	interceptors []pcext.StateHandlerInterceptor
	compensate   bool
}

func NewSubStateMachineHandler() *SubStateMachineHandler {
	return &SubStateMachineHandler{}
}

func NewCompensateSubMachineHandler() *SubStateMachineHandler {
	return &SubStateMachineHandler{compensate: true}
}

func (s *SubStateMachineHandler) State() string {
	if s.compensate {
		return constant.StateTypeCompensateSubMachine
	}
	return constant.StateTypeSubStateMachine
}

func (s *SubStateMachineHandler) StateHandlerInterceptorList() []pcext.StateHandlerInterceptor {
	return s.interceptors
}

func (s *SubStateMachineHandler) RegistryStateHandlerInterceptor(interceptor pcext.StateHandlerInterceptor) {
	s.interceptors = append(s.interceptors, interceptor)
}

func (s *SubStateMachineHandler) Process(ctx context.Context, pc process_ctrl.ProcessContext) error {
	var instruction *pcext.StateInstruction
	switch v := pc.GetInstruction().(type) {
	case *pcext.StateInstruction:
		instruction = v
	case pcext.StateInstruction:
		instruction = &v
	default:
		return errors.New("invalid state instruction from processContext")
	}
	if instruction == nil {
		return errors.New("invalid nil state instruction from processContext")
	}
	definition, err := instruction.GetState(pc)
	if err != nil {
		return err
	}
	task := state.GetTaskState(definition)
	if task == nil || definition.Type() != s.State() {
		return fmt.Errorf("invalid %s state from instruction", s.State())
	}
	instance, ok := pc.GetVariable(constant.VarNameStateInst).(statelang.StateInstance)
	if !ok || instance == nil {
		return errors.New("invalid state instance type from processContext")
	}
	parent, ok := pc.GetVariable(constant.VarNameStateMachineInst).(statelang.StateMachineInstance)
	if !ok || parent == nil {
		return errors.New("invalid state machine instance type from processContext")
	}
	cfg, ok := pc.GetVariable(constant.VarNameStateMachineConfig).(engine.StateMachineConfig)
	if !ok || cfg == nil {
		return errors.New("invalid stateMachineConfig type from processContext")
	}
	now := time.Now()
	instance.SetStartedTime(now)
	instance.SetUpdatedTime(now)
	instance.SetStatus(statelang.RU)
	instance.SetStateMachineInstance(parent)
	if setter, ok := instance.(interface{ SetMachineInstanceID(string) }); ok {
		setter.SetMachineInstanceID(parent.ID())
	}
	if instance.ID() == "" {
		if cfg.SeqGenerator() == nil {
			return errors.New("nested state requires a sequence generator")
		}
		instance.SetID(cfg.SeqGenerator().GenerateId(constant.SeqEntityStateInst, ""))
	}
	started := false
	finish := func(result any, cause error) error {
		if result != nil {
			instance.SetOutputParams(result)
			pc.SetVariable(constant.VarNameOutputParams, result)
		}
		instance.SetStatus(statelang.SU)
		if cause != nil {
			instance.SetStatus(statelang.FA)
		}
		instance.SetError(cause)
		instance.SetEndTime(time.Now())
		instance.SetUpdatedTime(instance.EndTime())
		if logStore := cfg.StateLogStore(); started && logStore != nil {
			if finishErr := logStore.RecordStateFinished(ctx, instance, pc); finishErr != nil {
				cause = errors.Join(cause, fmt.Errorf("record nested state finished: %w", finishErr))
				instance.SetStatus(statelang.FA)
				instance.SetError(cause)
			}
		}
		if cause != nil {
			pc.SetVariable(constant.VarNameCurrentException, cause)
			pcext.HandleException(pc, task, cause)
		}
		return nil
	}
	rawInput := pc.GetVariable(constant.VarNameInputParams)
	params, inputErr := subMachineInput(rawInput)
	instance.SetInputParams(rawInput)
	// Retain the failed attempt even when persisting its start fails, so the
	// parent cannot skip this state during recovery. PutState also rekeys the
	// same attempt if persistence assigns a different ID below.
	if parent.State(instance.ID()) != instance {
		parent.PutState(instance.ID(), instance)
	}
	if logStore := cfg.StateLogStore(); logStore != nil {
		if err := logStore.RecordStateStarted(ctx, instance, pc); err != nil {
			return finish(nil, fmt.Errorf("record nested state started: %w", err))
		}
	}
	started = true
	// A store may replace the generated ID with a branch ID.
	if parent.State(instance.ID()) != instance {
		parent.PutState(instance.ID(), instance)
	}
	if inputErr != nil {
		return finish(nil, inputErr)
	}
	if err := ctx.Err(); err != nil {
		return finish(nil, err)
	}
	machineEngine, ok := pc.GetVariable(constant.VarNameStateMachineEngine).(engine.StateMachineEngine)
	if !ok || machineEngine == nil {
		return finish(nil, errors.New("invalid stateMachineEngine type from processContext"))
	}
	var child statelang.StateMachineInstance
	if s.compensate {
		child, err = s.compensateChild(ctx, pc, machineEngine, cfg, parent, instance, params)
	} else {
		sub, ok := definition.(state.SubStateMachine)
		if !ok || sub.StateMachineName() == "" {
			return finish(nil, errors.New("sub state machine name is required"))
		}
		child, err = s.executeChild(ctx, pc, machineEngine, cfg, parent, instance, sub.StateMachineName(), params)
	}
	if child != nil && err == nil {
		status := child.Status()
		if s.compensate {
			status = child.CompensationStatus()
		}
		if status != statelang.SU {
			err = child.Exception()
			if err == nil {
				err = fmt.Errorf("nested state machine[%s] finished with status[%s]", child.ID(), status)
			}
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		err = errors.Join(err, ctxErr)
	}
	if child == nil {
		if err == nil {
			err = errors.New("nested state machine returned no instance")
		}
		return finish(nil, err)
	}
	return finish(child.EndParams(), err)
}

// Copy before adding the reserved parent link, which Start consumes.
func subMachineInput(raw any) (map[string]any, error) {
	params := make(map[string]any)
	if raw == nil {
		return params, nil
	}
	input, ok := raw.([]any)
	if !ok || len(input) > 1 {
		return nil, errors.New("sub state machine input must be zero or one map argument")
	}
	if len(input) == 0 {
		return params, nil
	}
	values, ok := input[0].(map[string]any)
	if !ok {
		return nil, errors.New("sub state machine input argument must be map[string]any")
	}
	for key, value := range values {
		params[key] = value
	}
	return params, nil
}

func findChild(ctx context.Context, machineEngine engine.StateMachineEngine, cfg engine.StateMachineConfig, parentID string) (statelang.StateMachineInstance, error) {
	var children []statelang.StateMachineInstance
	var err error
	if finder, ok := machineEngine.(engine.NestedStateMachineEngine); ok {
		children, err = finder.GetStateMachineInstancesByParentID(ctx, parentID)
	} else if cfg.StateLogStore() != nil {
		children, err = cfg.StateLogStore().GetStateMachineInstanceByParentId(parentID)
	} else {
		return nil, errors.New("nested recovery requires child lookup support or a state log store")
	}
	if err != nil {
		return nil, err
	}
	if len(children) == 0 {
		return nil, nil
	}
	if len(children) != 1 || children[0] == nil {
		return nil, fmt.Errorf("expected one child state machine for parent[%s], found %d", parentID, len(children))
	}
	return children[0], nil
}

func originalNestedState(cfg engine.StateMachineConfig, parent statelang.StateMachineInstance, current statelang.StateInstance) (statelang.StateInstance, error) {
	seen := make(map[string]bool)
	for current.StateIDRetriedFor() != "" {
		previousID := current.StateIDRetriedFor()
		// Update persistence mode reuses the canonical state's ID while
		// retaining a nonempty retry link to distinguish Forward from Start.
		if previousID == current.ID() {
			break
		}
		if seen[previousID] {
			return nil, errors.New("cycle in nested state retry links")
		}
		seen[previousID] = true
		previous, err := findNestedState(cfg, parent, previousID)
		if err != nil {
			return nil, err
		}
		current = previous
	}
	return current, nil
}

func findNestedState(cfg engine.StateMachineConfig, parent statelang.StateMachineInstance, id string) (statelang.StateInstance, error) {
	previous := parent.State(id)
	if previous == nil && cfg.StateLogStore() != nil {
		var err error
		previous, err = cfg.StateLogStore().GetStateInstance(id, parent.ID())
		if err != nil {
			return nil, err
		}
	}
	if previous == nil {
		return nil, fmt.Errorf("original nested state[%s] does not exist", id)
	}
	return previous, nil
}

func (s *SubStateMachineHandler) executeChild(ctx context.Context, pc process_ctrl.ProcessContext, machineEngine engine.StateMachineEngine,
	cfg engine.StateMachineConfig, parent statelang.StateMachineInstance, current statelang.StateInstance, name string, params map[string]any) (statelang.StateMachineInstance, error) {
	original, err := originalNestedState(cfg, parent, current)
	if err != nil {
		return nil, err
	}
	parentID := pcext.GenerateParentId(original)
	pc.SetVariable(current.Name()+constant.VarNameSubMachineParentId, parentID)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if current.StateIDRetriedFor() != "" {
		child, err := findChild(ctx, machineEngine, cfg, parentID)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if child != nil {
			return machineEngine.Forward(ctx, child.ID(), params)
		}
		// The original Start may have failed before creating its child. A
		// successful empty lookup permits creating it with the same parent link.
	}
	params[constant.VarNameParentId] = parentID
	return machineEngine.Start(ctx, name, parent.TenantID(), params)
}

func (s *SubStateMachineHandler) compensateChild(ctx context.Context, pc process_ctrl.ProcessContext, machineEngine engine.StateMachineEngine,
	cfg engine.StateMachineConfig, parent statelang.StateMachineInstance, current statelang.StateInstance, params map[string]any) (statelang.StateMachineInstance, error) {
	parentID, _ := pc.GetVariable(current.Name() + constant.VarNameSubMachineParentId).(string)
	if current.StateIDCompensatedFor() != "" {
		forward, err := findNestedState(cfg, parent, current.StateIDCompensatedFor())
		if err != nil {
			return nil, err
		}
		original, err := originalNestedState(cfg, parent, forward)
		if err != nil {
			return nil, err
		}
		parentID = pcext.GenerateParentId(original)
	}
	if parentID == "" {
		return nil, errors.New("sub state machine parentId is required for compensation")
	}
	child, err := findChild(ctx, machineEngine, cfg, parentID)
	if err != nil {
		return nil, err
	}
	if child == nil {
		return nil, fmt.Errorf("expected one child state machine for parent[%s], found 0", parentID)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	compensated, err := machineEngine.Compensate(ctx, child.ID(), params)
	if err == nil && compensated != nil && current.StateIDCompensatedFor() != "" {
		if forward := parent.State(current.StateIDCompensatedFor()); forward != nil {
			forward.SetCompensationState(current)
		}
	}
	return compensated, err
}
