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

package core

import (
	"context"
	"fmt"
	"time"

	"seata.apache.org/seata-go/v2/pkg/saga/runtime"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/config"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/exception"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/pcext"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/utils"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl/process"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
	tmctx "seata.apache.org/seata-go/v2/pkg/tm"
	seataErrors "seata.apache.org/seata-go/v2/pkg/util/errors"
	"seata.apache.org/seata-go/v2/pkg/util/log"
)

type ProcessCtrlStateMachineEngine struct {
	StateMachineConfig engine.StateMachineConfig
}

func NewProcessCtrlStateMachineEngine() (*ProcessCtrlStateMachineEngine, error) {
	cfg, err := config.NewDefaultStateMachineConfig()

	if err != nil {
		return nil, fmt.Errorf("failed to create state machine configuration: %w", err)
	}

	engine := &ProcessCtrlStateMachineEngine{
		StateMachineConfig: cfg,
	}

	runtime.SetEngine(engine)

	return engine, nil
}

func (p ProcessCtrlStateMachineEngine) Start(ctx context.Context, stateMachineName string, tenantId string,
	startParams map[string]interface{}) (statelang.StateMachineInstance, error) {
	return p.startInternal(ctx, stateMachineName, tenantId, "", startParams, false, nil)
}

func (p ProcessCtrlStateMachineEngine) StartAsync(ctx context.Context, stateMachineName string, tenantId string,
	startParams map[string]interface{}, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	return p.startInternal(ctx, stateMachineName, tenantId, "", startParams, true, callback)
}

func (p ProcessCtrlStateMachineEngine) StartWithBusinessKey(ctx context.Context, stateMachineName string,
	tenantId string, businessKey string, startParams map[string]interface{}) (statelang.StateMachineInstance, error) {
	return p.startInternal(ctx, stateMachineName, tenantId, businessKey, startParams, false, nil)
}

func (p ProcessCtrlStateMachineEngine) StartWithBusinessKeyAsync(ctx context.Context, stateMachineName string,
	tenantId string, businessKey string, startParams map[string]interface{}, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	return p.startInternal(ctx, stateMachineName, tenantId, businessKey, startParams, true, callback)
}

func (p ProcessCtrlStateMachineEngine) Forward(ctx context.Context, stateMachineInstId string,
	replaceParams map[string]interface{}) (statelang.StateMachineInstance, error) {
	return p.forwardInternal(ctx, stateMachineInstId, replaceParams, false, false, nil)
}

func (p ProcessCtrlStateMachineEngine) ForwardAsync(ctx context.Context, stateMachineInstId string, replaceParams map[string]interface{}, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	return p.forwardInternal(ctx, stateMachineInstId, replaceParams, false, true, callback)
}

func (p ProcessCtrlStateMachineEngine) Compensate(ctx context.Context, stateMachineInstId string,
	replaceParams map[string]any) (statelang.StateMachineInstance, error) {
	return p.compensateInternal(ctx, stateMachineInstId, replaceParams, false, nil)
}

func (p ProcessCtrlStateMachineEngine) CompensateAsync(ctx context.Context, stateMachineInstId string, replaceParams map[string]interface{}, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	return p.compensateInternal(ctx, stateMachineInstId, replaceParams, true, callback)
}

func (p ProcessCtrlStateMachineEngine) SkipAndForward(ctx context.Context, stateMachineInstId string, replaceParams map[string]interface{}) (statelang.StateMachineInstance, error) {
	return p.forwardInternal(ctx, stateMachineInstId, replaceParams, true, false, nil)
}

func (p ProcessCtrlStateMachineEngine) SkipAndForwardAsync(ctx context.Context, stateMachineInstId string, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	return p.forwardInternal(ctx, stateMachineInstId, nil, true, true, callback)
}

func (p ProcessCtrlStateMachineEngine) GetStateMachineConfig() engine.StateMachineConfig {
	return p.StateMachineConfig
}

func (p ProcessCtrlStateMachineEngine) ReloadStateMachineInstance(ctx context.Context, instId string) (statelang.StateMachineInstance, error) {
	return p.reloadStateMachineInstance(ctx, instId)
}

func (p ProcessCtrlStateMachineEngine) startInternal(ctx context.Context, stateMachineName string, tenantId string,
	businessKey string, startParams map[string]interface{}, async bool, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	ctx = withExecutionInstances(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	startParams = p.copyMap(startParams)
	if !tmctx.IsSeataContext(ctx) {
		ctx = tmctx.InitSeataContext(ctx)
	}

	if async && !p.StateMachineConfig.EnableAsync() {
		return nil, exception.NewEngineExecutionException(seataErrors.AsynchronousStartDisabled,
			"asynchronous start is disabled by configuration (enable_async=false)", nil)
	}

	if tenantId == "" {
		tenantId = p.StateMachineConfig.GetDefaultTenantId()
	}

	stateMachineInstance, err := p.createMachineInstance(stateMachineName, tenantId, businessKey, startParams)
	if err != nil {
		return nil, err
	}

	// Build the process_ctrl context.
	processContextBuilder := utils.NewProcessContextBuilder().
		WithProcessType(process.StateLang).
		WithOperationName(constant.OperationNameStart).
		WithAsyncCallback(callback).
		WithInstruction(pcext.NewStateInstruction(stateMachineName, tenantId)).
		WithStateMachineInstance(stateMachineInstance).
		WithStateMachineConfig(p.StateMachineConfig).
		WithStateMachineEngine(p).
		WithIsAsyncExecution(async)

	contextMap := p.copyMap(startParams)

	stateMachineInstance.SetContext(contextMap)

	processContext := processContextBuilder.WithStateMachineContextVariables(contextMap).Build()

	if stateMachineInstance.StateMachine().IsPersist() && p.StateMachineConfig.StateLogStore() != nil {
		err := p.StateMachineConfig.StateLogStore().RecordStateMachineStarted(ctx, stateMachineInstance, processContext)
		if err != nil {
			return nil, err
		}
	}

	if stateMachineInstance.ID() == "" {
		stateMachineInstance.SetID(p.StateMachineConfig.SeqGenerator().GenerateId(constant.SeqEntityStateMachineInst, ""))
	}

	rememberInstance(ctx, stateMachineInstance)

	var eventPublisher process_ctrl.EventPublisher
	if async {
		eventPublisher = p.StateMachineConfig.AsyncEventPublisher()
	} else {
		eventPublisher = p.StateMachineConfig.EventPublisher()
	}

	_, err = eventPublisher.PushEvent(ctx, processContext)
	if err != nil {
		return nil, err
	}

	return stateMachineInstance, nil
}

func (p ProcessCtrlStateMachineEngine) forwardInternal(ctx context.Context, stateMachineInstId string,
	replaceParams map[string]interface{}, skip bool, async bool, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	ctx = withExecutionInstances(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stateMachineInstance, err := p.reloadStateMachineInstance(ctx, stateMachineInstId)
	if err != nil {
		return nil, err
	}

	if stateMachineInstance == nil {
		return nil, exception.NewEngineExecutionException(seataErrors.StateMachineInstanceNotExists, "StateMachineInstance is not exists", nil)
	}

	if stateMachineInstance.Status() == statelang.SU && stateMachineInstance.CompensationStatus() == "" {
		return stateMachineInstance, nil
	}

	acceptStatus := []statelang.ExecutionStatus{statelang.FA, statelang.UN, statelang.RU}
	if _, err := p.checkStatus(ctx, stateMachineInstance, acceptStatus, nil, stateMachineInstance.Status(), "", "forward"); err != nil {
		return nil, err
	}

	actList := stateMachineInstance.StateList()
	if len(actList) == 0 {
		return nil, exception.NewEngineExecutionException(seataErrors.OperationDenied,
			fmt.Sprintf("StateMachineInstance[id:%s] has no stateInstance, please start a new StateMachine execution instead", stateMachineInstId), nil)
	}

	lastForwardState, err := p.findOutLastForwardStateInstance(ctx, actList)
	if err != nil {
		return nil, err
	}
	if lastForwardState == nil {
		return nil, exception.NewEngineExecutionException(seataErrors.OperationDenied,
			fmt.Sprintf("StateMachineInstance[id:%s] Cannot find last forward execution stateInstance", stateMachineInstId), nil)
	}

	contextBuilder := utils.NewProcessContextBuilder().
		WithProcessType(process.StateLang).
		WithOperationName(constant.OperationNameForward).
		WithAsyncCallback(callback).
		WithStateMachineInstance(stateMachineInstance).
		WithStateInstance(lastForwardState).
		WithStateMachineConfig(p.StateMachineConfig).
		WithStateMachineEngine(p).
		WithIsAsyncExecution(async)

	context := contextBuilder.Build()

	contextVariables, err := p.getStateMachineContextVariables(ctx, stateMachineInstance)
	if err != nil {
		return nil, err
	}

	if replaceParams != nil {
		for k, v := range replaceParams {
			contextVariables[k] = v
		}
	}
	p.putBusinesskeyToContextariables(stateMachineInstance, contextVariables)

	concurrentContextVariables := p.copyMap(contextVariables)

	context.SetVariable(constant.VarNameStateMachineContext, concurrentContextVariables)
	stateMachineInstance.SetContext(concurrentContextVariables)

	originStateName := pcext.GetOriginStateName(lastForwardState)
	lastState := stateMachineInstance.StateMachine().State(originStateName)
	loop := pcext.GetLoopConfig(ctx, context, lastState)
	if loop != nil && lastForwardState.Status() == statelang.SU {
		lastForwardState = p.findOutLastNeedForwardStateInstance(ctx, context)
	}

	context.SetVariable(lastForwardState.Name()+constant.VarNameRetriedStateInstId, lastForwardState.ID())
	if lastForwardState.Type() == constant.StateTypeSubStateMachine && lastForwardState.CompensationStatus() != statelang.SU {
		context.SetVariable(constant.VarNameIsForSubStatMachineForward, true)
	}

	if lastForwardState.Status() != statelang.SU {
		lastForwardState.SetIgnoreStatus(true)
	}

	inst := pcext.NewStateInstruction(stateMachineInstance.StateMachine().Name(), stateMachineInstance.TenantID())
	if skip || lastForwardState.Status() == statelang.SU {
		next := ""
		curState := stateMachineInstance.StateMachine().State(pcext.GetOriginStateName(lastForwardState))
		if taskState := state.GetTaskState(curState); taskState != nil {
			next = taskState.Next()
		}
		if next == "" {
			log.Warn(fmt.Sprintf("Last Forward execution StateInstance was succeed, and it has not Next State, skip forward operation"))
			return stateMachineInstance, nil
		}
		inst.SetStateName(next)
	} else {
		if lastForwardState.Status() == statelang.RU && !pcext.IsTimeout(lastForwardState.StartedTime(), p.StateMachineConfig.GetServiceInvokeTimeout()) {
			return nil, exception.NewEngineExecutionException(seataErrors.OperationDenied,
				fmt.Sprintf("State [%s] is running, operation[forward] denied", lastForwardState.Name()), nil)
		}
		inst.SetStateName(pcext.GetOriginStateName(lastForwardState))
	}
	context.SetInstruction(inst)

	stateMachineInstance.SetStatus(statelang.RU)
	stateMachineInstance.SetRunning(true)

	log.Info(fmt.Sprintf("Operation [forward] started  stateMachineInstance[id:%s]", stateMachineInstance.ID()))

	if stateMachineInstance.StateMachine().IsPersist() {
		if err := p.StateMachineConfig.StateLogStore().RecordStateMachineRestarted(ctx, stateMachineInstance, context); err != nil {
			return nil, err
		}
	}

	// This attempt owns the forward execution now; an earlier failure must
	// not survive a successful recovery or appear in the new result.
	stateMachineInstance.SetException(nil)
	curState, err := inst.GetState(context)
	if err != nil {
		return nil, err
	}
	loop = pcext.GetLoopConfig(ctx, context, curState)
	if loop != nil {
		inst.SetTemporaryState(state.NewLoopStartStateImpl())
	}

	if async {
		if _, err := p.StateMachineConfig.AsyncEventPublisher().PushEvent(ctx, context); err != nil {
			return nil, err
		}
	} else {
		if _, err := p.StateMachineConfig.EventPublisher().PushEvent(ctx, context); err != nil {
			return nil, err
		}
	}

	return stateMachineInstance, nil
}

func (p ProcessCtrlStateMachineEngine) findOutLastForwardStateInstance(ctx context.Context, stateInstanceList []statelang.StateInstance) (statelang.StateInstance, error) {
	var lastForwardStateInstance statelang.StateInstance
	var err error
	for i := len(stateInstanceList) - 1; i >= 0; i-- {
		stateInstance := stateInstanceList[i]
		if !stateInstance.IsForCompensation() {
			if stateInstance.CompensationStatus() == statelang.SU {
				continue
			}

			if stateInstance.Type() == constant.StateTypeSubStateMachine {
				finalState := stateInstance
				visited := make(map[string]bool)
				for finalState.StateIDRetriedFor() != "" {
					id := finalState.StateIDRetriedFor()
					if id == finalState.ID() {
						break // update persistence mode reuses the execution ID
					}
					if visited[id] {
						return nil, fmt.Errorf("cyclic nested state retry link: %s", id)
					}
					visited[id] = true
					var original statelang.StateInstance
					if machine := finalState.StateMachineInstance(); machine != nil {
						original = machine.State(id)
					}
					if original == nil && p.StateMachineConfig.StateLogStore() != nil {
						original, err = p.StateMachineConfig.StateLogStore().GetStateInstance(id, finalState.MachineInstanceID())
					}
					if err != nil {
						return nil, err
					}
					if original == nil {
						return nil, fmt.Errorf("nested state retry target %s does not exist", id)
					}
					finalState = original
				}

				subInst, err := p.GetStateMachineInstancesByParentID(ctx, pcext.GenerateParentId(finalState))
				if err != nil {
					return nil, err
				}
				if len(subInst) > 1 {
					return nil, fmt.Errorf("multiple child instances for nested state %s", finalState.ID())
				}
				if len(subInst) > 0 {
					if subInst[0].CompensationStatus() == statelang.SU {
						continue
					}

					if subInst[0].CompensationStatus() == statelang.UN {
						return nil, exception.NewEngineExecutionException(seataErrors.ForwardInvalid,
							"Last forward execution state instance is SubStateMachine and compensation status is [UN], Operation[forward] denied, stateInstanceId:"+stateInstance.ID(),
							nil)
					}
				}
			} else if stateInstance.CompensationStatus() == statelang.UN {
				return nil, exception.NewEngineExecutionException(seataErrors.ForwardInvalid,
					"Last forward execution state instance compensation status is [UN], Operation[forward] denied, stateInstanceId:"+stateInstance.ID(),
					nil)
			}

			lastForwardStateInstance = stateInstance
			break
		}
	}
	return lastForwardStateInstance, nil
}

// copyMap not deep copy, so best practice: Don’t pass by reference
func (p ProcessCtrlStateMachineEngine) copyMap(startParams map[string]interface{}) map[string]interface{} {
	copyMap := make(map[string]interface{}, len(startParams))
	for k, v := range startParams {
		copyMap[k] = v
	}
	return copyMap
}

func (p ProcessCtrlStateMachineEngine) createMachineInstance(stateMachineName string, tenantId string, businessKey string, startParams map[string]interface{}) (statelang.StateMachineInstance, error) {
	stateMachine, err := p.StateMachineConfig.StateMachineRepository().GetLastVersionStateMachine(stateMachineName, tenantId)
	if err != nil {
		return nil, err
	}

	if stateMachine == nil {
		return nil, exception.NewEngineExecutionException(seataErrors.ObjectNotExists,
			"StateMachine ["+stateMachineName+"] is not exists", nil)
	}

	stateMachineInstance := statelang.NewStateMachineInstanceImpl()
	stateMachineInstance.SetStateMachine(stateMachine)
	stateMachineInstance.SetTenantID(tenantId)
	stateMachineInstance.SetBusinessKey(businessKey)
	stateMachineInstance.SetStartParams(startParams)
	if startParams != nil {
		if businessKey != "" {
			startParams[constant.VarNameBusinesskey] = businessKey
		}

		if parentRaw, exists := startParams[constant.VarNameParentId]; exists {
			parentId, ok := parentRaw.(string)
			if !ok {
				return nil, fmt.Errorf("parentId must be string")
			}
			stateMachineInstance.SetParentID(parentId)
			delete(startParams, constant.VarNameParentId)
		}
	}

	stateMachineInstance.SetStatus(statelang.RU)
	stateMachineInstance.SetRunning(true)

	now := time.Now()
	stateMachineInstance.SetStartedTime(now)
	stateMachineInstance.SetUpdatedTime(now)
	return stateMachineInstance, nil
}

func (p ProcessCtrlStateMachineEngine) compensateInternal(ctx context.Context, stateMachineInstId string, replaceParams map[string]any,
	async bool, callback engine.CallBack) (statelang.StateMachineInstance, error) {
	ctx = withExecutionInstances(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stateMachineInstance, err := p.reloadStateMachineInstance(ctx, stateMachineInstId)
	if err != nil {
		return nil, err
	}

	if stateMachineInstance == nil {
		return nil, exception.NewEngineExecutionException(seataErrors.StateMachineInstanceNotExists,
			"StateMachineInstance is not exits", nil)
	}

	if statelang.SU == stateMachineInstance.CompensationStatus() {
		return stateMachineInstance, nil
	}

	if stateMachineInstance.CompensationStatus() != "" {
		denyStatus := make([]statelang.ExecutionStatus, 0)
		denyStatus = append(denyStatus, statelang.SU)
		if _, err := p.checkStatus(ctx, stateMachineInstance, nil, denyStatus, "", stateMachineInstance.CompensationStatus(),
			"compensate"); err != nil {
			return nil, err
		}
	}

	if replaceParams != nil {
		if stateMachineInstance.EndParams() == nil {
			stateMachineInstance.SetEndParams(make(map[string]any))
		}
		for key, value := range replaceParams {
			stateMachineInstance.EndParams()[key] = value
		}
	}

	contextBuilder := utils.NewProcessContextBuilder().WithProcessType(process.StateLang).
		WithOperationName(constant.OperationNameCompensate).WithAsyncCallback(callback).
		WithStateMachineInstance(stateMachineInstance).
		WithStateMachineConfig(p.StateMachineConfig).WithStateMachineEngine(p).WithIsAsyncExecution(async)

	context := contextBuilder.Build()

	contextVariables, err := p.getStateMachineContextVariables(ctx, stateMachineInstance)
	if err != nil {
		return nil, err
	}

	if replaceParams != nil {
		for key, value := range replaceParams {
			contextVariables[key] = value
		}
	}

	p.putBusinesskeyToContextariables(stateMachineInstance, contextVariables)

	// TODO: Here is not use sync.map, make sure whether to use it
	concurrentContextVariables := make(map[string]any)
	p.nullSafeCopy(contextVariables, concurrentContextVariables)

	context.SetVariable(constant.VarNameStateMachineContext, concurrentContextVariables)
	stateMachineInstance.SetContext(concurrentContextVariables)

	tempCompensationTriggerState := state.NewCompensationTriggerStateImpl()
	tempCompensationTriggerState.SetStateMachine(stateMachineInstance.StateMachine())

	stateMachineInstance.SetRunning(true)

	log.Info("Operation [compensate] start.  stateMachineInstance[id:" + stateMachineInstance.ID() + "]")

	if stateMachineInstance.StateMachine().IsPersist() {
		err := p.StateMachineConfig.StateLogStore().RecordStateMachineRestarted(ctx, stateMachineInstance, context)
		if err != nil {
			return nil, err
		}
	}

	inst := pcext.NewStateInstruction(stateMachineInstance.StateMachine().Name(), stateMachineInstance.TenantID())
	inst.SetTemporaryState(tempCompensationTriggerState)
	context.SetInstruction(inst)

	if async {
		_, err := p.StateMachineConfig.AsyncEventPublisher().PushEvent(ctx, context)
		if err != nil {
			return nil, err
		}
	} else {
		_, err := p.StateMachineConfig.EventPublisher().PushEvent(ctx, context)
		if err != nil {
			return nil, err
		}
	}

	return stateMachineInstance, nil
}

func (p ProcessCtrlStateMachineEngine) reloadStateMachineInstance(ctx context.Context, instId string) (statelang.StateMachineInstance, error) {
	if instance := executionInstance(ctx, instId); instance != nil {
		return instance, nil
	}
	if p.StateMachineConfig.StateLogStore() == nil {
		return nil, fmt.Errorf("state log store is required to reload a state machine")
	}
	instance, err := p.StateMachineConfig.StateLogStore().GetStateMachineInstance(instId)
	if err != nil {
		return nil, err
	}
	if instance != nil {
		stateMachine := instance.StateMachine()
		if stateMachine == nil {
			stateMachine, err = p.StateMachineConfig.StateMachineRepository().GetStateMachineById(instance.MachineID())
			if err != nil {
				return nil, err
			}
			instance.SetStateMachine(stateMachine)
		}
		if stateMachine == nil {
			return nil, exception.NewEngineExecutionException(seataErrors.ObjectNotExists,
				"StateMachine[id:"+instance.MachineID()+"] not exist.", nil)
		}

		stateList := instance.StateList()
		if stateList == nil || len(stateList) == 0 {
			stateList, err = p.StateMachineConfig.StateLogStore().GetStateInstanceListByMachineInstanceId(instId)
			if err != nil {
				return nil, err
			}
			if stateList != nil && len(stateList) > 0 {
				for _, tmpStateInstance := range stateList {
					instance.PutState(tmpStateInstance.ID(), tmpStateInstance)
				}
			}
		}

		if instance.EndParams() == nil || len(instance.EndParams()) == 0 {
			variables, err := p.replayContextVariables(ctx, instance)
			if err != nil {
				return nil, err
			}
			instance.SetEndParams(variables)
		}
	}
	rememberInstance(ctx, instance)
	return instance, nil
}

func (p ProcessCtrlStateMachineEngine) replayContextVariables(ctx context.Context, stateMachineInstance statelang.StateMachineInstance) (map[string]any, error) {
	contextVariables := make(map[string]any)
	if stateMachineInstance.StartParams() != nil {
		for key, value := range stateMachineInstance.StartParams() {
			contextVariables[key] = value
		}
	}

	stateInstanceList := stateMachineInstance.StateList()
	if stateInstanceList == nil || len(stateInstanceList) == 0 {
		return contextVariables, nil
	}

	for _, stateInstance := range stateInstanceList {
		if stateInstance.IsForCompensation() || stateInstance.StateIDCompensatedFor() != "" || stateInstance.Status() != statelang.SU || stateInstance.IsIgnoreStatus() {
			continue
		}
		serviceOutputParams := stateInstance.OutputParams()
		if serviceOutputParams != nil {
			taskState := state.GetTaskState(stateMachineInstance.StateMachine().State(pcext.GetOriginStateName(stateInstance)))
			if taskState == nil {
				return nil, exception.NewEngineExecutionException(seataErrors.ObjectNotExists,
					"Cannot find State by state name ["+stateInstance.Name()+"], may be this is a bug", nil)
			}

			if taskState.Output() != nil && len(taskState.Output()) != 0 {
				outputVariablesToContext, err := pcext.EvaluateTaskOutput(p.StateMachineConfig, taskState, serviceOutputParams)
				if err != nil {
					return nil, exception.NewEngineExecutionException(seataErrors.ObjectNotExists,
						"Context variable replay failed", err)
				}
				if outputVariablesToContext != nil && len(outputVariablesToContext) != 0 {
					for key, value := range outputVariablesToContext {
						contextVariables[key] = value
					}
				}
				if len(stateInstance.BusinessKey()) > 0 {
					contextVariables[taskState.Name()+constant.VarNameBusinesskey] = stateInstance.BusinessKey()
				}
			}
		}
	}

	return contextVariables, nil
}

func (p ProcessCtrlStateMachineEngine) checkStatus(ctx context.Context, stateMachineInstance statelang.StateMachineInstance,
	acceptStatus []statelang.ExecutionStatus, denyStatus []statelang.ExecutionStatus, status statelang.ExecutionStatus,
	compenStatus statelang.ExecutionStatus, operation string) (bool, error) {
	if status != "" && compenStatus != "" {
		return false, exception.NewEngineExecutionException(seataErrors.InvalidParameter,
			"status and compensationStatus are not supported at the same time", nil)
	}
	if status == "" && compenStatus == "" {
		return false, exception.NewEngineExecutionException(seataErrors.InvalidParameter,
			"status and compensationStatus must input at least one", nil)
	}
	if statelang.SU == compenStatus {
		message := p.buildExceptionMessage(stateMachineInstance, nil, nil, "", statelang.SU, operation)
		return false, exception.NewEngineExecutionException(seataErrors.OperationDenied,
			message, nil)
	}

	if stateMachineInstance.IsRunning() &&
		!pcext.IsTimeout(stateMachineInstance.UpdatedTime(), p.StateMachineConfig.GetTransOperationTimeout()) {
		return false, exception.NewEngineExecutionException(seataErrors.OperationDenied,
			"StateMachineInstance [id:"+stateMachineInstance.ID()+"] is running, operation["+operation+
				"] denied", nil)
	}

	if (denyStatus == nil || len(denyStatus) == 0) && (acceptStatus == nil || len(acceptStatus) == 0) {
		return false, exception.NewEngineExecutionException(seataErrors.InvalidParameter,
			"StateMachineInstance[id:"+stateMachineInstance.ID()+
				"], acceptable status and deny status must input at least one", nil)
	}

	currentStatus := compenStatus
	if status != "" {
		currentStatus = status
	}

	if denyStatus != nil && len(denyStatus) == 0 {
		for _, tempDenyStatus := range denyStatus {
			if tempDenyStatus == currentStatus {
				message := p.buildExceptionMessage(stateMachineInstance, acceptStatus, denyStatus, status,
					compenStatus, operation)
				return false, exception.NewEngineExecutionException(seataErrors.OperationDenied,
					message, nil)
			}
		}
	}

	if acceptStatus == nil || len(acceptStatus) == 0 {
		return true, nil
	} else {
		for _, tempStatus := range acceptStatus {
			if tempStatus == currentStatus {
				return true, nil
			}
		}
	}

	message := p.buildExceptionMessage(stateMachineInstance, acceptStatus, denyStatus, status, compenStatus,
		operation)
	return false, exception.NewEngineExecutionException(seataErrors.OperationDenied,
		message, nil)
}

func (p ProcessCtrlStateMachineEngine) getStateMachineContextVariables(ctx context.Context,
	stateMachineInstance statelang.StateMachineInstance) (map[string]any, error) {
	contextVariables := stateMachineInstance.EndParams()
	if contextVariables == nil || len(contextVariables) == 0 {
		return p.replayContextVariables(ctx, stateMachineInstance)
	}
	return contextVariables, nil
}

func (p ProcessCtrlStateMachineEngine) buildExceptionMessage(instance statelang.StateMachineInstance,
	acceptStatus []statelang.ExecutionStatus, denyStatus []statelang.ExecutionStatus, status statelang.ExecutionStatus,
	compenStatus statelang.ExecutionStatus, operation string) string {
	message := fmt.Sprintf("StateMachineInstance[id:%s]", instance.ID())
	if len(acceptStatus) > 0 {
		message += ",acceptable status :"
		for _, tempStatus := range acceptStatus {
			message += string(tempStatus) + " "
		}
	}

	if len(denyStatus) > 0 {
		message += ",deny status:"
		for _, tempStatus := range denyStatus {
			message += string(tempStatus) + " "
		}
	}

	if status != "" {
		message += ",current status:" + string(status)
	}

	if compenStatus != "" {
		message += ",current compensation status:" + string(compenStatus)
	}

	message += fmt.Sprintf(",so operation [%s] denied", operation)
	return message
}

func (p ProcessCtrlStateMachineEngine) putBusinesskeyToContextariables(instance statelang.StateMachineInstance, variables map[string]any) {
	if instance.BusinessKey() != "" && variables[constant.VarNameBusinesskey] == "" {
		variables[constant.VarNameBusinesskey] = instance.BusinessKey()
	}
}

func (p ProcessCtrlStateMachineEngine) nullSafeCopy(srcMap map[string]any, destMap map[string]any) {
	for key, value := range srcMap {
		destMap[key] = value
	}
}

func (p ProcessCtrlStateMachineEngine) findOutLastNeedForwardStateInstance(ctx context.Context, processContext process_ctrl.ProcessContext) statelang.StateInstance {
	stateMachineInstance := processContext.GetVariable(constant.VarNameStateMachineInst).(statelang.StateMachineInstance)
	lastForwardState := processContext.GetVariable(constant.VarNameStateInst).(statelang.StateInstance)

	actList := stateMachineInstance.StateList()
	for i := len(actList) - 1; i >= 0; i-- {
		stateInstance := actList[i]
		if pcext.GetOriginStateName(stateInstance) == pcext.GetOriginStateName(lastForwardState) && stateInstance.Status() != statelang.SU {
			return stateInstance
		}
	}
	return lastForwardState
}
