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
	"strings"
	"testing"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/constant"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/pcext"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/sequence"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/store"
)

type nestedHandlerEngine struct {
	engine.StateMachineEngine
	start      func(context.Context, string, string, map[string]any) (statelang.StateMachineInstance, error)
	forward    func(context.Context, string, map[string]any) (statelang.StateMachineInstance, error)
	compensate func(context.Context, string, map[string]any) (statelang.StateMachineInstance, error)
	find       func(context.Context, string) ([]statelang.StateMachineInstance, error)
}

func (e *nestedHandlerEngine) Start(ctx context.Context, name, tenant string, params map[string]any) (statelang.StateMachineInstance, error) {
	return e.start(ctx, name, tenant, params)
}

func (e *nestedHandlerEngine) Forward(ctx context.Context, id string, params map[string]any) (statelang.StateMachineInstance, error) {
	return e.forward(ctx, id, params)
}

func (e *nestedHandlerEngine) Compensate(ctx context.Context, id string, params map[string]any) (statelang.StateMachineInstance, error) {
	return e.compensate(ctx, id, params)
}

func (e *nestedHandlerEngine) GetStateMachineInstancesByParentID(ctx context.Context, id string) ([]statelang.StateMachineInstance, error) {
	return e.find(ctx, id)
}

type nestedHandlerStore struct {
	store.StateLogStore
	started  func(statelang.StateInstance) error
	finished func(statelang.StateInstance) error
	states   map[string]statelang.StateInstance
	lookup   func(string) ([]statelang.StateMachineInstance, error)
}

func (s *nestedHandlerStore) RecordStateStarted(_ context.Context, instance statelang.StateInstance, _ process_ctrl.ProcessContext) error {
	if s.started != nil {
		return s.started(instance)
	}
	return nil
}

func (s *nestedHandlerStore) RecordStateFinished(_ context.Context, instance statelang.StateInstance, _ process_ctrl.ProcessContext) error {
	if s.finished != nil {
		return s.finished(instance)
	}
	return nil
}

func (s *nestedHandlerStore) GetStateInstance(id, _ string) (statelang.StateInstance, error) {
	return s.states[id], nil
}

func (s *nestedHandlerStore) GetStateMachineInstanceByParentId(id string) ([]statelang.StateMachineInstance, error) {
	return s.lookup(id)
}

type nestedHandlerConfig struct {
	engine.StateMachineConfig
	logStore store.StateLogStore
}

func (c *nestedHandlerConfig) StateLogStore() store.StateLogStore  { return c.logStore }
func (c *nestedHandlerConfig) SeqGenerator() sequence.SeqGenerator { return nestedHandlerSequence{} }

type nestedHandlerSequence struct{}

func (nestedHandlerSequence) GenerateId(string, string) string { return "generated-state-id" }

func nestedHandlerContext(compensate bool, logStore store.StateLogStore, machineEngine engine.StateMachineEngine) (*process_ctrl.ProcessContextImpl, statelang.StateMachineInstance, *statelang.StateInstanceImpl) {
	var definition statelang.State
	if compensate {
		definition = state.NewCompensateSubStateMachineStateImpl()
	} else {
		sub := state.NewSubStateMachineImpl()
		sub.SetStateMachineName("child-definition")
		definition = sub
	}
	definition.SetName("nested")
	instruction := pcext.NewStateInstruction("parent-definition", "tenant-a")
	instruction.SetTemporaryState(definition)
	parent := statelang.NewStateMachineInstanceImpl()
	parent.SetID("parent-id")
	parent.SetTenantID("tenant-a")
	instance := statelang.NewStateInstanceImpl()
	instance.SetName(definition.Name())
	instance.SetType(definition.Type())
	instance.SetID("attempt-id")
	pc := process_ctrl.NewProcessContextImpl()
	pc.SetInstruction(instruction)
	pc.SetVariable(constant.VarNameStateMachineInst, parent)
	pc.SetVariable(constant.VarNameStateInst, instance)
	pc.SetVariable(constant.VarNameStateMachineConfig, &nestedHandlerConfig{logStore: logStore})
	pc.SetVariable(constant.VarNameStateMachineEngine, machineEngine)
	return pc, parent, instance
}

func nestedChild(status, compensation statelang.ExecutionStatus) statelang.StateMachineInstance {
	child := statelang.NewStateMachineInstanceImpl()
	child.SetID("child-id")
	child.SetStatus(status)
	child.SetCompensationStatus(compensation)
	child.SetEndParams(map[string]any{"childResult": "done"})
	return child
}

func TestSubMachineInputValidationAndCopy(t *testing.T) {
	tests := []struct {
		name  string
		input any
		valid bool
	}{
		{"absent", nil, true},
		{"no arguments", []any{}, true},
		{"one map", []any{map[string]any{"n": 1}}, true},
		{"nil map", []any{map[string]any(nil)}, true},
		{"map without argument list", map[string]any{}, false},
		{"scalar", []any{3}, false},
		{"nil argument", []any{nil}, false},
		{"multiple maps", []any{map[string]any{}, map[string]any{}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params, err := subMachineInput(tt.input)
			if (err == nil) != tt.valid || (tt.valid && params == nil) {
				t.Fatalf("params = %v, error = %v, valid = %t", params, err, tt.valid)
			}
		})
	}
	input := map[string]any{"unchanged": true}
	copy, err := subMachineInput([]any{input})
	if err != nil {
		t.Fatal(err)
	}
	copy["extra"] = true
	delete(copy, "unchanged")
	if len(input) != 1 || input["unchanged"] != true {
		t.Fatalf("input mutated: %v", input)
	}
}

func TestSubStateMachineHandlerStartsChildAndPersistsLifecycle(t *testing.T) {
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "kept")
	var started, finished int
	logStore := &nestedHandlerStore{
		started: func(si statelang.StateInstance) error {
			started++
			if si.Status() != statelang.RU || si.MachineInstanceID() != "parent-id" || si.StartedTime().IsZero() {
				t.Fatalf("invalid start record: %+v", si)
			}
			si.SetID("persisted-state-id")
			return nil
		},
		finished: func(si statelang.StateInstance) error {
			finished++
			if si.Status() != statelang.SU || si.EndTime().IsZero() || si.EndTime().Before(si.StartedTime()) {
				t.Fatalf("invalid finish record: %+v", si)
			}
			return nil
		},
	}
	input := map[string]any{"amount": 12, constant.VarNameParentId: "caller-value"}
	e := &nestedHandlerEngine{start: func(childCtx context.Context, name, tenant string, params map[string]any) (statelang.StateMachineInstance, error) {
		if childCtx != ctx || childCtx.Value(contextKey{}) != "kept" || name != "child-definition" || tenant != "tenant-a" {
			t.Fatalf("child did not inherit context/name/tenant: %v, %s, %s", childCtx, name, tenant)
		}
		if params[constant.VarNameParentId] != "parent-id:persisted-state-id" || params["amount"] != 12 {
			t.Fatalf("params=%v", params)
		}
		delete(params, constant.VarNameParentId)
		params["amount"] = 99
		return nestedChild(statelang.SU, ""), nil
	}}
	pc, parent, instance := nestedHandlerContext(false, logStore, e)
	pc.SetVariable(constant.VarNameInputParams, []any{input})
	if err := NewSubStateMachineHandler().Process(ctx, pc); err != nil {
		t.Fatal(err)
	}
	if started != 1 || finished != 1 || len(parent.StateList()) != 1 || parent.State(instance.ID()) != instance {
		t.Fatalf("incorrect lifecycle: started=%d finished=%d states=%d", started, finished, len(parent.StateList()))
	}
	if input["amount"] != 12 || input[constant.VarNameParentId] != "caller-value" {
		t.Fatalf("input mutated: %v", input)
	}
	if instance.OutputParams().(map[string]any)["childResult"] != "done" || pc.GetVariable(constant.VarNameCurrentException) != nil {
		t.Fatalf("result not propagated: %+v", instance)
	}
}

func TestSubStateMachineHandlerFailurePaths(t *testing.T) {
	sentinel := errors.New("child failed")
	tests := []struct {
		name                           string
		child                          statelang.StateMachineInstance
		invokeErr, startErr, finishErr error
		cancel                         bool
		wantErr                        error
		wantCalls                      int
	}{
		{name: "engine error", invokeErr: sentinel, wantErr: sentinel, wantCalls: 1},
		{name: "failed child", child: nestedChild(statelang.FA, ""), wantErr: sentinel, wantCalls: 1},
		{name: "unknown child", child: nestedChild(statelang.UN, ""), wantCalls: 1},
		{name: "running child", child: nestedChild(statelang.RU, ""), wantCalls: 1},
		{name: "nil child", wantCalls: 1},
		{name: "start persistence", startErr: sentinel, wantErr: sentinel},
		{name: "finish persistence", child: nestedChild(statelang.SU, ""), finishErr: sentinel, wantErr: sentinel, wantCalls: 1},
		{name: "already canceled", cancel: true, wantErr: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			if tt.name == "failed child" {
				tt.child.SetException(sentinel)
			}
			calls := 0
			e := &nestedHandlerEngine{start: func(context.Context, string, string, map[string]any) (statelang.StateMachineInstance, error) {
				calls++
				return tt.child, tt.invokeErr
			}}
			logStore := &nestedHandlerStore{started: func(statelang.StateInstance) error { return tt.startErr }, finished: func(statelang.StateInstance) error { return tt.finishErr }}
			pc, _, instance := nestedHandlerContext(false, logStore, e)
			if err := NewSubStateMachineHandler().Process(ctx, pc); err != nil {
				t.Fatal(err)
			}
			got, _ := pc.GetVariable(constant.VarNameCurrentException).(error)
			if got == nil || instance.Status() != statelang.FA || instance.Error() != got || instance.EndTime().IsZero() {
				t.Fatalf("failure not recorded: state=%+v error=%v", instance, got)
			}
			if tt.wantErr != nil && !errors.Is(got, tt.wantErr) {
				t.Errorf("error=%v, want %v", got, tt.wantErr)
			}
			if calls != tt.wantCalls {
				t.Errorf("child calls=%d, want %d", calls, tt.wantCalls)
			}
		})
	}
}

func TestSubStateMachineHandlerForwardsOriginalChildAcrossRetryLinks(t *testing.T) {
	e := &nestedHandlerEngine{}
	pc, parent, current := nestedHandlerContext(false, nil, e)
	original := statelang.NewStateInstanceImpl()
	original.SetID("original")
	original.SetMachineInstanceID(parent.ID())
	parent.PutState(original.ID(), original)
	previous := statelang.NewStateInstanceImpl()
	previous.SetID("previous")
	previous.SetStateIDRetriedFor(original.ID())
	parent.PutState(previous.ID(), previous)
	current.SetStateIDRetriedFor(previous.ID())
	e.find = func(_ context.Context, parentID string) ([]statelang.StateMachineInstance, error) {
		if parentID != "parent-id:original" {
			t.Fatalf("lookup=%s", parentID)
		}
		return []statelang.StateMachineInstance{nestedChild(statelang.FA, "")}, nil
	}
	called := false
	e.forward = func(_ context.Context, childID string, params map[string]any) (statelang.StateMachineInstance, error) {
		called = true
		if childID != "child-id" || params["replacement"] != true {
			t.Fatalf("forward arguments: %s %v", childID, params)
		}
		if _, exists := params[constant.VarNameParentId]; exists {
			t.Fatal("Forward received new parent link")
		}
		return nestedChild(statelang.SU, ""), nil
	}
	pc.SetVariable(constant.VarNameInputParams, []any{map[string]any{"replacement": true}})
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if !called || current.Status() != statelang.SU {
		t.Fatalf("child not forwarded: called=%t status=%s", called, current.Status())
	}
}

func TestCompensateSubMachineHandlerUsesOriginalForwardLink(t *testing.T) {
	e := &nestedHandlerEngine{}
	pc, parent, current := nestedHandlerContext(true, nil, e)
	original := statelang.NewStateInstanceImpl()
	original.SetID("original")
	original.SetMachineInstanceID(parent.ID())
	parent.PutState(original.ID(), original)
	retried := statelang.NewStateInstanceImpl()
	retried.SetID("retried")
	retried.SetStateIDRetriedFor(original.ID())
	parent.PutState(retried.ID(), retried)
	current.SetStateIDCompensatedFor(retried.ID())
	pc.SetVariable(current.Name()+constant.VarNameSubMachineParentId, "stale-parent-link")
	e.find = func(_ context.Context, parentID string) ([]statelang.StateMachineInstance, error) {
		if parentID != "parent-id:original" {
			t.Fatalf("lookup=%s", parentID)
		}
		return []statelang.StateMachineInstance{nestedChild(statelang.SU, "")}, nil
	}
	called := false
	e.compensate = func(_ context.Context, id string, params map[string]any) (statelang.StateMachineInstance, error) {
		called = true
		if id != "child-id" || params["replacement"] != true {
			t.Fatalf("compensation arguments: %s %v", id, params)
		}
		// Forward status is FA after compensation; compensation status decides success.
		return nestedChild(statelang.FA, statelang.SU), nil
	}
	pc.SetVariable(constant.VarNameInputParams, []any{map[string]any{"replacement": true}})
	if err := NewCompensateSubMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if !called || current.Status() != statelang.SU || retried.CompensationState() != current {
		t.Fatalf("compensation failed: called=%t status=%s link=%v", called, current.Status(), retried.CompensationState())
	}
}

func TestNestedHandlerRejectsAmbiguousChildrenAndRetryCycles(t *testing.T) {
	for _, count := range []int{0, 2} {
		e := &nestedHandlerEngine{find: func(context.Context, string) ([]statelang.StateMachineInstance, error) {
			children := make([]statelang.StateMachineInstance, count)
			for i := range children {
				children[i] = nestedChild(statelang.SU, "")
			}
			return children, nil
		}}
		pc, _, current := nestedHandlerContext(true, nil, e)
		pc.SetVariable(current.Name()+constant.VarNameSubMachineParentId, "parent-id:original")
		if err := NewCompensateSubMachineHandler().Process(context.Background(), pc); err != nil {
			t.Fatal(err)
		}
		got, _ := pc.GetVariable(constant.VarNameCurrentException).(error)
		if got == nil || !strings.Contains(got.Error(), "expected one child") {
			t.Fatalf("count=%d error=%v", count, got)
		}
	}
	pc, parent, current := nestedHandlerContext(false, nil, &nestedHandlerEngine{})
	current.SetStateIDRetriedFor("loop")
	previous := statelang.NewStateInstanceImpl()
	previous.SetID("loop")
	previous.SetStateIDRetriedFor("other-loop")
	parent.PutState(previous.ID(), previous)
	other := statelang.NewStateInstanceImpl()
	other.SetID("other-loop")
	other.SetStateIDRetriedFor("loop")
	parent.PutState(other.ID(), other)
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	got, _ := pc.GetVariable(constant.VarNameCurrentException).(error)
	if got == nil || !strings.Contains(got.Error(), "cycle") {
		t.Fatalf("error=%v, want retry cycle", got)
	}
}

func TestSubStateMachineHandlerUpdateModeRetainsCanonicalChild(t *testing.T) {
	e := &nestedHandlerEngine{}
	pc, _, current := nestedHandlerContext(false, nil, e)
	current.SetStateIDRetriedFor(current.ID())
	e.find = func(_ context.Context, parentID string) ([]statelang.StateMachineInstance, error) {
		if parentID != "parent-id:attempt-id" {
			t.Fatalf("canonical parentID=%s", parentID)
		}
		return []statelang.StateMachineInstance{nestedChild(statelang.FA, "")}, nil
	}
	called := false
	e.forward = func(context.Context, string, map[string]any) (statelang.StateMachineInstance, error) {
		called = true
		return nestedChild(statelang.SU, ""), nil
	}
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if !called || current.Status() != statelang.SU {
		t.Fatalf("update retry not forwarded: called=%t status=%s error=%v", called, current.Status(), current.Error())
	}
}

func TestSubStateMachineHandlerCancellationDuringChildPreservesBothCauses(t *testing.T) {
	for _, encodedInInstance := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		sentinel := errors.New("last child failure")
		e := &nestedHandlerEngine{start: func(context.Context, string, string, map[string]any) (statelang.StateMachineInstance, error) {
			cancel()
			if encodedInInstance {
				child := nestedChild(statelang.FA, "")
				child.SetException(sentinel)
				return child, nil
			}
			return nil, sentinel
		}}
		pc, _, current := nestedHandlerContext(false, nil, e)
		if err := NewSubStateMachineHandler().Process(ctx, pc); err != nil {
			t.Fatal(err)
		}
		cancel()
		if !errors.Is(current.Error(), context.Canceled) || !errors.Is(current.Error(), sentinel) {
			t.Fatalf("encodedInInstance=%t error=%v, want cancellation and child failure", encodedInInstance, current.Error())
		}
	}
}

func TestSubStateMachineHandlerRetainsAttemptWhenStartPersistenceFails(t *testing.T) {
	sentinel := errors.New("state start unavailable")
	logStore := &nestedHandlerStore{
		started:  func(statelang.StateInstance) error { return sentinel },
		finished: func(statelang.StateInstance) error { t.Fatal("finish persisted before a successful start"); return nil },
	}
	pc, parent, current := nestedHandlerContext(false, logStore, &nestedHandlerEngine{})
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if parent.State(current.ID()) != current || len(parent.StateList()) != 1 || !errors.Is(current.Error(), sentinel) {
		t.Fatalf("failed attempt lost: states=%v error=%v", parent.StateList(), current.Error())
	}
}

func TestSubStateMachineHandlerRetryStartsOnlyWhenChildLookupIsEmpty(t *testing.T) {
	sentinel := errors.New("child lookup unavailable")
	for _, lookupErr := range []error{nil, sentinel} {
		e := &nestedHandlerEngine{find: func(_ context.Context, parentID string) ([]statelang.StateMachineInstance, error) {
			if parentID != "parent-id:original" {
				t.Fatalf("lookup=%s", parentID)
			}
			return nil, lookupErr
		}}
		started := false
		e.start = func(_ context.Context, name, tenant string, params map[string]any) (statelang.StateMachineInstance, error) {
			started = true
			if name != "child-definition" || tenant != "tenant-a" || params[constant.VarNameParentId] != "parent-id:original" {
				t.Fatalf("retry Start arguments: %s %s %v", name, tenant, params)
			}
			return nestedChild(statelang.SU, ""), nil
		}
		pc, parent, current := nestedHandlerContext(false, nil, e)
		original := statelang.NewStateInstanceImpl()
		original.SetID("original")
		original.SetMachineInstanceID(parent.ID())
		parent.PutState(original.ID(), original)
		current.SetStateIDRetriedFor(original.ID())
		if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
			t.Fatal(err)
		}
		if lookupErr == nil {
			if !started || current.Status() != statelang.SU {
				t.Fatalf("missing child not started: started=%t error=%v", started, current.Error())
			}
		} else if started || !errors.Is(current.Error(), sentinel) {
			t.Fatalf("created duplicate after lookup failure: started=%t error=%v", started, current.Error())
		}
	}
}

func TestSubStateMachineHandlerDoesNotStartWithoutRecoveryLookup(t *testing.T) {
	custom := struct{ engine.StateMachineEngine }{&nestedHandlerEngine{}}
	pc, _, current := nestedHandlerContext(false, nil, custom)
	current.SetStateIDRetriedFor(current.ID())
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if current.Error() == nil || !strings.Contains(current.Error().Error(), "child lookup support") {
		t.Fatalf("error=%v, want missing lookup support", current.Error())
	}
}

func TestNestedHandlerCustomEngineFallsBackToStore(t *testing.T) {
	sentinel := errors.New("child lookup failed")
	for _, lookupErr := range []error{nil, sentinel} {
		called := false
		e := &nestedHandlerEngine{compensate: func(context.Context, string, map[string]any) (statelang.StateMachineInstance, error) {
			called = true
			return nestedChild(statelang.FA, statelang.SU), nil
		}}
		// Expose only the base interface, like a custom engine without optional
		// in-memory child lookup support.
		custom := struct{ engine.StateMachineEngine }{e}
		logStore := &nestedHandlerStore{lookup: func(id string) ([]statelang.StateMachineInstance, error) {
			if id != "parent-id:original" {
				t.Fatalf("lookup=%s", id)
			}
			return []statelang.StateMachineInstance{nestedChild(statelang.SU, "")}, lookupErr
		}}
		pc, _, current := nestedHandlerContext(true, logStore, custom)
		pc.SetVariable(current.Name()+constant.VarNameSubMachineParentId, "parent-id:original")
		if err := NewCompensateSubMachineHandler().Process(context.Background(), pc); err != nil {
			t.Fatal(err)
		}
		if lookupErr == nil {
			if !called || current.Status() != statelang.SU {
				t.Fatalf("store child not compensated: called=%t status=%s", called, current.Status())
			}
		} else if called || !errors.Is(current.Error(), sentinel) {
			t.Fatalf("lookup error lost or child invoked: called=%t error=%v", called, current.Error())
		}
	}
}

func TestSubStateMachineHandlerCancellationDuringLookupDoesNotForward(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := &nestedHandlerEngine{find: func(context.Context, string) ([]statelang.StateMachineInstance, error) {
		cancel()
		return []statelang.StateMachineInstance{nestedChild(statelang.FA, "")}, nil
	}}
	pc, _, current := nestedHandlerContext(false, nil, e)
	current.SetStateIDRetriedFor(current.ID())
	if err := NewSubStateMachineHandler().Process(ctx, pc); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(current.Error(), context.Canceled) {
		t.Fatalf("error=%v, want cancellation", current.Error())
	}
}

func TestSubStateMachineHandlerRoutesWrappedChildFailureToCatch(t *testing.T) {
	sentinel := errors.New("wrapped child rejection")
	e := &nestedHandlerEngine{start: func(context.Context, string, string, map[string]any) (statelang.StateMachineInstance, error) {
		return nil, fmt.Errorf("child transport: %w", sentinel)
	}}
	pc, _, current := nestedHandlerContext(false, nil, e)
	definition, err := pc.GetInstruction().(*pcext.StateInstruction).GetState(pc)
	if err != nil {
		t.Fatal(err)
	}
	catch := &state.ExceptionMatchImpl{}
	catch.SetExceptions([]string{"wrapped child rejection"})
	catch.SetNext("Recover")
	state.GetTaskState(definition).SetCatches([]state.ExceptionMatch{catch})
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if route := pc.GetVariable(constant.VarNameCurrentExceptionRoute); route != "Recover" {
		t.Fatalf("Catch route=%v, want Recover", route)
	}
	if !errors.Is(current.Error(), sentinel) {
		t.Fatalf("child error cause lost: %v", current.Error())
	}
	if unhandled, _ := pc.GetVariable(constant.VarNameIsExceptionNotCatch).(bool); unhandled {
		t.Fatal("caught child failure was also marked unhandled")
	}
}

func TestSubStateMachineHandlerGeneratesStateIDWithoutStore(t *testing.T) {
	e := &nestedHandlerEngine{start: func(_ context.Context, _, _ string, params map[string]any) (statelang.StateMachineInstance, error) {
		if params[constant.VarNameParentId] != "parent-id:generated-state-id" {
			t.Fatalf("parent link=%v", params[constant.VarNameParentId])
		}
		return nestedChild(statelang.SU, ""), nil
	}}
	pc, parent, current := nestedHandlerContext(false, nil, e)
	current.SetID("")
	if err := NewSubStateMachineHandler().Process(context.Background(), pc); err != nil {
		t.Fatal(err)
	}
	if current.ID() != "generated-state-id" || current.MachineInstanceID() != parent.ID() || parent.State(current.ID()) != current {
		t.Fatalf("missing Noop state identity: %+v", current)
	}
}
