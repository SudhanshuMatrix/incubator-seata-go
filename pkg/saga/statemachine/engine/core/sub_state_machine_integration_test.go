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
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/config"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/invoker"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/engine/pcext"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/process_ctrl"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/parser"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang/state"
	dbstore "seata.apache.org/seata-go/v2/pkg/saga/statemachine/store/db"
)

const nestedTenant = "nested-tenant"

func TestSubStateMachineInputOutputAndPersistentLink(t *testing.T) {
	h := newNestedHarness(t, nil)
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "order-42"})
	require.NoError(t, err)
	require.Equal(t, statelang.SU, parent.Status())
	require.Equal(t, "child:order-42:done", parent.EndParams()["result"])
	require.Equal(t, "verified:child:order-42:done", parent.EndParams()["verified"])
	require.Equal(t, 1, h.service.calls("First"))
	require.Equal(t, 1, h.service.calls("Verify"))

	// Reload both the instance and definition from SQLite without retaining
	// a child pointer or a previously parsed generated compensation node.
	reloaded, err := h.engine(t).ReloadStateMachineInstance(context.Background(), parent.ID())
	require.NoError(t, err)
	require.NotSame(t, parent, reloaded)
	require.Equal(t, parent.EndParams(), reloaded.EndParams())
	child := h.child(t, reloaded, "InvokeChild")
	require.Equal(t, nestedTenant, child.TenantID())
	require.Equal(t, "NestedChild", child.StateMachine().Name())
	require.Equal(t, statelang.SU, child.Status())
	require.Equal(t, "order-42", child.StartParams()["value"])
	require.NotContains(t, child.StartParams(), "_parent_id_")
	parsed := reloaded.StateMachine().State("InvokeChild").(*state.SubStateMachineImpl)
	require.Equal(t, "InvokeChild", parsed.Name())
	require.Equal(t, "NestedChild", parsed.StateMachineName())

	// Replay nested and ordinary task output mappings from durable outputs.
	_, err = h.db.Exec("UPDATE seata_state_machine_inst SET end_params = NULL WHERE id = ?", parent.ID())
	require.NoError(t, err)
	replayed, err := h.engine(t).ReloadStateMachineInstance(context.Background(), parent.ID())
	require.NoError(t, err)
	require.Equal(t, "child:order-42:done", replayed.EndParams()["result"])
	require.Equal(t, "verified:child:order-42:done", replayed.EndParams()["verified"])
}

func TestSubStateMachineChildFailure(t *testing.T) {
	h := newNestedHarness(t, nil)
	h.service.secondFailures = 1
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "failure"})
	require.NoError(t, err)
	require.Equal(t, statelang.FA, parent.Status())
	require.NotNil(t, parent.Exception())
	require.Equal(t, 0, h.service.calls("Verify"))
	require.Equal(t, statelang.FA, h.child(t, parent, "InvokeChild").Status())
	require.Equal(t, 1, h.service.calls("First"))
	require.Equal(t, 1, h.service.calls("Second"))
}

func TestSubStateMachineForwardAfterReload(t *testing.T) {
	h := newNestedHarness(t, nil)
	h.service.secondFailures = 1
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "recover"})
	require.NoError(t, err)
	require.Equal(t, statelang.FA, parent.Status())
	childID := h.child(t, parent, "InvokeChild").ID()

	recovered, err := h.engine(t).Forward(context.Background(), parent.ID(), nil)
	require.NoError(t, err)
	require.Equal(t, statelang.SU, recovered.Status())
	require.Nil(t, recovered.Exception())
	require.Equal(t, "verified:child:recover:done", recovered.EndParams()["verified"])
	recoveredChild := h.child(t, recovered, "InvokeChild")
	require.Equal(t, childID, recoveredChild.ID())
	require.Nil(t, recoveredChild.Exception())
	reloaded, err := h.engine(t).ReloadStateMachineInstance(context.Background(), parent.ID())
	require.NoError(t, err)
	require.Nil(t, reloaded.Exception())
	require.Equal(t, 1, h.service.calls("First"), "successful child work must not run again")
	require.Equal(t, 2, h.service.calls("Second"))
	require.Equal(t, 1, h.service.calls("Verify"))
	var childCount int
	require.NoError(t, h.db.QueryRow("SELECT COUNT(*) FROM seata_state_machine_inst WHERE parent_id IS NOT NULL AND parent_id != ''").Scan(&childCount))
	require.Equal(t, 1, childCount, "Forward must reuse the original child instance")
}

func TestSubStateMachineConsecutiveForwardsAfterReload(t *testing.T) {
	h := newNestedHarness(t, nil)
	h.service.secondFailures = 2
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "retry-twice"})
	require.NoError(t, err)
	require.Equal(t, statelang.FA, parent.Status())
	childID := h.child(t, parent, "InvokeChild").ID()

	failedAgain, err := h.engine(t).Forward(context.Background(), parent.ID(), nil)
	require.NoError(t, err)
	require.Equal(t, statelang.FA, failedAgain.Status())
	require.NotNil(t, failedAgain.Exception())
	require.Equal(t, childID, h.child(t, failedAgain, "InvokeChild").ID())
	require.Equal(t, 1, h.service.calls("First"))
	require.Equal(t, 2, h.service.calls("Second"))
	require.Equal(t, 0, h.service.calls("Verify"))

	recovered, err := h.engine(t).Forward(context.Background(), parent.ID(), nil)
	require.NoError(t, err)
	require.Equal(t, statelang.SU, recovered.Status())
	require.Nil(t, recovered.Exception())
	require.Equal(t, "verified:child:retry-twice:done", recovered.EndParams()["verified"])
	recoveredChild := h.child(t, recovered, "InvokeChild")
	require.Equal(t, childID, recoveredChild.ID())
	require.Nil(t, recoveredChild.Exception())
	reloaded, err := h.engine(t).ReloadStateMachineInstance(context.Background(), parent.ID())
	require.NoError(t, err)
	require.Nil(t, reloaded.Exception())
	require.Equal(t, 1, h.service.calls("First"))
	require.Equal(t, 3, h.service.calls("Second"))
	require.Equal(t, 1, h.service.calls("Verify"))
	var childCount int
	require.NoError(t, h.db.QueryRow("SELECT COUNT(*) FROM seata_state_machine_inst WHERE parent_id IS NOT NULL AND parent_id != ''").Scan(&childCount))
	require.Equal(t, 1, childCount)
}

func TestSubStateMachineUpdateModeForwardThenCompensate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
	}{{"one_retry", 1}, {"two_retries", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newNestedHarness(t, nil, func(def map[string]any) {
				def["IsRetryPersistModeUpdate"] = true
			})
			h.service.secondFailures = tc.failures
			parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "update-mode"})
			require.NoError(t, err)
			require.Equal(t, statelang.FA, parent.Status())
			childID := h.child(t, parent, "InvokeChild").ID()
			var originalParentNodeID, originalChildNodeID string
			require.NoError(t, h.db.QueryRow("SELECT id FROM seata_state_inst WHERE machine_inst_id = ? AND name = ?", parent.ID(), "InvokeChild").Scan(&originalParentNodeID))
			require.NoError(t, h.db.QueryRow("SELECT id FROM seata_state_inst WHERE machine_inst_id = ? AND name = ?", childID, "SecondTask").Scan(&originalChildNodeID))
			for attempt := 1; attempt <= tc.failures; attempt++ {
				parent, err = h.engine(t).Forward(context.Background(), parent.ID(), nil)
				require.NoError(t, err)
				if attempt < tc.failures {
					require.Equal(t, statelang.FA, parent.Status())
				} else {
					require.Equal(t, statelang.SU, parent.Status())
					require.Nil(t, parent.Exception())
				}
				require.Equal(t, childID, h.child(t, parent, "InvokeChild").ID())
				var parentNodeID, childNodeID string
				require.NoError(t, h.db.QueryRow("SELECT id FROM seata_state_inst WHERE machine_inst_id = ? AND name = ?", parent.ID(), "InvokeChild").Scan(&parentNodeID))
				require.NoError(t, h.db.QueryRow("SELECT id FROM seata_state_inst WHERE machine_inst_id = ? AND name = ?", childID, "SecondTask").Scan(&childNodeID))
				require.Equal(t, originalParentNodeID, parentNodeID)
				require.Equal(t, originalChildNodeID, childNodeID)
			}
			require.Equal(t, 1, h.service.calls("First"))
			require.Equal(t, tc.failures+1, h.service.calls("Second"))
			require.Equal(t, 1, h.service.calls("Verify"))
			compensated, err := h.engine(t).Compensate(context.Background(), parent.ID(), nil)
			require.NoError(t, err)
			require.Equal(t, statelang.SU, compensated.CompensationStatus())
			require.Equal(t, statelang.SU, h.child(t, compensated, "InvokeChild").CompensationStatus())
			require.Equal(t, 1, h.service.calls("UndoFirst"))
			require.Equal(t, 1, h.service.calls("UndoSecond"))
			var childCount, parentNodeCount, childNodeCount int
			require.NoError(t, h.db.QueryRow("SELECT COUNT(*) FROM seata_state_machine_inst WHERE parent_id IS NOT NULL AND parent_id != ''").Scan(&childCount))
			require.NoError(t, h.db.QueryRow("SELECT COUNT(*) FROM seata_state_inst WHERE machine_inst_id = ? AND name = ?", parent.ID(), "InvokeChild").Scan(&parentNodeCount))
			require.NoError(t, h.db.QueryRow("SELECT COUNT(*) FROM seata_state_inst WHERE machine_inst_id = ? AND name = ?", childID, "SecondTask").Scan(&childNodeCount))
			require.Equal(t, 1, childCount)
			require.Equal(t, 1, parentNodeCount)
			require.Equal(t, 1, childNodeCount)
		})
	}
}

func TestSubStateMachineGeneratedCompensationOnParentFailure(t *testing.T) {
	h := newNestedHarness(t, addNestedCompensationCatch)
	h.service.verifyFailures = 1
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "rollback"})
	require.NoError(t, err)
	require.Equal(t, statelang.SU, parent.CompensationStatus(), "parent exception: %v", parent.Exception())
	require.Equal(t, statelang.FA, parent.Status())
	require.Equal(t, statelang.SU, h.child(t, parent, "InvokeChild").CompensationStatus())
	require.Equal(t, 1, h.service.calls("UndoFirst"))
	require.Equal(t, 1, h.service.calls("UndoSecond"))
}

func TestSubStateMachineWithoutPersistentLog(t *testing.T) {
	h := newNestedHarness(t, addNestedCompensationCatch)
	h.service.verifyFailures = 1
	engine := h.engine(t)
	cfg := engine.StateMachineConfig.(*config.DefaultStateMachineConfig)
	noop := &config.NoopStateLogStore{}
	cfg.SetStateLogStore(noop)
	cfg.SetStateLogRepository(noop)
	parent, err := engine.Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "memory"})
	require.NoError(t, err)
	require.Equal(t, statelang.FA, parent.Status())
	require.Equal(t, statelang.SU, parent.CompensationStatus())
	require.Equal(t, 1, h.service.calls("First"))
	require.Equal(t, 1, h.service.calls("UndoFirst"))
	require.Equal(t, 1, h.service.calls("UndoSecond"))
}

func TestSubStateMachineCustomCompensation(t *testing.T) {
	h := newNestedHarness(t, func(def map[string]any) {
		addNestedCompensationCatch(def)
		states := def["States"].(map[string]any)
		states["InvokeChild"].(map[string]any)["CompensateState"] = "CustomUndo"
		states["CustomUndo"] = map[string]any{
			"Type": "ServiceTask", "ServiceType": "local", "ServiceName": "nestedService",
			"ServiceMethod": "CustomUndo", "IsForCompensation": true,
		}
	})
	h.service.verifyFailures = 1
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "custom"})
	require.NoError(t, err)
	require.Equal(t, statelang.SU, parent.CompensationStatus())
	require.Equal(t, 1, h.service.calls("CustomUndo"))
	require.Equal(t, 0, h.service.calls("UndoFirst"))
	require.Equal(t, 0, h.service.calls("UndoSecond"))
	require.Empty(t, h.child(t, parent, "InvokeChild").CompensationStatus())
}

func TestSubStateMachineCompensationRetryAfterReload(t *testing.T) {
	h := newNestedHarness(t, nil)
	h.service.undoFirstFailures = 1
	parent, err := h.engine(t).Start(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "retry-undo"})
	require.NoError(t, err)
	childID := h.child(t, parent, "InvokeChild").ID()
	first, err := h.engine(t).Compensate(context.Background(), parent.ID(), nil)
	require.NoError(t, err)
	require.NotEqual(t, statelang.SU, first.CompensationStatus())

	retried, err := h.engine(t).Compensate(context.Background(), parent.ID(), nil)
	require.NoError(t, err)
	require.Equal(t, statelang.SU, retried.CompensationStatus())
	require.Equal(t, statelang.SU, h.child(t, retried, "InvokeChild").CompensationStatus())
	require.Equal(t, childID, h.child(t, retried, "InvokeChild").ID())
	require.Equal(t, 1, h.service.calls("First"))
	require.Equal(t, 1, h.service.calls("Second"))
	require.Equal(t, 2, h.service.calls("UndoFirst"))
	require.Equal(t, 1, h.service.calls("UndoSecond"), "successful compensation must not run again")
	_, err = h.engine(t).Compensate(context.Background(), parent.ID(), nil)
	require.NoError(t, err)
	require.Equal(t, 2, h.service.calls("UndoFirst"), "terminal compensation must be idempotent")
	require.Equal(t, 1, h.service.calls("UndoSecond"))
}

func TestSubStateMachineMultipleLevels(t *testing.T) {
	h := newNestedHarness(t, nil)
	root, err := h.engine(t).Start(context.Background(), "NestedGrandparent", nestedTenant, map[string]any{"rootSeed": "tree"})
	require.NoError(t, err)
	require.Equal(t, statelang.SU, root.Status())
	require.Equal(t, "verified:child:tree:done", root.EndParams()["finalResult"])
	parent := h.child(t, root, "InvokeParent")
	child := h.child(t, parent, "InvokeChild")
	require.Equal(t, nestedTenant, parent.TenantID())
	require.Equal(t, nestedTenant, child.TenantID())
	compensated, err := h.engine(t).Compensate(context.Background(), root.ID(), nil)
	require.NoError(t, err)
	require.Equal(t, statelang.SU, compensated.CompensationStatus())
	reloadedChild, err := h.engine(t).ReloadStateMachineInstance(context.Background(), child.ID())
	require.NoError(t, err)
	require.Equal(t, statelang.SU, reloadedChild.CompensationStatus())
	require.Equal(t, 1, h.service.calls("UndoFirst"))
	require.Equal(t, 1, h.service.calls("UndoSecond"))
}

func TestSubStateMachineAsyncWaitsForChildAndCallsBackOnce(t *testing.T) {
	h := newNestedHarness(t, nil)
	h.service.entered, h.service.release = make(chan struct{}), make(chan struct{})
	callback := &nestedCallback{done: make(chan struct{})}
	parent, err := h.engine(t).StartAsync(context.Background(), "NestedParent", nestedTenant, map[string]any{"seed": "async"}, callback)
	require.NoError(t, err)
	select {
	case <-h.service.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("child did not start")
	}
	select {
	case <-callback.done:
		t.Fatal("parent callback ran while its child was still executing")
	default:
	}
	require.Equal(t, 0, h.service.calls("Verify"))
	close(h.service.release)
	select {
	case <-callback.done:
	case <-time.After(3 * time.Second):
		t.Fatal("parent callback did not run")
	}
	callback.mu.Lock()
	require.NoError(t, callback.err)
	require.Equal(t, parent.ID(), callback.instance.ID())
	require.Equal(t, statelang.SU, callback.instance.Status())
	require.Equal(t, "verified:child:async:done", callback.instance.EndParams()["verified"])
	callback.mu.Unlock()
	require.Never(t, func() bool { return callback.calls() != 1 }, 30*time.Millisecond, time.Millisecond)
}

func TestSubStateMachinePropagatesContextCancellation(t *testing.T) {
	h := newNestedHarness(t, nil)
	engine := h.engine(t)
	cancelInvoker := &nestedCancelInvoker{entered: make(chan struct{})}
	engine.StateMachineConfig.(*config.DefaultStateMachineConfig).RegisterServiceInvoker("local", cancelInvoker)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan statelang.StateMachineInstance, 1)
	go func() {
		parent, _ := engine.Start(ctx, "NestedParent", nestedTenant, map[string]any{"seed": "cancel"})
		finished <- parent
	}()
	select {
	case <-cancelInvoker.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("child did not receive the invocation context")
	}
	cancel()
	select {
	case parent := <-finished:
		require.NotNil(t, parent)
		require.Equal(t, statelang.FA, parent.Status())
		require.NotNil(t, parent.Exception())
		require.Equal(t, []string{"First"}, cancelInvoker.methods, "cancelled child must stop before its next task and the parent next task")
	case <-time.After(3 * time.Second):
		t.Fatal("nested execution did not finish after cancellation")
	}
}

type nestedHarness struct {
	db      *sql.DB
	service *nestedService
}

func newNestedHarness(t *testing.T, changeParent func(map[string]any), changeMachines ...func(map[string]any)) *nestedHarness {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "nested.db"))
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	schema, err := os.ReadFile("../../../../../testdata/sql/saga/sqlite_init.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(schema))
	require.NoError(t, err)
	h := &nestedHarness{db: db, service: &nestedService{counts: make(map[string]int)}}
	engine := h.engine(t)
	for _, fixture := range []string{"child", "parent", "grandparent"} {
		content, err := os.ReadFile("../../../../../testdata/saga/nested/" + fixture + ".json")
		require.NoError(t, err)
		if len(changeMachines) > 0 || fixture == "parent" && changeParent != nil {
			var def map[string]any
			require.NoError(t, json.Unmarshal(content, &def))
			for _, change := range changeMachines {
				change(def)
			}
			if fixture == "parent" && changeParent != nil {
				changeParent(def)
			}
			content, err = json.Marshal(def)
			require.NoError(t, err)
		}
		machine, err := parser.NewJSONStateMachineParser().Parse(string(content))
		require.NoError(t, err)
		machine.SetTenantId(nestedTenant)
		machine.SetContent(string(content))
		require.NoError(t, engine.StateMachineConfig.StateMachineRepository().RegistryStateMachine(machine))
	}
	return h
}

func (h *nestedHarness) engine(t *testing.T) *ProcessCtrlStateMachineEngine {
	t.Helper()
	logStore := dbstore.NewStateLogStore(h.db, "seata_")
	langStore := dbstore.NewStateLangStore(h.db, "seata_")
	cfg, err := config.NewDefaultStateMachineConfig(
		config.WithEnableAsync(true), config.WithStateMachineResources(nil),
		config.WithStateLogStore(logStore), config.WithStateLogRepository(logStore),
		config.WithStateLangStore(langStore),
		config.WithStateMachineRepository(&nestedDefinitionRepository{StateLangStore: langStore}),
	)
	require.NoError(t, err)
	cfg.SetSagaBranchRegisterEnable(false)
	cfg.ServiceInvokerManager().ServiceInvoker("local").(*invoker.LocalServiceInvoker).RegisterService("nestedService", h.service)
	return &ProcessCtrlStateMachineEngine{StateMachineConfig: cfg}
}

func (h *nestedHarness) child(t *testing.T, parent statelang.StateMachineInstance, node string) statelang.StateMachineInstance {
	t.Helper()
	var forward statelang.StateInstance
	for _, instance := range parent.StateList() {
		if instance.Name() == node && instance.StateIDCompensatedFor() == "" &&
			(instance.StateIDRetriedFor() == "" || instance.StateIDRetriedFor() == instance.ID()) {
			forward = instance
			break
		}
	}
	require.NotNil(t, forward)
	children, err := dbstore.NewStateLogStore(h.db, "seata_").GetStateMachineInstanceByParentId(pcext.GenerateParentId(forward))
	require.NoError(t, err)
	require.Len(t, children, 1)
	require.Equal(t, pcext.GenerateParentId(forward), children[0].ParentID())
	child, err := h.engine(t).ReloadStateMachineInstance(context.Background(), children[0].ID())
	require.NoError(t, err)
	return child
}

func addNestedCompensationCatch(def map[string]any) {
	states := def["States"].(map[string]any)
	states["Verify"].(map[string]any)["Catch"] = []any{map[string]any{"Exceptions": []any{"parent verification failed"}, "Next": "Rollback"}}
	states["Rollback"] = map[string]any{"Type": "CompensationTrigger", "Next": "Failed"}
	states["Failed"] = map[string]any{"Type": "Fail", "ErrorCode": "ParentFailed"}
}

// Every lookup reparses the persisted definition, as happens after restarting
// an application with an empty definition cache.
type nestedDefinitionRepository struct{ *dbstore.StateLangStore }

func (r *nestedDefinitionRepository) parsed(machine statelang.StateMachine, err error) (statelang.StateMachine, error) {
	if err != nil || machine == nil {
		return nil, err
	}
	parsed, err := parser.NewJSONStateMachineParser().Parse(machine.Content())
	if err != nil {
		return nil, err
	}
	parsed.SetID(machine.ID())
	parsed.SetTenantId(machine.TenantId())
	parsed.SetContent(machine.Content())
	return parsed, nil
}

func (r *nestedDefinitionRepository) GetStateMachineById(id string) (statelang.StateMachine, error) {
	return r.parsed(r.StateLangStore.GetStateMachineById(id))
}

func (r *nestedDefinitionRepository) GetLastVersionStateMachine(name, tenant string) (statelang.StateMachine, error) {
	return r.parsed(r.StateLangStore.GetLastVersionStateMachine(name, tenant))
}

func (r *nestedDefinitionRepository) GetStateMachineByNameAndTenantId(name, tenant string) (statelang.StateMachine, error) {
	return r.GetLastVersionStateMachine(name, tenant)
}

func (r *nestedDefinitionRepository) RegistryStateMachine(machine statelang.StateMachine) error {
	machine.SetID(machine.Name())
	machine.SetCreateTime(time.Now())
	return r.StoreStateMachine(machine)
}

func (r *nestedDefinitionRepository) RegistryStateMachineByReader(reader io.Reader) error {
	content, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	machine, err := parser.NewJSONStateMachineParser().Parse(string(content))
	if err != nil {
		return err
	}
	machine.SetContent(string(content))
	machine.SetTenantId(nestedTenant)
	return r.RegistryStateMachine(machine)
}

type nestedService struct {
	mu                sync.Mutex
	counts            map[string]int
	secondFailures    int
	verifyFailures    int
	undoFirstFailures int
	entered           chan struct{}
	release           chan struct{}
}

func (s *nestedService) First(input map[string]any) (string, error) {
	s.record("First")
	if s.entered != nil {
		close(s.entered)
		<-s.release
	}
	value, ok := input["value"].(string)
	if !ok {
		return "", errors.New("missing child value input")
	}
	return "child:" + value, nil
}

func (s *nestedService) Second(input string) (string, error) {
	if s.record("Second") <= s.secondFailures {
		return "", errors.New("second task failed")
	}
	return input + ":done", nil
}

func (s *nestedService) Verify(input string) (string, error) {
	if s.record("Verify") <= s.verifyFailures {
		return "", errors.New("parent verification failed")
	}
	return "verified:" + input, nil
}

func (s *nestedService) CustomUndo() string { s.record("CustomUndo"); return "custom" }

func (s *nestedService) UndoFirst() (string, error) {
	if s.record("UndoFirst") <= s.undoFirstFailures {
		return "", errors.New("compensation failed")
	}
	return "undone", nil
}

func (s *nestedService) UndoSecond() string { s.record("UndoSecond"); return "undone" }

func (s *nestedService) record(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[method]++
	return s.counts[method]
}

func (s *nestedService) calls(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[method]
}

type nestedCallback struct {
	mu       sync.Mutex
	done     chan struct{}
	count    int
	instance statelang.StateMachineInstance
	err      error
}

func (c *nestedCallback) OnFinished(_ context.Context, _ process_ctrl.ProcessContext, instance statelang.StateMachineInstance) {
	c.complete(instance, nil)
}

func (c *nestedCallback) OnError(_ context.Context, _ process_ctrl.ProcessContext, instance statelang.StateMachineInstance, err error) {
	c.complete(instance, err)
}

func (c *nestedCallback) complete(instance statelang.StateMachineInstance, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count++
	c.instance, c.err = instance, err
	if c.count == 1 {
		close(c.done)
	}
}

func (c *nestedCallback) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

type nestedCancelInvoker struct {
	entered chan struct{}
	once    sync.Once
	methods []string
}

func (i *nestedCancelInvoker) Invoke(ctx context.Context, _ []any, task state.ServiceTaskState) ([]reflect.Value, error) {
	i.methods = append(i.methods, task.ServiceMethod())
	i.once.Do(func() { close(i.entered) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func (i *nestedCancelInvoker) Close(context.Context) error { return nil }
