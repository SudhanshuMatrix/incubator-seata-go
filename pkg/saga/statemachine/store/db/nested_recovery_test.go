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

package db

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"seata.apache.org/seata-go/v2/pkg/protocol/branch"
	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
)

func TestNestedMachineRootTransactionID(t *testing.T) {
	tests := []struct {
		name    string
		id      string
		parent  string
		rows    [][2]string
		want    string
		wantErr string
	}{
		{name: "root", id: "[::1]:8091:42", want: "[::1]:8091:42"},
		{name: "child", id: "child", parent: "[::1]:8091:42:step", rows: [][2]string{{"[::1]:8091:42", ""}}, want: "[::1]:8091:42"},
		{name: "grandchild", id: "grandchild", parent: "child:step", rows: [][2]string{{"child", "root:step"}, {"root", ""}}, want: "root"},
		{name: "malformed", id: "child", parent: "invalid", wantErr: "invalid parent"},
		{name: "missing", id: "child", parent: "missing:step", wantErr: "no target selected"},
		{name: "cycle", id: "child", parent: "one:step", rows: [][2]string{{"one", "two:step"}, {"two", "one:step"}}, wantErr: "cycle"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database, err := sql.Open("sqlite3", ":memory:")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, database.Close()) })
			database.SetMaxOpenConns(1)
			schema, err := readInitSQL()
			require.NoError(t, err)
			_, err = database.Exec(schema)
			require.NoError(t, err)
			for _, row := range tt.rows {
				_, err := database.Exec(`INSERT INTO seata_state_machine_inst (id,machine_id,tenant_id,parent_id,gmt_started,gmt_updated) VALUES (?,?,?,?,?,?)`, row[0], "definition", "tenant", row[1], time.Now(), time.Now())
				require.NoError(t, err)
			}
			instance := statelang.NewStateMachineInstanceImpl()
			instance.SetID(tt.id)
			instance.SetParentID(tt.parent)
			store := NewStateLogStore(database, "seata_")
			got, err := store.rootMachineInstanceID(instance)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.want, got)
			}
		})
	}
}

func TestRetryStateIDsRemainUniqueAcrossRecovery(t *testing.T) {
	machine := statelang.NewStateMachineInstanceImpl()
	add := func(id, retry string) statelang.StateInstance {
		instance := statelang.NewStateInstanceImpl()
		instance.SetID(id)
		instance.SetStateIDRetriedFor(retry)
		machine.PutState(id, instance)
		return instance
	}
	add("branch", "")
	add("branch.1", "branch")
	previous := add("branch.2", "branch.1")
	attempt := statelang.NewStateInstanceImpl()
	attempt.SetStateMachineInstance(machine)
	attempt.SetStateIDRetriedFor(previous.ID())
	store := &StateLogStore{}
	id, err := store.generateRetryStateInstanceId(attempt)
	require.NoError(t, err)
	require.Equal(t, "branch.3", id)
	attempt.SetStateIDCompensatedFor(previous.ID())
	original, err := store.findOutOriginalStateInstanceOfCompensateState(attempt)
	require.NoError(t, err)
	require.Equal(t, "branch", original.ID())

	attempt.SetStateIDRetriedFor("missing")
	_, err = store.generateRetryStateInstanceId(attempt)
	require.ErrorContains(t, err, "does not exist")
	add("cycle1", "cycle2")
	add("cycle2", "cycle1")
	attempt.SetStateIDRetriedFor("cycle1")
	_, err = store.generateRetryStateInstanceId(attempt)
	require.ErrorContains(t, err, "cycle")

	// Update mode's self-link is the canonical registered branch.
	add("updated", "updated")
	attempt.SetStateIDRetriedFor("updated")
	original, err = store.findOutOriginalStateInstanceOfRetryState(attempt)
	require.NoError(t, err)
	require.Equal(t, "updated", original.ID())
}

func TestNestedExecutionsWithoutBusinessKeysRemainDistinct(t *testing.T) {
	database, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	database.SetMaxOpenConns(1)
	schema, err := readInitSQL()
	require.NoError(t, err)
	_, err = database.Exec(schema)
	require.NoError(t, err)
	store := NewStateLogStore(database, "seata_")
	insert := func(id, key string) error {
		instance := statelang.NewStateMachineInstanceImpl()
		instance.SetID(id)
		instance.SetMachineID("definition")
		instance.SetTenantID("tenant")
		instance.SetBusinessKey(key)
		instance.SetStartedTime(time.Now())
		instance.SetUpdatedTime(time.Now())
		_, err := ExecuteUpdate(database, store.recordStateMachineStartedSql, execStateMachineInstanceStatementForInsert, statelang.StateMachineInstance(instance))
		return err
	}
	require.NoError(t, insert("parent", ""))
	require.NoError(t, insert("child", ""))
	var businessKey sql.NullString
	require.NoError(t, database.QueryRow("SELECT business_key FROM seata_state_machine_inst WHERE id = ?", "child").Scan(&businessKey))
	require.False(t, businessKey.Valid)
	require.NoError(t, insert("keyed", "order-42"))
	require.Error(t, insert("duplicate", "order-42"))
}

func TestNestedRecoveryReportsOriginalCoordinatorBranch(t *testing.T) {
	for _, tt := range []struct {
		name         string
		compensation bool
		status       statelang.ExecutionStatus
		want         branch.BranchStatus
	}{
		{"successful retry", false, statelang.SU, branch.BranchStatusPhasetwoCommitted},
		{"failed retry", false, statelang.FA, branch.BranchStatusPhaseoneFailed},
		{"successful compensation", true, statelang.SU, branch.BranchStatusPhasetwoRollbacked},
		{"failed compensation", true, statelang.FA, branch.BranchStatusPhasetwoRollbackFailedRetryable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			machine := mockMachineInstance("stateMachine")
			machine.SetID("root-transaction")
			machine.StateMachine().SetCompensatePersistModeUpdate(true)
			add := func(id, retry string) statelang.StateInstance {
				instance := statelang.NewStateInstanceImpl()
				instance.SetID(id)
				instance.SetName("NestedTask")
				instance.SetStateIDRetriedFor(retry)
				instance.SetStatus(statelang.SU)
				machine.PutState(id, instance)
				return instance
			}
			add("101", "")
			add("101.1", "101")
			attempt := add("101.2", "101.1")
			if tt.compensation {
				attempt = add("101.2-1", "")
				attempt.SetStateIDCompensatedFor("101.2")
			}
			attempt.SetStatus(tt.status)
			pc := mockProcessContext("stateMachine", machine)
			mockStateMachineConfig(pc)
			store := &StateLogStore{sagaTransactionalTemplate: &fakeSagaTemplate{}}
			require.NoError(t, store.branchReport(context.Background(), attempt, pc))
			globalFakeRM.mu.Lock()
			report := globalFakeRM.lastBranchReport
			globalFakeRM.mu.Unlock()
			require.Equal(t, int64(101), report.BranchId)
			require.Equal(t, "root-transaction", report.Xid)
			require.Equal(t, tt.want, report.Status)
		})
	}
}
