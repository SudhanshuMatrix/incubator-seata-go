<!--
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements.  See the NOTICE file distributed with
 this work for additional information regarding copyright ownership.
 The ASF licenses this file to You under the Apache License, Version 2.0
 (the "License"); you may not use this file except in compliance with
 the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
-->

# Nested Saga state machines

A `SubStateMachine` task runs another registered state machine and waits for it to finish. It supports the usual task input and output mappings, exception routing, forward recovery, and compensation. A child can contain another `SubStateMachine` task.

The task's name identifies the node in the parent graph. `StateMachineName` identifies the child definition. These names can differ:

```json
{
  "Name": "OrderFlow",
  "Version": "1.0.0",
  "IsPersist": true,
  "StartState": "ReserveInventory",
  "States": {
    "ReserveInventory": {
      "Type": "SubStateMachine",
      "StateMachineName": "InventoryFlow",
      "Input": [{
        "orderId": "$CEL{elContext['orderId']}",
        "quantity": "$CEL{elContext['quantity']}"
      }],
      "Output": {
        "reservationId": "$CEL{elContext['reservationId']}"
      },
      "Next": "Success"
    },
    "Success": {"Type": "Succeed"}
  }
}
```

Register `InventoryFlow` under the same tenant as `OrderFlow`. Its start parameters contain `orderId` and `quantity`. Its ordinary service tasks can publish `reservationId` through their `Output` mappings, making that value available in the child's end parameters and then in the parent's output mapping.

| Field | Behavior |
| --- | --- |
| `StateMachineName` | Required, nonempty name of the child definition. The parent tenant selects the child definition. |
| `Input` | Omit for an empty parameter map, or provide one map argument. Expressions use the parent's current variables. Multiple arguments and scalar arguments are rejected. |
| `Output` | Maps the child's end parameters into the parent's current variables. Expressions use the child's end parameter map. |
| `Next` | Parent node to execute after the child succeeds. |
| `Catch` | Routes child startup, execution, or recovery failures using normal task exception handling. |
| `CompensateState` | Optional custom compensation node. Omitting it generates a node that compensates the child. |

The reserved `_parent_id_` parameter links a child to the original parent task execution. The engine sets it and removes it from the child's business parameters. Each invocation has its own link, including separate nodes that call the same child definition. Nested children use the parent's tenant and transaction context.

## Starting and inspecting an execution

Use the same registration and service invoker setup as an ordinary Saga. The examples in [the quick start](quickstart.md) cover engine configuration. Complete nested definitions used by the integration tests are in [testdata/saga/nested](../testdata/saga/nested).

```go
instance, err := engine.Start(ctx, "OrderFlow", tenantID, map[string]any{
    "orderId": "order-42",
    "quantity": 2,
})
if err != nil {
    return err
}
if instance.Status() != statelang.SU {
    return instance.Exception()
}
reservationID := instance.EndParams()["reservationId"]
```

An API call can return an instance whose execution status is `FA`; inspect its status and exception as well as the returned error. A failed child does not advance to the parent's `Next` node.

`StartAsync` returns after submitting the parent execution. The parent waits for each child to finish before routing onward, and its callback is called once for the completed parent flow. Children execute synchronously within that asynchronous flow. The supplied context reaches child execution and service invokers. Cancellation is cooperative: invokers and services must observe the context to interrupt ongoing work.

## Compensation

An omitted `CompensateState` generates compensation for the child. When the parent reaches a `CompensationTrigger`, that generated node calls `Compensate` on the child and checks its compensation status. The child compensates its eligible service tasks, including nested children, using the normal compensation rules.

Route a later parent failure to a compensation trigger to undo an already successful child:

```json
{
  "Charge": {
    "Type": "ServiceTask",
    "ServiceType": "local",
    "ServiceName": "paymentService",
    "ServiceMethod": "Charge",
    "Catch": [{
      "Exceptions": ["payment failed"],
      "Next": "Rollback"
    }],
    "Next": "Success"
  },
  "Rollback": {"Type": "CompensationTrigger", "Next": "Failed"},
  "Failed": {"Type": "Fail", "ErrorCode": "OrderFailed"}
}
```

Set the nested task's `Next` to `Charge` in this example. Compensation is requested by the trigger or by an explicit `engine.Compensate` call; a failure by itself does not request rollback.

Exception entries match text in the Go error message; use the error text returned by the service or invoker.

To take over compensation, set `CompensateState` on the nested task to a normal compensation task in the parent definition. That custom task replaces the generated child compensation. It is responsible for the intended rollback behavior.

## Persistence and recovery

For recovery across API calls or process restarts, configure a durable `StateLogStore` and `StateLangStore`, register the parent and child definitions, and enable `IsPersist` on the definitions. Reloaded instances and task outputs are deserialized from the log store. Output mappings reconstruct parent variables when end parameters need replaying.

```go
reloaded, err := engine.ReloadStateMachineInstance(ctx, parentInstanceID)
recovered, err := engine.Forward(ctx, parentInstanceID, replacementParams)
compensated, err := engine.Compensate(ctx, parentInstanceID, replacementParams)
```

Choose the operation appropriate for the saved execution. `Forward` on a failed nested task finds its original child and resumes that child. Successful child tasks are retained rather than started again. Consecutive retries continue to refer to the original child invocation, including when every retry loads fresh records from the log store.

Machine-level `IsRetryPersistModeUpdate: true` keeps the original task row and ID when a retry updates its status. Nested forward recovery and subsequent compensation use the same child link in both update mode and the default mode that records separate retry attempts.

`Compensate` finds the original child even after a reload. Repeating it after a failed compensation retries unfinished compensation work; successful compensation work is retained. A completed compensation is idempotent. Generated compensation names are stable when definitions are parsed again.

The default no-op log store supports nested execution and generated compensation during the same parent execution. A new recovery operation requires persisted records; execution-local references are released with the operation's context.

Custom engine implementations can expose `engine.NestedStateMachineEngine` to resolve children through `GetStateMachineInstancesByParentID`. Otherwise, nested tasks use the configured log store's parent lookup. A lookup must identify the single child belonging to the original parent task execution.

Run the SQLite integration suite with:

```sh
go test ./pkg/saga/statemachine/engine/core -run '^TestSubStateMachine' -count=1
```

The suite covers input/output mapping, tenant and parent links, child failures, compensation choices, consecutive forward recovery in both persistence modes, compensation retry, multiple nesting levels, context cancellation, asynchronous completion, and execution with the no-op log store.
