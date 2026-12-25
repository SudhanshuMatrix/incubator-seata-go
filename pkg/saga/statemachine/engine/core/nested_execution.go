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
	"sync"

	"seata.apache.org/seata-go/v2/pkg/saga/statemachine/statelang"
)

type executionInstancesKey struct{}

// Execution-local references let a non-persisted parent compensate its children.
// A new recovery operation loads its instances from the configured log store.
type executionInstances struct {
	mu        sync.RWMutex
	instances map[string]statelang.StateMachineInstance
}

func withExecutionInstances(ctx context.Context) context.Context {
	if _, ok := ctx.Value(executionInstancesKey{}).(*executionInstances); ok {
		return ctx
	}
	return context.WithValue(ctx, executionInstancesKey{}, &executionInstances{
		instances: make(map[string]statelang.StateMachineInstance),
	})
}

func rememberInstance(ctx context.Context, instance statelang.StateMachineInstance) {
	if instance == nil || instance.ID() == "" {
		return
	}
	if instances, ok := ctx.Value(executionInstancesKey{}).(*executionInstances); ok {
		instances.mu.Lock()
		instances.instances[instance.ID()] = instance
		instances.mu.Unlock()
	}
}

func executionInstance(ctx context.Context, id string) statelang.StateMachineInstance {
	if instances, ok := ctx.Value(executionInstancesKey{}).(*executionInstances); ok {
		instances.mu.RLock()
		defer instances.mu.RUnlock()
		return instances.instances[id]
	}
	return nil
}

func (p ProcessCtrlStateMachineEngine) GetStateMachineInstancesByParentID(ctx context.Context, parentID string) ([]statelang.StateMachineInstance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if parentID == "" {
		return nil, fmt.Errorf("parent state execution ID is required")
	}
	byID := make(map[string]statelang.StateMachineInstance)
	var result []statelang.StateMachineInstance
	if instances, ok := ctx.Value(executionInstancesKey{}).(*executionInstances); ok {
		instances.mu.RLock()
		for id, instance := range instances.instances {
			if instance.ParentID() == parentID {
				byID[id] = instance
				result = append(result, instance)
			}
		}
		instances.mu.RUnlock()
	}
	if store := p.StateMachineConfig.StateLogStore(); store != nil {
		persisted, err := store.GetStateMachineInstanceByParentId(parentID)
		if err != nil {
			return nil, err
		}
		for _, instance := range persisted {
			if instance == nil || instance.ParentID() != parentID || instance.ID() == "" {
				return nil, fmt.Errorf("invalid child instance for parent %s", parentID)
			}
			if _, exists := byID[instance.ID()]; exists {
				continue
			}
			loaded, err := p.reloadStateMachineInstance(ctx, instance.ID())
			if err != nil {
				return nil, err
			}
			if loaded == nil {
				return nil, fmt.Errorf("child instance %s no longer exists", instance.ID())
			}
			byID[loaded.ID()] = loaded
			result = append(result, loaded)
		}
	}
	return result, nil
}
