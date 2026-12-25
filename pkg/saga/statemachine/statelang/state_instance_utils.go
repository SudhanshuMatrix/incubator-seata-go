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

package statelang

import (
	"strconv"
	"strings"
)

// LatestCompensationStates selects the final attempt for each forward state.
// SQL timestamp precision can make several starts equal; compare generated
// attempt numbers numerically rather than relying on lexical row order.
func LatestCompensationStates(states []StateInstance) map[string]StateInstance {
	latest := make(map[string]StateInstance)
	for _, instance := range states {
		if instance == nil || instance.StateIDCompensatedFor() == "" {
			continue
		}
		key := instance.StateIDCompensatedFor()
		previous := latest[key]
		if previous == nil || laterCompensationAttempt(instance, previous, key) {
			latest[key] = instance
		}
	}
	return latest
}

func laterCompensationAttempt(current, previous StateInstance, forwardID string) bool {
	if !current.StartedTime().Equal(previous.StartedTime()) {
		return current.StartedTime().After(previous.StartedTime())
	}
	prefix := forwardID + "-"
	if strings.HasPrefix(current.ID(), prefix) && strings.HasPrefix(previous.ID(), prefix) {
		currentIndex, currentErr := strconv.Atoi(strings.TrimPrefix(current.ID(), prefix))
		previousIndex, previousErr := strconv.Atoi(strings.TrimPrefix(previous.ID(), prefix))
		if currentErr == nil && previousErr == nil && currentIndex != previousIndex {
			return currentIndex > previousIndex
		}
	}
	if !current.EndTime().Equal(previous.EndTime()) {
		return current.EndTime().After(previous.EndTime())
	}
	// Preserve execution-list order when a custom store has no finer ordering.
	return !current.UpdatedTime().Before(previous.UpdatedTime())
}
