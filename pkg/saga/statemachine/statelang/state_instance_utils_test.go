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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLatestCompensationStatesWithEqualTimestamps(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	attempt := func(id string, status ExecutionStatus) StateInstance {
		instance := NewStateInstanceImpl()
		instance.SetID(id)
		instance.SetStateIDCompensatedFor("forward")
		instance.SetStartedTime(now)
		instance.SetEndTime(now)
		instance.SetStatus(status)
		return instance
	}
	failed := attempt("forward-9", FA)
	succeeded := attempt("forward-10", SU)
	for _, states := range [][]StateInstance{{failed, succeeded}, {succeeded, failed}} {
		latest := LatestCompensationStates(states)
		require.Same(t, succeeded, latest["forward"])
	}
	// Unknown custom IDs still use completion time to select a later attempt.
	custom := attempt("custom", FA)
	custom.SetEndTime(now.Add(time.Millisecond))
	require.Same(t, custom, LatestCompensationStates([]StateInstance{nil, custom, succeeded})["forward"])
	custom.SetStartedTime(now.Add(-time.Second))
	require.Same(t, succeeded, LatestCompensationStates([]StateInstance{nil, custom, succeeded})["forward"])
}
