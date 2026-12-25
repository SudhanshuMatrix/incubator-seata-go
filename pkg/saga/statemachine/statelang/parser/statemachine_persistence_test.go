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

package parser

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStateMachinePersistenceKeys(t *testing.T) {
	for _, test := range []struct {
		name       string
		jsonFields string
		yamlFields string
		want       bool
	}{
		{"canonical true", `"IsPersist":true,`, "IsPersist: true\n", true},
		{"canonical false", `"IsPersist":false,`, "IsPersist: false\n", false},
		{"legacy true", `"Persist":true,`, "Persist: true\n", true},
		{"legacy false", `"Persist":false,`, "Persist: false\n", false},
		{"canonical false overrides alias", `"IsPersist":false,"Persist":true,`, "IsPersist: false\nPersist: true\n", false},
		{"canonical true overrides alias", `"IsPersist":true,"Persist":false,`, "IsPersist: true\nPersist: false\n", true},
		{"default", "", "", false},
	} {
		for _, field := range []string{"Persist", "RetryPersistModeUpdate", "CompensatePersistModeUpdate"} {
			for _, format := range []string{"json", "yaml"} {
				t.Run(field+"/"+test.name+"/"+format, func(t *testing.T) {
					var content string
					if format == "json" {
						content = fmt.Sprintf(`{"Name":"Persistence","StartState":"Done",%s"States":{"Done":{"Type":"Succeed"}}}`, strings.ReplaceAll(test.jsonFields, "Persist", field))
					} else {
						content = "Name: Persistence\nStartState: Done\n" + strings.ReplaceAll(test.yamlFields, "Persist", field) + "States:\n  Done:\n    Type: Succeed\n"
					}
					machine, err := NewJSONStateMachineParser().Parse(content)
					require.NoError(t, err)
					var got bool
					switch field {
					case "Persist":
						got = machine.IsPersist()
					case "RetryPersistModeUpdate":
						got = machine.IsRetryPersistModeUpdate()
					case "CompensatePersistModeUpdate":
						got = machine.IsCompensatePersistModeUpdate()
					}
					require.Equal(t, test.want, got)
				})
			}
		}
	}
}

func TestStateMachinePersistenceRejectsInvalidCanonicalValue(t *testing.T) {
	for _, field := range []string{"IsPersist", "IsRetryPersistModeUpdate", "IsCompensatePersistModeUpdate"} {
		for _, content := range []string{
			fmt.Sprintf(`{"Name":"Persistence","%s":"true","States":{}}`, field),
			fmt.Sprintf("Name: Persistence\n%s: \"true\"\nStates: {}\n", field),
		} {
			_, err := NewJSONStateMachineParser().Parse(content)
			require.ErrorContains(t, err, field+" must be a boolean")
		}
	}
}
