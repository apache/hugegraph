// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The Java tests exercise the real ID lookups. Here check that the rendered
// script calls the graph helper and only traverses if the helper succeeds.
class FixtureTraversal {
    boolean called
    def V() { called = true; this }
    def limit(count) { assert count == 1; this }
    def count() { 0 }
}

class FixtureGraph {
    boolean ready
    int checks
    def schema() { this }
    void checkAttachedIndexesReady() {
        checks++
        if (!ready) {
            throw new IllegalStateException('Index by_age is INVALID (CREATED expected)')
        }
    }
}

def source = new File(args[0]).text
[true, false].each { ready ->
    def graph = new FixtureGraph(ready: ready)
    def g = new FixtureTraversal()
    try {
        assert new GroovyShell(new Binding(graph: graph, g: g)).evaluate(source) == 0
        assert ready
    } catch (IllegalStateException expected) {
        assert !ready
        assert expected.message == 'Index by_age is INVALID (CREATED expected)'
    }
    assert graph.checks == 1
    assert g.called == ready
}
println 'index readiness and count passed'
