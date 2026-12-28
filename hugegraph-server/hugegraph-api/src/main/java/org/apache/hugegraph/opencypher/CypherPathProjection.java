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

package org.apache.hugegraph.opencypher;

import static org.opencypher.gremlin.translation.Tokens.PATH_EDGE;
import static org.opencypher.gremlin.translation.Tokens.PROJECTION_ID;
import static org.opencypher.gremlin.translation.Tokens.PROJECTION_INV;
import static org.opencypher.gremlin.translation.Tokens.PROJECTION_OUTV;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.opencypher.gremlin.translation.ir.TraversalHelper;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.ir.model.Is;
import org.opencypher.gremlin.translation.ir.model.IsRelationship;
import org.opencypher.gremlin.translation.ir.model.Project;
import org.opencypher.gremlin.translation.ir.model.SelectK;
import org.opencypher.gremlin.translation.ir.model.Unfold$;
import org.opencypher.v9_0.util.symbols.CypherType;
import org.opencypher.v9_0.util.symbols.ListType;
import org.opencypher.v9_0.util.symbols.PathType;

import scala.collection.JavaConverters;
import scala.collection.Seq;

final class CypherPathProjection {

    private CypherPathProjection() {
    }

    static Seq<GremlinStep> rewrite(Seq<GremlinStep> ir, Collection<CypherType> returnTypes) {
        for (CypherType type : returnTypes) {
            while (type instanceof ListType list) {
                type = list.innerType();
            }
            if (type instanceof PathType) {
                return TraversalHelper.mapTraversals(CypherPathProjection::projectEdges, ir);
            }
        }
        return ir;
    }

    private static Seq<GremlinStep> projectEdges(Seq<GremlinStep> steps) {
        // translation 1.0.4 aggregates edges under the MATCH variable but
        // looks them up by the RETURN alias. Read edges from this path instead.
        if (steps.size() < 3 || !(steps.head() instanceof SelectK select) ||
            select.selectKeys().size() != 1 || !select.selectKeys().head().startsWith(PATH_EDGE) ||
            steps.apply(1) != Unfold$.MODULE$ || !(steps.apply(2) instanceof Project project) ||
            !JavaConverters.seqAsJavaList(project.keys()).equals(
                    List.of(PROJECTION_ID, PROJECTION_INV, PROJECTION_OUTV))) {
            return steps;
        }

        // Keep the translator's id(), inV() and outV() projections so a
        // reverse traversal still reports the stored direction.
        List<GremlinStep> local = new ArrayList<>(JavaConverters.seqAsJavaList(steps));
        local.set(0, Unfold$.MODULE$);
        local.set(1, new Is(new IsRelationship()));
        return JavaConverters.asScalaBuffer(local).toList();
    }
}
