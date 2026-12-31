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

package org.apache.hugegraph.traversal.optimize;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.backend.page.PageInfo;
import org.apache.hugegraph.backend.page.PageState;
import org.apache.hugegraph.backend.query.NegativeLabelQuery;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.exception.NotSupportException;
import org.apache.hugegraph.id.EdgeId;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.iterator.FilterIterator;
import org.apache.hugegraph.query.Aggregate;
import org.apache.hugegraph.query.Condition;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.SchemaLabel;
import org.apache.hugegraph.structure.HugeEdge;
import org.apache.hugegraph.structure.HugeElement;
import org.apache.hugegraph.structure.HugeProperty;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.DataType;
import org.apache.hugegraph.type.define.Directions;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.util.CollectionUtil;
import org.apache.hugegraph.util.DateUtil;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.gremlin.process.traversal.Compare;
import org.apache.tinkerpop.gremlin.process.traversal.CompareType;
import org.apache.tinkerpop.gremlin.process.traversal.Contains;
import org.apache.tinkerpop.gremlin.process.traversal.NotP;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.PBiPredicate;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.HasContainerHolder;
import org.apache.tinkerpop.gremlin.process.traversal.step.TraversalParent;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.AndStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.ClassFilterStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.CoinStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.DedupGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.FilterStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.HasStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.IsStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.NoneStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.NotStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.OrStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.PathFilterStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.RangeGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.SampleGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.TailGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.TimeLimitStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.TraversalFilterStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ConstantStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.CountGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.CountLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.DedupLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ElementMapStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.FoldStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GraphStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GroupCountStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.GroupStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.IdStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.IndexStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.LabelStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MatchStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MaxGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MaxLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MeanGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MeanLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MinGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MinLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.NoOpBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.OrderGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.OrderLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.ProjectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.PropertiesStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.PropertyKeyStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.PropertyMapStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.PropertyValueStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.RangeLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.SampleLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.SumGlobalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.SumLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TailLocalStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.UnfoldStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.VertexStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.AggregateStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.GroupCountSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.GroupSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.IdentityStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.ProfileSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.SubgraphStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.TraversalSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ElementValueComparator;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.EmptyStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ProfileStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ReducingBarrierStep;
import org.apache.tinkerpop.gremlin.process.traversal.util.AndP;
import org.apache.tinkerpop.gremlin.process.traversal.util.ConnectiveP;
import org.apache.tinkerpop.gremlin.process.traversal.util.OrP;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.PropertyType;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

public final class TraversalUtil {

    private static final String CONNECTIVE_LABEL_STEP =
            "~hugegraph.connective-label-step";

    public static final String P_CALL = "P.";

    // Standard filters, current-value projections/reductions (including local
    // collection variants), and side effects that return the current traverser.
    // Exact classes keep extension subclasses conservative. History/state readers
    // (select/path/tree, sack/cap, labeled where/match), repeat/branches, mutations,
    // lambdas, custom folds and unknown steps are deliberately not admitted.
    private static final Set<Class<?>> CURRENT_ELEMENT_SUFFIX_STEPS = ImmutableSet.of(
            VertexStep.class, HugeVertexStep.class, HugeVertexStepByBatch.class,
            PropertiesStep.class, HasStep.class, LocalContainsStep.class,
            AndStep.class, OrStep.class, NotStep.class, TraversalFilterStep.class,
            IsStep.class, ClassFilterStep.class, NoneStep.class, CoinStep.class,
            RangeGlobalStep.class, TailGlobalStep.class, SampleGlobalStep.class,
            DedupGlobalStep.class, PathFilterStep.class, TimeLimitStep.class,
            NoOpBarrierStep.class, IdentityStep.class,
            IdStep.class, LabelStep.class, PropertyKeyStep.class, PropertyValueStep.class,
            PropertyMapStep.class, ElementMapStep.class, ProjectStep.class, ConstantStep.class,
            FoldStep.class, UnfoldStep.class, IndexStep.class,
            GroupStep.class, GroupCountStep.class,
            OrderGlobalStep.class, OrderLocalStep.class, RangeLocalStep.class, TailLocalStep.class,
            DedupLocalStep.class, SampleLocalStep.class,
            CountGlobalStep.class, SumGlobalStep.class, MinGlobalStep.class,
            MaxGlobalStep.class, MeanGlobalStep.class,
            CountLocalStep.class, SumLocalStep.class, MinLocalStep.class,
            MaxLocalStep.class, MeanLocalStep.class,
            AggregateStep.class,
            GroupSideEffectStep.class, GroupCountSideEffectStep.class,
            TraversalSideEffectStep.class,
            SubgraphStep.class, ProfileStep.class, ProfileSideEffectStep.class);

    public static HugeGraph getGraph(Step<?, ?> step) {
        HugeGraph graph = tryGetGraph(step);
        if (graph != null) {
            return graph;
        }
        throw new IllegalArgumentException("There is no graph in step: " + step);
    }

    public static HugeGraph tryGetGraph(Step<?, ?> step) {
        // TODO: remove these EmptyGraph judgments when upgrade tinkerpop (refer-tinkerpop#1699)
        Optional<Graph> graph = step.getTraversal()
                                    .getGraph()
                                    .filter(g -> !(g instanceof EmptyGraph));
        if (!graph.isPresent()) {
            TraversalParent parent = step.getTraversal().getParent();
            if (parent instanceof Traversal<?, ?> matchedTraversal) {
                Optional<Graph> parentGraph;
                parentGraph = matchedTraversal.asAdmin()
                                                        .getGraph()
                                                        .filter(g -> !(g instanceof EmptyGraph));
                if (parentGraph.isPresent()) {
                    step.getTraversal().setGraph(parentGraph.get());
                    return (HugeGraph) parentGraph.get();
                }
            }

            return null;
        }

        assert graph.get() instanceof HugeGraph;
        return (HugeGraph) graph.get();
    }

    public static void trySetGraph(Step<?, ?> step, HugeGraph graph) {
        if (graph == null || step == null || step.getTraversal() == null) {
            return;
        }

        // TODO: remove these EmptyGraph judgments when upgrade tinkerpop (refer-tinkerpop#1699)
        Optional<Graph> stepGraph = step.getTraversal()
                                        .getGraph()
                                        .filter(g -> !(g instanceof EmptyGraph));

        if (step instanceof TraversalParent traversalParent) {
            for (final Traversal.Admin<?, ?> local : traversalParent.getLocalChildren()) {
                if (local.getGraph().filter(g -> !(g instanceof EmptyGraph)).isPresent()) {
                    continue;
                }
                local.setGraph(graph);
            }
            for (final Traversal.Admin<?, ?> global :
                    traversalParent.getGlobalChildren()) {
                if (global.getGraph().filter(g -> !(g instanceof EmptyGraph)).isPresent()) {
                    continue;
                }
                global.setGraph(graph);
            }
        }

        if (stepGraph.isPresent()) {
            assert stepGraph.get() instanceof HugeGraph;
            return;
        }

        step.getTraversal().setGraph(graph);
    }

    public static void extractHasContainer(HugeGraphStep<?, ?> newStep,
                                           Traversal.Admin<?, ?> traversal) {
        if (hasUnsafeLabelInTraversal(traversal, newStep)) {
            prepareLocalHasContainers(newStep, traversal);
            return;
        }
        Step<?, ?> step = newStep.getNextStep();
        while (step instanceof HasStep || step instanceof NoOpBarrierStep) {
            Step<?, ?> nextStep = step.getNextStep();
            if (step instanceof HasStep) {
                HasContainerHolder<?, ?> holder =
                        (HasContainerHolder<?, ?>) step;
                boolean connectiveLabelStep =
                        removeConnectiveLabelStep(step);
                /*
                 * Range/neq predicates before match()/connective label filters
                 * may trigger a no-index query after nested filters add
                 * labels. Keep known-indexed predicates pushed down, and leave
                 * the rest for TinkerPop to evaluate.
                 */
                boolean followedByMatch = followedByMatchStep(step);
                Step<?, ?> afterPositiveLabelOrStep = null;
                if (hasMatchIndexSensitivePredicate(holder)) {
                    afterPositiveLabelOrStep =
                            extractPositiveLabelOnlyOrStep(newStep,
                                                           traversal,
                                                           step);
                    if (afterPositiveLabelOrStep != null) {
                        nextStep = afterPositiveLabelOrStep;
                    }
                }
                if (hasUnusableMatchPredicate(newStep, holder)) {
                    List<HasContainer> extracted;
                    if (followedByMatch) {
                        extracted = extractUsableHasContainers(newStep, holder);
                    } else if (connectiveLabelStep &&
                               hasLabelAfterUnusablePredicate(newStep, holder)) {
                        extracted = extractLabelHasContainers(newStep, holder);
                    } else {
                        if (afterPositiveLabelOrStep != null) {
                            step = nextStep;
                            continue;
                        }
                        if (hasUnsupportedLabelContainer(holder)) {
                            step = nextStep;
                            continue;
                        }
                        extracted = ImmutableList.of();
                    }
                    if (!extracted.isEmpty()) {
                        for (HasContainer has : extracted) {
                            holder.removeHasContainer(has);
                        }
                        if (holder.getHasContainers().isEmpty()) {
                            TraversalHelper.copyLabels(step,
                                                       step.getPreviousStep(),
                                                       false);
                            traversal.removeStep(step);
                        }
                        step = nextStep;
                        continue;
                    }
                    if (followedByMatch) {
                        step = nextStep;
                        continue;
                    }
                }
                if (extractHasContainers(newStep, holder)) {
                    TraversalHelper.copyLabels(step, step.getPreviousStep(), false);
                    traversal.removeStep(step);
                }
            }
            step = nextStep;
        }
    }

    private static boolean followedByMatchStep(Step<?, ?> step) {
        Step<?, ?> next = step.getNextStep();
        while (next instanceof HasStep ||
               next instanceof NoOpBarrierStep ||
               next instanceof IdentityStep) {
            next = next.getNextStep();
        }
        return next instanceof MatchStep;
    }

    private static Step<?, ?> extractPositiveLabelOnlyOrStep(
            HugeGraphStep<?, ?> newStep, Traversal.Admin<?, ?> traversal,
            Step<?, ?> step) {
        OrStep<?> orStep = positiveLabelOnlyOrStepAfter(step);
        if (orStep == null) {
            return null;
        }

        List<Object> labels = positiveLabelValuesOrNull(orStep);
        if (labels == null) {
            return null;
        }

        HasContainer has = new HasContainer(T.label.getAccessor(),
                                            P.within(labels));
        if (!GraphStep.processHasContainerIds(newStep, has)) {
            newStep.addHasContainer(has);
        }

        Step<?, ?> next = orStep.getNextStep();
        TraversalHelper.copyLabels(orStep, orStep.getPreviousStep(), false);
        traversal.removeStep(orStep);
        return next;
    }

    private static OrStep<?> positiveLabelOnlyOrStepAfter(Step<?, ?> step) {
        Step<?, ?> next = step.getNextStep();
        while (next instanceof NoOpBarrierStep ||
               next instanceof IdentityStep) {
            next = next.getNextStep();
        }
        if (!(next instanceof OrStep)) {
            return null;
        }
        return (OrStep<?>) next;
    }

    private static List<Object> positiveLabelValuesOrNull(OrStep<?> orStep) {
        List<Object> labels = new ArrayList<>();
        for (Traversal.Admin<?, ?> child : orStep.getLocalChildren()) {
            if (!collectPositiveLabelValues(child, labels)) {
                return null;
            }
        }
        return labels.isEmpty() ? null : labels;
    }

    private static boolean collectPositiveLabelValues(
            Traversal.Admin<?, ?> traversal, List<Object> labels) {
        if (traversal.getSteps().size() != 1) {
            return false;
        }
        Step<?, ?> step = traversal.getStartStep();
        if (!(step instanceof HasStep<?> hasStep)) {
            return false;
        }
        if (hasStep.getHasContainers().size() != 1) {
            return false;
        }
        HasContainer has = hasStep.getHasContainers().get(0);
        if (!isPositiveLabelContainer(has)) {
            return false;
        }
        addPositiveLabelValues(has, labels);
        return true;
    }

    private static void addPositiveLabelValues(HasContainer has,
                                               List<Object> labels) {
        P<?> predicate = has.getPredicate();
        PBiPredicate<?, ?> bp = predicate.getBiPredicate();
        if (bp == Compare.eq) {
            labels.add(predicate.getValue());
        } else {
            assert bp == Contains.within;
            labels.addAll((Collection<?>) predicate.getValue());
        }
    }

    private static boolean hasLabelAfterUnusablePredicate(HugeGraphStep<?, ?> step,
                                                          HasContainerHolder<?, ?> holder) {
        HugeGraph graph = tryGetGraph(step);
        boolean seenUnusablePredicate = false;
        for (HasContainer has : holder.getHasContainers()) {
            if (isPositiveLabelContainer(has)) {
                return seenUnusablePredicate;
            }
            if (hasMatchIndexSensitivePredicate(has) &&
                (graph == null || !hasUsableMatchIndex(graph, step, has))) {
                seenUnusablePredicate = true;
            }
        }
        return false;
    }

    private static boolean hasUnsupportedLabelContainer(
            HasContainerHolder<?, ?> holder) {
        for (HasContainer has : holder.getHasContainers()) {
            if (isLabelContainer(has) && !isPositiveLabelContainer(has)) {
                return true;
            }
        }
        return false;
    }

    static void markConnectiveLabelStep(Step<?, ?> step) {
        step.addLabel(CONNECTIVE_LABEL_STEP);
    }

    private static boolean removeConnectiveLabelStep(Step<?, ?> step) {
        boolean hasMarker = step.getLabels().contains(CONNECTIVE_LABEL_STEP);
        if (hasMarker) {
            step.removeLabel(CONNECTIVE_LABEL_STEP);
        }
        return hasMarker;
    }

    private static List<HasContainer> extractLabelHasContainers(
            HugeGraphStep<?, ?> step, HasContainerHolder<?, ?> holder) {
        List<HasContainer> extracted = new ArrayList<>();
        for (HasContainer has : holder.getHasContainers()) {
            if (!isPositiveLabelContainer(has)) {
                continue;
            }
            if (!GraphStep.processHasContainerIds(step, has)) {
                step.addHasContainer(has);
            }
            extracted.add(has);
        }
        return extracted;
    }

    private static boolean isLabelContainer(HasContainer has) {
        return T.label.getAccessor().equals(has.getKey());
    }

    static boolean isPositiveLabelContainer(HasContainer has) {
        if (!isLabelContainer(has) || hasNullLabelValue(has)) {
            return false;
        }

        P<?> predicate = has.getPredicate();
        PBiPredicate<?, ?> bp = predicate.getBiPredicate();
        if (bp == Compare.eq) {
            return true;
        }
        if (bp != Contains.within) {
            return false;
        }

        Object value = predicate.getValue();
        return value instanceof Collection &&
               !((Collection<?>) value).isEmpty();
    }

    private static boolean hasMatchIndexSensitivePredicate(
            HasContainerHolder<?, ?> holder) {
        for (HasContainer has : holder.getHasContainers()) {
            if (hasMatchIndexSensitivePredicate(has)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasUnusableMatchPredicate(HugeGraphStep<?, ?> step,
                                                     HasContainerHolder<?, ?> holder) {
        HugeGraph graph = tryGetGraph(step);
        for (HasContainer has : holder.getHasContainers()) {
            if (!hasMatchIndexSensitivePredicate(has)) {
                continue;
            }
            if (graph == null || !hasUsableMatchIndex(graph, step, has)) {
                return true;
            }
        }
        return false;
    }

    private static List<HasContainer> extractUsableHasContainers(
            HugeGraphStep<?, ?> step, HasContainerHolder<?, ?> holder) {
        List<HasContainer> extracted = new ArrayList<>();
        HugeGraph graph = tryGetGraph(step);
        for (HasContainer has : holder.getHasContainers()) {
            if (hasMatchIndexSensitivePredicate(has) &&
                (graph == null || !hasUsableMatchIndex(graph, step, has))) {
                continue;
            }
            if (!canExtractHasContainer(graph, has)) {
                continue;
            }
            if (!GraphStep.processHasContainerIds(step, has)) {
                step.addHasContainer(has);
            }
            extracted.add(has);
        }
        return extracted;
    }

    private static boolean hasMatchIndexSensitivePredicate(HasContainer has) {
        if (hasNullPredicate(has)) {
            return true;
        }
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> pred : predicates) {
            PBiPredicate<?, ?> bp = pred.getBiPredicate();
            if (bp == Compare.neq ||
                bp == Compare.gt || bp == Compare.gte ||
                bp == Compare.lt || bp == Compare.lte) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasUsableMatchIndex(HugeGraph graph,
                                               HugeGraphStep<?, ?> step,
                                               HasContainer has) {
        if (isSysProp(has.getKey())) {
            return false;
        }

        PropertyKey pkey;
        try {
            pkey = graph.propertyKey(has.getKey());
        } catch (NotFoundException e) {
            return false;
        }
        if (!hasOnlyUsableNeqPredicates(pkey, has)) {
            return false;
        }
        if (!canExtractHasContainer(graph, has)) {
            return false;
        }

        Collection<? extends SchemaLabel> schemaLabels = step.returnsVertex() ?
                                                         graph.vertexLabels() :
                                                         graph.edgeLabels();
        boolean seen = false;
        for (SchemaLabel schemaLabel : schemaLabels) {
            if (!schemaLabel.properties().contains(pkey.id())) {
                continue;
            }
            seen = true;
            if (pkey.dataType() == DataType.BOOLEAN &&
                !hasBooleanIndex(graph, schemaLabel, pkey)) {
                return false;
            }
            if (pkey.dataType().isNumber() &&
                (!hasOnlyRangePredicates(has) ||
                 !hasRangeIndex(graph, schemaLabel, pkey))) {
                return false;
            }
            if (pkey.dataType() != DataType.BOOLEAN &&
                !pkey.dataType().isNumber()) {
                return false;
            }
        }
        return seen;
    }

    private static boolean hasOnlyUsableNeqPredicates(PropertyKey pkey,
                                                      HasContainer has) {
        if (hasNullPredicate(has)) {
            return false;
        }
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> pred : predicates) {
            if (pred.getBiPredicate() != Compare.neq) {
                continue;
            }
            if (pkey.dataType() == DataType.BOOLEAN &&
                pred.getValue() instanceof Boolean) {
                continue;
            }
            return false;
        }
        return true;
    }

    private static boolean hasNullPredicate(HasContainer has) {
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> pred : predicates) {
            if (pred.getValue() == null) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasNullLabelValue(HasContainer has) {
        if (!isLabelContainer(has)) {
            return false;
        }

        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> pred : predicates) {
            Object value = pred.getValue();
            if (value == null) {
                return true;
            }
            if (value instanceof Collection<?> matchedCollection) {
                for (Object label : matchedCollection) {
                    if (label == null) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static boolean hasBooleanIndex(HugeGraph graph,
                                           SchemaLabel schemaLabel,
                                           PropertyKey pkey) {
        for (Id id : schemaLabel.indexLabels()) {
            IndexLabel indexLabel = indexLabelOrNull(graph, id);
            if (indexLabel == null ||
                !matchSingleFieldIndex(indexLabel, pkey)) {
                continue;
            }
            if (indexLabel.indexType().isSecondary()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasRangeIndex(HugeGraph graph,
                                         SchemaLabel schemaLabel,
                                         PropertyKey pkey) {
        for (Id id : schemaLabel.indexLabels()) {
            IndexLabel indexLabel = indexLabelOrNull(graph, id);
            if (indexLabel == null ||
                !matchSingleFieldIndex(indexLabel, pkey)) {
                continue;
            }
            if (indexLabel.indexType().isRange()) {
                return true;
            }
        }
        return false;
    }

    static IndexLabel indexLabelOrNull(HugeGraph graph, Id id) {
        try {
            return graph.indexLabel(id);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static boolean matchSingleFieldIndex(IndexLabel indexLabel,
                                                 PropertyKey pkey) {
        return indexLabel.indexFields().size() == 1 &&
               indexLabel.indexField().equals(pkey.id());
    }

    private static boolean hasOnlyRangePredicates(HasContainer has) {
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> pred : predicates) {
            PBiPredicate<?, ?> bp = pred.getBiPredicate();
            if (bp != Compare.gt && bp != Compare.gte &&
                bp != Compare.lt && bp != Compare.lte) {
                return false;
            }
        }
        return true;
    }

    public static void extractHasContainer(HugeVertexStep<?> newStep,
                                           Traversal.Admin<?, ?> traversal) {
        if (hasUnsafeLabelInTraversal(traversal, newStep)) {
            prepareLocalHasContainers(newStep, traversal);
            return;
        }
        Step<?, ?> step = newStep;
        do {
            Step<?, ?> nextStep = step.getNextStep();
            if (step instanceof HasStep) {
                removeConnectiveLabelStep(step);
                HasContainerHolder<?, ?> holder =
                        (HasContainerHolder<?, ?>) step;
                if (extractHasContainers(newStep, holder)) {
                    TraversalHelper.copyLabels(step, step.getPreviousStep(), false);
                    traversal.removeStep(step);
                }
            }
            step = nextStep;
        } while (step instanceof HasStep || step instanceof NoOpBarrierStep);
    }

    private static boolean extractHasContainers(HugeGraphStep<?, ?> newStep,
                                                HasContainerHolder<?, ?> holder) {
        HugeGraph graph = TraversalUtil.tryGetGraph(newStep);
        if (!canExtractHasContainers(graph, holder)) {
            return false;
        }
        for (HasContainer has : holder.getHasContainers()) {
            if (!GraphStep.processHasContainerIds(newStep, has)) {
                newStep.addHasContainer(has);
            }
        }
        return true;
    }

    private static boolean extractHasContainers(HugeVertexStep<?> newStep,
                                                HasContainerHolder<?, ?> holder) {
        HugeGraph graph = TraversalUtil.tryGetGraph(newStep);
        if (!canExtractHasContainers(graph, holder)) {
            return false;
        }
        for (HasContainer has : holder.getHasContainers()) {
            newStep.addHasContainer(has);
        }
        return true;
    }

    private static boolean canExtractHasContainers(HugeGraph graph,
                                                   HasContainerHolder<?, ?> holder) {
        // Keep unsafe labels and their sibling properties for local filtering.
        if (hasUnsafeLabelPredicate(holder)) {
            return false;
        }
        List<HasContainer> hasContainers = holder.getHasContainers();
        for (HasContainer has : hasContainers) {
            if (!canExtractHasContainer(graph, has)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Only a contiguous root filter can narrow the source. Inspect the live
     * steps at execution so clones and prepared traversals use current values.
     * Keep the HasSteps in place for the scan fallback and final filtering.
     */
    static Query negativeLabelQuery(HugeGraphStep<?, ?> source, HugeGraph graph, HugeType type) {
        Step<?, ?> step = source.getNextStep();
        if (!(step instanceof HasStep) || !source.isStartStep() ||
            source.getTraversal().getStartStep() != source ||
            !(source.getTraversal().getParent() instanceof EmptyStep)) {
            return new Query(type);
        }

        Set<Object> excluded = new HashSet<>();
        List<HasContainer> properties = new ArrayList<>();
        while (step instanceof HasStep<?> filter && step.getClass() == HasStep.class) {
            for (HasContainer has : filter.getHasContainers()) {
                if (has instanceof LocalLabelHasContainer) {
                    if (!collectExcludedLabels(has.getPredicate(), excluded)) {
                        return new Query(type);
                    }
                } else if (has.getClass() == HasContainer.class && has.getKey() != null &&
                           !isSysProp(has.getKey())) {
                    properties.add(has);
                } else {
                    return new Query(type);
                }
            }
            step = step.getNextStep();
        }
        if (excluded.isEmpty() || properties.isEmpty()) {
            return new Query(type);
        }
        // Only use simple conjunctions. An OR, repeated field or collection
        // can require multiple branches or different local matching semantics.
        Set<String> keys = new HashSet<>();
        for (HasContainer has : properties) {
            PBiPredicate<?, ?> predicate = has.getPredicate().getBiPredicate();
            if (!(predicate instanceof Compare) || predicate == Compare.neq ||
                !keys.add(has.getKey()) || !canExtractHasContainer(graph, has)) {
                return new Query(type);
            }
            PropertyKey key = graph.propertyKey(has.getKey());
            if (!key.cardinality().single() || key.olap() || !key.checkValueType(has.getValue()) ||
                (predicate != Compare.eq && !key.dataType().isNumber())) {
                return new Query(type);
            }
        }
        ConditionQuery query = fillConditionQuery(new ConditionQuery(type), properties, graph);
        return new NegativeLabelQuery(excluded, query);
    }

    private static boolean collectExcludedLabels(P<?> predicate, Set<Object> excluded) {
        if (predicate instanceof AndP<?> and) {
            for (P<?> child : and.getPredicates()) {
                if (!collectExcludedLabels(child, excluded)) {
                    return false;
                }
            }
            return true;
        }
        boolean negated = predicate instanceof NotP;
        if (negated) {
            predicate = predicate.negate();
        }
        Object value = predicate.getValue();
        Collection<?> labels;
        if (predicate.getBiPredicate() == (negated ? Compare.eq : Compare.neq)) {
            labels = Collections.singleton(value);
        } else if (predicate.getBiPredicate() == (negated ? Contains.within : Contains.without) &&
                   value instanceof Collection<?> values) {
            labels = values;
        } else {
            return false;
        }
        for (Object label : labels) {
            if (label instanceof Number number) {
                label = IdGenerator.of(number.longValue());
            }
            if (!(label instanceof String || label instanceof Id)) {
                return false;
            }
            excluded.add(label);
        }
        return true;
    }

    private static void prepareLocalHasContainers(
            Step<?, ?> source, Traversal.Admin<?, ?> traversal) {
        QueryHolder query = (QueryHolder) source;
        Step<?, ?> step = source.getNextStep();
        while (step instanceof HasStep || step instanceof NoOpBarrierStep) {
            Step<?, ?> next = step.getNextStep();
            if (step instanceof HasStep) {
                HasContainerHolder<?, ?> holder = (HasContainerHolder<?, ?>) step;
                for (HasContainer has : new ArrayList<>(holder.getHasContainers())) {
                    // Paging is query metadata, never an element property filter.
                    if (QueryHolder.SYSPROP_PAGE.equals(has.getKey())) {
                        query.addHasContainer(has);
                        holder.removeHasContainer(has);
                        continue;
                    }
                    if (T.id.getAccessor().equals(has.getKey())) {
                        // ID lookup is complete across labels. Existing source
                        // IDs and unsupported predicates still filter locally.
                        if (source instanceof HugeGraphStep &&
                            GraphStep.processHasContainerIds((HugeGraphStep<?, ?>) source, has)) {
                            holder.removeHasContainer(has);
                            continue;
                        }
                        holder.removeHasContainer(has);
                        holder.addHasContainer(new LocalIdHasContainer(localIdPredicate(has.getPredicate())));
                        continue;
                    }
                    if (T.label.getAccessor().equals(has.getKey())) {
                        holder.removeHasContainer(has);
                        HasContainer label = new LocalLabelHasContainer(has.getPredicate());
                        if (source instanceof HugeGraphStep &&
                            canPushPositiveLabel((HugeGraphStep<?, ?>) source, has)) {
                            // A positive label conjunct uses the label index,
                            // independent of per-label property index coverage.
                            // Keep the runtime label matcher for source-ID queries.
                            query.addHasContainer(label);
                        } else {
                            // Keep unsupported candidates and adjacent-vertex
                            // labels local, including their paging boundary.
                            holder.addHasContainer(label);
                        }
                        continue;
                    }
                    if (keyForContainsKey(has.getKey()) || keyForContainsValue(has.getKey())) {
                        // Backend CONTAINS support varies and source IDs use
                        // local filtering too. Preserve HugeGraph's map query
                        // semantics without treating "key"/"value" as names.
                        holder.removeHasContainer(has);
                        traversal.addStep(traversal.getSteps().indexOf(step),
                                          new LocalContainsStep<>(traversal, has));
                        continue;
                    }
                    if (containsSearchPredicate(has.getPredicate())) {
                        // Child traversals can be unbound during optimization;
                        // the matcher resolves the graph from each runtime element.
                        holder.removeHasContainer(has);
                        holder.addHasContainer(new LocalSearchHasContainer(
                                has.getKey(), has.getPredicate()));
                    }
                }
                if (holder.getHasContainers().isEmpty()) {
                    TraversalHelper.copyLabels(step, step.getPreviousStep(), false);
                    traversal.removeStep(step);
                }
            }
            step = next;
        }
        if (query.queryInfo().paging() && step instanceof RangeGlobalStep) {
            // Bound the raw backend page even when local filters prevent normal
            // range extraction. Keep the range step to apply offset/limit after
            // those filters; a filtered page may contain fewer results.
            query.setRange(0, ((RangeGlobalStep<?>) step).getHighRange());
        }
    }

    private static boolean canPushPositiveLabel(HugeGraphStep<?, ?> source,
                                                HasContainer has) {
        if (!isEqInLabelPredicate(has)) {
            return false;
        }
        HugeGraph graph = tryGetGraph(source);
        if (graph == null) {
            return false;
        }
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> predicate : predicates) {
            Object value = predicate.getValue();
            BiPredicate<?, ?> bp = predicate.getBiPredicate();
            if (bp == Contains.within && !(value instanceof Collection)) {
                return false;
            }
            Collection<?> values = bp == Contains.within ?
                                   (Collection<?>) value : Collections.singletonList(value);
            for (Object candidate : values) {
                if (!hasLabelIndex(graph, source.returnsVertex(), candidate)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean hasLabelIndex(HugeGraph graph, boolean vertex, Object value) {
        if (value instanceof Number) {
            value = IdGenerator.of(((Number) value).longValue());
        }
        try {
            SchemaLabel label;
            if (value instanceof Id id) {
                // Nonpositive IDs include internal schema objects that aren't
                // user labels. Preserve their local matching behavior.
                if (!id.number() || id.asLong() <= 0L) {
                    return false;
                }
                label = vertex ? graph.vertexLabel(id) : graph.edgeLabel(id);
            } else if (value instanceof String matchedString) {
                label = vertex ? graph.vertexLabel(matchedString) : graph.edgeLabel(matchedString);
            } else {
                return false;
            }
            // Do not turn a working local filter into a missing-label/index error.
            return label != null && label.enableLabelIndex();
        } catch (IllegalArgumentException | NotFoundException e) {
            return false;
        }
    }

    private static P<?> localIdPredicate(P<?> predicate) {
        // Keep IDs local to preserve source-ID intersections and step ordering.
        // UUID/Element values need the same representation as HugeElement.id(). Leave
        // strings unchanged so HasContainer retains its string-ID comparison.
        P<?> copy = copyResolvedPredicate(predicate);
        List<P<Object>> leaves = new ArrayList<>();
        collectPredicates(leaves, ImmutableList.of(copy));
        for (P<Object> leaf : leaves) {
            Object value = leaf.getValue();
            if (value instanceof Collection<?> matchedCollection) {
                List<Object> values = new ArrayList<>();
                for (Object item : matchedCollection) {
                    values.add(localIdValue(item));
                }
                leaf.setValue(values);
            } else {
                leaf.setValue(localIdValue(value));
            }
        }
        return copy;
    }

    private static Object localIdValue(Object value) {
        if (value instanceof UUID || value instanceof Element) {
            return HugeElement.getIdValue(HugeType.VERTEX, value);
        }
        return value;
    }

    private static final class LocalLabelHasContainer extends HasContainer {

        private static final long serialVersionUID = 1L;

        private LocalLabelHasContainer(P<?> predicate) {
            super(T.label.getAccessor(), copyResolvedPredicate(predicate));
        }

        @Override
        protected boolean testLabel(Element element) {
            // Resolve against the actual element, not a graph captured while
            // strategies run. Child traversals may be unbound or later cloned.
            return testLabelPredicate(this.getPredicate(), ((HugeElement) element).schemaLabel());
        }
    }

    private static final class LocalContainsStep<S extends Element> extends HasStep<S> {

        private static final long serialVersionUID = 1L;

        private LocalContainsStep(Traversal.Admin<?, ?> traversal, HasContainer has) {
            super(traversal, has.clone());
            E.checkArgument(has.getPredicate().getBiPredicate() == Compare.eq,
                            "CONTAINS query with relation '%s' is not supported",
                            has.getPredicate().getBiPredicate());
        }

        @Override
        protected boolean filter(Traverser.Admin<S> traverser) {
            HugeElement element = (HugeElement) traverser.get();
            // Adjacent vertices can be ID/label-only shells. Like properties(),
            // load their properties before evaluating the system property map.
            element.getFilledProperties();
            // Keep a HasStep boundary so count/range cannot bypass this filter.
            // Resolve schema from the runtime element; clone/reset must not
            // retain a graph or transaction captured during optimization.
            for (HasContainer has : this.getHasContainers()) {
                boolean matches = keyForContainsKey(has.getKey()) || keyForContainsValue(has.getKey()) ?
                                  convContains2Relation(element.graph(), has).test(element.element()) :
                                  has.test(element);
                if (!matches) {
                    return false;
                }
            }
            return true;
        }
    }

    @SuppressWarnings("unchecked")
    private static boolean testLabelPredicate(P<?> predicate, SchemaLabel label) {
        if (predicate instanceof NotP<?> notPredicate) {
            return !testLabelPredicate(notPredicate.negate(), label);
        }
        if (predicate instanceof ConnectiveP<?> connectivePredicate) {
            boolean and = predicate instanceof AndP;
            for (P<?> child : connectivePredicate.getPredicates()) {
                if (testLabelPredicate(child, label) != and) {
                    return !and;
                }
            }
            return and;
        }
        BiPredicate<?, ?> bp = predicate.getBiPredicate();
        Object value = predicate.getValue();
        if (bp == Contains.within || bp == Contains.without) {
            for (Object item : (Collection<?>) value) {
                if (testLabelValue(Compare.eq, label, item)) {
                    return bp == Contains.within;
                }
            }
            return bp == Contains.without;
        }
        return testLabelValue((BiPredicate<Object, Object>) bp, label, value);
    }

    private static boolean testLabelValue(BiPredicate<Object, Object> predicate,
                                          SchemaLabel label, Object value) {
        if (value instanceof Number) {
            value = IdGenerator.of(((Number) value).longValue());
        }
        return predicate.test(value instanceof Id ? label.id() : label.name(), value);
    }

    private static final class LocalSearchHasContainer extends HasContainer {

        private static final long serialVersionUID = 1L;

        private transient HugeGraph matcherGraph;
        private transient P<?> matcherPredicate;
        private transient Predicate<Object> matcher;

        private LocalSearchHasContainer(String key, P<?> predicate) {
            super(key, copyResolvedPredicate(predicate));
        }

        @Override
        protected boolean testValue(Property property) {
            // Keep the public P tree intact for strategies, hashing and Java
            // serialization. Resolve the analyzer from the element's graph,
            // including after cloning, deserialization or graph rebinding.
            HugeGraph graph = (HugeGraph) property.element().graph();
            if (this.matcherGraph != graph ||
                !samePredicateValues(this.getPredicate(), this.matcherPredicate)) {
                P<?> predicate = copyResolvedPredicate(this.getPredicate());
                this.matcher = localSearchMatcher(predicate, graph);
                this.matcherPredicate = predicate;
                this.matcherGraph = graph;
            }
            return this.matcher.test(property.value());
        }

        @Override
        public LocalSearchHasContainer clone() {
            LocalSearchHasContainer clone = (LocalSearchHasContainer) super.clone();
            clone.matcherGraph = null;
            clone.matcherPredicate = null;
            clone.matcher = null;
            return clone;
        }
    }

    private static boolean samePredicateValues(P<?> current, P<?> cached) {
        // P.equals() compares originalValue, not the value changed by setValue().
        if (cached == null || current.getClass() != cached.getClass()) {
            return false;
        }
        if (current instanceof NotP<?> notPredicate) {
            return samePredicateValues(notPredicate.negate(), ((NotP<?>) cached).negate());
        }
        if (current instanceof ConnectiveP<?> connectivePredicate) {
            List<? extends P<?>> children = connectivePredicate.getPredicates();
            List<? extends P<?>> oldChildren = ((ConnectiveP<?>) cached).getPredicates();
            if (children.size() != oldChildren.size()) {
                return false;
            }
            for (int i = 0; i < children.size(); i++) {
                if (!samePredicateValues(children.get(i), oldChildren.get(i))) {
                    return false;
                }
            }
            return true;
        }
        return current.getBiPredicate().equals(cached.getBiPredicate()) &&
               Objects.equals(current.getValue(), cached.getValue());
    }

    private static boolean containsSearchPredicate(P<?> predicate) {
        if (predicate instanceof NotP<?> notPredicate) {
            return containsSearchPredicate(notPredicate.negate());
        }
        if (predicate instanceof ConnectiveP<?> connectivePredicate) {
            for (P<?> child : connectivePredicate.getPredicates()) {
                if (containsSearchPredicate(child)) {
                    return true;
                }
            }
            return false;
        }
        return predicate.getBiPredicate() == Condition.RelationType.TEXT_CONTAINS;
    }

    @SuppressWarnings("unchecked")
    private static Predicate<Object> localSearchMatcher(P<?> predicate, HugeGraph graph) {
        if (predicate instanceof NotP<?> notPredicate) {
            Predicate<Object> child = localSearchMatcher(notPredicate.negate(), graph);
            return value -> !child.test(value);
        }
        if (predicate instanceof ConnectiveP<?> connectivePredicate) {
            List<Predicate<Object>> children = new ArrayList<>();
            for (P<?> child : connectivePredicate.getPredicates()) {
                children.add(localSearchMatcher(child, graph));
            }
            boolean and = predicate instanceof AndP;
            return value -> {
                for (Predicate<Object> child : children) {
                    if (child.test(value) != and) {
                        return !and;
                    }
                }
                return and;
            };
        }
        if (predicate.getBiPredicate() != Condition.RelationType.TEXT_CONTAINS) {
            return (P<Object>) predicate;
        }
        // Match SEARCH terms in place, preserving range and side-effect ordering.
        return graph.searchPredicate((String) predicate.getValue());
    }

    private static boolean hasUnsafeLabelInTraversal(
            Traversal.Admin<?, ?> traversal, Step<?, ?> sourceStep) {
        // Partial pushdown can lose candidates before local label filtering.
        // Scan the remaining traversal, its children and each ancestor's
        // remaining steps for filters on child output. Arbitrary extension
        // steps don't reliably expose element identity, so stay conservative.
        // A contiguous negative-label root can still use a complete candidate
        // index plan at execution without moving or removing these filters.
        // Outside proven root and child suffixes, negative labels can disable
        // property pushdown even across element changes (including ancestors
        // and unknown extension steps), potentially requiring a full scan.
        List<Step> steps = traversal.getSteps();
        int start = 0;
        while (start < steps.size() && steps.get(start) != sourceStep) {
            start++;
        }
        start++;
        for (int i = start; i < steps.size(); i++) {
            Step<?, ?> step = steps.get(i);
            if (changesCurrentElement(step) &&
                traversal.getParent() instanceof EmptyStep &&
                onlyCurrentElementSuffix(steps.subList(i, steps.size()))) {
                return false;
            }
            if (step instanceof HasStep) {
                HasContainerHolder<?, ?> holder = (HasContainerHolder<?, ?>) step;
                if (hasUnsafeLabelPredicate(holder)) {
                    return true;
                }
            }
            if (hasUnsafeLabelInChildren(step)) {
                return true;
            }
        }
        TraversalParent parent = traversal.getParent();
        if (parent instanceof Step && !(parent instanceof EmptyStep)) {
            Step<?, ?> parentStep = (Step<?, ?>) parent;
            // RepeatStep's until/emit siblings can filter this child's output.
            // This helper only descends, so revisiting the owning step's children
            // cannot recurse back into this ancestor walk.
            if (hasUnsafeLabelInChildren(parentStep)) {
                return true;
            }
            return hasUnsafeLabelInTraversal(parentStep.getTraversal(), parentStep);
        }
        return false;
    }

    private static boolean changesCurrentElement(Step<?, ?> step) {
        // Vertex adjacency is a scope boundary for this label fallback, not
        // proof that a self-loop or later hop cannot return the source.
        // Preserve the source property query's existing index/error semantics;
        // complete cross-label property candidates are tracked in #3201.
        // Edge endpoints can recover the source (outE().outV(), inE().inV(),
        // bothV()). Do not admit EdgeVertexStep here or in the suffix allowlist:
        // checking only that step is too late if outE() already ended the scan.
        return step instanceof VertexStep || step instanceof PropertiesStep;
    }

    private static boolean onlyCurrentElementSuffix(List<Step> steps) {
        for (Step<?, ?> step : steps) {
            // Check both child traversals and hidden history/lambda inputs.
            // dedup("a") reads step labels even without a select() child;
            // fold(seed, function) can run arbitrary code unlike list fold().
            if (!CURRENT_ELEMENT_SUFFIX_STEPS.contains(step.getClass()) ||
                step instanceof DedupGlobalStep &&
                !((DedupGlobalStep<?>) step).getScopeKeys().isEmpty() ||
                step instanceof FoldStep && !((FoldStep<?, ?>) step).isListFold()) {
                return false;
            }
            if (step instanceof TraversalParent parent) {
                for (Traversal.Admin<?, ?> child : parent.getLocalChildren()) {
                    if (!onlyCurrentElementSuffix(child.getSteps())) {
                        return false;
                    }
                }
                for (Traversal.Admin<?, ?> child : parent.getGlobalChildren()) {
                    if (!onlyCurrentElementSuffix(child.getSteps())) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private static boolean hasUnsafeLabelInChildren(Step<?, ?> step) {
        return hasUnsafeLabelInChildren(step, false);
    }

    private static boolean hasUnsafeLabelInChildren(Step<?, ?> step, boolean negated) {
        if (!(step instanceof TraversalParent parent)) {
            return false;
        }
        // Even an EQ label under not() describes a complement, whose property
        // index coverage is unknown. Stay conservative for nested negations too.
        negated |= step instanceof NotStep;
        for (Traversal.Admin<?, ?> child : parent.getLocalChildren()) {
            if (hasUnsafeLabelInChildTraversal(child, negated)) {
                return true;
            }
        }
        for (Traversal.Admin<?, ?> child : parent.getGlobalChildren()) {
            if (hasUnsafeLabelInChildTraversal(child, negated)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasUnsafeLabelInChildTraversal(
            Traversal.Admin<?, ?> traversal, boolean negated) {
        List<Step> steps = traversal.getSteps();
        for (int i = 0; i < steps.size(); i++) {
            Step<?, ?> childStep = steps.get(i);
            // A child may filter a different element without constraining the
            // source label. Only stop when the suffix cannot recover the source
            // through select/path, repeat, or an unknown extension step.
            if (changesCurrentElement(childStep) &&
                onlyCurrentElementSuffix(steps.subList(i, steps.size()))) {
                return false;
            }
            if (childStep instanceof HasStep &&
                hasUnsafeLabelPredicate((HasContainerHolder<?, ?>) childStep, negated)) {
                return true;
            }
            if (hasUnsafeLabelInChildren(childStep, negated)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasUnsafeLabelPredicate(HasContainerHolder<?, ?> holder) {
        return hasUnsafeLabelPredicate(holder, false);
    }

    private static boolean hasUnsafeLabelPredicate(HasContainerHolder<?, ?> holder, boolean negated) {
        for (HasContainer has : holder.getHasContainers()) {
            if (T.label.getAccessor().equals(has.getKey()) &&
                (negated || !isEqInLabelPredicate(has))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isEqInLabelPredicate(HasContainer has) {
        if (has.getPredicate() == null) {
            return false;
        }
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> predicate : predicates) {
            BiPredicate<?, ?> bp = predicate.getBiPredicate();
            if (bp != Compare.eq && bp != Contains.within) {
                return false;
            }
        }
        return true;
    }

    static boolean canExtractHasContainer(HugeGraph graph,
                                          HasContainer has) {
        if (has.getKey() == null || has.getPredicate() == null ||
            hasNullLabelValue(has) || !hasSupportedPredicate(has)) {
            return false;
        }
        if (isSysProp(has.getKey())) {
            return true;
        }
        if (graph == null) {
            return false;
        }

        PropertyKey pkey;
        try {
            pkey = graph.propertyKey(has.getKey());
        } catch (NotFoundException e) {
            return false;
        }
        if (hasNullPredicate(has)) {
            return false;
        }
        if (!pkey.dataType().isText()) {
            return true;
        }

        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> pred : predicates) {
            PBiPredicate<?, ?> bp = pred.getBiPredicate();
            if (bp == Compare.gt || bp == Compare.gte ||
                bp == Compare.lt || bp == Compare.lte) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasSupportedPredicate(HasContainer has) {
        List<P<Object>> predicates = new ArrayList<>();
        collectPredicates(predicates, ImmutableList.of(has.getPredicate()));
        for (P<Object> predicate : predicates) {
            // Keep this set aligned with convHas2Condition(). Other predicates
            // (including NotP, TextP and typeOf) must execute in HasStep.
            PBiPredicate<?, ?> bp = predicate.getBiPredicate();
            if (!(bp instanceof Compare) &&
                !(bp instanceof Contains) &&
                !(bp instanceof Condition.RelationType)) {
                return false;
            }
        }
        return true;
    }

    public static void extractOrder(Step<?, ?> newStep,
                                    Traversal.Admin<?, ?> traversal) {
        Step<?, ?> step = newStep;
        do {
            step = step.getNextStep();
            if (step instanceof OrderGlobalStep<?, ?> orderStep) {
                QueryHolder holder = (QueryHolder) newStep;
                orderStep.getComparators().forEach(comp -> {
                    ElementValueComparator<?> comparator =
                            (ElementValueComparator<?>) comp.getValue1();
                    holder.orderBy(comparator.getPropertyKey(),
                                   (Order) comparator.getValueComparator());
                });
                TraversalHelper.copyLabels(step, newStep, false);
                traversal.removeStep(step);
            }
            step = step.getNextStep();
        } while (step instanceof OrderGlobalStep ||
                 step instanceof IdentityStep);
    }

    public static void extractRange(Step<?, ?> newStep,
                                    Traversal.Admin<?, ?> traversal,
                                    boolean extractOnlyLimit) {
        QueryHolder holder = (QueryHolder) newStep;
        Step<?, ?> step = newStep;
        do {
            step = step.getNextStep();
            if (step instanceof RangeGlobalStep) {
                @SuppressWarnings("unchecked")
                RangeGlobalStep<Object> range = (RangeGlobalStep<Object>) step;
                /*
                 * NOTE: keep the step to limit results after query from DB
                 * due to `limit`(in DB) may not be implemented accurately.
                 * but the backend driver should ensure `offset` accurately.
                 */
                // TraversalHelper.copyLabels(step, newStep, false);
                // traversal.removeStep(step);
                if (extractOnlyLimit) {
                    // May need to retain offset for multiple sub-queries
                    holder.setRange(0, range.getHighRange());
                } else {
                    long limit = holder.setRange(range.getLowRange(),
                                                 range.getHighRange());
                    RangeGlobalStep<Object> newRange = new RangeGlobalStep<>(
                            traversal, 0, limit);
                    TraversalHelper.replaceStep(range, newRange, traversal);
                }
                // Only the first range is in the backend query's coordinates.
                // Later ranges apply to the already-limited stream, so keep them as local steps.
                break;
            }
        } while (step instanceof IdentityStep || step instanceof NoOpBarrierStep);
    }

    public static void extractCount(Step<?, ?> newStep,
                                    Traversal.Admin<?, ?> traversal) {
        Step<?, ?> step = newStep;
        do {
            step = step.getNextStep();
            if (step instanceof CountGlobalStep) {
                QueryHolder holder = (QueryHolder) newStep;
                holder.setCount();
            }
        } while (step instanceof CountGlobalStep ||
                 (step instanceof FilterStep && !(step instanceof HasStep)) ||
                 step instanceof IdentityStep ||
                 step instanceof NoOpBarrierStep);
    }

    public static void extractAggregateFunc(Step<?, ?> newStep,
                                            Traversal.Admin<?, ?> traversal) {
        PropertiesStep<?> propertiesStep = null;
        Step<?, ?> step = newStep;
        do {
            step = step.getNextStep();
            if (step instanceof PropertiesStep<?> propStep) {
                if (propStep.getReturnType() == PropertyType.VALUE &&
                    propStep.getPropertyKeys().length == 1) {
                    propertiesStep = propStep;
                }
            } else if (propertiesStep != null &&
                       step instanceof ReducingBarrierStep) {
                Aggregate.AggregateFunc aggregateFunc;
                if (step instanceof CountGlobalStep) {
                    aggregateFunc = Aggregate.AggregateFunc.COUNT;
                } else if (step instanceof MaxGlobalStep) {
                    aggregateFunc = Aggregate.AggregateFunc.MAX;
                } else if (step instanceof MinGlobalStep) {
                    aggregateFunc = Aggregate.AggregateFunc.MIN;
                } else if (step instanceof MeanGlobalStep) {
                    aggregateFunc = Aggregate.AggregateFunc.AVG;
                } else if (step instanceof SumGlobalStep) {
                    aggregateFunc = Aggregate.AggregateFunc.SUM;
                } else {
                    aggregateFunc = null;
                }

                if (aggregateFunc != null) {
                    QueryHolder holder = (QueryHolder) newStep;
                    holder.setAggregate(aggregateFunc,
                                        propertiesStep.getPropertyKeys()[0]);
                    traversal.removeStep(step);
                    traversal.removeStep(propertiesStep);
                }
            }
        } while (step instanceof FilterStep ||
                 step instanceof PropertiesStep ||
                 step instanceof IdentityStep ||
                 step instanceof NoOpBarrierStep);
    }

    public static ConditionQuery fillConditionQuery(
            ConditionQuery query,
            List<HasContainer> hasContainers,
            HugeGraph graph) {
        HugeType resultType = query.resultType();

        for (HasContainer has : hasContainers) {
            Condition condition = convHas2Condition(has, resultType, graph);
            query.query(condition);
        }
        return query;
    }

    public static void fillConditionQuery(ConditionQuery query,
                                          Map<Id, Object> properties,
                                          HugeGraph graph) {
        for (Map.Entry<Id, Object> entry : properties.entrySet()) {
            Id key = entry.getKey();
            Object value = entry.getValue();
            PropertyKey pk = graph.propertyKey(key);
            if (value instanceof String &&
                ((String) value).startsWith(TraversalUtil.P_CALL)) {
                String predicate = (String) value;
                query.query(TraversalUtil.parsePredicate(pk, predicate));
            } else if (value instanceof Collection<?> matchedCollection) {
                List<Object> validValues = new ArrayList<>();
                for (Object v : matchedCollection) {
                    validValues.add(TraversalUtil.validPropertyValue(v, pk));
                }
                query.query(Condition.in(key, validValues));
            } else {
                Object validValue = TraversalUtil.validPropertyValue(value, pk);
                query.query(Condition.eq(key, validValue));
            }
        }
    }

    public static Condition convHas2Condition(HasContainer has, HugeType type, HugeGraph graph) {
        P<?> p = has.getPredicate();
        E.checkArgument(p != null, "The predicate of has(%s) is null", has);
        PBiPredicate<?, ?> bp = p.getBiPredicate();
        Condition condition;
        if (keyForContainsKeyOrValue(has.getKey())) {
            condition = convContains2Relation(graph, has);
        } else if (bp instanceof Compare) {
            condition = convCompare2Relation(graph, type, has);
        } else if (bp instanceof Condition.RelationType) {
            condition = convRelationType2Relation(graph, type, has);
        } else if (bp instanceof Contains) {
            condition = convIn2Relation(graph, type, has);
        } else if (p instanceof AndP) {
            condition = convAnd(graph, type, has);
        } else if (p instanceof OrP) {
            condition = convOr(graph, type, has);
        } else {
            // TODO: deal with other Predicate
            throw newUnsupportedPredicate(p);
        }
        return condition;
    }

    public static Condition convAnd(HugeGraph graph,
                                    HugeType type,
                                    HasContainer has) {
        P<?> p = has.getPredicate();
        assert p instanceof AndP;
        @SuppressWarnings("unchecked")
        List<P<Object>> predicates = ((AndP<Object>) p).getPredicates();
        if (predicates.size() < 2) {
            throw newUnsupportedPredicate(p);
        }

        Condition cond = null;
        for (P<Object> predicate : predicates) {
            HasContainer newHas = new HasContainer(has.getKey(), predicate);
            Condition newCond = convHas2Condition(newHas, type, graph);
            if (cond == null) {
                cond = newCond;
            } else {
                cond = Condition.and(newCond, cond);
            }
        }
        return cond;
    }

    public static Condition convOr(HugeGraph graph,
                                   HugeType type,
                                   HasContainer has) {
        P<?> p = has.getPredicate();
        assert p instanceof OrP;
        @SuppressWarnings("unchecked")
        List<P<Object>> predicates = ((OrP<Object>) p).getPredicates();
        if (predicates.size() < 2) {
            throw newUnsupportedPredicate(p);
        }

        Condition cond = null;
        for (P<Object> predicate : predicates) {
            HasContainer newHas = new HasContainer(has.getKey(), predicate);
            Condition newCond = convHas2Condition(newHas, type, graph);
            if (cond == null) {
                cond = newCond;
            } else {
                cond = Condition.or(newCond, cond);
            }
        }
        return cond;
    }

    private static Condition convCompare2Relation(HugeGraph graph,
                                                  HugeType type,
                                                  HasContainer has) {
        assert type.isGraph();
        PBiPredicate<?, ?> bp = has.getPredicate().getBiPredicate();
        assert bp instanceof Compare;

        return isSysProp(has.getKey()) ?
               convCompare2SyspropRelation(graph, type, has) :
               convCompare2UserpropRelation(graph, type, has);
    }

    private static Condition.Relation convCompare2SyspropRelation(HugeGraph graph,
                                                                  HugeType type,
                                                                  HasContainer has) {
        PBiPredicate<?, ?> bp = has.getPredicate().getBiPredicate();
        assert bp instanceof Compare;

        HugeKeys key = token2HugeKey(has.getKey());
        E.checkNotNull(key, "token key");
        Object value = convSysValueIfNeeded(graph, type, key, has.getValue());

        return switch ((Compare) bp) {
            case eq -> Condition.eq(key, value);
            case gt -> Condition.gt(key, value);
            case gte -> Condition.gte(key, value);
            case lt -> Condition.lt(key, value);
            case lte -> Condition.lte(key, value);
            case neq -> Condition.neq(key, value);
            default -> throw newUnsupportedPredicate(has.getPredicate());
        };
    }

    private static Condition convCompare2UserpropRelation(HugeGraph graph,
                                                          HugeType type,
                                                          HasContainer has) {
        PBiPredicate<?, ?> bp = has.getPredicate().getBiPredicate();
        assert bp instanceof Compare;

        String key = has.getKey();
        PropertyKey pkey = graph.propertyKey(key);
        Id pkeyId = pkey.id();
        Object value = validPropertyValue(has.getValue(), pkey);
        if (pkey.dataType() == DataType.BOOLEAN &&
            value instanceof Boolean) {
            return convCompare2BooleanUserpropRelation((Compare) bp, pkeyId,
                                                       (Boolean) value);
        }

        return switch ((Compare) bp) {
            case eq -> Condition.eq(pkeyId, value);
            case gt -> Condition.gt(pkeyId, value);
            case gte -> Condition.gte(pkeyId, value);
            case lt -> Condition.lt(pkeyId, value);
            case lte -> Condition.lte(pkeyId, value);
            case neq -> Condition.neq(pkeyId, value);
            default -> throw newUnsupportedPredicate(has.getPredicate());
        };
    }

    private static Condition convCompare2BooleanUserpropRelation(Compare compare,
                                                                 Id key,
                                                                 Boolean value) {
        return switch (compare) {
            case eq -> Condition.eq(key, value);
            case neq -> Condition.eq(key, !value);
            case gt -> value ? Condition.in(key, ImmutableList.of()) :
                       Condition.eq(key, true);
            case gte -> value ? Condition.eq(key, true) :
                       Condition.in(key, ImmutableList.of(false, true));
            case lt -> value ? Condition.eq(key, false) :
                       Condition.in(key, ImmutableList.of());
            case lte -> value ? Condition.in(key, ImmutableList.of(false, true)) :
                       Condition.eq(key, false);
            default -> throw new AssertionError(compare);
        };
    }

    private static Condition convRelationType2Relation(HugeGraph graph,
                                                       HugeType type,
                                                       HasContainer has) {
        assert type.isGraph();
        PBiPredicate<?, ?> bp = has.getPredicate().getBiPredicate();
        assert bp instanceof Condition.RelationType;

        String key = has.getKey();
        PropertyKey pkey = graph.propertyKey(key);
        Id pkeyId = pkey.id();
        Object value = validPropertyValue(has.getValue(), pkey);
        return new Condition.UserpropRelation(pkeyId, (Condition.RelationType) bp, value);
    }

    public static Condition convIn2Relation(HugeGraph graph,
                                            HugeType type,
                                            HasContainer has) {
        PBiPredicate<?, ?> bp = has.getPredicate().getBiPredicate();
        assert bp instanceof Contains;
        Collection<?> values = (Collection<?>) has.getValue();

        String originKey = has.getKey();
        if (values.size() > 1) {
            E.checkArgument(!originKey.equals(T.key.getAccessor()) &&
                            !originKey.equals(T.value.getAccessor()),
                            "Not support hasKey() or hasValue() with " +
                            "multiple values");
        }

        HugeKeys hugeKey = token2HugeKey(originKey);
        List<?> valueList;
        if (hugeKey != null) {
            valueList = convSysListValueIfNeeded(graph, type, hugeKey, values);
            return switch ((Contains) bp) {
                case within -> Condition.in(hugeKey, valueList);
                case without -> Condition.nin(hugeKey, valueList);
                default -> throw newUnsupportedPredicate(has.getPredicate());
            };
        } else {
            valueList = new ArrayList<>(values);
            String key = has.getKey();
            PropertyKey pkey = graph.propertyKey(key);

            return switch ((Contains) bp) {
                case within -> Condition.in(pkey.id(), valueList);
                case without -> Condition.nin(pkey.id(), valueList);
                default -> throw newUnsupportedPredicate(has.getPredicate());
            };
        }
    }

    public static Condition convContains2Relation(HugeGraph graph,
                                                  HasContainer has) {
        // Convert contains-key or contains-value
        PBiPredicate<?, ?> bp = has.getPredicate().getBiPredicate();
        E.checkArgument(bp == Compare.eq, "CONTAINS query with relation " +
                                          "'%s' is not supported", bp);

        HugeKeys key = token2HugeKey(has.getKey());
        E.checkNotNull(key, "token key");
        Object value = has.getValue();

        if (keyForContainsKey(has.getKey())) {
            if (value instanceof String) {
                value = graph.propertyKey((String) value).id();
            }
            return Condition.containsKey(key, value);
        } else {
            assert keyForContainsValue(has.getKey());
            return Condition.containsValue(key, value);
        }
    }

    public static BackendException newUnsupportedPredicate(P<?> predicate) {
        return new BackendException("Unsupported predicate: '%s'", predicate);
    }

    public static HugeKeys string2HugeKey(String key) {
        HugeKeys hugeKey = token2HugeKey(key);
        return hugeKey != null ? hugeKey : HugeKeys.valueOf(key);
    }

    public static HugeKeys token2HugeKey(String key) {
        if (key == null) {
            return null;
        }
        if (key.equals(T.label.getAccessor())) {
            return HugeKeys.LABEL;
        } else if (key.equals(T.id.getAccessor())) {
            return HugeKeys.ID;
        } else if (keyForContainsKeyOrValue(key)) {
            return HugeKeys.PROPERTIES;
        }
        return null;
    }

    public static boolean keyForContainsKeyOrValue(String key) {
        return key.equals(T.key.getAccessor()) ||
               key.equals(T.value.getAccessor());
    }

    public static boolean keyForContainsKey(String key) {
        return key.equals(T.key.getAccessor());
    }

    public static boolean keyForContainsValue(String key) {
        return key.equals(T.value.getAccessor());
    }

    @SuppressWarnings("unchecked")
    public static <V> Iterator<V> filterResult(
            List<HasContainer> hasContainers,
            Iterator<? extends Element> iterator) {
        if (hasContainers.isEmpty()) {
            return (Iterator<V>) iterator;
        }
        Iterator<?> result = new FilterIterator<>(iterator, elem -> {
            for (HasContainer has : hasContainers) {
                // Explicit-ID queries bypass backend label conversion. Keep the
                // same name/Id/number semantics as backend and fallback queries.
                boolean matches = T.label.getAccessor().equals(has.getKey()) &&
                                  elem instanceof HugeElement ?
                                  testLabelPredicate(has.getPredicate(),
                                          ((HugeElement) elem).schemaLabel()) : has.test(elem);
                if (!matches) {
                    return false;
                }
            }
            return true;
        });
        return (Iterator<V>) result;
    }

    public static Iterator<Edge> filterResult(Vertex vertex,
                                              Directions dir,
                                              Iterator<Edge> edges) {
        return new FilterIterator<>(edges, edge -> {
            return dir == Directions.OUT && vertex.equals(edge.outVertex()) ||
                   dir == Directions.IN && vertex.equals(edge.inVertex());
        });
    }

    public static void convAllHasSteps(Traversal.Admin<?, ?> traversal) {
        // Extract all has steps in traversal
        @SuppressWarnings("rawtypes")
        List<HasStep> steps =
                TraversalHelper.getStepsOfAssignableClassRecursively(
                        HasStep.class, traversal);

        if (steps.isEmpty()) {
            return;
        }

        /*
         * The graph in traversal may be null, for example:
         *   `g.V().hasLabel('person').union(__.has('name', 'tom'))`
         * Here `__.has()` will create a new traversal, but the graph is null
         */
        if (!traversal.getGraph().filter(g -> !(g instanceof EmptyGraph)).isPresent()) {
            if (traversal.getParent() == null || !(traversal.getParent() instanceof Traversal)) {
                return;
            }

            Optional<Graph> parentGraph = ((Traversal<?, ?>) traversal.getParent())
                    .asAdmin()
                    .getGraph();
            if (parentGraph.filter(g -> !(g instanceof EmptyGraph)).isPresent()) {
                traversal.setGraph(parentGraph.get());
            }
        }

        HugeGraph graph = (HugeGraph) traversal.getGraph().get();
        for (HasStep<?> step : steps) {
            TraversalUtil.convHasStep(graph, step);
        }
    }

    public static void convHasStep(HugeGraph graph, HasStep<?> step) {
        HasContainerHolder<?, ?> holder = step;
        List<HasContainer> containers = new ArrayList<>(holder.getHasContainers());
        // Use the existing extraction contract to identify a whole local HasStep.
        boolean localIds = !canExtractHasContainers(graph, holder);
        for (int i = 0; i < containers.size(); i++) {
            HasContainer original = containers.get(i);
            // P.clone() shares named bindings in TP 3.8. Resolve into a fresh
            // execution predicate before conversion so setValue() cannot clear
            // the caller's bindings or those of a previously cloned traversal.
            P<?> predicate = copyResolvedPredicate(original.getPredicate());
            HasContainer has;
            if (original instanceof LocalSearchHasContainer) {
                has = new LocalSearchHasContainer(original.getKey(), predicate);
            } else if (original instanceof LocalLabelHasContainer) {
                has = new LocalLabelHasContainer(predicate);
            } else if (original instanceof LocalIdHasContainer ||
                       localIds && T.id.getAccessor().equals(original.getKey())) {
                updateLocalIdPredicate(predicate);
                has = new LocalIdHasContainer(predicate);
            } else {
                has = new HasContainer(original.getKey(), predicate);
                convPredicateValue(graph, has);
            }
            containers.set(i, has);
        }
        for (HasContainer has : new ArrayList<>(holder.getHasContainers())) {
            holder.removeHasContainer(has);
        }
        for (HasContainer has : containers) {
            holder.addHasContainer(has);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static P<?> copyResolvedPredicate(P<?> predicate) {
        if (predicate == null) {
            return null;
        }
        if (predicate instanceof NotP<?> notPredicate) {
            return new NotP(copyResolvedPredicate(notPredicate.negate()));
        }
        if (predicate instanceof ConnectiveP<?> connectivePredicate) {
            List<P<Object>> children = new ArrayList<>();
            for (P<?> child : connectivePredicate.getPredicates()) {
                children.add((P<Object>) copyResolvedPredicate(child));
            }
            return predicate instanceof AndP ? new AndP<>(children) : new OrP<>(children);
        }
        if (!predicate.isParameterized()) {
            // Preserve TextP and custom literal predicate implementations.
            // Their empty bindings can be shared safely: setValue() replaces
            // the clone's literals without changing the original's values.
            return predicate.clone();
        }
        Object value = predicate.getValue();
        if (value instanceof Collection) {
            value = new ArrayList<>((Collection<?>) value);
        }
        return new P((PBiPredicate) predicate.getBiPredicate(), value);
    }

    private static final class LocalIdHasContainer extends HasContainer {

        private LocalIdHasContainer(P<?> predicate) {
            super(T.id.getAccessor(), predicate);
        }

        @Override
        protected boolean testId(Element element) {
            return testIdPredicate(this.getPredicate(), element);
        }

        @Override
        protected boolean testIdAsString(Element element) {
            return testIdPredicate(this.getPredicate(), element);
        }

        private static boolean testIdPredicate(P<?> predicate, Element element) {
            if (predicate instanceof NotP<?> notPredicate) {
                return !testIdPredicate(notPredicate.negate(), element);
            }
            if (predicate instanceof ConnectiveP<?> connectivePredicate) {
                boolean conjunction = predicate instanceof AndP;
                for (P<?> child : connectivePredicate.getPredicates()) {
                    if (testIdPredicate(child, element) != conjunction) {
                        return !conjunction;
                    }
                }
                return conjunction;
            }
            if (predicate.getBiPredicate() instanceof Contains) {
                Collection<?> values = (Collection<?>) predicate.getValue();
                boolean stringIds = values.stream().allMatch(value -> value == null || value instanceof String);
                if (!stringIds) {
                    // Mixed collections use typed IDs. Keep numeric operands as
                    // Numbers so Compare.eq() does not truncate fractional IDs.
                    Object id = element.id();
                    for (Object value : values) {
                        Object actual = id instanceof IdGenerator.StringId && value instanceof String ?
                                        ((Id) id).asString() : id;
                        // Edge lookup accepts its serialized ID as well as EdgeId.
                        // Preserve that contract in local mixed-ID filters without
                        // collapsing numeric and string vertex IDs.
                        Object expected = id instanceof EdgeId &&
                                          value instanceof String ? HugeEdge.getIdValue(value, true) : value;
                        if (Compare.eq.test(actual, expected)) {
                            return predicate.getBiPredicate() == Contains.within;
                        }
                    }
                    return predicate.getBiPredicate() == Contains.without;
                }
            }
            // Pure String collections use the standard string-ID mode.
            // Numeric, custom and type predicates retain their native operand.
            return new HasContainer(T.id.getAccessor(), predicate).test(element);
        }
    }

    @SuppressWarnings("unchecked")
    private static void updateLocalIdPredicate(P<?> predicate) {
        if (predicate instanceof NotP<?> notPredicate) {
            // negate() exposes NotP's child without removing the wrapper.
            updateLocalIdPredicate(notPredicate.negate());
        } else if (predicate instanceof ConnectiveP<?> connectivePredicate) {
            for (P<?> child : connectivePredicate.getPredicates()) {
                updateLocalIdPredicate(child);
            }
        } else if (predicate.getBiPredicate() instanceof Compare ||
                   predicate.getBiPredicate() instanceof Contains) {
            P<Object> leaf = (P<Object>) predicate;
            Object value = leaf.getValue();
            if (value instanceof UUID uuid) {
                leaf.setValue(IdGenerator.of(uuid));
            } else if (value instanceof Collection<?> matchedCollection) {
                List<Object> values = new ArrayList<>();
                for (Object item : matchedCollection) {
                    values.add(item instanceof UUID ?
                               IdGenerator.of((UUID) item) : item);
                }
                leaf.setValue(values);
            }
        }
    }

    private static void convPredicateValue(HugeGraph graph,
                                           HasContainer has) {
        // No need to convert if key is sys-prop
        if (has.getKey() == null || isSysProp(has.getKey())) {
            return;
        }
        PropertyKey pkey = graph.propertyKey(has.getKey());
        updatePredicateValue(has.getPredicate(), pkey);
    }

    private static void updatePredicateValue(P<?> predicate, PropertyKey pkey) {
        List<P<Object>> leafPredicates = new ArrayList<>();
        collectPredicates(leafPredicates, ImmutableList.of(predicate));
        for (P<Object> pred : leafPredicates) {
            if (isNullInequalityPredicate(pred)) {
                continue;
            }
            if (pred instanceof NotP<?> notPredicate) {
                updatePredicateValue(notPredicate.negate(), pkey);
                continue;
            }
            if (pred.getBiPredicate() instanceof CompareType) {
                // GType, Class and type-name operands describe the value's
                // type; they are not values of the property's schema type.
                continue;
            }
            Object value = validPropertyValue(pred.getValue(), pkey);
            pred.setValue(value);
        }
    }

    private static boolean isNullInequalityPredicate(P<?> predicate) {
        if (predicate.getValue() != null) {
            return false;
        }
        if (predicate.getBiPredicate() == Compare.neq) {
            return true;
        }
        if (!(predicate instanceof NotP)) {
            return false;
        }
        return ((NotP<?>) predicate).negate().getBiPredicate() == Compare.eq;
    }

    private static boolean isSysProp(String key) {
        if (QueryHolder.SYSPROP_PAGE.equals(key)) {
            return true;
        }
        // Return true if key is ~id, ~label, ~key and ~value
        return token2HugeKey(key) != null;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void collectPredicates(List<P<Object>> results,
                                          List<P<?>> predicates) {
        for (P<?> p : predicates) {
            if (p instanceof ConnectiveP connectivePredicate) {
                collectPredicates(results, connectivePredicate.getPredicates());
            } else {
                results.add((P<Object>) p);
            }
        }
    }

    private static Object convSysValueIfNeeded(HugeGraph graph,
                                               HugeType type,
                                               HugeKeys key,
                                               Object value) {
        if (key == HugeKeys.LABEL && !(value instanceof Id)) {
            value = SchemaLabel.getLabelId(graph, type, value);
        } else if (key == HugeKeys.ID && !(value instanceof Id)) {
            value = HugeElement.getIdValue(type, value);
        }
        return value;
    }

    private static List<?> convSysListValueIfNeeded(HugeGraph graph,
                                                    HugeType type,
                                                    HugeKeys key,
                                                    Collection<?> values) {
        List<Object> newValues = new ArrayList<>(values.size());
        for (Object value : values) {
            newValues.add(convSysValueIfNeeded(graph, type, key, value));
        }
        return newValues;
    }

    public static Query.Order convOrder(Order order) {
        return order == Order.desc ? Query.Order.DESC : Query.Order.ASC;
    }

    private static <V> V validPropertyValue(V value, PropertyKey pkey) {
        if (pkey.cardinality().single() && value instanceof Collection &&
            !pkey.dataType().isBlob()) {
            // Expect single but got collection, like P.within([])
            Collection<?> collection = (Collection<?>) value;
            Collection<Object> validValues = new ArrayList<>();
            for (Object element : collection) {
                Object validValue = pkey.validValue(integralValue(element, pkey));
                if (validValue == null) {
                    validValues = null;
                    break;
                }
                validValues.add(validValue);
            }
            if (validValues == null) {
                List<Class<?>> classes = new ArrayList<>();
                for (Object v : (Collection<?>) value) {
                    classes.add(v == null ? null : v.getClass());
                }
                E.checkArgument(false,
                                "Invalid data type of query value in %s, " +
                                "expect %s for '%s', actual got %s",
                                value, pkey.dataType(), pkey.name(), classes);
            }

            @SuppressWarnings("unchecked")
            V validValue = (V) validValues;
            return validValue;
        }

        @SuppressWarnings("unchecked")
        V operand = (V) integralValue(value, pkey);
        V validValue;
        if (pkey.cardinality().multiple() && !(value instanceof Collection)) {
            // Expect non-single but got single, like P.contains(value)
            List<V> values = CollectionUtil.toList(operand);
            values = pkey.validValue(values);
            validValue = values != null ? values.get(0) : null;
        } else {
            validValue = pkey.validValue(operand);
        }

        if (validValue == null) {
            E.checkArgument(false,
                            "Invalid data type of query value '%s', " +
                            "expect %s for '%s', actual got %s",
                            value, pkey.dataType(), pkey.name(),
                            value == null ? null : value.getClass());
        }
        return validValue;
    }

    private static Object integralValue(Object value, PropertyKey pkey) {
        DataType type = pkey.dataType();
        if (type != DataType.BYTE && type != DataType.INT && type != DataType.LONG) {
            return value;
        }
        if (value instanceof Collection<?> values) {
            // Collection operand of a list or set key, like P.within(1.0, 2.0)
            Collection<Object> results = values instanceof Set ?
                                         new LinkedHashSet<>(values.size()) :
                                         new ArrayList<>(values.size());
            for (Object element : values) {
                results.add(integralValue(element, pkey));
            }
            return results;
        }
        BigDecimal decimal;
        if (value instanceof BigDecimal) {
            decimal = (BigDecimal) value;
        } else if ((value instanceof Double || value instanceof Float) &&
                   Double.isFinite(((Number) value).doubleValue())) {
            // The exact binary value, toString() may round a large float
            decimal = new BigDecimal(((Number) value).doubleValue());
        } else {
            return value;
        }
        // Zero is 0 whatever its scale, like 0E+20
        if (decimal.signum() != 0) {
            // Digits before the point: none means a fraction, over 19 exceeds a long
            long digits = (long) decimal.precision() - decimal.scale();
            if (digits < 1L || digits > 19L) {
                return value;
            }
        }
        // Only exact integers like 1.0 are converted, others are kept as is
        try {
            return decimal.toBigIntegerExact();
        } catch (ArithmeticException e) {
            return value;
        }
    }

    public static void retrieveSysprop(List<HasContainer> hasContainers,
                                       Function<HasContainer, Boolean> func) {
        for (Iterator<HasContainer> iter = hasContainers.iterator(); iter.hasNext(); ) {
            HasContainer container = iter.next();
            if (container.getKey().startsWith("~") && func.apply(container)) {
                iter.remove();
            }
        }
    }

    public static String page(GraphTraversal<?, ?> traversal) {
        QueryHolder holder = firstPageStep(traversal);
        E.checkState(holder != null,
                     "Invalid paging traversal: %s", traversal.getClass());
        Object page = holder.metadata(PageInfo.PAGE);
        if (page == null) {
            return null;
        }
        /*
         * Page is instance of PageInfo if traversal with condition like:
         * g.V().has("x", 1).has("~page", "").
         * Page is instance of PageState if traversal without condition like:
         * g.V().has("~page", "")
         */
        assert page instanceof PageInfo || page instanceof PageState;
        return page.toString();
    }

    public static QueryHolder rootStep(GraphTraversal<?, ?> traversal) {
        for (final Step<?, ?> step : traversal.asAdmin().getSteps()) {
            if (step instanceof QueryHolder queryHolder) {
                return queryHolder;
            }
        }
        return null;
    }

    public static QueryHolder firstPageStep(GraphTraversal<?, ?> traversal) {
        for (final Step<?, ?> step : traversal.asAdmin().getSteps()) {
            if (step instanceof QueryHolder &&
                ((QueryHolder) step).queryInfo().paging()) {
                return (QueryHolder) step;
            }
        }
        return null;
    }

    public static boolean testProperty(Property<?> prop, Object expected) {
        Object actual = prop.value();
        P<Object> predicate;
        if (expected instanceof String &&
            ((String) expected).startsWith(TraversalUtil.P_CALL)) {
            predicate = TraversalUtil.parsePredicate(((String) expected));
        } else {
            predicate = ConditionP.eq(expected);
        }
        updatePredicateValue(predicate, ((HugeProperty<?>) prop).propertyKey());
        return predicate.test(actual);
    }

    public static Map<Id, Object> transProperties(HugeGraph graph,
                                                  Map<String, Object> props) {
        Map<Id, Object> pks = new HashMap<>(props.size());
        for (Map.Entry<String, Object> e : props.entrySet()) {
            PropertyKey pk = graph.propertyKey(e.getKey());
            pks.put(pk.id(), e.getValue());
        }
        return pks;
    }

    public static P<Object> parsePredicate(String predicate) {
        /*
         * Extract P from json string like {"properties": {"age": "P.gt(18)"}}
         * the `predicate` may actually be like "P.gt(18)"
         */
        Pattern pattern = Pattern.compile("^P\\.([a-z]+)\\(([\\S ]*)\\)$");
        Matcher matcher = pattern.matcher(predicate);
        if (!matcher.find()) {
            throw new HugeException("Invalid predicate: %s", predicate);
        }

        String method = matcher.group(1);
        String value = matcher.group(2);
        switch (method) {
            case "eq":
                return P.eq(predicateNumber(value));
            case "neq":
                return P.neq(predicateNumber(value));
            case "lt":
                return P.lt(predicateNumber(value));
            case "lte":
                return P.lte(predicateNumber(value));
            case "gt":
                return P.gt(predicateNumber(value));
            case "gte":
                return P.gte(predicateNumber(value));
            case "between":
                Number[] params = predicateNumbers(value, 2);
                return P.between(params[0], params[1]);
            case "inside":
                params = predicateNumbers(value, 2);
                return P.inside(params[0], params[1]);
            case "outside":
                params = predicateNumbers(value, 2);
                return P.outside(params[0], params[1]);
            case "within":
                return P.within(predicateArgs(value));
            case "textcontains":
                return ConditionP.textContains(predicateArg(value));
            case "contains":
                // Just for inner use case like auth filter
                return ConditionP.contains(predicateArg(value));
            default:
                throw new NotSupportException("predicate '%s'", method);
        }
    }

    public static Condition parsePredicate(PropertyKey pk, String predicate) {
        Pattern pattern = Pattern.compile("^P\\.([a-z]+)\\(([\\S ]*)\\)$");
        Matcher matcher = pattern.matcher(predicate);
        if (!matcher.find()) {
            throw new HugeException("Invalid predicate: %s", predicate);
        }

        String method = matcher.group(1);
        String value = matcher.group(2);
        Object validValue;
        switch (method) {
            case "eq":
                validValue = validPropertyValue(predicateNumber(value), pk);
                return Condition.eq(pk.id(), validValue);
            case "neq":
                validValue = validPropertyValue(predicateNumber(value), pk);
                return Condition.neq(pk.id(), validValue);
            case "lt":
                validValue = validPropertyValue(predicateNumber(value), pk);
                return Condition.lt(pk.id(), validValue);
            case "lte":
                validValue = validPropertyValue(predicateNumber(value), pk);
                return Condition.lte(pk.id(), validValue);
            case "gt":
                validValue = validPropertyValue(predicateNumber(value), pk);
                return Condition.gt(pk.id(), validValue);
            case "gte":
                validValue = validPropertyValue(predicateNumber(value), pk);
                return Condition.gte(pk.id(), validValue);
            case "between":
                Number[] params = predicateNumbers(value, 2);
                Object v1 = validPropertyValue(params[0], pk);
                Object v2 = validPropertyValue(params[1], pk);
                return Condition.and(Condition.gte(pk.id(), v1),
                                     Condition.lt(pk.id(), v2));
            case "inside":
                params = predicateNumbers(value, 2);
                v1 = validPropertyValue(params[0], pk);
                v2 = validPropertyValue(params[1], pk);
                return Condition.and(Condition.gt(pk.id(), v1),
                                     Condition.lt(pk.id(), v2));
            case "outside":
                params = predicateNumbers(value, 2);
                v1 = validPropertyValue(params[0], pk);
                v2 = validPropertyValue(params[1], pk);
                Condition upper;
                if (Condition.RelationType.GT.test(v1, v2)) {
                    // Split overlapping ranges at the first bound to avoid duplicate results.
                    upper = Condition.gte(pk.id(), v1);
                } else {
                    upper = Condition.gt(pk.id(), v2);
                }
                DataType type = pk.dataType();
                if (type == DataType.FLOAT || type == DataType.DOUBLE) {
                    // Limit the upper range to infinity to match Gremlin's exclusion of NaN.
                    Number infinity = type.valueToNumber(Double.POSITIVE_INFINITY);
                    upper = Condition.and(upper, Condition.lte(pk.id(), infinity));
                }
                return Condition.or(Condition.lt(pk.id(), v1), upper);
            case "within":
                List<T> values = predicateArgs(value);
                List<T> validValues = new ArrayList<>(values.size());
                for (T v : values) {
                    validValues.add(validPropertyValue(v, pk));
                }
                return Condition.in(pk.id(), validValues);
            case "textcontains":
                validValue = validPropertyValue(value, pk);
                return Condition.textContains(pk.id(), (String) validValue);
            case "contains":
                validValue = validPropertyValue(value, pk);
                return Condition.contains(pk.id(), validValue);
            default:
                throw new NotSupportException("predicate '%s'", method);
        }
    }

    private static Number predicateNumber(String value) {
        try {
            return JsonUtil.fromJson(value, Number.class);
        } catch (Exception e) {
            // Try to parse date
            if (e.getMessage().contains("not a valid number") ||
                e.getMessage().contains("Unexpected character ('-'")) {
                try {
                    if (value.startsWith("\"")) {
                        value = JsonUtil.fromJson(value, String.class);
                    }
                    return DateUtil.parse(value).getTime();
                } catch (Exception ignored) {
                    // TODO: improve to throw a exception here
                }
            }

            throw new HugeException(
                    "Invalid value '%s', expect a number", e, value);
        }
    }

    private static Number[] predicateNumbers(String value, int count) {
        List<Object> values = predicateArgs(value);
        if (values.size() != count) {
            throw new HugeException("Invalid numbers size %s, expect %s",
                                    values.size(), count);
        }
        for (int i = 0; i < count; i++) {
            Object v = values.get(i);
            if (v instanceof Number) {
                continue;
            }
            try {
                v = predicateNumber(v.toString());
            } catch (Exception ignored) {
                // pass
            }
            if (v instanceof Number) {
                values.set(i, v);
                continue;
            }
            throw new HugeException(
                    "Invalid value '%s', expect a list of number", value);
        }
        return values.toArray(new Number[0]);
    }

    @SuppressWarnings("unchecked")
    private static <V> V predicateArg(String value) {
        try {
            return (V) JsonUtil.fromJson(value, Object.class);
        } catch (Exception e) {
            throw new HugeException(
                    "Invalid value '%s', expect a single value", e, value);
        }
    }

    @SuppressWarnings("unchecked")
    private static <V> List<V> predicateArgs(String value) {
        try {
            return JsonUtil.fromJson("[" + value + "]", List.class);
        } catch (Exception e) {
            throw new HugeException(
                    "Invalid value '%s', expect a list", e, value);
        }
    }
}
