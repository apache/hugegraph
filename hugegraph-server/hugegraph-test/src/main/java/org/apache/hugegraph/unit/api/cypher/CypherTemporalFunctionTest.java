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

package org.apache.hugegraph.unit.api.cypher;

import java.math.BigInteger;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import org.apache.hugegraph.opencypher.CypherLiteralFunctions;
import org.junit.Assert;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.groovy.GroovyPredicate;
import org.opencypher.gremlin.translation.ir.TranslationWriter;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.translator.Translator;
import org.opencypher.gremlin.traversal.ProcedureContext;
import scala.collection.Seq;

public class CypherTemporalFunctionTest {

    @Test
    public void testDateLiteralFoldsInPropertyMatch() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n {d0: date('2024-02-05')}) RETURN count(*)",
                Collections.emptyMap());

        Assert.assertTrue(folded.getKey(), folded.getKey().contains("g.V()"));
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2024-02-05"),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
    }

    @Test
    public void testBareDateFoldsToStartOfToday() throws Exception {
        Map.Entry<String, Map<String, Object>> folded =
                translate("RETURN date()", Collections.emptyMap());

        Assert.assertEquals(Date.from(LocalDate.now()
                                            .atStartOfDay(ZoneId.systemDefault())
                                            .toInstant()),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
    }

    @Test
    public void testDateWithParameterArgumentFolds() throws Exception {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("d", "2024-02-05");
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n) WHERE n.d0 = date($d) RETURN count(*)", parameters);

        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2024-02-05"),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
        Assert.assertEquals("2024-02-05", folded.getValue().get("d"));
    }

    @Test
    public void testDatetimeAndLocaldatetimeFold() throws Exception {
        Map.Entry<String, Map<String, Object>> datetime = translate(
                "RETURN datetime('2024-02-05T10:15:30')", Collections.emptyMap());
        Assert.assertEquals(expectedDate("yyyy-MM-dd'T'HH:mm:ss", "2024-02-05T10:15:30"),
                            syntheticBinding(datetime.getValue(), "  cypher.fold.datetime."));

        Map.Entry<String, Map<String, Object>> localdatetime = translate(
                "RETURN localdatetime('2024-02-05T10:15:30.123')", Collections.emptyMap());
        Assert.assertEquals(expectedDate("yyyy-MM-dd'T'HH:mm:ss.SSS", "2024-02-05T10:15:30.123"),
                            syntheticBinding(localdatetime.getValue(), "  cypher.fold.localdatetime."));
    }

    @Test
    public void testFractionalSecondsFoldAsFractionOfSecond() throws Exception {
        Map.Entry<String, Map<String, Object>> datetime = translate(
                "RETURN datetime('2024-02-05T10:15:30.5')", Collections.emptyMap());
        Assert.assertEquals(expectedDate(2024, 2, 5, 10, 15, 30, 500),
                            syntheticBinding(datetime.getValue(), "  cypher.fold.datetime."));

        Map.Entry<String, Map<String, Object>> localdatetime = translate(
                "RETURN localdatetime('2024-02-05T10:15:30.12')", Collections.emptyMap());
        Assert.assertEquals(expectedDate(2024, 2, 5, 10, 15, 30, 120),
                            syntheticBinding(localdatetime.getValue(),
                                             "  cypher.fold.localdatetime."));
    }

    @Test
    public void testDateInsideAnotherCallFolds() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "RETURN coalesce(date('2024-02-05'), 'x')", Collections.emptyMap());

        Assert.assertNotNull(folded.getKey());
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2024-02-05"),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
    }

    @Test
    public void testDateInCreatePropertyFolds() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "CREATE (n:person {birthday: date('2000-01-01')}) RETURN n",
                Collections.emptyMap());

        Assert.assertNotNull(folded.getKey());
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2000-01-01"),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
    }

    @Test
    public void testDateInLabelledMatchWhereFolds() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n:cypher_person) WHERE n.birthday = date('2000-01-01') RETURN n.name AS name",
                Collections.emptyMap());

        Assert.assertTrue(folded.getKey(), folded.getKey().contains("g.V()"));
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2000-01-01"),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
    }

    @Test
    public void testDateInLabelledPropertyMapFolds() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n:cypher_person {note: date('2024-02-05')}) RETURN count(n) AS count",
                Collections.emptyMap());

        Assert.assertTrue(folded.getKey(), folded.getKey().contains("g.V()"));
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2024-02-05"),
                            syntheticBinding(folded.getValue(), "  cypher.fold.date."));
    }

    @Test
    public void testDateUnderAndRangeFolds() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n) WHERE n.d0 > date('2024-02-05') AND n.d0 < date('2025-01-01') RETURN n",
                Collections.emptyMap());

        List<Object> foldedDates = new ArrayList<>();
        for (Map.Entry<String, Object> entry : folded.getValue().entrySet()) {
            if (entry.getKey().startsWith("  cypher.fold.date.")) {
                foldedDates.add(entry.getValue());
            }
        }
        Assert.assertEquals(2, foldedDates.size());
        Assert.assertTrue(foldedDates.remove(expectedDate("yyyy-MM-dd", "2024-02-05")));
        Assert.assertTrue(foldedDates.remove(expectedDate("yyyy-MM-dd", "2025-01-01")));
    }

    @Test
    public void testUnfoldableDateStaysUnknownFunction() {
        for (String query : new String[]{"MATCH (n) RETURN date(n.x)",
                                         "RETURN date('tomorrow')",
                                         "RETURN date('2024-2-5')"}) {
            Exception failure = Assert.assertThrows(Exception.class,
                                                    () -> translate(query, Collections.emptyMap()));
            Assert.assertTrue(query, failure.getMessage().contains("Unknown function 'date'"));
        }
    }

    @Test
    public void testDurationStaysUnknownFunction() {
        Exception failure = Assert.assertThrows(Exception.class,
                () -> translate("RETURN duration('P1Y')", Collections.emptyMap()));
        Assert.assertTrue(failure.getMessage(), failure.getMessage()
                                                  .contains("Unknown function 'duration'"));
    }

    @Test
    public void testQueryWithoutTemporalFunctionsKeepsParameters() {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("name", "marko");
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n) WHERE n.name = $name RETURN n", parameters);

        Assert.assertSame(parameters, folded.getValue());
        Assert.assertTrue(folded.getKey(), folded.getKey().contains("marko"));
    }

    @Test
    public void testUpperAndMixedCaseConstructorsFold() throws Exception {
        Map.Entry<String, Map<String, Object>> upper = translate(
                "MATCH (n) WHERE n.d0 = DATE('2000-01-01') RETURN n",
                Collections.emptyMap());
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2000-01-01"),
                            syntheticBinding(upper.getValue(), "  cypher.fold.date."));

        Map.Entry<String, Map<String, Object>> mixed = translate(
                "RETURN DateTime('2024-02-05T10:15:30')", Collections.emptyMap());
        Assert.assertEquals(expectedDate("yyyy-MM-dd'T'HH:mm:ss", "2024-02-05T10:15:30"),
                            syntheticBinding(mixed.getValue(), "  cypher.fold.datetime."));

        Map.Entry<String, Map<String, Object>> local = translate(
                "RETURN localDateTime('2024-02-05T10:15:30')", Collections.emptyMap());
        Assert.assertEquals(expectedDate("yyyy-MM-dd'T'HH:mm:ss", "2024-02-05T10:15:30"),
                            syntheticBinding(local.getValue(), "  cypher.fold.localdatetime."));
    }

    @Test
    public void testSyntheticNameSkipsOccupiedLiteralBinding() throws Exception {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("  cypher.fold.date.0", "original");
        Map.Entry<String, Map<String, Object>> folded = translate(
                "RETURN date('2024-02-05') AS d, $`  cypher.fold.date.0` AS other", parameters);

        Assert.assertEquals("original", folded.getValue().get("  cypher.fold.date.0"));
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2024-02-05"),
                            folded.getValue().get("  cypher.fold.date.1"));
        Assert.assertTrue(folded.getKey(), folded.getKey().contains("original"));
    }

    @Test
    public void testSyntheticNameSkipsOccupiedParameterBinding() throws Exception {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("d", "2024-02-05");
        parameters.put("  cypher.fold.date.0", "original");
        Map.Entry<String, Map<String, Object>> folded = translate(
                "RETURN date($d) AS d, $`  cypher.fold.date.0` AS other", parameters);

        Assert.assertEquals("original", folded.getValue().get("  cypher.fold.date.0"));
        Assert.assertEquals(expectedDate("yyyy-MM-dd", "2024-02-05"),
                            folded.getValue().get("  cypher.fold.date.1"));
        Assert.assertEquals("2024-02-05", folded.getValue().get("d"));
    }

    @Test
    public void testBareConstructorsShareOneInstant() throws Exception {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "CREATE (a {t: datetime()}), (b {t: datetime()}) RETURN count(*)",
                Collections.emptyMap());

        List<Date> values = new ArrayList<>();
        for (Map.Entry<String, Object> entry : folded.getValue().entrySet()) {
            if (entry.getKey().startsWith("  cypher.fold.datetime.")) {
                values.add((Date) entry.getValue());
            }
        }
        Assert.assertEquals(2, values.size());
        Assert.assertEquals(values.get(0), values.get(1));
    }

    @Test
    public void testExplainTranslationPrintsFoldedDatesAsConstructors() {
        String query = "MATCH (n) WHERE n.d0 = date('2000-01-01') RETURN n";
        Map<String, Object> empty = Collections.emptyMap();
        CypherAst ast = CypherAst.parse(query, empty);
        Map<String, Object> effective = CypherLiteralFunctions.fold(ast, empty);
        Date folded = syntheticBinding(effective, "  cypher.fold.date.");

        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build("gremlin+cfog_server_extensions" +
                                                                             "+inline_parameters");
        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            ProcedureContext.global());
        String gremlin = TranslationWriter.write(ir, strTranslator,
                CypherLiteralFunctions.explainParameters(effective));

        Assert.assertTrue(gremlin, gremlin.contains("new Date(" + folded.getTime() + "L)"));
        Assert.assertFalse(gremlin, gremlin.contains(folded.toString()));
    }

    @Test
    public void testCaseReturnWithFoldedDateKeepsValueMap() throws Exception {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("d", expectedDate("yyyy-MM-dd", "2000-01-01"));
        Map.Entry<String, Map<String, Object>> bound = translate(
                "MATCH (n) RETURN CASE WHEN n.d > $d THEN n END AS m", parameters);
        Assert.assertTrue(bound.getKey(), bound.getKey().contains("valueMap"));

        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n) RETURN CASE WHEN n.d > date('2000-01-01') THEN n END AS m",
                Collections.emptyMap());
        Assert.assertTrue(folded.getKey(), folded.getKey().contains("valueMap"));

        Map.Entry<String, Map<String, Object>> relationship = translate(
                "MATCH (a)-[r]->(b) RETURN CASE WHEN r.since > date('2000-01-01') THEN r END AS rel",
                Collections.emptyMap());
        Assert.assertTrue(relationship.getKey(), relationship.getKey().contains("valueMap"));
    }

    @Test
    public void testFoldInsideSimpleCaseIsLeftToTranslator() {
        Map.Entry<String, Map<String, Object>> size = translate(
                "MATCH (n) RETURN CASE n.age WHEN 2 THEN size('ab') ELSE 0 END AS v",
                Collections.emptyMap());
        Assert.assertTrue(size.getKey(), size.getKey().contains("cypherSize"));
        Assert.assertTrue(size.getValue().isEmpty());

        Map.Entry<String, Map<String, Object>> split = translate(
                "MATCH (n) RETURN CASE n.age WHEN 2 THEN split('a,b', ',') ELSE [] END AS v",
                Collections.emptyMap());
        Assert.assertTrue(split.getKey(), split.getKey().contains("cypherSplit"));
        Assert.assertTrue(split.getValue().isEmpty());

        Map.Entry<String, Map<String, Object>> substring = translate(
                "MATCH (n) RETURN CASE n.age WHEN 2 THEN substring('abc', 1) ELSE 'x' END AS v",
                Collections.emptyMap());
        Assert.assertTrue(substring.getKey(), substring.getKey().contains("cypherSubstring"));
        Assert.assertTrue(substring.getValue().isEmpty());

        Map.Entry<String, Map<String, Object>> equality = translate(
                "MATCH (n) RETURN CASE n.age WHEN 2 THEN [1] = [1] ELSE false END AS v",
                Collections.emptyMap());
        Assert.assertNotNull(equality.getKey());
        Assert.assertTrue(equality.getValue().isEmpty());
    }

    @Test
    public void testSizeFoldsNullAndUnicodeCodePoints() {
        Map.Entry<String, Map<String, Object>> nullSize = translate(
                "RETURN size(null) AS v", Collections.emptyMap());
        Assert.assertTrue(nullSize.getKey(), nullSize.getKey().contains("null"));
        Assert.assertFalse(nullSize.getKey(), nullSize.getKey().contains("cypherSize"));

        Map.Entry<String, Map<String, Object>> unicode = translate(
                "RETURN size(\"💖\") AS v", Collections.emptyMap());
        Assert.assertEquals(1L, binding(unicode.getValue(), "  cypher.fold.size."));
    }

    @Test
    public void testListEqualityWithNullFoldsToNull() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [null] = [null] AS v", Collections.emptyMap());

        Assert.assertTrue(equality.getKey(), equality.getKey().contains("null"));
        Assert.assertFalse(equality.getKey(), equality.getKey().contains("cypherEquals"));
    }

    @Test
    public void testScalarNullEqualityIsLeftToTranslator() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "MATCH (n) WHERE n.name = null RETURN n", Collections.emptyMap());

        Assert.assertTrue(equality.getKey(),
                          equality.getKey().contains("has('name', eq('  cypher.null'))"));
    }

    @Test
    public void testListEqualityWithNullAndDifferentValuesIsFalse() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [1, null] = [2, 3] AS v", Collections.emptyMap());

        Assert.assertFalse(equality.getKey(), equality.getKey().contains("cypherEquals"));
        Assert.assertTrue(equality.getKey(), equality.getKey().contains("false"));
    }

    @Test
    public void testListEqualityWithDifferentLengthsIsFalse() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [null] = [1, 2] AS v", Collections.emptyMap());

        Assert.assertFalse(equality.getKey(), equality.getKey().contains("cypherEquals"));
        Assert.assertTrue(equality.getKey(), equality.getKey().contains("false"));
    }

    @Test
    public void testListEqualityComparesLargeIntegersExactly() {
        Map.Entry<String, Map<String, Object>> different = translate(
                "RETURN [9007199254740993] = [9007199254740992] AS v", Collections.emptyMap());
        Assert.assertTrue(different.getKey(), different.getKey().contains("false"));

        Map.Entry<String, Map<String, Object>> equal = translate(
                "RETURN [9007199254740993] = [9007199254740993] AS v", Collections.emptyMap());
        Assert.assertTrue(equal.getKey(), equal.getKey().contains("true"));
    }

    @Test
    public void testNullParameterFoldsAsNull() {
        Map<String, Object> parameters = Map.of("a", "  cypher.null");
        Set<String> nullParameters = Set.of("a");

        Map.Entry<String, Map<String, Object>> size = translate(
                "RETURN size($a) AS v", parameters, nullParameters);
        Assert.assertFalse(size.getKey(), size.getKey().contains("cypherSize"));

        Map.Entry<String, Map<String, Object>> substring = translate(
                "RETURN substring($a, 1) AS v", parameters, nullParameters);
        Assert.assertFalse(substring.getKey(), substring.getKey().contains("cypher.fold.substring."));
        Assert.assertTrue(substring.getKey(), substring.getKey().contains("cypherSubstring"));

        Map.Entry<String, Map<String, Object>> split = translate(
                "RETURN split('a,b', $a) AS v", parameters, nullParameters);
        Assert.assertFalse(split.getKey(), split.getKey().contains("cypher.fold.split."));
        Assert.assertTrue(split.getKey(), split.getKey().contains("cypherSplit"));
    }

    @Test
    public void testStringMatchingNullSentinelIsNotTreatedAsNull() {
        Map.Entry<String, Map<String, Object>> size = translate(
                "RETURN size($a) AS v", Map.of("a", "  cypher.null"));

        Assert.assertEquals(13L, binding(size.getValue(), "  cypher.fold.size."));
    }

    @Test
    public void testListEqualityWithAggregateIsNotFoldedByLength() {
        Map.Entry<String, Map<String, Object>> result = translate(
                "MATCH (n) RETURN [count(n)] = [1, 2] AS v", Collections.emptyMap());

        Assert.assertTrue(result.getKey(), result.getKey().contains("count"));
    }

    @Test
    public void testListEqualityWithMapParametersIsLeftToTranslator() {
        Map.Entry<String, Map<String, Object>> result = translate(
                "RETURN [$m] = [$m2] AS v",
                Map.of("m", Map.of("k", 1), "m2", Map.of("k", 1.0)));

        Assert.assertTrue(result.getKey(), result.getKey().contains("cypher.null"));
    }

    @Test
    public void testListEqualityComparesMixedValuesExactly() {
        Map.Entry<String, Map<String, Object>> result = translate(
                "RETURN [1234567890123456800] = [1234567890123456768.0] AS v",
                Collections.emptyMap());

        Assert.assertTrue(result.getKey(), result.getKey().contains("false"));
    }

    @Test
    public void testSizeOfNullInWhereAndWithIsLeftToTranslator() {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("a", "  cypher.null");
        Map.Entry<String, Map<String, Object>> where = translate(
                "MATCH (n) WHERE size($a) <> 13 DETACH DELETE n",
                parameters, Set.of("a"));
        Assert.assertFalse(where.getKey(), where.getKey().contains("constant(null)"));

        Map.Entry<String, Map<String, Object>> with = translate(
                "MATCH (n) WITH n, size(null) AS s WHERE s <> 13 DETACH DELETE n",
                Collections.emptyMap());
        Assert.assertTrue(with.getKey(), with.getKey().contains("map(cypherSize())"));
    }

    @Test
    public void testListEqualityWithUnknownInWhereIsLeftToTranslator() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "MATCH (n) WHERE [$a] = [1] RETURN n", Collections.singletonMap("a", null));

        Assert.assertFalse(equality.getKey(), equality.getKey().contains("constant(null)"));
    }

    @Test
    public void testListEqualityInWithProjectionIsLeftToTranslator() {
        Map.Entry<String, Map<String, Object>> result = translate(
                "MATCH (n) WITH n, [$x, $y] = [1, 2] AS ok WHERE ok DETACH DELETE n",
                Map.of("x", 1, "y", 3));

        Assert.assertTrue(result.getKey(), result.getKey().contains("where(eq("));
    }

    @Test
    public void testListEqualityLeavesBigIntegerParametersToTranslator() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [$x] = [1] AS v",
                Collections.singletonMap("x", new java.math.BigInteger("18446744073709551617")));

        Assert.assertTrue(equality.getKey(), equality.getKey().contains("18446744073709551617"));
    }

    @Test
    public void testListEqualityComparesIntegerAndFloatNumerically() {
        Map.Entry<String, Map<String, Object>> mixed = translate(
                "RETURN [1] = [1.0] AS v", Collections.emptyMap());
        Assert.assertTrue(mixed.getKey(), mixed.getKey().contains("true"));
    }

    @Test
    public void testListEqualityPreservesMixedNumericPrecision() {
        Map.Entry<String, Map<String, Object>> different = translate(
                "RETURN [9007199254740993] = [9007199254740992.0] AS v", Collections.emptyMap());

        Assert.assertTrue(different.getKey(), different.getKey().contains("false"));
    }

    @Test
    public void testSplitKeepsTrailingEmptyField() {
        Map.Entry<String, Map<String, Object>> split = translate(
                "RETURN split(\"a,\", \",\") AS v", Collections.emptyMap());

        Assert.assertEquals(Arrays.asList("a", ""),
                            binding(split.getValue(), "  cypher.fold.split."));
    }

    @Test
    public void testSubstringLeavesFractionalAndBigIntegerArguments() {
        Map<String, Object> fractionalParameters = new HashMap<>();
        fractionalParameters.put("s", 1.9);
        fractionalParameters.put("l", 1.9);
        Map.Entry<String, Map<String, Object>> fractional = translate(
                "RETURN substring(\"abc\", $s, $l) AS v", fractionalParameters);
        Assert.assertFalse(fractional.getKey(),
                           fractional.getKey().contains("cypher.fold.substring."));

        Map<String, Object> parameters = new HashMap<>();
        parameters.put("s", new BigInteger("18446744073709551617"));
        Map.Entry<String, Map<String, Object>> big = translate(
                "RETURN substring(\"abc\", $s) AS v", parameters);
        Assert.assertFalse(big.getKey(), big.getKey().contains("cypher.fold.substring."));
    }

    @Test
    public void testNonFiniteFloatDoesNotAbortOtherFolds() {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("n", Double.NaN);
        Map.Entry<String, Map<String, Object>> folded = translate(
                "RETURN [$n] = [$n] AS eq, date('2024-02-05') AS d", parameters);

        Assert.assertTrue(folded.getKey(), folded.getKey().contains("2024"));
    }

    @Test
    public void testSplitInListComprehensionIsLeftToTranslator() {
        Exception resultFailure = Assert.assertThrows(
                Exception.class,
                () -> translate("RETURN [x IN split('a,b', ',') WHERE x = 'a'] AS v",
                                Collections.emptyMap()));
        Assert.assertTrue(resultFailure.getMessage(),
                          resultFailure.getMessage().contains("Unsupported value expression"));

        Exception deleteFailure = Assert.assertThrows(
                Exception.class,
                () -> translate("MATCH (n) WHERE n.name IN [x IN split('marko,josh', ',') "
                                + "WHERE x <> 'marko'] DETACH DELETE n",
                                Collections.emptyMap()));
        Assert.assertTrue(deleteFailure.getMessage(),
                          deleteFailure.getMessage().contains("Unsupported value expression"));
    }

    @Test
    public void testSubstringClampsOutOfRangeAndUsesCodePoints() {
        Map.Entry<String, Map<String, Object>> pastEnd = translate(
                "RETURN substring(\"a\", 2, 1) AS v", Collections.emptyMap());
        Assert.assertEquals("", binding(pastEnd.getValue(), "  cypher.fold.substring."));

        Map.Entry<String, Map<String, Object>> middle = translate(
                "RETURN substring(\"abcdef\", 2, 3) AS v", Collections.emptyMap());
        Assert.assertEquals("cde", binding(middle.getValue(), "  cypher.fold.substring."));

        Map.Entry<String, Map<String, Object>> unicode = translate(
                "RETURN substring(\"a💖b\", 1, 1) AS v", Collections.emptyMap());
        Assert.assertEquals("💖", binding(unicode.getValue(), "  cypher.fold.substring."));
    }

    @Test
    public void testFoldInsidePatternComprehensionKeepsSiblingFolds() {
        Map.Entry<String, Map<String, Object>> folded = translate(
                "MATCH (n) RETURN date('2024-02-05') AS d, [(n)-->(m) | size('ab')] AS v",
                Collections.emptyMap());

        Assert.assertTrue(folded.getKey(), folded.getKey().contains("2024"));
    }

    @Test
    public void testListEqualityWithBooleanLiteralsAndNullFoldsToNull() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [true, null] = [true, null] AS v", Collections.emptyMap());

        Assert.assertTrue(equality.getKey(),
                          equality.getKey().contains(
                                  "project('v').by(__.constant('  cypher.null'))"));
    }

    @Test
    public void testListEqualityWithBooleanLiteralsFoldsToBoolean() {
        Map.Entry<String, Map<String, Object>> different = translate(
                "RETURN [true, false] = [true, true] AS v", Collections.emptyMap());
        Assert.assertTrue(different.getKey(),
                          different.getKey().contains(
                                  "project('v').by(__.constant(false))"));

        Map.Entry<String, Map<String, Object>> equal = translate(
                "RETURN [true, false] = [true, false] AS v", Collections.emptyMap());
        Assert.assertTrue(equal.getKey(),
                          equal.getKey().contains(
                                  "project('v').by(__.constant(true))"));
    }

    @Test
    public void testListEqualityWithEqualValuesFoldsToTrue() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [1, 2] = [1, 2] AS v", Collections.emptyMap());

        Assert.assertTrue(equality.getKey(), equality.getKey().contains("true"));
        Assert.assertFalse(equality.getKey(), equality.getKey().contains("false"));
    }

    @Test
    public void testListEqualityWithNullAndEqualValuesFoldsToNull() {
        Map.Entry<String, Map<String, Object>> equality = translate(
                "RETURN [1, null] = [1, 2] AS v", Collections.emptyMap());

        Assert.assertTrue(equality.getKey(), equality.getKey().contains("null"));
        Assert.assertFalse(equality.getKey(), equality.getKey().contains("false"));
    }

    @Test
    public void testSizeFoldsListLength() {
        Map.Entry<String, Map<String, Object>> size = translate(
                "RETURN size([1, 2, 3]) AS v", Collections.emptyMap());

        Assert.assertEquals(3L, binding(size.getValue(), "  cypher.fold.size."));
    }

    @Test
    public void testSizeLeavesUnsupportedArgumentToTranslator() {
        Map<String, Object> parameters = Collections.singletonMap("x", 1.5);
        Map.Entry<String, Map<String, Object>> size = translate(
                "RETURN size($x) AS v", parameters);

        Assert.assertTrue(size.getKey(), size.getKey().contains("cypherSize"));
    }

    @Test
    public void testSplitLeavesNonStringSourceToTranslator() {
        Map.Entry<String, Map<String, Object>> split = translate(
                "RETURN split(null, \",\") AS v", Collections.emptyMap());

        Assert.assertTrue(split.getKey(), split.getKey().contains("cypherSplit"));
    }

    @Test
    public void testSubstringLeavesInvalidArgumentsToTranslator() {
        Map.Entry<String, Map<String, Object>> negativeStart = translate(
                "RETURN substring(\"abc\", -1) AS v", Collections.emptyMap());
        Assert.assertTrue(negativeStart.getKey(), negativeStart.getKey().contains("cypherSubstring"));

        Map.Entry<String, Map<String, Object>> oversizedLength = translate(
                "RETURN substring(\"abc\", 0, 2147483648) AS v", Collections.emptyMap());
        Assert.assertTrue(oversizedLength.getKey(), oversizedLength.getKey().contains("cypherSubstring"));
    }

    private static Object binding(Map<String, Object> parameters, String prefix) {
        for (Map.Entry<String, Object> entry : parameters.entrySet()) {
            if (entry.getKey().startsWith(prefix)) {
                return entry.getValue();
            }
        }
        Assert.fail("Missing synthetic binding with prefix " + prefix);
        return null;
    }

    private static Map.Entry<String, Map<String, Object>> translate(String query,
                                                                    Map<String, Object> parameters) {
        return translate(query, parameters, Collections.emptySet());
    }

    private static Map.Entry<String, Map<String, Object>> translate(String query,
                                                                    Map<String, Object> parameters,
                                                                    Set<String> nullParameters) {
        CypherAst ast = CypherAst.parse(query, parameters);
        Map<String, Object> effective = CypherLiteralFunctions.fold(ast, parameters, nullParameters);
        String gremlin = ast.buildTranslation(Translator.builder().gremlinGroovy()
                                                        .build("gremlin+cfog_server_extensions" +
                                                               "+inline_parameters"));
        return new java.util.AbstractMap.SimpleImmutableEntry<>(gremlin, effective);
    }

    private static Date expectedDate(String pattern, String literal) throws ParseException {
        SimpleDateFormat format = new SimpleDateFormat(pattern, Locale.ROOT);
        format.setLenient(false);
        return format.parse(literal);
    }

    private static Date expectedDate(int year, int month, int day, int hour,
                                     int minute, int second, int millis) {
        Calendar calendar = Calendar.getInstance(TimeZone.getDefault(), Locale.ROOT);
        calendar.clear();
        calendar.set(year, month - 1, day, hour, minute, second);
        calendar.set(Calendar.MILLISECOND, millis);
        return calendar.getTime();
    }

    private static Date syntheticBinding(Map<String, Object> parameters, String prefix) {
        for (Map.Entry<String, Object> entry : parameters.entrySet()) {
            if (entry.getKey().startsWith(prefix)) {
                Assert.assertTrue(entry.getKey(), entry.getValue() instanceof Date);
                return (Date) entry.getValue();
            }
        }
        Assert.fail("Missing synthetic binding with prefix " + prefix);
        return null;
    }
}
