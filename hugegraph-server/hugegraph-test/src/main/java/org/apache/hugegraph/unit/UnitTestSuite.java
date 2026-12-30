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

package org.apache.hugegraph.unit;

import org.apache.hugegraph.HugeFactoryTest;
import org.apache.hugegraph.unit.core.LoadingModeTest;
import org.apache.hugegraph.GraphDropPendingTest;
import org.apache.hugegraph.StandardTaskAdmissionTest;
import org.apache.hugegraph.DistributedTaskAdmissionTest;
import org.apache.hugegraph.api.arthas.ArthasConfigTest;
import org.apache.hugegraph.api.auth.GraphSpaceAuthPayloadTest;
import org.apache.hugegraph.api.auth.GraphSpaceGroupAPITest;
import org.apache.hugegraph.api.job.TaskResultExceptionsTest;
import org.apache.hugegraph.api.job.TaskResultGrizzlyIntegrationTest;
import org.apache.hugegraph.api.job.TaskResultJerseyGrizzlyIntegrationTest;
import org.apache.hugegraph.api.job.TaskResultStreamingOutputTest;
import org.apache.hugegraph.api.cypher.CypherClientTest;
import org.apache.hugegraph.auth.StandardAuthManagerV2CacheTest;
import org.apache.hugegraph.auth.ContextGremlinServerHttpTest;
import org.apache.hugegraph.auth.HttpGremlinRequestHandlerTest;
import org.apache.hugegraph.auth.EmbeddedGremlinRestExecutorTest;
import org.apache.hugegraph.auth.ContextTaskTest;
import org.apache.hugegraph.auth.StandardAuthManagerV2Test;
import org.apache.hugegraph.auth.WsAndHttpBasicAuthHandlerTest;
import org.apache.hugegraph.backend.page.QueryListTest;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBIteratorPoolTest;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBSnapshotRestoreTest;
import org.apache.hugegraph.backend.tx.GraphIndexTransactionTest;
import org.apache.hugegraph.backend.tx.GraphTransactionTest;
import org.apache.hugegraph.core.memory.MemoryManageTest;
import org.apache.hugegraph.job.EphemeralJobBuilderTest;
import org.apache.hugegraph.job.algorithm.AlgorithmConsumerLifecycleTest;
import org.apache.hugegraph.job.algorithm.AlgorithmExecutionTest;
import org.apache.hugegraph.job.algorithm.AlgorithmJsonMapTest;
import org.apache.hugegraph.job.algorithm.AlgorithmPoolTest;
import org.apache.hugegraph.job.algorithm.CountAlgorithmTest;
import org.apache.hugegraph.job.system.DeleteExpiredJobTest;
import org.apache.hugegraph.meta.EtcdMetaDriverTest;
import org.apache.hugegraph.meta.MetaManagerSchemaCacheClearEventTest;
import org.apache.hugegraph.meta.PdMetaDriverTest;
import org.apache.hugegraph.meta.managers.AuthMetaManagerTest;
import org.apache.hugegraph.meta.managers.SchemaTemplateMetaManagerTest;
import org.apache.hugegraph.opencypher.CypherOpProcessorTest;
import org.apache.hugegraph.store.client.OrderedScanSecurityTest;
import org.apache.hugegraph.tinkerpop.HugeGraphTestInfrastructureTest;
import org.apache.hugegraph.traversal.optimize.TraversalUtilOptimizeTest;
import org.apache.hugegraph.task.TaskCallableTest;
import org.apache.hugegraph.unit.api.auth.LoginAPITest;
import org.apache.hugegraph.unit.api.auth.UserAPITest;
import org.apache.hugegraph.unit.api.cypher.CypherErrorTest;
import org.apache.hugegraph.unit.api.cypher.CypherTemporalFunctionTest;
import org.apache.hugegraph.unit.api.filter.AccessLogFilterTest;
import org.apache.hugegraph.unit.api.filter.CompressInterceptorTest;
import org.apache.hugegraph.unit.api.filter.LoadDetectFilterTest;
import org.apache.hugegraph.unit.api.filter.PathFilterTest;
import org.apache.hugegraph.unit.api.filter.VertexAuthorizationTest;
import org.apache.hugegraph.unit.api.gremlin.GremlinQueryAPITest;
import org.apache.hugegraph.unit.api.job.TaskResultPageTokenCodecTest;
import org.apache.hugegraph.unit.api.job.AlgorithmAPITest;
import org.apache.hugegraph.unit.api.job.RebuildAPITest;
import org.apache.hugegraph.unit.api.job.TaskAPITest;
import org.apache.hugegraph.unit.api.profile.ProfileAPITest;
import org.apache.hugegraph.unit.api.space.GraphSpaceAPITest;
import org.apache.hugegraph.unit.api.space.SchemaTemplateAPITest;
import org.apache.hugegraph.unit.auth.HugeAuthenticatorTest;
import org.apache.hugegraph.unit.auth.HugeGraphAuthProxyTest;
import org.apache.hugegraph.unit.auth.WhiteIpListTest;
import org.apache.hugegraph.unit.cache.CacheManagerTest;
import org.apache.hugegraph.unit.cache.CacheTest;
import org.apache.hugegraph.unit.cache.CachedGraphTransactionTest;
import org.apache.hugegraph.unit.cache.CachedSchemaTransactionTest;
import org.apache.hugegraph.unit.cache.CachedSchemaTransactionV2Test;
import org.apache.hugegraph.unit.cache.RamTableTest;
import org.apache.hugegraph.unit.cache.RequestCacheLifetimeTest;
import org.apache.hugegraph.unit.cmd.InitStoreConfigTest;
import org.apache.hugegraph.unit.config.GremlinConfigCompatibilityTest;
import org.apache.hugegraph.unit.config.GraphBinarySchemaCompatibilityTest;
import org.apache.hugegraph.unit.config.K8sResourceQuotaYamlTest;
import org.apache.hugegraph.unit.core.AnalyzerTest;
import org.apache.hugegraph.unit.core.BackendSessionPoolTest;
import org.apache.hugegraph.unit.core.BackendMutationTest;
import org.apache.hugegraph.unit.core.BackendProviderFactoryTest;
import org.apache.hugegraph.unit.core.BackendStoreInfoTest;
import org.apache.hugegraph.unit.core.ConditionQueryFlattenTest;
import org.apache.hugegraph.unit.core.ConditionTest;
import org.apache.hugegraph.unit.core.DataTypeTest;
import org.apache.hugegraph.unit.core.GraphSpaceInfoLocaleTest;
import org.apache.hugegraph.unit.core.GraphManagerStoresWaitTest;
import org.apache.hugegraph.unit.core.GraphSchemaCloneTest;
import org.apache.hugegraph.unit.core.MetaManagerClusterTest;
import org.apache.hugegraph.unit.core.DirectionsTest;
import org.apache.hugegraph.unit.core.ExceptionTest;
import org.apache.hugegraph.unit.core.GraphManagerAdminInitTest;
import org.apache.hugegraph.unit.core.GraphManagerClearGraphSpaceTest;
import org.apache.hugegraph.unit.core.GraphManagerConfigTest;
import org.apache.hugegraph.unit.core.GraphManagerLocalGraphBindTest;
import org.apache.hugegraph.unit.core.GraphManagerServiceNamesTest;
import org.apache.hugegraph.unit.core.GroovyScriptEngineCompatibilityTest;
import org.apache.hugegraph.unit.core.HugeFeaturesTest;
import org.apache.hugegraph.unit.core.HstoreSessionsTest;
import org.apache.hugegraph.unit.core.HstoreTableRoutingTest;
import org.apache.hugegraph.unit.core.HugeElementViewTest;
import org.apache.hugegraph.unit.core.HugePrimaryKeyTest;
import org.apache.hugegraph.unit.core.IdHolderTest;
import org.apache.hugegraph.unit.core.LocksTableTest;
import org.apache.hugegraph.unit.core.PageStateTest;
import org.apache.hugegraph.unit.core.QueryResultsTest;
import org.apache.hugegraph.unit.core.QueryTest;
import org.apache.hugegraph.unit.core.RangeTest;
import org.apache.hugegraph.unit.core.RolePermissionTest;
import org.apache.hugegraph.unit.core.RowLockTest;
import org.apache.hugegraph.unit.core.SchemaElementTest;
import org.apache.hugegraph.unit.core.SchemaTaskSecurityTest;
import org.apache.hugegraph.unit.core.HstoreChannelSecurityTest;
import org.apache.hugegraph.unit.core.SecurityManagerTest;
import org.apache.hugegraph.unit.core.SerialEnumTest;
import org.apache.hugegraph.unit.core.ServerInfoManagerTest;
import org.apache.hugegraph.unit.core.StandardHugeGraphClearBackendTest;
import org.apache.hugegraph.unit.core.SystemSchemaStoreTest;
import org.apache.hugegraph.unit.core.TaskResultSnapshotTest;
import org.apache.hugegraph.unit.core.TaskResultStreamerTest;
import org.apache.hugegraph.unit.core.TaskSchedulerServerInfoTest;
import org.apache.hugegraph.unit.core.TraversalSourcePredicateTest;
import org.apache.hugegraph.unit.core.TraversalUtilTest;
import org.apache.hugegraph.unit.id.EdgeIdTest;
import org.apache.hugegraph.unit.id.IdTest;
import org.apache.hugegraph.unit.id.IdUtilTest;
import org.apache.hugegraph.unit.id.SplicingIdGeneratorTest;
import org.apache.hugegraph.unit.opencypher.CypherGremlinPredicatesTest;
import org.apache.hugegraph.unit.rocksdb.RocksDBCountersTest;
import org.apache.hugegraph.unit.rocksdb.RocksDBIngesterTest;
import org.apache.hugegraph.unit.rocksdb.RocksDBSessionTest;
import org.apache.hugegraph.unit.rocksdb.RocksDBSessionsTest;
import org.apache.hugegraph.unit.rocksdb.RocksDBStdSessionsLifecycleTest;
import org.apache.hugegraph.unit.rocksdb.RocksDBTableQueryByIdsTest;
import org.apache.hugegraph.unit.serializer.BinaryBackendEntryTest;
import org.apache.hugegraph.unit.serializer.BinaryScatterSerializerTest;
import org.apache.hugegraph.unit.serializer.BinarySerializerTest;
import org.apache.hugegraph.unit.serializer.JsonSerializerTest;
import org.apache.hugegraph.unit.serializer.BytesBufferTest;
import org.apache.hugegraph.unit.serializer.HugeGraphSONModuleTest;
import org.apache.hugegraph.unit.serializer.SerializerFactoryTest;
import org.apache.hugegraph.unit.serializer.StoreSerializerTest;
import org.apache.hugegraph.unit.serializer.TableBackendEntryTest;
import org.apache.hugegraph.unit.serializer.TextBackendEntryTest;
import org.apache.hugegraph.unit.serializer.TextSerializerTest;
import org.apache.hugegraph.unit.store.RamIntObjectMapTest;
import org.apache.hugegraph.unit.traversal.ConcurrentVerticesConsumerTest;
import org.apache.hugegraph.unit.traversal.ShortestPathTraverserTest;
import org.apache.hugegraph.unit.util.AlgorithmConsumersTest;
import org.apache.hugegraph.unit.util.CompressUtilTest;
import org.apache.hugegraph.unit.util.ConsumersTest;
import org.apache.hugegraph.unit.util.JsonUtilTest;
import org.apache.hugegraph.unit.util.MetricsUtilTest;
import org.apache.hugegraph.unit.util.RateLimiterTest;
import org.apache.hugegraph.unit.util.StringEncodingTest;
import org.apache.hugegraph.unit.util.VersionTest;
import org.apache.hugegraph.unit.util.collection.CollectionFactoryTest;
import org.apache.hugegraph.unit.util.collection.IdSetTest;
import org.apache.hugegraph.unit.util.collection.Int2IntsMapTest;
import org.apache.hugegraph.unit.util.collection.IntMapTest;
import org.apache.hugegraph.unit.util.collection.IntSetTest;
import org.apache.hugegraph.unit.util.collection.ObjectIntMappingTest;
import org.apache.hugegraph.auth.PolicySessionLifecycleTest;
import org.apache.hugegraph.unit.core.PolicyGraphModeTest;
import org.apache.hugegraph.unit.core.GremlinQueryFastPathTest;
import org.apache.hugegraph.unit.core.PolicyScriptEngineTest;
import org.apache.hugegraph.unit.core.PolicyCompatibilityTest;
import org.apache.hugegraph.unit.core.PolicySessionEngineTest;
import org.apache.hugegraph.unit.core.PolicyServerModeTest;
import org.apache.hugegraph.unit.core.ScriptPolicyCompilationTest;
import org.apache.hugegraph.unit.core.ScriptResultPreparationTest;
import org.apache.hugegraph.unit.core.StorePropertySnapshotTest;
import org.apache.hugegraph.unit.core.ScriptCompatibilityRegressionTest;
import org.apache.hugegraph.unit.core.ScriptRequestGuardTest;
import org.apache.hugegraph.unit.core.StackSnapshotReuseTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

@RunWith(Suite.class)
@Suite.SuiteClasses({
        AlgorithmAPITest.class,
        RebuildAPITest.class,
        TaskAPITest.class,
        ProfileAPITest.class,
        /* api filter */
        AccessLogFilterTest.class,
        CompressInterceptorTest.class,
        LoadDetectFilterTest.class,
        LoginAPITest.class,
        UserAPITest.class,
        PathFilterTest.class,
        ArthasConfigTest.class,
        VertexAuthorizationTest.class,

        /* api cypher */
        CypherErrorTest.class,
        CypherTemporalFunctionTest.class,

        /* api gremlin */
        GremlinQueryAPITest.class,
        TaskResultPageTokenCodecTest.class,
        TaskResultExceptionsTest.class,
        TaskResultGrizzlyIntegrationTest.class,
        TaskResultJerseyGrizzlyIntegrationTest.class,
        TaskResultStreamingOutputTest.class,
        CypherClientTest.class,
        CypherGremlinPredicatesTest.class,
        CypherOpProcessorTest.class,
        WsAndHttpBasicAuthHandlerTest.class,
        HttpGremlinRequestHandlerTest.class,
        EmbeddedGremlinRestExecutorTest.class,
        ContextGremlinServerHttpTest.class,
        StandardAuthManagerV2CacheTest.class,
        GraphSpaceGroupAPITest.class,
        GraphSpaceAuthPayloadTest.class,
        StandardAuthManagerV2Test.class,
        ContextTaskTest.class,
        HugeFactoryTest.class,
        LoadingModeTest.class,
        GraphDropPendingTest.class,
        StandardTaskAdmissionTest.class,
        DistributedTaskAdmissionTest.class,
        AuthMetaManagerTest.class,
        SchemaTemplateMetaManagerTest.class,

        /* api space */
        GraphSpaceAPITest.class,
        SchemaTemplateAPITest.class,

        /* cache */
        CacheTest.RamCacheTest.class,
        CacheTest.OffheapCacheTest.class,
        CacheTest.LevelCacheTest.class,
        CachedSchemaTransactionTest.class,
        CachedSchemaTransactionV2Test.class,
        MetaManagerSchemaCacheClearEventTest.class,
        EtcdMetaDriverTest.class,
        PdMetaDriverTest.class,
        CachedGraphTransactionTest.class,
        RequestCacheLifetimeTest.class,
        CacheManagerTest.class,
        RamTableTest.class,

        /* types */
        DataTypeTest.class,
        GraphSpaceInfoLocaleTest.class,
        GraphManagerStoresWaitTest.class,
        GraphSchemaCloneTest.class,
        MetaManagerClusterTest.class,
        DirectionsTest.class,
        SerialEnumTest.class,

        /* id */
        IdTest.class,
        EdgeIdTest.class,
        IdUtilTest.class,
        SplicingIdGeneratorTest.class,

        /* core */
        LocksTableTest.class,
        RowLockTest.class,
        AnalyzerTest.class,
        BackendMutationTest.class,
        BackendSessionPoolTest.class,
        BackendProviderFactoryTest.class,
        ConditionTest.class,
        GroovyScriptEngineCompatibilityTest.class,
        ScriptPolicyCompilationTest.class,
        PolicyScriptEngineTest.class,
        GremlinQueryFastPathTest.class,
        PolicyCompatibilityTest.class,
        ScriptResultPreparationTest.class,
        StorePropertySnapshotTest.class,
        ScriptCompatibilityRegressionTest.class,
        PolicySessionEngineTest.class,
        PolicySessionLifecycleTest.class,
        ScriptRequestGuardTest.class,
        PolicyServerModeTest.class,
        PolicyGraphModeTest.class,
        StackSnapshotReuseTest.class,
        HugeFeaturesTest.class,
        StandardHugeGraphClearBackendTest.class,
        ConditionQueryFlattenTest.class,
        // Run the real graph fixture before SecurityManagerTest shuts down the shared executors.
        TraversalSourcePredicateTest.class,
        GraphIndexTransactionTest.class,
        GraphTransactionTest.class,
        QueryTest.class,
        QueryResultsTest.class,
        QueryListTest.class,
        RangeTest.class,
        SecurityManagerTest.class,
        HstoreChannelSecurityTest.class,
        SchemaTaskSecurityTest.class,
        OrderedScanSecurityTest.class,
        RolePermissionTest.class,
        ExceptionTest.class,
        GraphManagerAdminInitTest.class,
        GraphManagerClearGraphSpaceTest.class,
        GraphManagerConfigTest.class,
        GraphManagerLocalGraphBindTest.class,
        GraphManagerServiceNamesTest.class,
        HstoreSessionsTest.class,
        HstoreTableRoutingTest.class,
        BackendStoreInfoTest.class,
        TraversalUtilTest.class,
        TraversalUtilOptimizeTest.class,
        IdHolderTest.class,
        PageStateTest.class,
        SystemSchemaStoreTest.class,
        ServerInfoManagerTest.class,
        TaskResultSnapshotTest.class,
        TaskResultStreamerTest.class,
        TaskSchedulerServerInfoTest.class,
        TaskCallableTest.class,
        EphemeralJobBuilderTest.class,
        DeleteExpiredJobTest.class,
        HugeAuthenticatorTest.class,
        HugeGraphAuthProxyTest.class,
        WhiteIpListTest.class,
        SchemaElementTest.class,
        HugeGraphTestInfrastructureTest.class,
        HugeElementViewTest.class,
        HugePrimaryKeyTest.class,
        ShortestPathTraverserTest.class,
        ConcurrentVerticesConsumerTest.class,

        /* cmd */
        InitStoreConfigTest.class,

        /* serializer */
        BytesBufferTest.class,
        SerializerFactoryTest.class,
        TextBackendEntryTest.class,
        TableBackendEntryTest.class,
        BinaryBackendEntryTest.class,
        BinarySerializerTest.class,
        JsonSerializerTest.class,
        BinaryScatterSerializerTest.class,
        HugeGraphSONModuleTest.class,
        StoreSerializerTest.class,
        TextSerializerTest.class,

        /* config */
        GremlinConfigCompatibilityTest.class,
        GraphBinarySchemaCompatibilityTest.class,
        K8sResourceQuotaYamlTest.class,
        /* rocksdb */
        RocksDBSessionsTest.class,
        RocksDBSnapshotRestoreTest.class,
        RocksDBSessionTest.class,
        RocksDBCountersTest.class,
        RocksDBTableQueryByIdsTest.class,
        RocksDBStdSessionsLifecycleTest.class,
        RocksDBIteratorPoolTest.class,
        RocksDBIngesterTest.class,

        /* memory */
        MemoryManageTest.class,

        /* utils */
        ConsumersTest.class,
        AlgorithmConsumersTest.class,
        AlgorithmConsumerLifecycleTest.class,
        AlgorithmExecutionTest.class,
        AlgorithmJsonMapTest.class,
        AlgorithmPoolTest.class,
        CountAlgorithmTest.class,
        VersionTest.class,
        JsonUtilTest.class,
        StringEncodingTest.class,
        CompressUtilTest.class,
        MetricsUtilTest.class,
        RateLimiterTest.FixedTimerWindowRateLimiterTest.class,
        RateLimiterTest.FixedWatchWindowRateLimiterTest.class,

        /* utils.collection */
        CollectionFactoryTest.class,
        ObjectIntMappingTest.class,
        Int2IntsMapTest.class,
        IdSetTest.class,
        IntMapTest.class,
        IntSetTest.class,

        /* store */
        RamIntObjectMapTest.class
})
public class UnitTestSuite {

}
