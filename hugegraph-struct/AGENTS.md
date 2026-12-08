# Struct guidance

Shared rules: [root AGENTS.md](../AGENTS.md). Paths here are relative to this module.

## Entry points

Sources: `src/main/java/org/apache/hugegraph/`.

- Schema metadata: `struct/schema/`; graph instances: `structure/`.
- IDs, binary serialization and conditions: `id/`, `serializer/`, `query/`.
- Type codes: `type/`; metadata client lifecycle: `meta/`.
- Dependency versions and compiler level: [pom.xml](pom.xml).

## Build and tests

Run from the repository root:

```bash
mvn install -pl hugegraph-struct -am -DskipTests
mvn test -pl hugegraph-struct -am
```

Tests exist under `src/test/java/`. See [PD/Store CI](../.github/workflows/pd-store-ci.yml)
for the Struct job and downstream build setup.

## Compatibility

- Server and Store both use the Struct implementations of `Id`, `ConditionQuery`, `BytesBuffer`
  and `BinaryElementSerializer`. Server core's `BinarySerializer` adapts the graph engine's
  backend operations and delegates shared binary encoding.
- Type codes, ID encoding and binary layout affect persisted data and Store decoding.
  Check corresponding Server and Store readers/writers before changing the format.
