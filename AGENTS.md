# AGENTS.md

Repository-specific guidance; module files add local details.

## Key relationships

```text
Server (hugegraph-server): graph engine + REST/Gremlin API
  ├─ RocksDB: embedded backend
  └─ HStore adapter → Store client → Store: partition data + Raft

PD: placement + metadata; consulted by Server and Store
Struct: shared IDs, query types and binary codecs for Server and Store
Commons: shared utilities; independent compiler and test settings
```

## Load on demand

| Work area | Read when working there |
|---|---|
| Graph engine, API, backends | [Server](hugegraph-server/AGENTS.md) |
| Placement, metadata, PD client | [PD](hugegraph-pd/AGENTS.md) |
| Distributed storage and client | [Store](hugegraph-store/AGENTS.md) |
| Shared data types and serialization | [Struct](hugegraph-struct/AGENTS.md) |
| Utilities and RPC | [Commons](hugegraph-commons/AGENTS.md) |
| Container deployment | [Docker guide](docker/README.md) |
| PR requirements | [Contribution guide](docs/CONTRIBUTING.md) |

## Repository constraints

- Use existing module boundaries; keep unrelated refactors out of a fix.
- User-visible feature, configuration or deployment behavior changes must ship with matching docs.
  Update in-repository docs in the same PR; link a paired `apache/hugegraph-doc` PR when website
  docs are affected and coordinate both merges. A follow-up issue alone does not satisfy this rule.
  Internal-only changes can use `Doc - No Need`.
- Keep README as an entry point; link detailed deployment instructions instead of duplicating them.
- Keep AGENTS.md under 100 lines where practical. Shared rules belong here, local exceptions
  in module files. Keep key relationships, common commands and non-obvious pitfalls inline;
  reference existing sources for versions, configuration details and lengthy procedures.

## PR descriptions

Keep PR titles in English, including in localized previews. Preserve code, queries and identifiers.

Use the [template](.github/PULL_REQUEST_TEMPLATE.md) and [writing guide](docs/CONTRIBUTING.md#write-the-pr-description)
to write a self-contained opening. Name the feature, action, problem and consequence
in plain language before code details. Give a concrete input and result, including
the conditions that trigger the issue. Distinguish illustrations from reproductions.
For tests, explain the corrected expectation and whether production behavior changes.

Turn raw data into knowledge reviewers can use. Start from the behavior that
must hold. Explain why the old approach fails and why this choice addresses it.
In verification, lead with a **conclusion**. Use short Markdown bullets or a
compact comparison table to show which observation would catch the regression,
what the control rules out and which important risk remains untested.
Distinguish measured results from predictions and label forced mock outcomes.
Keep the conclusion, decisive comparison and material gaps visible. Put lengthy
supporting evidence in a closed `<details>` block with a descriptive `<summary>`.
Omit CI summaries, formatting checks, hashes, job IDs, logs and publishing notes.
Use current defaults unless another configuration matters or is required.

Every PR except a typo-only fix must include **both** under **Main Changes**.

- A compact Unicode diagram in a fenced `text` block. Draw the relationship
  that explains the result. Use timelines for timing, aligned comparisons for
  changes, and trees only for genuine branches. Aim for about 32 columns for
  short diagrams. Preview at 360 px with images hidden.
- One or more inline images with descriptive alt text. Lead with the highest-risk decision.
  Use multiple images when one view would omit an independent mechanism or crowd
  the comparison. Keep interacting steps together. Use prose or a table for simple facts.
  Prefer a GIF when motion explains the change more clearly than stills, as
  in [#3653](https://github.com/apache/hugegraph/pull/3653). Make the first
  frame clear on its own. Keep the outcome visible or label intermediate values
  so readers can join mid-loop. Do not use Graphviz or chains of text boxes.

Before requesting review, check rendering and accuracy against the latest diff.
For complex or unfamiliar changes, use a fresh read-only subagent when available.
Give it the draft and visuals first, then the diff. Follow the [independent review
check](docs/CONTRIBUTING.md#independent-review-of-the-draft).

## Build and validation

Commands run from the repository root. Java 17 and Maven 3.6.3+;
versions come from [pom.xml](pom.xml), including `${revision}`.

```bash
mvn clean install -DskipTests
mvn clean install -pl hugegraph-server/hugegraph-dist -am -DskipTests
```

For separate distributed-module builds, install `hugegraph-struct` first,
then build PD, Store and Server. Module guidance covers tests and CI prerequisites.
Commons tests require `-DskipCommonsTests=false`; a successful build does not imply its tests ran.

- Java style: 120 columns, 4 spaces, no star imports; see [.editorconfig](.editorconfig).
- Before pushing code: `mvn editorconfig:format`,
  `mvn clean compile -Dmaven.javadoc.skip=true`, and relevant module tests.
  Documentation-only changes need link/path checks and `git diff --check`.
- PD/Store `.proto` builds generate Java into each `hg-*-grpc/src/main/java/` directory;
  see the corresponding gRPC module POM before editing or cleaning generated sources.
- New dependencies require updating [release LICENSE/NOTICE/licenses](install-dist/release-docs/)
  and [dependency inventory](install-dist/scripts/dependency/known-dependencies.txt).
