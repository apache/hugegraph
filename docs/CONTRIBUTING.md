# Contributing to HugeGraph

Keep each contribution focused on one problem, with enough context and validation for review.
Report reproducible bugs and proposed features through [GitHub issues](https://github.com/apache/hugegraph/issues).

## Prepare a change

- Read [AGENTS.md](../AGENTS.md) and the guidance for the modules you will change.
  The same repository rules apply to changes made by people and coding agents.
- Work on a topic branch or isolated worktree based on the intended target branch.
  Preserve existing uncommitted work; stage only files belonging to your change.
- Check existing implementations and dependencies before adding new abstractions or libraries.
  Keep unrelated cleanup out of the PR.
- Follow [.editorconfig](../.editorconfig) and [Checkstyle](../style/checkstyle.xml):
  four-space indentation, 120-column Java lines, and no wildcard imports.

## Build and validate

Use Java 17 and Maven 3.6.3+. Compiler settings and project versions are defined in
[pom.xml](../pom.xml); module guidance describes test profiles and service prerequisites.
Run commands from the repository root.

```bash
# Build the server and its dependencies without running tests
mvn clean install -pl hugegraph-server/hugegraph-dist -am -DskipTests

# Before pushing code, format and compile
mvn editorconfig:format
mvn clean compile -Dmaven.javadoc.skip=true
```

The root POM and child modules flatten CI-friendly versions during `process-resources`,
so installed and deployed POMs use a concrete version instead of `${revision}`. Build the
reactor with `install` before building modules separately; keep Maven Resolver validation
enabled, including on Maven 3.10+.

Run the affected module tests and add regression coverage when behavior changes.
A successful build with skipped tests does not validate behavior; Commons tests require
`-DskipCommonsTests=false`. For documentation-only changes, verify links and paths and run
`git diff --check`. Inspect formatter output before staging to avoid unrelated edits.

See [CI policy](ci.md) for affected-module selection, required checks, result reuse,
and automatic cancellation and retries. Report what you actually validated and any limitations.

## Documentation and dependencies

- User-visible features, configuration and deployment changes need matching repository
  documentation in the same PR. When website documentation is affected, link a paired
  [apache/hugegraph-doc](https://github.com/apache/hugegraph-doc) PR and coordinate both merges.
  A follow-up issue does not replace the required documentation.
- In the PR template, use `Doc - TODO` while documentation is pending, `Doc - Done` with
  its location when ready, or `Doc - No Need` for internal-only changes.
- New or updated dependencies need appropriate license and notice updates in the root
  and [release documentation](../install-dist/release-docs/), including bundled license files.
  Update the [dependency inventory](../install-dist/scripts/dependency/known-dependencies.txt)
  using [the regeneration script](../install-dist/scripts/dependency/regenerate_known_dependencies.sh).

Install/package the current reactor before regenerating the inventory:

```bash
mvn clean install -DskipTests -Dmaven.javadoc.skip=true
bash install-dist/scripts/dependency/regenerate_known_dependencies.sh
```

Clean rebuilds the current revision's distributions to avoid stale dependency jars.
It also removes root-level `*.tar.gz` distribution archives; other revision directories remain.
The build must produce Server, PD and Store distributions for the same current revision.
It skips tests and is not validation evidence. The inventory combines Maven runtime
dependencies with flat and nested distribution jars, including Spring Boot `BOOT-INF/lib`
dependencies inserted by repackaging. Missing distributions fail collection; source or POM
inspection alone cannot establish the full shipped inventory. Review all additions and
removals and their license/NOTICE coverage. The dependency check compares the exact inventory;
repeat it for release platform/profile variants as needed.

## Prepare release archives

ASF release policy requires source packages and permits optional convenience binaries.
See the [ASF Release Policy](https://apache.org/legal/release-policy.html#compiled-packages).

Build with `mvn clean package -Dmaven.test.skip=true` before preparing a release.
The clean phase clears existing component distributions. The aggregate package stages
the resulting Server, PD, and Store outputs and release documents in a fresh directory.
The checkout's `apache-hugegraph-<version>/` is for local runs.

[`apache-release.sh`](../install-dist/scripts/apache-release.sh) uses the
`release-<version>` Git ref and the matching `target/apache-hugegraph-<version>.tar.gz`
to sign and stage the release candidate in dev SVN.

## Submit and review

Use `type(scope): description` for commits; omit the scope when it is unclear.
Types are `feat`, `fix`, `chore`, `docs`, `refactor`, or `BREAKING CHANGE`.
Start the description with a lowercase verb, keep it under 50 characters, and include
three to five core change points in the body. For example: `fix(server): handle missing vertices`.

Prepare the description using the [PR template](../.github/PULL_REQUEST_TEMPLATE.md).
Push your topic branch and open or update a PR against the intended upstream branch.
Link the related issue when applicable.

### Write the PR description

Keep the PR title in English when localizing the body. Preserve Gremlin, SQL,
code, API paths and identifiers as written. Explain them in the reader’s language.

Every PR except a typo-only fix must include **both a compact Unicode diagram
and at least one inline image** under **Main Changes**. Make **Problem and context**
readable without the title, issue or diff. Start with the affected feature, a
concrete action, the unexpected result and its consequence. Explain the cause
in plain language before naming methods. Say what changes and what stays fixed.

Give a concrete example in the opening. Show a query, request, setting or
operator action with its observed and intended outcomes. Include the setup
needed to reach the affected path. If the example only explains the input,
say where the failure was actually reproduced.

For a test-only PR, name the incorrect expectation and what stays unchanged.
For example, a graph contains edges labeled `knows` and `likes`.
Both queries below return only `knows` edges, but the second has two filters.

```groovy
g.E().hasLabel('knows')
g.E().hasLabel('knows', 'likes').hasLabel('knows')
```

These queries illustrate the filters. The memory backend did not use index
optimization in this example. The failing Java test explicitly selected the
index path and expected the second query to skip checking the candidate edge.
It now expects one check. Production filtering is unchanged.

The minimum applies to the whole PR. The Unicode diagram and an image can
explain the same step or cover different questions.

**Plan the images.** Identify the decisions and failure paths a reviewer must
verify. Put the highest-risk comparison near the start of **Main Changes**.
If one image would omit a key mechanism, shrink labels or mix unrelated paths,
use multiple images. Give each a short takeaway and place it beside the relevant
explanation. Check that every important path is easy to find at PR width.

Keep related steps together when the interaction explains the result. Two
threads in a deadlock belong on one timeline. A large diff may still describe
one decision. Beyond the required pair, skip redundant views. Use a small table for
simple mappings. For example, compare old and new defaults in a table.

Choose the format separately for each question. Use stills when reviewers can compare the
outcomes at a glance. Prefer a short looping GIF when motion makes a decision,
sequence or change of state easier to follow than the stills would.

Give each image one question to answer. For a storage change, align the two record
layouts and highlight the fields that change. For a distributed operation, group
components by node and draw arrows for the data that crosses the network.

**Do not use Graphviz for PR images.** Avoid chains of generic text boxes joined
by arrows, even with other tools. If hiding the captions leaves no clue what
changed, draw the records, buffers or components involved. Keep only short labels,
key values and branch conditions in the image. Put explanations and test results
in the PR text.

**When can the converter write a copy?** A diagram labeled `Read → Check → Write`
hides the decision. [PR #3653](https://github.com/apache/hugegraph/pull/3653)
shows the same record under two ownership conditions.

![One owner allows a copy with a new prefix and unchanged k42 and v7. Two claims stop the write.](../.github/images/graph-id-flow.gif)

The source stays read-only. In this example, one verified owner lets the
converter change just the prefix from `0xFFFE` to `0x0000` in the copy.
On the lower path, the same key connects to both A and B. The path ends
at a stop sign before any write.

<details>
<summary>How the animation in #3653 follows an SVG path</summary>

Keep the record and both paths fixed. Call this helper, adapted from the
#3653 renderer, once per frame for each path and its marker. Draw the marker
at `(0, 0)` in an SVG group. Converting the point to that group's coordinates
keeps the marker on the path even when the path is in a translated group.

```js
function moveMarker(path, marker, t, start, end) {
  const active = start < end && t >= start && t <= end;
  marker.setAttribute("visibility", active ? "visible" : "hidden");
  if (!active) return;

  const fraction = (t - start) / (end - start);
  const point = path.getPointAtLength(path.getTotalLength() * fraction);
  const toGroup = marker.parentElement.getScreenCTM().inverse()
    .multiply(path.getScreenCTM());
  const { x, y } = point.matrixTransform(toGroup);
  marker.setAttribute("transform", `translate(${x} ${y})`);
}
```

</details>

- Generate the GIF from HTML, SVG or Canvas. Keep the layout fixed, show the
  outcome in the first frame and keep it visible or label intermediate values
  so readers can join mid-loop. Animate the data or decision, such as a
  record taking one of two paths or a tentative cost dropping from 5 to 1.
  Pause on the outcome. If only the captions would light up in turn, use a still.
  - Aim for 15–20 FPS, a 6–15 s loop and under 1 MB. Partial-frame optimization
    can help keep the file small.
  - The example above highlights both prefixes together. Its renderer captures
    250 frames at 20 FPS for a 12.5 s loop (1400×590, ~490 KB).
- For exact labels or geometry, prefer HTML or SVG rendered to PNG.
  Native image generation is optional. When prompting a model, use the diff
  and tests to specify one input, the condition that changes the outcome and
  what must stay fixed. For the example above, try this prompt.

  > Align the source and copy field by field. For one owner, highlight only
  > the prefix change from `0xFFFE` to `0x0000`. Keep `k42` and `v7` in place.
  > For conflicting claims, connect the same key to A and B and end at a
  > stop sign with no copy. Use short labels and no paragraphs.

- At PR width, check that lengths, positions and arrow endpoints show the right
  relationships. Verify labels and values against the diff. State the takeaway
  in one sentence.
- Label outcomes forced by a mock or stub, or show only the measured action.
  If a stub always returns `false`, show how many times the code called it.
  A red cross alone could suggest that the production filter rejected the edge.
- Label counts where they appear, for example `Calls per case` or `Total calls`.
  If a counter resets during a loop, distinguish the running value from the result.
- Use a small table if support varies by backend, topology or input.

**Required Unicode diagram.** Include at least one diagram in a fenced `text`
block. The diagram can focus on one decision. With images hidden, the
diagram and prose together should still explain the change.
Use Unicode lines, branches or arrows. A screenshot, ASCII-only sketch or
Mermaid block cannot replace it. Aim for about **32 columns** for short diagrams.
Preview at **360 px** with images hidden. Check that the change is still clear
without scrolling sideways. Shorten labels or stack branches if needed.

Choose the shape that makes the important relationship visible. A tree
works when the reader must choose between branches. Avoid turning an
inventory of components or endpoints into a tree. Use a table for a lookup.

- **Timing or concurrency** — align events on a shared timeline. Mark the
  instant the outcome changes and show what continues through it.
- **Requests or retries** — draw the participants, the failed exchange and
  where the next request goes. Keep the participants in the same positions.
- **Data or layout changes** — align the old and new values or draw field
  boundaries. Keep unchanged fields in place.
- **Filtering** — show the candidate sets, the operation and the result.
  If identical results hide different work, label the work on each row.

**Example — When does traffic resume?** A Store has completed local
recovery. All other readiness checks pass. When the last group finds its
leader, readiness changes while the process stays alive.

```text
                   leader known
                        ↓
time     ───────────────┬─────→
live       200 ━━━━━━━━━┿━ 200
ready      503 ┄┄┄┄┄┄┄┄┄┥  200
```

Use one short caption to state the assumptions. Check alignment in the
rendered font, especially when mixing CJK text and code. If the diagram
only repeats the image labels, show a different relationship or boundary.

**Which bytes change?** In this HStore example, a lookup using graph ID `0x0000`
misses a key stored under `0xFFFE`. The offline converter rewrites the two-byte
prefix in a separate copy. The key suffix `k42` and value `v7` stay unchanged.

```text
              Key         Value
       ┌─────────┬─────┐
Source │ 0xFFFE  │ k42 │ →  v7
       └────┬────┴──┬──┘    │
         rewrite    │       │
       ┌────▼────┬──▼──┐    ▼
Copy   │ 0x0000  │ k42 │ →  v7
       └─────────┴─────┘
```

**When can the converter write?** Assume the other preflight checks pass.
Unknown or conflicting historical ownership stops conversion.

```text
╭───────────────────╮
│ One proven owner? │
╰─┬─────────────────╯
  ├─ Yes → Write copy → Verify
  └─ No  → Stop before writing
```

| Review question | What to check |
| --- | --- |
| Can the new reader find the record? | Read the same value from the copy using the new prefix and original suffix. |
| What if two graphs claim the record? | Check that conversion stops before writing the record. |
| Is the cluster ready to switch over? | The offline check cannot establish this. Report cluster testing separately. |

**Publishing images.** Keep images made only for the PR description and their
source files out of the PR commits. Upload each rendered GIF or PNG to a GitHub Gist.
For binary files, create a gist with a short README, clone it, then commit and push
the image to the gist's own repository. Copy the image's **Raw** URL for that revision
and embed it in the PR body with descriptive alt text. For example, use
`![Only the graph ID prefix changes](https://gist.githubusercontent.com/OWNER/GIST_ID/raw/REVISION/flow.gif)`.

If you cannot publish the images, give the contributor the rendered files, alt text
and draft PR body. Keep the PR in draft until the contributor embeds the images
and they load in the GitHub preview.

**Explain what the evidence establishes**

In **Verifying these changes**, turn observations into knowledge. Start with
the behavior that must hold. Ask whether the same evidence could pass if the
original mistake returned. If it could, narrow the claim or find a better check.

Lead with a **short conclusion**. Use focused Markdown bullets or a compact
table to connect each claim to its evidence. Choose the smallest comparison
that distinguishes the two explanations. Explain why the control matters.
For each independent risk, make clear what the checks cover and where they stop.
If a gap affects the decision, say what remains uncertain and what would resolve it.
Separate observed outcomes from predictions, especially with mocks and dry runs.

For example, consider an importer that must leave the source intact.

**A successful copy alone cannot establish that the source survived.**

| Evidence | What it establishes |
| --- | --- |
| The copy contains the expected records. | The records reached the destination. |
| Reading the source again returns the original records. | This case would catch a move that deleted the originals. |

A successful run leaves interruption handling open. Stop a copy midway and
check the source again before claiming the importer survives interruptions.

Keep the conclusion readable without a log. Omit routine checks, CI summaries,
suite totals, hashes, job IDs and publishing instructions. Link supporting
evidence by purpose. Avoid repeating a diagram as a table or restating the
same numbers in prose. Preview tables at PR width and shorten crowded cells.

Use the current default configuration for focused checks. Exercise legacy
or alternative configurations only when the change affects them, a compatibility
claim depends on them or project checks require them. For performance claims,
include the baseline, workload, units and any regressions.

Before requesting review, preview the PR on GitHub. Check that
each Unicode diagram stays aligned, all images load and every visual matches the latest diff.

**Keep the reasoning visible.** The reader should be able to judge the claim
without expanding anything. Keep the decisive comparison and material gaps
beside the conclusion. Delete repetition. Put useful but lengthy case matrices,
reproduction steps or secondary diagnostics in a closed `<details>` block.
Use a descriptive `<summary>`, omit the `open` attribute and leave a blank line
before Markdown inside the block. Keep tables narrow. Check the PR with details
both collapsed and expanded. Short checks need no disclosure widget.

<details>
<summary>Example of an optional verification drill-down</summary>

The import preserved the source records in the successful case. Interruption
during the write remains untested.

| Input | Copied | Still at source |
| --- | --- | --- |
| Empty dataset | 0 | 0 |
| Two distinct records | Both | Both |

</details>

#### Independent review of the draft

For complex changes or unclear context, ask a fresh read-only reviewer to
check the draft before publication. Use an independent subagent when available.
Keep the author's notes and earlier conversations out of its context.

1. **Read the draft alone.** Provide the title, body and rendered visuals.
   Ask the reviewer to restate the original problem with an example, the
   decision and trade-off, what the checks establish and what remains unknown.
   Ask where they had to guess, reread or reconcile conflicting labels.
2. **Check the evidence.** Only after the first read, provide the diff and
   relevant test evidence. Check whether the example reaches the claimed path,
   whether the tests could miss the regression and whether the visuals agree.
3. **Revise.** Request concrete findings tied to a passage and a minimal fix.
   Correct supported findings and recheck affected claims. If no independent
   reviewer is available, use the same questions for a self-check.

Keep review notes out of the PR body. This check grants no permission to
publish, approve or merge and does not replace repository review.

### Review the final diff

Before requesting merge, inspect the complete PR diff and changed-file list.
Remove one-off patch/staging workflows, local logs, generated reports and temporary
files. Keep review coordination, validation-run links and pending PR references in
the PR discussion; repository documentation should describe the resulting behavior.

Address review findings within the agreed scope and validate the affected paths again.
Resolve a discussion after its issue is fixed or clarified. Inspect failing CI jobs before
retrying; a rerun is appropriate for a temporary infrastructure failure, not a reproducible bug.
