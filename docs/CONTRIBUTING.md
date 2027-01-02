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

Every PR except a typo-only fix must include **both a compact Unicode diagram
and an inline image** under **Main Changes**. Give a concrete before/after
example. Explain what the user sees today, why it happens and what changes.
Name the part of the system that makes the decision.

For a test-only PR, lead with the corrected expectation and say whether
production behavior changes. For example, “The test now expects one call to
`query.test()` instead of zero. Intersecting `LABEL IN (1, 2)` with `LABEL = 1`
leaves two conditions even though only one label matches. Filtering is unchanged.”

Both views can explain the same step or cover different aspects of the change.
In the example below, the GIF shows when the converter can write a copy and
the Unicode diagram shows which bytes change.

**Required inline image.** Put the key illustration near the start of
**Main Changes**. Use one or more stills when reviewers can compare the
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
- For a static comparison, prefer native image generation when available.
  Otherwise, render HTML or SVG to PNG. When prompting a model, use the diff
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
block so reviewers can follow the change even when images fail to load.
Use Unicode lines, branches or arrows. A screenshot, ASCII-only sketch or
Mermaid block cannot replace it. Aim for about **32 columns** for short diagrams.
Preview at **360 px** with images hidden. Check that the change is still clear
without scrolling sideways. Shorten labels or stack branches if needed.

- For architecture, outline components as in the [HugeGraph README](../README.md#architecture).
  For records, draw field boundaries and align matching fields vertically.
- For flows, keep short sequences on one line (`Check → Convert → Verify`).
  Reserve rounded boxes for key decisions or endpoints. Use a tree for simple branches.
- For parallel paths, align equivalent steps side by side and join only at shared outcomes.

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

**Publishing the image.** Keep images made only for the PR description and their
source files out of the PR commits. Upload the rendered GIF or PNG to a GitHub Gist.
For binary files, create a gist with a short README, clone it, then commit and push
the image to the gist's own repository. Copy the image's **Raw** URL for that revision
and embed it in the PR body with descriptive alt text. For example, use
`![Only the graph ID prefix changes](https://gist.githubusercontent.com/OWNER/GIST_ID/raw/REVISION/flow.gif)`.

If you cannot publish the image, give the contributor the rendered file, alt text
and draft PR body. Keep the PR in draft until the contributor embeds the Gist image
and it loads in the GitHub preview.

In **Verifying these changes**, give the setup, action and observed result for the
main path and a boundary case. State what remains untested. For performance claims,
include the baseline, workload, units and any regressions. Summarize results and link
to detailed logs. Before requesting review, preview the PR on GitHub. Check that
the Unicode diagram stays aligned, the image loads and both match the latest diff.

### Review the final diff

Before requesting merge, inspect the complete PR diff and changed-file list.
Remove one-off patch/staging workflows, local logs, generated reports and temporary
files. Keep review coordination, validation-run links and pending PR references in
the PR discussion; repository documentation should describe the resulting behavior.

Address review findings within the agreed scope and validate the affected paths again.
Resolve a discussion after its issue is fixed or clarified. Inspect failing CI jobs before
retrying; a rerun is appropriate for a temporary infrastructure failure, not a reproducible bug.
