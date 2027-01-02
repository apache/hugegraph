<!--
Keep the PR focused on one issue. Use type(scope): description, e.g. "fix(server): handle missing vertices".
The scope is optional.
Keep the PR title in English. Preserve code, queries and technical identifiers verbatim.
Write for someone who has not seen the diff. Explain the rule, why it matters and the trade-off.
Keep a detail only if it helps the reader understand or verify that decision.
See https://github.com/apache/hugegraph/blob/master/docs/CONTRIBUTING.md#write-the-pr-description
-->

## Problem and context

<!--
Link any related issue. Use "Closes #1234" only if this PR resolves it.
Link any related design or mailing list discussion.
Make the opening understandable on its own. Name the affected feature, what someone does,
what goes wrong and why it matters. Give one concrete input and its result, such as a query,
request or operator action. Name any setup needed to trigger the issue.
If an example only illustrates the idea, identify the actual reproduction separately.
For tests, explain the wrong expectation in that context and whether production behavior changes.
-->

## Main Changes

<!-- Except for typo-only fixes, include a Unicode diagram and at least one inline image here.
Use a fenced `text` block to show what changes and what stays fixed.
Match the shape to the question. Try a timeline, a sequence, aligned states or
a record layout. Reserve trees for real branches. Avoid repeating a list of files or endpoints.
Aim for about 32 columns for short diagrams.
Preview at 360 px with images hidden. Can reviewers still follow the change?
Which decisions must reviewers verify? Lead with the highest-risk one.
Use multiple images if a single view would crowd or omit an independent mechanism.
Keep interacting steps together. Give each image descriptive alt text and a short takeaway.
Use stills for comparisons that readers can make at a glance. Prefer a GIF when
motion makes the change easier to follow, as in #3653. If you animate the change,
show the outcome in frame one. Keep it visible or label intermediate values.
Do not use Graphviz or recreate a chain of generic text boxes with another tool. -->

<!-- Explain why this approach works, its main trade-off and what stays unchanged.
Except for typo-only fixes, verify every visual against the diff. -->

## Verifying these changes

<!--
Turn observations into knowledge. Start with a bold conclusion about the problem above.
Use short Markdown bullets or a compact table. Which result would expose the old mistake?
What does a control or boundary case rule out? State any material gap and why it matters.
Keep only evidence that changes the conclusion. Distinguish predictions and forced mock results.
Keep the conclusion, decisive evidence and limitations visible when details are closed.
Put lengthy supporting cases in <details> with a descriptive <summary>. Leave it closed by default.
Delete repetition even from the collapsed section.
Omit command output, CI summaries, hashes, test totals, work logs and publishing instructions.
Use the current default configuration. Cover legacy modes only when relevant or required.
For performance claims, include baseline, workload, units and regressions.
-->

<!-- Replace the placeholders below on one line.
Impact: state Dependencies, Configuration, Public API or other impact explicitly (or e.g. `None`, `Tests only`).
For dependency changes, update LICENSE & NOTICE (root and release-docs), bundled licenses,
and run `bash install-dist/scripts/dependency/regenerate_known_dependencies.sh` from the repository root.
See https://hugegraph.apache.org/docs/contribution-guidelines/contribute/#make-and-verify-changes
Docs: link `Doc - Done` to docs in this PR or a paired apache/hugegraph-doc PR.
`Doc - No Need` for internal-only changes; `Doc - TODO` blocks merge (a follow-up issue alone does not replace required docs). -->

**Impact** <!-- e.g. None / Tests only --> · **Docs** <!-- `Doc - Done` (link) / `Doc - No Need` / `Doc - TODO` -->
