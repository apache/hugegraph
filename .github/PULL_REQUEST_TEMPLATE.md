<!--
Keep the PR focused on one issue. Use type(scope): description, e.g. "fix(server): handle missing vertices".
The scope is optional.
See https://github.com/apache/hugegraph/blob/master/docs/CONTRIBUTING.md#write-the-pr-description
-->

## Problem and context

<!--
Link any related issue. Use "Closes #1234" only if this PR resolves it.
Link any related design or mailing list discussion.
Give one input or scenario. What happens today, why, and what should happen after this change?
For test-only PRs, lead with the corrected expectation and say whether production behavior changes.
-->

## Main Changes

<!-- Except for typo-only fixes, both visuals are required here.
Add a Unicode diagram in a fenced `text` block. Aim for about 32 columns for short diagrams.
Preview at 360 px with images hidden. Can reviewers still follow the change?
Place the main image near the start of this section. Give it descriptive alt text.
Use stills for comparisons that readers can make at a glance. Prefer a GIF when
motion makes the change easier to follow, as in #3653. If you animate the change,
show the outcome in the first frame. Both views can show the same step.
Do not use Graphviz or recreate a chain of generic text boxes with another tool. -->

<!-- Explain why this approach works, its main trade-off and what stays unchanged.
Except for typo-only fixes, verify both visuals against the diff. -->

## Verifying these changes

<!--
Give the setup and observed results for the main path and a boundary case, or note why no tests are needed.
State what remains untested. For benchmarks, include the baseline, workload, units and any regressions.
Label results forced by mocks or stubs, or report only what you measured.
-->

<!-- Replace the placeholders below on one line.
Impact: state Dependencies, Configuration, Public API or other impact explicitly (or e.g. `None`, `Tests only`).
For dependency changes, update LICENSE & NOTICE (root and release-docs), bundled licenses,
and run `bash install-dist/scripts/dependency/regenerate_known_dependencies.sh` from the repository root.
See https://hugegraph.apache.org/docs/contribution-guidelines/contribute/#make-and-verify-changes
Docs: link `Doc - Done` to docs in this PR or a paired apache/hugegraph-doc PR.
`Doc - No Need` for internal-only changes; `Doc - TODO` blocks merge (a follow-up issue alone does not replace required docs). -->

**Impact** <!-- e.g. None / Tests only --> · **Docs** <!-- `Doc - Done` (link) / `Doc - No Need` / `Doc - TODO` -->
