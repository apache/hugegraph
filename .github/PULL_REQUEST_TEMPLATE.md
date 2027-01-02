<!--
Keep the PR focused on one issue. Use type(scope): description, e.g. "fix(server): handle missing vertices".
The scope is optional. Mark applicable boxes with [x].
See https://github.com/apache/hugegraph/blob/master/docs/CONTRIBUTING.md#write-the-pr-description
-->

## Purpose of the PR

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

- [ ] I explained the before/after behavior and checked that the **Unicode diagram** and **inline image** both render correctly and match the diff.

## Verifying these changes

<!--
Select the applicable option. Give the setup and observed results for the main path
and a boundary case. Note untested cases. For benchmarks, include the baseline and workload.
Label results forced by mocks or stubs, or report only what you measured.
-->

- [ ] Trivial rework / code cleanup without any test coverage. (No Need)
- [ ] Covered by existing tests. <!-- Name them here. -->
- [ ] Need tests and can be verified as follows:
<!-- Add the command or steps and what you observed. -->

## Does this PR potentially affect the following parts?

<!-- DO NOT REMOVE THIS SECTION. CHECK THE PROPER BOX ONLY. -->

- [ ]  Dependencies ([add/update license](https://hugegraph.apache.org/docs/contribution-guidelines/contribute/#make-and-verify-changes) info & [regenerate_known_dependencies.sh](../install-dist/scripts/dependency/regenerate_known_dependencies.sh)) <!-- Don't forget to add/update the info in "LICENSE" & "NOTICE" files (both in root & dist module) -->
- [ ]  Modify configurations
- [ ]  The public API
- [ ]  Other affects (typed here)
- [ ]  Nope


## Documentation Status

Select one option and provide the documentation location when applicable.

- [ ] `Doc - TODO`: required documentation is pending; complete it before merging.
- [ ] `Doc - Done`: documentation is included here or linked below.
- [ ] `Doc - No Need`: no user-visible documentation is affected.

Documentation files in this PR or paired hugegraph-doc PR:
<!-- For No Need, leave this blank. A follow-up issue alone does not replace required documentation. -->
