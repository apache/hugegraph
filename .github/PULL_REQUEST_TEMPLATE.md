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
-->

## Main Changes

<!-- Except for typo-only fixes, both visuals are required here.
Add a compact Unicode diagram in a fenced `text` block and an inline image with descriptive alt text.
Show what changes and what stays fixed, as in the #3653 example in the writing guide above.
Do not use Graphviz or recreate a chain of generic text boxes with another tool. -->

- [ ] I explained the before/after behavior and checked that the **Unicode diagram** and **inline image** both render correctly and match the diff.

## Verifying these changes

<!--
Select the applicable option. Give the setup and observed results for the main path
and a boundary case. Note untested cases. For benchmarks, include the baseline and workload.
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
