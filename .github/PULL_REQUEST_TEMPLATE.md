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

<!--
Show how the implementation works with an inline image.
For flows, prefer a short looping GIF rendered from HTML or SVG. Keep the layout
fixed, highlight each step and pause on the result. Check the first frame on its own.
For static diagrams, prefer native image generation or render HTML or SVG to PNG.
Use short labels, arrows and highlights.
Keep explanations and test results in the body or a table, outside the image.
Check the image against the diff. Upload the GIF or PNG to a GitHub Gist and
embed its raw URL here with descriptive alt text. Keep PR-only images and their
source files out of the PR commits.

Where does the flow branch? What data moves or stays unchanged?
To supplement the image, prefer compact Unicode in a fenced text block over Mermaid.
Align fields for comparisons. Box only key steps in a flow. Use ASCII if needed for alignment.
A small table can show supported, conditional and rejected cases.
-->

- [ ] I explained the before/after behavior and checked that the inline image renders and matches the diff.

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

- [ ]  Dependencies ([add/update license](https://hugegraph.apache.org/docs/contribution-guidelines/contribute/#321-check-licenses) info & [regenerate_known_dependencies.sh](../install-dist/scripts/dependency/regenerate_known_dependencies.sh)) <!-- Don't forget to add/update the info in "LICENSE" & "NOTICE" files (both in root & dist module) -->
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
