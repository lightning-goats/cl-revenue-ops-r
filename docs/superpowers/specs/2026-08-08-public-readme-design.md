# Public README Design

**Date:** 2026-08-08
**Status:** Operator-approved

## Purpose and audience

Add a concise root `README.md` that serves as the public landing page for
`cl-revenue-ops-r`. It is written for a general audience rather than as an
operator runbook or internal architecture guide.

The README must explain what the project is without suggesting that the Rust
port is ready to control production funds. It should point interested readers
to the existing source-of-truth documents instead of duplicating their detail.

## Content

The README will contain, in this order:

1. The project name and a one-paragraph plain-language description.
2. A prominent development-status notice stating that the Rust port is not
   production-ready and that Python remains the sole production mutation
   authority until an explicitly approved cutover.
3. A short retained-scope list covering revenue reporting, fee management,
   profitability and flow analysis, budgets, and governed ordinary circular
   rebalancing.
4. A short retired-scope list stating that Boltz, LN+, autonomous capacity
   planning, automatic channel opening and closing, and planner defibrillation
   are not part of the retained release.
5. Links to the generated readiness inventory, retained-v3 cutover design, and
   security policy.
6. Minimal contributor verification commands matching CI: formatting,
   Clippy, debug tests, and release tests. The README will not include
   production deployment or authority-enablement instructions.
7. A private security-reporting pointer and the MIT license identifier.

The page should remain approximately 60 to 90 lines and use no badges until a
stable release and badge policy exist.

## Safety and accuracy invariants

- Do not call the Rust port production-ready, a drop-in replacement today, or
  deployed.
- Keep Python's current sole-authority status explicit.
- Distinguish implemented code from promotion readiness; registration or test
  coverage alone does not authorize cutover.
- Describe retired subsystems as absent from the retained target, not as future
  work.
- Link to `SECURITY.md` for disclosure guidance and never encourage public
  vulnerability reports.
- Use only relative repository links so the README works on GitHub and in a
  local checkout.

## Implementation and verification

Implementation changes only the new root `README.md`. No source, configuration,
workflow, generated inventory, or production state changes are in scope.

Before publication:

- verify every relative link resolves to a tracked file;
- scan for placeholders and contradictory readiness or authority language;
- run the repository's CI-equivalent Python inventory checks, Rust formatting,
  strict Clippy, debug workspace tests, and release workspace tests;
- merge by fast-forward only after the feature branch and current `main` share
  the expected ancestry;
- verify the pushed `origin/main` commit and preserve unrelated local files.
