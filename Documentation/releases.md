# Go releases

Chronicle.Go has v0.x releases, including [v0.11.1](https://github.com/Cratis/Chronicle.Go/releases/tag/v0.11.1). Releases remain v0.x until a stable launch is approved. A release/tag establishes a source version; its existence alone does not establish module archive contents, consumer usability or kernel compatibility.

The [capability and limits summary](parity.md#v0-capabilities-and-limits) describes current repository source. Use the selected version's release notes and source when evaluating a tagged module; current main features must not be assumed present in that module. Chronicle is independently adoptable within Cratis Platform, not a requirement to adopt its other components.

## Release intent

Every PR has exactly one of `major`, `minor`, `patch`, or `no-release`. While v0.x, use minor for breaking API changes and patch for compatible fixes. Describe breaking changes explicitly in the release notes. Dependabot PRs use `no-release`; a dependency change that needs publication requires a deliberate release-bound maintainer change.

The merged PR body becomes the GitHub Release notes verbatim. Use the [contribution guide](https://github.com/Cratis/Chronicle.Go/blob/main/CONTRIBUTING.md) and PR template, and keep verification and review notes in a PR comment.

## Migration: registration result literals

Use keyed literals for `chronicle.ProjectionRegistration`,
`chronicle.ReactorRegistration`, `chronicle.ReducerRegistration` and
`chronicle.ConstraintRegistration`. Their private receipt fields make unkeyed
literals from another package invalid. For example, use
`chronicle.ProjectionRegistration{Published: published, Outcome: outcome}` for
a test double that only needs those exported fields.

A literal cannot create a receipt: its `Wait(ctx)` returns `ErrNotPublished`,
even if `Published` was set to `true`. To wait for real registration, retain the
result returned by `RegisterProjection`, `RegisterReactor`, `RegisterReducer`
or `RegisterConstraint` rather than reconstructing it from exported fields.

## Publication

A push to main runs the Go and Markdown gates before preparing a release. The release action creates the immutable `vX.Y.Z` tag and GitHub Release only after its job succeeds. Dependent jobs read back the release and tag target, fetch the exact version through `proxy.golang.org`, verify the module archive, and request its pkg.go.dev page. Documentation rendering is asynchronous.

There is no separate registry upload or Go publishing credential. GitHub tags are Go module versions; the workflow uses its scoped `GITHUB_TOKEN` for GitHub writes. Keep one runtime root module and the canonical lowercase module path. The [module manifest](https://github.com/Cratis/Chronicle.Go/blob/main/.github/go-modules.json) currently lists only that root; [module policy](module-policy.md) permits real future nested modules with independent gates. Unpublished tools may preview fetchable pushed root commits without replacements before the first root release; this is source testing, not package publication. Publication-eligible nested modules must instead pin a stable, publicly fetchable root tag. Release source must build without a developer workspace, sibling checkout, secrets, or local replacements.

Wait for Publish to finish before merging another release-bound PR: GitHub concurrency can replace a pending run even when running jobs are not cancelled.

## Major versions

`GO_RELEASE_MAJOR_CEILING` defaults to 0. Set it to 1 only for a maintainer-approved v1 launch and refresh the PR policy check. A major release must be reviewed and merged by a human. Values above 1 are rejected: Go v2+ requires a `/vN` module path, changed imports, and a separately reviewed release design. The current workflow does not publish prereleases or nested modules. Before a real nested publisher is added, require independent version/release-intent handling, protected `<directory>/v*` tags, pre-existing-tag/retry checks and a full fresh-cache proxy/installed-consumer check, following [the shared pattern and its pending live acceptance](module-policy.md#publication-prerequisites-and-provenance). A `publish` policy flag alone does not publish a module.

## Recovery

If proxy indexing fails after publication, rerun the failed jobs. A full rerun resolves the existing stable release for the same commit and indexes that tag without bumping again. Investigate any conflicting tag or release; never move or delete a published tag. Correct a bad release with a new version and, where appropriate, a Go `retract` directive.

Public-proxy installation and pkg.go.dev visibility are separate from GitHub release creation. Central Cratis documentation publication requires registering this repository in Cratis/Documentation and setting the repository variable `DOCUMENTATION_ENABLED` to `true`; it is independent of Go module indexing. Site source configuration does not by itself establish deployed page availability.
