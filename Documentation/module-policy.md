---
title: Module policy
description: Learn the module allow-list grammar, how the independent Go gates apply, and where the boundary lies between internal modules and published ones.
---

<!-- Copyright (c) Cratis. All rights reserved. -->
<!-- Licensed under the MIT license. See LICENSE file in the project root for full license information. -->

Keep optional tooling and ecosystem dependencies out of the Chronicle runtime.
The checked-in [module manifest](https://github.com/Cratis/Chronicle.Go/blob/main/.github/go-modules.json) lists
`github.com/cratis/chronicle.go` and two unpublished modules: `recipes` and
`tools`. The `recipes` module holds the
[OpenTelemetry gRPC recipe](../recipes/otelgrpc/README.md) and the
[development kernel fixture](../recipes/kernelfixture/README.md), and pins published
SDK `v0.48.1`. The [Chronicle vet preview](#try-the-chronicle-vet-preview) in `tools`
pins `v0.21.0`. The recipes keep OpenTelemetry and Testcontainers dependencies out of
the runtime; the vet tool does the same for `golang.org/x/tools`. Neither module needs
a replacement, `go.work`, or a local SDK checkout. The module CI matrix runs their
build, vet, tests, race checks, formatting, tidy, and lint gates without Docker.
Contract and kernel integration profiles remain root-only; a separate job in the
kernel integration workflow runs the fixture's tagged Docker tests.

## Manifest grammar

All fields are required. Unknown fields, duplicate JSON keys and wrong types
fail validation; the manifest cannot supply commands, arbitrary test exclusions,
module aliases, or executable configuration.

| Root field | Type and policy |
| --- | --- |
| `module` | Exactly `github.com/cratis/chronicle.go` |
| `go` | Exactly `"1.26"`; each module declares Go 1.26 or a 1.26 patch |
| `contracts` | Boolean `true`; pinned contract generation is root-only |
| `kernelIntegration` | Boolean `true`; the existing store/client kernel tests are root-only |
| `rootDependencies` | Unique canonical external module paths allowed in root `require` directives, including indirect and test dependencies |
| `nested` | An array of implemented module records; currently `recipes` and `tools` |

The runtime dependency list preserves the existing SDK graph: Fundamentals,
UUID, gRPC, protobuf and their current indirect modules. Versions remain in
`go.mod`/`go.sum`, not in this manifest. Adding a runtime dependency needs explicit
review of this allow-list; build tags and test-only imports do not isolate it.
OTel, Docker, brokers, application frameworks, configuration libraries and
`golang.org/x/tools` belong in separate modules, not in the runtime. Root `tool`
directives are forbidden too.

Each future nested record has exactly these fields:

| Nested field | Type and policy |
| --- | --- |
| `dir` | `tools`, `integrations/<name>`, or `recipes`; a real directory containing `go.mod` |
| `kind` | Respectively `tool`, `integration`, or `recipe` |
| `publish` | Boolean; `false` is CI-tested unpublished source, not package publication |
| `tagPrefix` | Exactly `<dir>/v`; a reserved namespace, not permission to tag |
| `contracts` | Boolean `false`; no nested contract-generation profile exists |
| `kernelIntegration` | Boolean `false`; no nested service profile exists |

Integration names use `[a-z][a-z0-9_-]*`, excluding Windows device names.
Directory aliases, absolute/escaping paths, backslashes, case variants, nested
module hierarchies, duplicate records and `/v2` suffixes are unsupported. The
module directive must be exactly `<root-module>/<dir>`; current policy supports
v0/v1 module identities only. Integration names such as `v2` cannot smuggle in a
major-version suffix. Recipes can never set `publish: true`.

The validator inventories tracked and nonignored untracked files through Git.
Every visible `go.mod` must match the allow-list; tracked files remain checked
inside ignored directories. Ignored local work, build output and downloaded
modules do not become modules merely because they contain a `go.mod`. Do not
ignore maintained module source to evade policy. Policy/module/checksum files
must be regular files with exact casing, without symlink ancestors or hardlinks.
Case-fold collisions are rejected. A root `go.work` is forbidden even if ignored;
visible nested workspaces are forbidden too.

## Unpublished nested source

The root module has v0.x release tags (see [releases](releases.md)). Nested
modules are still unpublished, and an unpublished nested module may preview root
source that no tag contains yet. This does **not** block ordinary root CI or
source implementation of declaration tooling in
[#23](https://github.com/Cratis/Chronicle.Go/issues/23) and
[#39](https://github.com/Cratis/Chronicle.Go/issues/39).

The `tools` record pairs with `tools/go.mod`: `kind: "tool"`, `publish: false`,
`tagPrefix: "tools/v"`, and both service profiles `false`. A preview tool must
require the canonical root through a fetchable, pushed v0/v1 pseudo-version or a
released tag. It cannot replace the root with local source, a remote fork, or a
sibling checkout. Root `go.mod`/`go.sum` stay unchanged. Every native module gate
still applies to the preview.

The dependency gate downloads that exact root version through the public proxy
in a fresh cache. A local-only commit cannot pass. A pseudo-version proves
available source, **not a release**. This explicit unpublished tool/integration
preview is the small Chronicle extension to Fundamentals' recipe-only unpublished
example; it breaks the pre-release circularity without weakening publication.

### Try the Chronicle vet preview

Build the tool from the checkout's `tools/` directory with Go 1.26 or later:

```sh
go build -o /absolute/path/to/chroniclevet ./cmd/chroniclevet
```

In a consumer with its own `go.mod` and cached dependencies, run the binary as
an optional vet tool. The consumer does not need a tool dependency in `go.mod`.
If you use build tags, pass them to `go vet` so it analyzes the same files as
your build. `-vettool` replaces the standard vet checks for that run, so also
run plain `go vet` with the same build tags.

```sh
GOWORK=off GOPROXY=off GOTOOLCHAIN=local go vet -vettool=/absolute/path/to/chroniclevet ./...
```

`CHR0053` points to the tag on a direct builtin `string` event field marked
both `pii` and `encrypted`. Choose the protection the field needs and remove
the other directive. For a direct `events.SourceID` field or true alias,
`CHR0034` (`PiiOnEventSourceIdAnalyzer`, Error) flags a lone `pii` directive and
`CHR0052` (`EncryptedOnEventSourceIdAnalyzer`, Error) flags a lone `encrypted`
directive. Keep a non-sensitive identity and protect a separate field. These
identity checks skip JSON-renamed fields and tags with another directive,
including an ID tagged with both protections.

`CHR0012` advises on implicitly optional pointer fields on a flat event
struct. Chronicle allows these fields, but marks them nullable in the schema
and omits them from the payload when nil. Use a value field if presence is
required, or mark intentional omission with `json:",omitempty"` or
`json:",omitzero"`. Review persisted schema compatibility before changing an
existing field type. The check only covers same-package, non-generic structs
without methods or embedded fields, whose serialized fields are builtin
scalars or pointers to them. It checks option-free `events.Define[T]()` and
`chronicle.RegisterEvent[T](chronicle.NewRegistry())` calls. It skips hidden
fields and abstains on aliases, Chronicle field directives, ambiguous JSON
names, and other shapes or tags it cannot prove. Like other vet findings,
this advisory makes the vettool exit nonzero.

`CHR0037` points to `events.DefineMigration` when two consecutive, checked
`events.Define` calls explicitly give its endpoints different literal IDs. The
C# rule is a warning; the Go vettool exits nonzero. Creating the Go migration
declaration can succeed, but catalog compilation rejects the mismatched IDs.
Derive the historical handle instead of defining it as a second current event:

```go
current, err := events.Define[CustomerRegistered](events.WithID("customer-registered"), events.WithGeneration(2))
if err != nil {
    return err
}
previous, err := events.DefineGeneration[CustomerRegisteredV1](current, 1)
if err != nil {
    return err
}
_, err = events.DefineMigration(current, previous, mapping)
return err
```

This check does not infer IDs, check generation numbers, or follow the registry
path taught elsewhere (`RegisterEvent` and `RegisterEventMigration`).

`CHR0035` points to an explicit JSON name reserved for compliance subject
tracking on a read model registered directly with
`chronicle.RegisterReadModel[T](registry)` and no options. Rename the JSON
property to an unreserved name, such as `subjectRef`. Review compatibility with
stored documents and consumers before renaming an existing property. The check
only covers flat models with a small set of builtin field types. It does not
follow `readmodels.Define`, wrappers, or registrations with options.

`CHR0048` points to `Clear` when a direct `projections.From` callback clears
an explicitly named, required `string` with a matching `Path[M, string]`
descriptor. Clearing writes null, not an empty string. To represent an absent
value, use a `*string` field and a matching `Path[M, *string]`. To keep the
field required, assign the value you want explicitly, such as `""` with
`projections.Value`. This partial check does not cover model-bound tags, null
`Value` writes, `EveryClear`, or indirect builders and callbacks.

`CHR0028` points to `projections.AutoMap()` passed directly to
`projections.NewBuilder`, `projections.ModelBound` or
`projections.ModelBoundDescriptor`. AutoMap is already on for a projection
root, so remove the option. The check skips the call when any option is
`NoAutoMap`, a variable, a spread or another function's result, because such an
option could turn AutoMap off. It does not check children, nested or registered
nodes, where an explicit `AutoMap` overrides what the node would inherit.

`CHR0029` points to `projections.Map` (or `MapAs` with the same field type) when
both `Path` arguments are equal string literals and AutoMap already copies the
field. Remove the mapping but keep the `From` subscription; use `nil` for an
empty callback. The check covers a local root builder followed by one direct
`From` with a single mapping, then used only to `Build`. It checks simple
scalar fields on flat models and events defined locally with default options.
It skips disabled or unknown AutoMap settings, nested paths, projection tags,
and names that can diverge under a different serialization naming policy.

`CHR0025` points to a root `Map` or same-type `MapAs` when another direct
`From` at that root has no explicit writes and AutoMap can write the same
property. The kernel preserves explicit writes within one event; this check
is about competing writes from different events. Use `chronicle:"no-auto"`
on the model field if the other event should not write it. The check matches
wire names case-insensitively on flat scalar schemas. It skips opaque or
disabled options, indirect callbacks, joins, children, aggregations and
other explicit mapping forms.

`CHR0030` points to a direct `projections.Children` call when a slice or
array on the child has neither a same-name field on its only `From` event
nor an explicit `Map` or `MapAs` write. Assign it explicitly, use matching
serialized names, or mark a reader-assembled field `chronicle:"not-projected"`.
The check requires a single fluent child inheriting known enabled AutoMap.
It skips fields excluded from AutoMap, complex schemas, model-bound tags,
additional subscriptions, and indirect or customized builders.

`CHR0024` points to a direct `projections.ModelBound` declaration when a
field has no mapping directive and no subscribed event can supply a matching
serialized name through AutoMap. Add an explicit mapping or an AutoMap source,
or mark reader-assembled fields `chronicle:"not-projected"`. The check covers
flat scalar schemas with locally defined or registered default handles and
known `FromEvent` subscriptions or resolvable mapping tags. It skips keyed or
excluded fields, opaque options, and unresolved subscriptions.

`CHR0040` points to a model-bound field tag containing multiple `context`
mappings for the same event reference, including `from=eventSourceId`.
Only the last context mapping can take effect; keep the intended one.
The check does not infer that an alias, type name, or persisted ID denotes
the same event as a differently spelled reference.

`CHR0003` points to a direct `projections.ModelBound` declaration when a
flat scalar field's mapping tag references an `@alias` that no `BindEvent`
option supplies. Add the binding or correct the alias. The check needs a
local default model handle and direct, recognized options with constant alias
names. Bare event names, qualified Go names, and persisted IDs still resolve
against the runtime catalog.

`CHR0065` points to a direct `reducers.Define` call with a nil constructor and
no options when the selected receiver has no exported methods but declares a
`fold(Event, *Model) *Model` method (with optional error return). Export the
method or register an explicit handler. The check does not infer handler intent
from other signatures or declarations with options.

The [invariant table](analyzer-invariants.md) also describes the preview's
`CHR0022` (append results on replay), `CHR0032` (direct MongoDB dependencies),
`CHR0043` (PII writes with redirected keys) and `CHR0062` (shared concurrency
boundaries) checks, including when they abstain. Supported generator markers
can enable diagnostics without running generation.

The [parity map](parity.md#declaration-diagnostics-preview) links the pinned C#
rules, tests, and exact detection boundaries. The analyzer uses SDK `v0.21.0`'s
declaration rules, which may differ from the consumer's SDK. A clean run does
not replace runtime validation. The tool is built from source, not published as
a module.

### Try the Chronicle generator preview

[Build `chroniclegen` from `tools/`](registration-generation.md#build-the-preview) and put
it on your `PATH`. In a consumer module, add `//go:generate chroniclegen` and mark the
types and definition callbacks you want to register, then run `go generate ./...`. The generated code calls the
ordinary SDK API; the consumer does not need a dependency on the tools module.
The preview is built from source and is not published as a module. Its tests compare
generated and manual registration against SDK `v0.21.0`.

### Qualify a nested module for publication

To become publication-eligible, flip `publish` to `true` only after pinning an
exact stable, publicly fetchable root tag. Pseudo-versions and prereleases fail
that policy. This flag still does not publish anything: no nested publisher is
included here, and the existing Publish workflow releases only the root.

## Recipe replacement exception

Only `kind: "recipe"`, `dir: "recipes"`, `publish: false` may use a replacement.
Its sole permitted form replaces the **unversioned canonical root** with the
canonical relative repository root, `..` or `../`. It requires the root at the
placeholder `v0.0.0` so tests exercise checked-out source. Both single-line and
parenthesized Go syntax are parsed by Go itself.

No third-party, remote, version-qualified, absolute, escaping, alternate sibling,
absent, normalized-alias or Windows-spelled replacement is accepted. Without a
replacement, recipes also require a fetchable root version. Every replacement
is forbidden in the root, tools and integrations, even unpublished previews.
Recipe source is not a supported import dependency and must never be published.
A future recipe needs an executable consumer, named owner, pinned profile and
upgrade policy; do not create placeholder modules or an adapter catalog.

## Independent native gates

From the repository root:

```sh
python3 -B -m unittest discover -s .github/scripts -p 'test_*.py' -v
python3 -B .github/scripts/go_modules.py matrix
python3 -B .github/scripts/go_modules.py dependencies
python3 -B .github/scripts/go_modules.py gofmt --module .
python3 -B .github/scripts/go_modules.py tidy --module .
```

The matrix contains module records with JSON booleans, not shell commands. CI
validates policy before starting module commands. Each listed module gets its
own build, vet, unit test, race, tidy, formatting, lint and vulnerability job,
with `GOWORK=off` and `GOTOOLCHAIN=local`. `ignore` directives in `go.mod` are
forbidden in every listed module, including unpublished previews and recipes:
they must not hide packages from the native gates. Go 1.26/1.27 Linux and Go 1.27
macOS/Windows lanes and the root's required check names are unchanged.

Run the [contribution guide's gates](https://github.com/Cratis/Chronicle.Go/blob/main/CONTRIBUTING.md) inside each listed module;
root `go test ./...` does not visit nested modules. Each module owns its own
checksums. `go mod tidy -diff` verifies without writing manifests. Formatting
partitions Git-visible Go files by owning module and preserves formatter errors.
Policy bounds JSON to 64 KiB and each `go.mod` to 1 MiB. It uses read-only
`go mod edit -json` with networking and automatic toolchain
selection disabled; it does not hand-parse `go.mod` or load dependencies.

Contracts and kernel integration keep their existing root-only workflows and
services. A real nested integration needing services requires a reviewed,
implemented profile and workflow, not arbitrary commands or named-test skips in
JSON. Policy, module lanes, workflow lint, contracts and integration all feed the
existing success-only `Go gate`; a failed or skipped dependency cannot pass it.

## Publication prerequisites and provenance

Before adding a publisher for a real module, mirror Fundamentals' protected
prefix, independent version/release-intent and retry/pre-existing-tag checks.
Protect `refs/tags/tools/v*` (or the integration directory's prefix) against
updates/deletion before release. A Git tag `tools/vX.Y.Z` corresponds to the Go
consumer version `github.com/cratis/chronicle.go/tools@vX.Y.Z`, not
`@tools/vX.Y.Z`. Require a full independent fresh-cache proxy download and an
installed consumer, without workspaces or replacements. Never move published tags.

This implementation adapts the corrected policy, tests and per-module CI pattern
from [Fundamentals.Go v0.2.0](https://github.com/Cratis/Fundamentals.Go/tree/532d2181c610f67730133f61e768a943379da571)
(`.github/scripts/go_modules.py`, `.github/workflows/build.yml` and
`Documentation/releases.md`), also unchanged in inspected `origin/main` at
`c138a1d52621f019b21324fd368e005769963273` for the layout policy. It preserves
Chronicle's runtime dependency policy rather than Fundamentals' stdlib-only root.
Only repository-owned native logic is adapted; no managed AI corpus or nested
publish workflow is copied.

[Fundamentals #16](https://github.com/Cratis/Fundamentals.Go/issues/16) records the
corrected exact recipe replacement guard and still-pending live nested-release
acceptance. Offline policy tests and workflow inspection do not prove tools tag
protection, hosted publication, proxy consumption, or installed-tool behavior.
Those checks remain pending for an actual implemented, authorized module release.
