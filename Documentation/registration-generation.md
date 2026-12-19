---
title: Generate event registrations
description: Generate explicit Chronicle event registrations from Go type comments with the optional chroniclegen preview.
---

`chroniclegen` is an optional, unpublished tool for registering events and their historical generations. It writes ordinary calls to [`RegisterEvent`](events/event-types.md) and [`RegisterEventGeneration`](events/evolution.md) so you can use the same typed handles and registry as with manual registration. The generated code has no `init` hook and does not discover or register events at runtime.

## Build the preview

From the Chronicle.Go checkout's `tools/` directory, using Go 1.26 or later, build the binary into a directory on your `PATH`:

```sh
go build -o /absolute/path/on/your/PATH/chroniclegen ./cmd/chroniclegen
```

In your application, add markers to the leading comments of named, package-level, non-generic struct types:

```go
//go:generate chroniclegen

//chronicle:event
type OrderPlaced struct{ Order string }

//chronicle:event id=subscription.changed generation=2
type SubscriptionChanged struct{ Customer, Plan string }

//chronicle:event-generation current=SubscriptionChanged generation=1
type LegacySubscriptionChanged struct{ Customer string }
```

Run `go generate ./...` in your application module. You can also run `chroniclegen ./...` directly, or use `-dir` to set the working directory. With no package patterns, the generator uses the current package. Use `chroniclegen -check ./...` in CI to detect missing or stale output without changing files.

## Markers and output

| Marker | Meaning |
| --- | --- |
| `//chronicle:event [id=X] [generation=N]` | Register the current event. With no options, the SDK uses the simple Go type name and generation `1`. |
| `//chronicle:event-generation current=T generation=N [id=X]` | Register a historical generation. `T` must be a marked current event in the same package. Omit `id` to inherit the current event's ID. If present, `id` must match the resolved current ID and cannot repeat another explicit `id` in the package. The historical generation must be lower than the current one. |

Options are whitespace-separated `key=value` tokens. Generations are positive `uint32` values. Keep marked types in files without build constraints. `-tags a,b` selects files for analysis but does not add a build constraint to the generated file.

Each marked package gets a `zz_chronicle_generated.go`. Call its `RegisterChronicleArtifacts(registry)` while setting up your registry, before passing it to the client. The returned `ChronicleArtifacts` has a typed field for each event, such as `artifacts.OrderPlaced`. If registration fails, discard the registry: earlier calls may already have registered events. Do not manually register a marked type from the same package.

The file is ordered by kind (current, then historical), then by Go type name. It contains no timestamps or machine paths and is safe to check in. If you remove all markers, the next run removes the generated file; it never replaces or removes a handwritten file with that name. The tools module checks equivalence to manual registration against its pinned Chronicle.Go SDK, `v0.21.0`.

## Diagnostics

Marker errors use `file:line:column: code: message` on standard error. Codes are stable; message text may change. Generation validates all selected packages before writing output. The command exits with `0` on success, `1` on errors (including missing or stale output in `-check`), or `2` on invalid command-line usage.

| Code | Cause |
| --- | --- |
| `CHG001` | Unknown or malformed marker or option. |
| `CHG002` | The marker is not on the leading comment of a named package-level, non-generic struct type, or the type is an alias. |
| `CHG003` | The type has more than one Chronicle kind marker. |
| `CHG004` | The same explicit ID appears more than once in the package. |
| `CHG005` | A marked event is also registered by a direct SDK registration call in the same package's non-test source. |
| `CHG007` | A required generation is missing or is not a positive `uint32`, or `current` does not name a marked current event in the same package. |
| `CHG009` | A marked declaration is in a selected file with a `//go:build` or `// +build` constraint. |
| `CHG010` | A package-level name conflicts with a reserved generated import alias. |
