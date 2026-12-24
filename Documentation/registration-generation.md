---
title: Generate Chronicle registrations
description: Generate explicit event, read-model, reducer and reactor registrations from Go type comments with the optional chroniclegen preview.
---

`chroniclegen` is an optional, unpublished tool for registering [events](events/event-types.md), [historical event generations](events/evolution.md), read models, [reducers](reducers.md) and [reactors](reactors.md). It writes calls to the ordinary SDK registration functions, so you can use the same typed handles and registry as with manual registration. The generated code has no `init` hook and does not discover or register artifacts at runtime.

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
| `//chronicle:readmodel [id=X] [generation=N]` | Register a read model. With no options, the SDK uses the full Go import path plus the type name, and generation `1`. |
| `//chronicle:reducer model=M [id=X] [version=V\|auto]` | Register a convention-based reducer. `M` must be a marked read model in the same package and cannot have another marked reducer. The SDK selects its default ID when `id` is absent. The `version` contributes to the reducer fingerprint; [`auto`](#automatic-reducer-versions) derives it from source. |
| `//chronicle:reactor [id=X]` | Register a convention-based event reactor. Without `id`, the SDK uses the full Go import path plus the type name. |

Options are whitespace-separated `key=value` tokens. Generations are positive `uint32` values. Keep marked declarations in files without build constraints. `-tags a,b` selects files for analysis but does not add a build constraint to the generated file.

Each marked package gets a `zz_chronicle_generated.go`. Call its `RegisterChronicleArtifacts(registry)` while setting up your registry, before passing it to the client. The returned `ChronicleArtifacts` has a typed field for each event and read model, such as `artifacts.OrderPlaced`. If registration fails, discard the registry: earlier calls may already have populated it. Do not manually register a marked type or definition callback from the same package.

The file is ordered by kind (current events, historical event generations, read models, reducers, reactors, projection factories, constraint factories, then migration factories), then by Go type or function name. It contains no timestamps or machine paths and is safe to check in. If you remove all markers, the next run removes the generated file; it never replaces or removes a handwritten file with that name. The tools module checks equivalence to manual registration against its pinned Chronicle.Go SDK, `v0.21.0`.

## Reducer constructors

A marked reducer `X` needs a package-level constructor named `NewX` returning `X` or `*X`, optionally with an `error` result. It can take a leading `context.Context` and injected dependencies. The preview uses the Fundamentals constructor planner and passes `NewX` to `RegisterReducer`; Chronicle still discovers and validates folds. There is no zero-value fallback. Use manual registration if you need a different activation path or SDK options that have no marker equivalent.

The planner does not support disposable value results (such as a reducer value with `Close`) with more than four injected arguments. That case is reported as `CHG008`.

### Automatic reducer versions

Chronicle rebuilds a reducer's read model when its fingerprint changes. Go cannot hash compiled method bodies at run time, so without a new version a changed fold keeps the old results. With `version=auto`, the generator hashes the source for you:

```go
//chronicle:reducer model=OrderSummary version=auto
type OrderReducer struct{}
```

The version covers the reducer, its constructor and every package-level declaration they reach in the same module, including other packages. Reaching a type includes all its methods, and reaching a constant includes its whole `const` group. Comments and formatting do not count.

Run `chroniclegen` after changing a fold and commit the result. `chroniclegen -check` fails in CI when you forget.

Use an explicit version, and change it yourself, when results depend on something the source does not show:

- dependencies in other modules, including a version upgrade in `go.mod`
- implementations that are only injected at run time, and values set by an `init` function
- configuration, embedded files and other data

Renaming a helper or changing an unrelated method on a reached type also changes the version and causes a rebuild that was not strictly needed. Source selected by a build constraint, including names such as `rules_linux.go`, is refused with `CHG012` because the version would depend on the machine that generated it. Switching an existing reducer to `auto` changes its fingerprint once.

## Reactor constructors

Mark a convention-based event reactor, for example `//chronicle:reactor id=confirm-orders`
above `type ConfirmOrders struct{}`. Provide a package-level `NewConfirmOrders` constructor,
with the same return types and parameters as for a [reducer](#reducer-constructors).
The generator passes the constructor to `RegisterReactor`. The SDK still finds and validates
handlers when the client freezes the registry, including which methods shadow others.

Use manual registration for read-model reactors, explicit callbacks, service activation
without a constructor, or options such as `OnceOnly`, event sequences and filters.

## Definition factories

Put these markers in the doc comment of a package-level, non-generic function. Its signature must match the corresponding [SDK definition callback](definition-factories.md). The service parameter `S` is a local named type `P` or its pointer `*P`.

| Marker | Callback signature |
| --- | --- |
| `//chronicle:projection id=X model=M` | `func(context.Context, S) (projections.Declaration, error)` |
| `//chronicle:constraint names=a,b` | `func(context.Context, S) ([]constraints.Definition, error)` |
| `//chronicle:migration upgrade=T previous=U` | `func(context.Context, S) (events.MigrationDeclaration, error)` |

Supply a package-level `NewP` constructor whose first result has exactly the callback's service type. Like reducer constructors, it can take dependencies and a leading context, and can return an optional error. Multiple callbacks can share a constructor.

`model`, `upgrade`, and `previous` name marked types in the same package. A projection names a marked read model. A migration upgrades a historical event to its next registered generation, which can itself be historical. The SDK still validates generation adjacency, descriptor identity, and the callback's output. Constraint names must be distinct and non-empty; the callback must return one definition per name.

The generated function registers the factories, but does not run the callbacks. They run when the client prepares the registry. When a callback needs event or model handles, arrange for its constructor to receive the exact handles returned by `RegisterChronicleArtifacts`, for example by binding them as a dependency before creating the client.

## Diagnostics

Marker errors use `file:line:column: code: message` on standard error. Codes are stable; message text may change. Generation validates all selected packages before writing output. The command exits with `0` on success, `1` on errors (including missing or stale output in `-check`), or `2` on invalid command-line usage.

| Code | Cause |
| --- | --- |
| `CHG001` | Unknown or malformed marker or option. |
| `CHG002` | The marker is not on the leading comment of a named package-level, non-generic struct type or a function matching the SDK definition callback. Type aliases are not valid marker targets. |
| `CHG003` | The declaration has more than one Chronicle kind marker. |
| `CHG004` | The same explicit ID appears more than once in the package. |
| `CHG005` | A marked type or callback is also registered by a direct SDK registration call in the same package's non-test source. |
| `CHG006` | A reducer or projection does not name a marked read model in its package, or more than one marked reducer owns the model. |
| `CHG007` | A required generation is missing or is not a positive `uint32`, `current` is not a marked current event in the package, or migration endpoints do not name the required marked event types in the package. |
| `CHG008` | A marked reducer, reactor, or definition factory has no usable constructor. Errors from the Fundamentals planner include its `BT` diagnostic code. |
| `CHG009` | A marked declaration is in a selected file with a `//go:build` or `// +build` constraint. |
| `CHG010` | A package-level name conflicts with a reserved generated import alias. |
| `CHG011` | Definition factories in the same package share a projection model, a constraint name, or a migration source (event ID and generation). The diagnostic identifies both callbacks and their marker locations. |
| `CHG012` | A reducer with `version=auto` reaches source selected by a build constraint. |
