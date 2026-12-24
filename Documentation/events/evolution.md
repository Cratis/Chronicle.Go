---
title: Evolve stored events
description: Keep historical Go event shapes and register adjacent, bidirectional kernel migrations so old and new event generations stay readable together.
---

When an event already has persisted history, keep its old shape and add a new
generation instead of overwriting its schema. The Go SDK describes migrations;
Chronicle applies them when producing generational content. It never runs Go
callbacks against stored payloads.

This how-to targets Chronicle 19.32.3 and assumes you already
[register event types](event-types.md). Before any history exists, simply change
the event rather than maintaining unnecessary migrations.

## Keep the previous shape

The [complete example](https://github.com/Cratis/Chronicle.Go/blob/main/examples/evolution/main.go) defines
`CustomerRegisteredV1` with `Name` and numeric `Status`, and the current
`CustomerRegistered` with `FirstName`, `LastName`, `Status` and `Kind`.
Its explicit JSON tags keep shared wire names stable.

Give the current event generation two. Register the historical type through the
current handle: its ID is inherited and cannot drift. Both types must be named,
non-pointer structs in the same registry. Historical types can still be appended
or used as handler parameters.

## Describe both directions

This function comes from the example; imports are `chronicle` and `events` from
`github.com/cratis/chronicle.go` and its `/events` package:

```go
func registry() (*chronicle.Registry, error) {
    registry := chronicle.NewRegistry()
    current, err := chronicle.RegisterEvent[CustomerRegistered](registry,
        events.WithID("customer-registered"), events.WithGeneration(2))
    if err != nil { return nil, err }
    previous, err := chronicle.RegisterEventGeneration[CustomerRegisteredV1](registry, current, 1)
    if err != nil { return nil, err }
    err = chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[CustomerRegistered, CustomerRegisteredV1]{
            Upcast: func(b *events.MigrationBuilder[CustomerRegistered, CustomerRegisteredV1]) {
                b.Split("FirstName", "Name", " ", 0).
                    Split("LastName", "Name", " ", 1).
                    DefaultValue("Kind", "customer")
            },
            Downcast: func(b *events.MigrationBuilder[CustomerRegisteredV1, CustomerRegistered]) {
                b.Combine("Name", " ", "FirstName", "LastName")
            },
            MapValues: func(b *events.ValueMapBuilder[CustomerRegistered, CustomerRegisteredV1]) {
                b.For("Status", "Status", events.ValueMapping{From: int32(1), To: int32(10)})
            },
        })
    if err != nil { return nil, err }
    return registry, nil
}
```

Paths are **Go field names**, including dotted nested fields such as
`Contact.Email`. The compiler resolves their actual serialized names through the
client's shared serialization plan: explicit `json` tags win over naming policy.
It validates every source and target. Collection-element traversal and JSON names
containing literal dots are not object paths and fail construction.

| Builder operation | Meaning |
| --- | --- |
| `RenamedFrom(target, source)` | Copy a source property into a renamed target |
| `Split(target, source, separator, part)` | Select a zero-based string part |
| `Combine(target, separator, sources...)` | Join source properties in order |
| `DefaultValue(target, value)` | Fill an absent property; present-null stays null |
| `MapValues(target, source, mappings...)` | Translate values for this direction only |

Unmentioned properties pass through and the kernel filters them through the
target schema. Unmapped values pass through unchanged. A shared `MapValues`
callback declares previous-to-current pairs once; downcasting inverts them.
When several previous values collapse onto one current value, the first pair
wins the inverse. Directional operations run after shared maps and override the
same target. Defaults and mapped values use JSON encoding; object literals must
already use serialized names. Supported Fundamentals concepts retain their codecs.

Both direction callbacks are required. An empty callback explicitly means no
transformation for that direction. Callbacks run once at registration and their
output is snapshotted; they are not invoked by reads, reconnects or replay.

## Validate and register

Construct the client with the registry and
`chronicle.WithEventTypeGenerationValidation(true)`. `NewClient` rejects missing
endpoints, different IDs, nonadjacent generations, duplicate migrators and invalid
paths without connecting. With validation enabled, it also requires every link
from generation one to current. For generation three, register `1 -> 2` and
`2 -> 3`; an older historical handle can be the upgrade endpoint of the first link.

The kernel receives one registration per event ID, the real schema for every
registered generation, and both JSON transformations for every link. No empty
placeholder schema replaces a historical codec. Kernel validation also protects
persisted schemas from incompatible same-generation changes.

For an in-place addition to a registered generation, make the new string, list,
or object field nullable (for example, `*string`, `*[]Item`, or `*Details`), or
supply a default with `events.WithPropertyDefault`. For changes that are not
additive, use a new generation. `omitempty` alone does not make a schema nullable.

Declared defaults require Chronicle 19.269.0 or later. Registration fails with
`chronicle.ErrUnsupported` on an older kernel, or when its version is unknown.
The client also refuses to register events with declared defaults unless you enable
`chronicle.WithEventTypeGenerationValidation(true)`. Declare the default together
with the new property: the kernel ignores a default for a property that is already
registered without one. Fractions such as `0.1`
require Chronicle 19.270.0 or later ([Chronicle#7075](https://github.com/Cratis/Chronicle/issues/7075)).
When the kernel accepts the addition, it records the default, reads earlier
events with it, and refuses a later change to it. With MongoDB storage, Chronicle
19.268.1 and earlier refuse the addition for Go schemas.
A declaration does not fill in fields when the SDK encodes a new append.

```go
type PurchaseRecorded struct {
    Number   string
    Currency string // Added in place to generation 1.
}
registry := chronicle.NewRegistry()
_, err := chronicle.RegisterEvent[PurchaseRecorded](registry,
    events.WithID("purchase-recorded"),
    events.WithPropertyDefault("Currency", "NOK"))
if err != nil {
    panic(err)
}
```

See the [compiled example](../../events/property_defaults_example_test.go).
Use Go field names, not JSON names. For nested fields use a path such as
`Terms.Currency`. If `Terms` is also new in the same registration, declare the
default for `Terms` instead; the kernel ignores the nested default. For a
promoted field, include the embedding field (`Base.Name`), unlike migration
paths. Pass a non-null value of the exact field type: use a typed value for a
named type and a non-nil pointer for a pointer field. A default travels as plain
JSON metadata; do not use it for personal data, encryption-protected values,
or objects or collections containing protected members. Use the same option
with `RegisterEventGeneration` to address a historical generation.

Validation remains disabled by default for C# compatibility. That permits a
current generation above one without a chain, but does not excuse malformed
migration declarations. Enable validation for upgrades; disabling it can overwrite
history's schema. Registries and migrations are frozen per client and per store.

Run the offline example:

```sh
go run ./examples/evolution
```

It prints `customer-registered: 1 -> 2 (upcast and downcast)` without connecting.
The integration suite exercises registration, historical backfill, upcast,
downcast, and observers subscribed to each generation against the kernel.
The [two-generation C# capture](../../serialization/testdata/evolution-witness/README.md)
records the 19.268.1 client's event registration and both payloads. The unit
test compares the outgoing registration without defaults. The Go kernel test
replays the captured request with generation validation enabled in both
registration orders, reads both
representations of each write, checks historical reactor delivery, and checks
that replay rebuilds the same projection. It does not run a C# consumer.

## Decode reads and observe historical shapes

`events.Decode[T](catalog, appended)` selects the representation for registered
`T`. Obtain the naming-aware catalog from `store.EventTypes()` or
`client.Catalogs(storeName)`. `appended.Decode(catalog)` instead selects the exact
persisted generation and returns a pointer to its registered Go type.

Reactor and reducer methods can accept either current or historical types. Their
subscriptions select that generation. By default (`events.Compatibility`), the
runtime uses its codec and adjusts the delivered event context when alternate
content is available. This local selection is the compatibility path. A historical concrete
handler remains discoverable on its own, unlike the C# generation-only expansion
omission. Each reactor or reducer must select one generation per event ID,
including live/replay bindings and interface families. Use separate observers to
consume both generations. Go rejects an ambiguous selection instead of relying
on C#'s first matching subscription or decoding into the wrong handler type.

### Opt in to pinned observer delivery

Use `reactors.WithGenerationDelivery(events.Pinned)` or
`reducers.WithGenerationDelivery(events.Pinned)` in the observer's declaration or
registration options. The default is `events.Compatibility`; repeated delivery
options are last-wins, and an unknown mode fails declaration validation. A compiled
plan freezes the mode and exposes it through `GenerationDelivery()`.

Pinned delivery requires a kernel supporting `EventGenerationDelivery` (the CI
kernel is `cratis/chronicle:19.153.0-development`). It requests the subscribed
generation as `Content`. The runtime decodes that content directly, ignores
`GenerationalContent`, and does not rewrite `Context.EventType.Generation`. There
is no client-side fallback or emulated migration in Pinned mode. Older kernels
may ignore the option; do not assume they provide pinned payloads. Typed history
reads still use local generation selection, independent of observer delivery.

For reactor and reducer delivery, `Context.EventType.Generation` identifies the
delivered representation, while `Context.AppendedGeneration` preserves the
original append generation. Zero means unknown for older persisted events; it is
not inferred from the delivered generation. Revision can change the delivered
representation without changing the original append generation. For a protected
identity, Compatibility decodes a mismatched delivery only when it contains the
verified alternate. Pinned refuses a protected mismatch even on a fixed kernel.

Historical backfill runs asynchronously in the kernel: registration readiness
is not a backfill barrier. When upgrading an existing store, wait for historical
representations before starting observers that require the new shape.

If the kernel supplies no alternate for the requested generation, typed reads and
Compatibility observers retain C#'s raw-content fallback. They do not manufacture a migration or
change the persisted read context. For strict callers, inspect
`GenerationalContent` before requesting a different shape. Exact catalog lookup
and `appended.Decode` reject unknown generations rather than silently guessing the
latest codec; `LookupID` explicitly selects the current generation.

### Protected events across generations

From Chronicle 19.32.2 ([Chronicle#4456](https://github.com/Cratis/Chronicle/issues/4456))
migrations transform PII and encrypted values as plaintext and protect every
generation for the original subject. The event's current representation, and
projections built from it, release correctly before and after erasure. Up to
19.32.3 the kernel released **only** that current representation: other
generations in `GenerationalContent` reached the client as ciphertext. Chronicle
19.181.3 fixes this
([Chronicle#4623](https://github.com/Cratis/Chronicle/issues/4623)): reads release
every generation, and erasing the subject empties its personal data in each.
Typed alternate-generation reads require a verified Chronicle 19.181.3 or later
and successful inline event-type registration by this client on the connection
that answered. An unregistered generation may come back as stored bytes. All
restricted registration modes are ineligible, including `RegistrationEventTypesOnly`.
Hand-built or newly deserialized `events.Appended` values, and reads with compatibility
checks or keep-alive disabled, carry no release evidence and return `ErrUnsupported`
when decoding a protected alternate. An unchanged value read before a reconnect
keeps its evidence; replacing alternate content with different bytes invalidates
that content’s evidence. An empty released PII value cannot distinguish erasure from
an unreleasable value. Current-generation content and alternate generations of
identities with **no protected registered generation** are unaffected. A protected
sibling generation makes the requirement apply even when the requested schema is
unprotected.

A reactor or streaming reducer that subscribes to a historical generation of a
protected identity requires the same kernel support and inline registration.
The SDK refuses registration on an old or unknown kernel before opening the
stream, and checks every reconnect. A current-generation observer can still
open on an older kernel; an unverified protected mismatch will not invoke its
handler. Passive reducers use the read rules above.

A protected generation mismatch fails at dispatch for the affected partition if
release evidence is missing, the requested alternate is absent, or the observer
uses Pinned mode. The observer does not decode that representation or invoke its
handler. `TestKernelProtectedEventGenerationMigrationProfile` covers release on
reads and historical delivery on a supported kernel.

Continue with [reading events](reading-events.md) and the
[behavior-level parity map](../parity.md#event-evolution).
