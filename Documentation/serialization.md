---
title: JSON naming and shared scalar values
description: Choose stable Chronicle property names and serialize Fundamentals.Go concepts, such as value wrappers, without changing their wire types.
---

Chronicle.Go compiles property names, schemas and JSON from one immutable plan.
The default now preserves Go field spelling, matching the C# client's
`DefaultNamingPolicy`. This changes untagged fields from earlier Go versions.

For an existing Go store, start with [upgrade guidance](#upgrade-an-existing-go-store-safely). For other tasks, use [property naming](#property-naming-reference), [shared scalars and concepts](#fundamentalsgo-scalars-and-concepts), [binary values](#binary-values), or [correlation context](#shared-correlation-context). These are reference choices, not a new setup sequence.

For explicitly registered interface implementations, see
[unprotected derived codecs](derived-codecs.md). Their immediate property names
have a C# camelCase exception, while nested ordinary objects retain the policy
below. For a closed, declared-value Int32 enum or flags table, see
[declared enum codecs](enum-codecs.md); this is opt-in, not string-enum discovery.

## Property naming reference

Select one policy per client with `chronicle.WithNamingPolicy(policy)`.
It applies to every store registry supplied to that client and freezes at
`NewClient`. Reusing a registry with another client does not mutate either client
or the declaration handles. Invalid policies and duplicate serialized names fail
construction before network I/O. Repeated policy options are last-wins.

| Policy in `serialization` | `Person` | `URLValue` | `ID` |
| --- | --- | --- | --- |
| `PreservePropertyNames` (default) | `Person` | `URLValue` | `ID` |
| `CamelCase` (C# Fundamentals) | `person` | `URLValue` | `ID` |
| `LegacyGoCamelCase` (Go compatibility only) | `person` | `urlValue` | `id` |

Explicit `json` tags always win, including inside nested structs and collections.
For a shared C# `Id` / Go `ID` property, use `json:"Id"` with the default
policy or `json:"id"` with camelCase. A tag fixes the spelling regardless of policy. Read-model plans have one
intentional exception: an untagged **root** Go `ID` becomes `Id` before the policy
is applied (`Id` by default, `id` with camelCase), matching a conventional C# `Id`
property. A C# property actually declared `ID` stays `ID` under both policies;
event plans also retain `ID`. The packaged capture's
`TestUntaggedReadModelIDMatchesDocumentedDifference` pins this difference without
changing either side. Nested fields and explicitly tagged identities do not use
that root identity convention. The executable
[`ExampleNamingPolicy`](https://github.com/Cratis/Chronicle.Go/blob/main/serialization/example_test.go) shows all three policies.

Container naming is separate: read-model containers remain case-preserving,
pluralized names unless explicitly overridden. Property policies do not change
model identifiers, event IDs or dictionary keys.

Event/read-model schemas and payloads, read-model indexes and subject/PII paths,
constraint paths and projection source/target paths all use plan metadata.
Author paths with the **declaration's** serialized names (the preserving default,
including explicit tags). Client construction resolves those paths by field
identity into the selected client plan; it does not recase path strings or
kernel context expressions. Declaration `Descriptor().Marshal` uses declaration
names; client operations use client descriptors. `serialization.RebindPath` is
also available to future migration tooling; migration authoring is not implemented.

C# Fundamentals' acronym-friendly policy is not System.Text.Json's built-in
camelCase. The source and golden fixtures are pinned in [the parity map](parity.md).
Go projection paths honor explicit tags throughout; some C# reflected projection
paths consult only its naming policy, not `JsonPropertyName`.

The [packaged C# naming capture](../serialization/testdata/naming/README.md)
compares both policies, explicit names and nested paths with Go payloads, schema
property names and field metadata. To regenerate it manually from the repository
root, run `dotnet run --file serialization/testdata/naming/capture.cs -- .ai-work/naming-profile.json`
with the SDK recorded in its provenance, review the output, then replace the
checked-in fixture. Go tests read the fixture without running .NET. This naming
comparison does not establish full schema compatibility or kernel interoperability.

The [positional record capture](../serialization/testdata/naming-records/README.md)
compares Go structs with records from the packaged C# client 19.268.1. The
payloads and event and read-model schemas agree for the tested shapes, including
required properties. Only Go's root `$schema` marker and C#'s nested `title`
differ. With generation validation on, Chronicle 19.268.1 accepts the captured
C# schema and the matching Go schema in either order. Go reads the captured C#
event, writes an event with the same property names, and reads the projection of
both events into one read model. The kernel rejects a same-generation property
rename without changing the stored schema.

The [two-generation capture](../serialization/testdata/evolution-witness/README.md)
also records the packaged C# client's schemas and migration operations for one
unprotected event type. The Go unit test pins the schema marker and in-place
default metadata differences. The kernel test replays the captured request and
historical payload without running a C# consumer.

## Upgrade an existing Go store safely

For already-persisted Go schemas, retain the previous algorithm explicitly:

```go
client, err := chronicle.NewClient(
    chronicle.WithRegistry(registry),
    chronicle.WithNamingPolicy(serialization.LegacyGoCamelCase),
    chronicle.WithEventTypeGenerationValidation(true),
)
```

This is a client-construction excerpt; `registry` contains your declarations.
Use `LegacyGoCamelCase`, **not** `CamelCase`, when preserving old acronym names.
Update authored paths to the declaration names, or add explicit stable `json` tags;
the client converts paths to the selected wire names from the field plan.

Never overwrite a same-generation schema or rewrite stored content to adopt a
new naming default. Keep existing names until a separately planned generation
migration is available. Generation validation remains disabled by default, like
C#; enable it when connecting to existing history so incompatible registrations
are rejected. Naming agreement alone does not establish schema compatibility:
formats, required properties and nullability must also agree.

## Fundamentals.Go scalars and concepts

Import shared values from `github.com/cratis/fundamentals.go/concepts`.

| Type | JSON | Chronicle schema format |
| --- | --- | --- |
| `concepts.UUID` | Canonical lowercase dashed UUID | `uuid` |
| `concepts.DateOnly` | `"2026-01-02"` | `date` |
| `concepts.TimeOnly` | `"03:04:05.1234567"` | `time` |
| `concepts.TimeSpan` | `"1.02:03:04.1234567"` | `duration` |

`TimeSpan` uses .NET constant format, not ISO-8601 duration syntax. UUID bytes stay
in RFC order; Chronicle's protobuf adapter alone performs BCL Guid conversion.
Existing `google/uuid.UUID` and `time.Time` event shapes remain supported.

A domain concept implements `concepts.Concept[T]` plus value-receiver JSON/text
marshalers and pointer-receiver JSON/text unmarshalers. See Fundamentals'
[concept authoring contract](https://github.com/Cratis/Fundamentals.Go/blob/v0.1.0/Documentation/concepts.md).
Named primitives without custom codecs still work without a marker.

Registration calls `concepts.Underlying` on type metadata, never `ConceptValue`
or codecs on a fabricated value. Invalid declarations return
`chronicle.ErrInvalidConfiguration` wrapping `concepts.ErrInvalidConcept` and an
inspectable `*concepts.TypeError`. Serialization calls the declared JSON codec,
then `concepts.CheckJSON` before dispatch. Unsupported custom codecs remain rejected.
Declared domain types remain in field metadata: two IDs sharing UUID storage are
not interchangeable typed field/key declarations.

Pointers preserve nullable formats (`uuid?`, `date?`, and so on); nil properties
are omitted. Concepts work in slices and string-keyed map values. Missing, zero
and `omitzero` retain the [event serialization rules](events/event-types.md).
Ordinary typed unsigned fields and concepts support the full `uint64` range,
including named primitives, nullable pointers, slices and fixed arrays. Values stay
unquoted JSON integers. Lossless MongoDB event storage requires Chronicle v19.33.2
or later ([Chronicle#4588](https://github.com/Cratis/Chronicle/issues/4588)).
Generated `uint`/`uint64` schemas retain the legacy `MaxInt64` maximum, integer
format and minimum zero byte-for-byte, including historical generations. No schema
migration is required solely for this SDK upgrade. The inspected Chronicle append
validator checks required fields and types, not numeric bounds; wide typed values
are admitted despite the retained maximum. This is still a real JSON Schema
constraint: an independent full JSON Schema validator can reject those payloads.
The hosted upgrade witness separately checks validated re-registration and exact
wide-value persistence; local native checks do not establish that hosted result.

Under maps or open-derived subtrees, integer concepts must still lie within ±2^53,
including nested collections and pointers. These checks inspect the codec's actual
scalar JSON, so a struct wrapper cannot bypass kernel limits. Concept map keys and
arbitrary custom schema codecs are not supported by this slice.

Events and documents also accept `map[uuid.UUID]string`, using
`github.com/google/uuid`. Keys are written as lowercase hyphenated property names
and read in either hex case; any other spelling is a protocol error. The packaged
C# client keeps the last of two names that parse to the same Guid, but Go refuses
the whole document because it cannot preserve wire order, so no value is silently
dropped.

The SDK admits that exact type as a direct, non-omitting property of a
materialized MongoDB projection read model. Its schema specifies an object with
string-valued `additionalProperties`, as in the packaged C# profile and the event
schema. Other UUID-map value types
remain unsupported. See [Dictionaries and Ordering](projections/dictionaries-and-ordering.md)
for the projection limits.

## Binary values

Before declaring a binary field, check [admitted shapes](#admitted-binary-shapes) and [refusals](#refused-binary-shapes). For specific checks, use [reads and capability limits](#binary-reads-and-capability-limits), [property names](#names-in-binary-containing-graphs), and [generations and captured evidence](#generations-and-captured-evidence).

Use `[]byte` for binary content. No codec declaration is needed. Named slice types
whose element is the built-in `byte` have the same representation, provided they
have no custom JSON/text marshaler. Fixed `[N]byte` arrays remain integer arrays.

| Declaration/value | JSON and schema |
| --- | --- |
| `[]byte{1}` | `"AQ=="`; string with `byte-array` format |
| Empty non-nil `[]byte{}` | `""`, not `[]` |
| Nil byte-slice property | Omitted |
| `*[]byte` | String/null schema with `byte-array?` format; nil pointer omitted |
| Root `[][]byte{{1}, {}, nil}` | `["AQ==","",""]`; array with string items in `byte-array` format |
| Empty non-nil `[][]byte{}`; nil `[][]byte` property | `[]`; omitted, respectively |
| Other collections containing binary | Refused before registration |

### Admitted binary shapes

Admission is limited to these shapes, with ASCII property names throughout an
acyclic type graph. A named slice over built-in `byte`, or a promoted embedded
leaf, has the same emitted binary schema and payload as its plain/root spelling;
neither introduces a new kernel shape.

| Shape | Witness or captured golden |
| --- | --- |
| Event binary leaf (`[]byte`, including named slices without custom codecs) and one nullable pointer to a leaf | Packaged `BinaryEvent.Payload` / `Optional` writes, reads and both schema APIs in `serialization/testdata/binary/profile.json`; kernel `BinaryChanged.Payload` / `Optional` in `TestKernelBinaryEventsProjectionAndReadModel` |
| Binary event leaves inside acyclic objects, including pointers to objects | Packaged `BinaryEvent.Nested.Inner`; kernel event-history readback of `BinaryChanged.Nested.Inner` in the same witness |
| Read-model binary leaf or one nullable pointer emitted at the root, including promoted embedded leaves | Packaged `BinaryModel.Payload` / `Optional` schemas and Expando conversion pairs; kernel `BinaryWitnessModel.Payload` / `Optional` Get readbacks |
| Exact `[][]byte` emitted at the event or read-model root, including identical **From** AutoMap copies | Packaged `BinaryEvent.Chunks` / `BinaryModel.Chunks` schemas and `chunks` payload in `serialization/testdata/binary/profile.json`. Qualified against kernel 19.261.2 (older kernels are not qualified): `TestKernelBinaryArraysProjectionReadback` and the Go/C# `chunks` case in `TestKernelBinaryEventsProjectionAndReadModel`. |
| Ordinary projection **From** AutoMap leaf-to-leaf copy with identical compiled binary representations and ASCII names | `TestKernelBinaryEventsProjectionAndReadModel` uses only `projections.From` for root `Payload` / `Optional`, under Preserve and CamelCase |

### Refused binary shapes

- Binary copies through **Join** or **VariantOf**, including entering handlers
  and generated self-joins: neither the witness nor the capture qualifies them.
- Any recursive type graph containing binary, including a binary-free recursive
  sibling: no recursive/`$ref` binary schema is captured or witnessed.
- Any non-ASCII serialized property name anywhere in a binary-containing graph,
  including ordinary siblings. Kelvin sign `K` and long s `ſ` are refused rather
  than letting Go's `EqualFold` select a different field from CLR ordinal casing.
- Binary below a nested read-model object; whole-object binary AutoMap; explicit
  binary copies. These are not generalized from the former `Nested.Inner` model
  control. Neither AutoMap endpoint may be an object containing binary.

The remaining capability refusals are listed below; captured map controls do
not expand admission.

### Binary reads and capability limits

Missing or null non-pointer binary properties decode as owned, non-nil empty slices, including
on event reads. Nullable pointers remain nil; present strings decode to fresh
storage. Absent embedded pointers stay absent: an empty binary default never
creates an optional object. Field metadata classifies binary as
`serialization.Binary`, not `String` or a byte collection. `IsPrimitive` excludes
binary, and `ContainsBinary` also identifies collections and objects containing
binary descendants.

Reads require padded standard base64 with zero padding bits. URL-safe and
unpadded encodings, invalid tokens and whitespace inside the string return
`chronicle.ErrProtocol` without exposing the payload. The packaged C# client
accepts the captured leading-space/trailing-newline forms and null binary array
elements. Go rejects the noncanonical base64 and narrows null items to non-nil
empty byte slices. A nil `[]byte` element in `[][]byte` writes as `""`, just like
an empty element; Go does not preserve the distinction. A missing or null outer
slice reads as a non-nil empty slice. Both clients write canonical base64,
including System.Text.Json's `\u002B` escape for `+`.

Outside exact root `[][]byte`, binary under collections remains refused, including
named outer slices, slices of named byte slices, pointer elements (`[]*[]byte`),
pointers to the collection, fixed outer arrays, and deeper nesting. Binary under
maps, derived variants, concepts, protection, indexes, unique constraints or
subject declarations is still refused before registration. This
includes `chronicle:"unique"`, `UniqueValues(...).On(...)`, `chronicle:"subject"`,
`WithSubjectProperty`, `chronicle:"index"` and `WithIndexes`. Unique constraints
and indexes also refuse objects containing binary. The pinned kernel hashes a
byte array's `ToString()` value, not its contents; subject identities likewise
lack a qualified cross-client representation.

Older kernels preserved binary arrays in event history but their projection
converter treated each byte array as another collection, so read models lost
their byte values. That kernel defect is fixed upstream
([Chronicle#4595](https://github.com/Cratis/Chronicle/issues/4595)), and the fix
shipped in kernel 19.116.0. Go tests against 19.274.2, and the qualification suite passes against that kernel. Older
kernels are not qualified for `[][]byte` interoperability.
See [parity and evidence](parity.md#baselines-and-evidence) for the history.
Go does not repair read models written by older kernels or weaken its base64 decoder. Whole-object
binary copies are also refused: the pinned projection converter unwraps any
single-`value` ExpandoObject even against an object schema, then enumerates its
bytes into a list instead of preserving the object. That conversion recurses into
nested objects. See `EventValueProviderExpressionResolvers.cs:113–119,139–158`
at Chronicle `ae5e00a8` (19.29.4). CLR Unicode AutoMap case matching is not
qualified. Explicit mappings, binary-to-string
conversion, initial values, literals, arithmetic, identities, keys, joins,
projection variants and runtime ordinary-scalar profiles are unsupported. Read-model identity and subject
fallback properties cannot be binary, even without a projection. This includes
all case variants of serialized `id` and the MongoDB `_id` property.

### Property-name admission

Every event and read-model plan rejects case-insensitively duplicate sibling
property names, even without binary fields. For example, a field tagged
`json:"payload"` alongside `Payload string` is ambiguous under preserve naming.
Nested objects, collection elements, map values, references, and registered
derivatives receive the same check after the selected naming policy is applied.
Explicit `json` tags do not bypass it. The pinned kernel's
[schema lookup](https://github.com/Cratis/Chronicle/blob/v19.29.4/Source/Infrastructure/Schemas/JsonSchemaExtensions.cs#L92-L97)
uses `SingleOrDefault` with `OrdinalIgnoreCase`, so case-only siblings cannot be
selected unambiguously.

Binary-free plans also reject exactly `Week`, `$this`, and `*NotSet*` as property
names, case-sensitively, after naming is applied. The pinned kernel's
[property-path parser and sentinel](https://github.com/Cratis/Chronicle/blob/v19.29.4/Source/Infrastructure/Properties/PropertyPath.cs)
use exact matching; `Week` is the only function in its case-sensitive
[derived-function registry](https://github.com/Cratis/Chronicle/blob/v19.29.4/Source/Infrastructure/Properties/DerivedPropertyFunctions.cs#L43-L56).
Names such as `week`, `$This`, `*notset*`, `WeekNumber`, and distinct names in
separate objects remain valid. These refusals return `ErrUnsupported` with the
offending serialized property path; existing exact-duplicate refusals remain
`ErrInvalidConfiguration`.

Boolean names are **not** reserved declaration names in binary-free graphs.
The kernel's [literal-expression resolver](https://github.com/Cratis/Chronicle/blob/v19.29.4/Source/Kernel/Core/Projections/Engine/Expressions/EventValues/LiteralExpressionResolver.cs#L40-L44)
intercepts exactly `true`, `True`, `false`, and `False` as source expressions.
Existing source-expression and naming-rebind validation still refuses ambiguous
uses there, without banning the fields at declaration construction. Case-only
siblings such as `true` and `True` remain invalid under the separate sibling rule.
The stricter [binary-containing policy](#names-in-binary-containing-graphs) below
is unchanged.

If an existing binary-free declaration now fails, choose unambiguous wire names
with field names or explicit `json` tags before registering it. Coordinate any
change to already-persisted schemas and consumers; the SDK does not silently
rename properties or rewrite existing data. All naming policies, including
`LegacyGoCamelCase`, enforce this admission rule.

### Names in binary-containing graphs

If a type graph contains binary anywhere, **every serialized property name** in
that graph must be an ASCII, case-insensitively unique, non-reserved segment.
This includes ordinary siblings unrelated to the binary leaf, nested objects,
collection members, embedded/promoted fields and registered derived variants,
including unused variants in the plan's codec set. Names are checked under the
active naming policy at compilation and every naming recompilation, before
registration. Binary-only name violations return `chronicle.ErrUnsupported`
without payload data. Exact duplicate names retain `chronicle.ErrInvalidConfiguration`,
just as in binary-free types. In binary-containing types, actual compile errors
take precedence over deferred duplicates. Binary-free types still refuse a direct
duplicate immediately, before compiling later fields, preserving the original
error ordering even if a later field has an unsupported type.

A simple segment is nonempty: its first character is an ASCII letter,
and subsequent characters are ASCII letters, digits or `_`. Names
beginning with `_` are refused at every level, including `_id` and all sink-owned
properties from `Source/Kernel/Storage/WellKnownProperties.cs` at `ae5e00a8`:
`__lastHandledEventSequenceNumber`, `__initialized`, `__subject` and `__subjects`.
Below the root, every case variant of `id` is also refused, even on an ordinary
sibling in the binary-containing graph. Root identity handling otherwise stays
unchanged. The MongoDB converter maps every case variant of `id` to `_id`
recursively, but restores only `id`/`Id`; nested `ID` loses bytes and `Id`/`_id`
siblings collide. Source: `Source/Kernel/Storage.MongoDB/ExpandoObjectConverter.cs:22–90,330–339`
and `PropertyExtensions.cs:18–19` at the same revision.

A property named `value` (case-insensitively) is refused inside any object that
contains binary, preventing the projection converter's single-value unwrapping.
This includes `Value` under Preserve before a camelCase recompile can make it
`value`. Objects with no binary descendants retain ordinary `value` properties
unless another naming rule rejects them. Dots,
brackets, `$`, parentheses, hyphens, spaces and combining marks are not admitted.
Chronicle 19.29.4's `PropertyPath` splits dots, recognizes bracketed array access
and function/accessor segments, then treats the remainder as `PropertyName`;
this identifier subset deliberately avoids those alternate interpretations.
The full pinned derived-function registry contains only `Week` (also recognized
as `Week()`); the path accessor is `$this` and the unset sentinel is `*NotSet*`.
The additional words `true` and `false` are reserved because the kernel's literal
resolver intercepts them. All reserved names are compared case-insensitively.

Sibling uniqueness is local to each object, not global to the graph. ASCII
case-insensitive comparison agrees with both CLR `OrdinalIgnoreCase` and Go's
`EqualFold` for admitted property names. Non-ASCII serialized names under the
active naming policy are refused, not normalized by the admission check. Without this boundary decoding
could populate multiple fields for one differently cased input property. Rename unsafe properties
rather than relying on field order or an exact-case match. Types with **no binary**
retain their dotted-path lookup and exact-duplicate behavior, but also enforce
[general property-name admission](#property-name-admission). See the
[binary admission source references](parity.md#baselines-and-evidence).

Projection rebinding also rechecks model/variant keys, child identities and every
From, Join and removal key/parent expression, including composite parts. AutoMap
checks all candidates of its generated source and target paths. Whole-model
initial values inspect actual root ownership, including properties whose JSON
names contain dots.

### Generations and captured evidence

Event migrations involving either binary-containing endpoint are refused by
`DefineMigration` and catalog `WithMigrations` before I/O. This includes nullable
and nested binary fields, identity migrations, rename, default, split, combine
and directional/shared value maps. The pinned kernel's migration operations
transform JSON strings without binary-aware validation; splitting `"AQ=="` on
`"="` produces invalid base64. No migration operation has binary qualification.
Keep binary-bearing generations without migrations until such a path is qualified.
Snapshot naming rebinds retain the binary representation and do not decode or
reinterpret bytes; their destination plan must pass the same property-name rule.

The [packaged binary capture](https://github.com/Cratis/Chronicle.Go/blob/main/serialization/testdata/binary/README.md) records
Chronicle 19.29.4, Fundamentals 7.19.6 and both schema generator APIs. Class
properties in C# have no required list; its record control requires `Payload`.
Go retains its existing field-required rules: slice and pointer properties are
not required, while ordinary value-struct containers can be required. Binary
admission does not overwrite persisted schemas: enable generation validation
and plan a new generation when a historical representation differs.

## Shared correlation context

`metadata.WithCorrelation` and `metadata.Correlation` share Fundamentals'
`correlation.WithID` / `FromContext` key. A correlation set by Arc.Go reaches
Chronicle appends without application glue, and Chronicle-set IDs are visible to
Arc. Explicit zero shadows a parent value; reads never generate an ID.
`metadata.CorrelationID`, its broader parser and existing text/JSON codecs remain
unchanged. Identity, causation, event-source IDs and tenancy remain Chronicle-owned.
