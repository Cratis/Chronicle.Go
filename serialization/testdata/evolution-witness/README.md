# Packaged Chronicle two-generation event

[The generated profile](profile.json) captures the `Cratis.Chronicle` 19.268.1
registration request and event payloads for two generations of the same event.
The migration renames `label` to `name` and defaults `kind` to `legacy` on
upcast. It renames `name` back to `label` on downcast.
[Provenance](provenance.json) pins the SDK, runtime, dependencies and capture.

## Capture boundary

The harness uses the packaged `EventTypes` discovery and registration path and
advertises kernel support for precise event schemas. It intercepts the request
at the local service boundary and serializes the protobuf contract fields as
JSON without changing schema or migration strings. The packaged
`EventSerializer` produces the two event payloads. No kernel, database or
network connection runs during capture.

The Go unit test compares the registrations and pins two differences: Go's root
`$schema` marker and the C# in-place default metadata. The kernel test replays
the request and generation-one payload. The generation-two C# payload supplies
the expected property names for the raw Go write. The kernel test does not run
.NET or a live C# consumer.

## Reproduce

Install SDK 10.0.401 and runtime 10.0.12. From `capture/`:

```sh
dotnet restore EvolutionWitnessCapture.csproj --locked-mode --source https://api.nuget.org/v3/index.json
dotnet run --project EvolutionWitnessCapture.csproj --no-restore -- ../../../../.ai-work/evolution-witness-profile.json
```

Create `.ai-work/` at the repository root first. The output path must not exist.
Compare the output with `profile.json`; never edit the captured output by hand.
