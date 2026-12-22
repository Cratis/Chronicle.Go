# Packaged Chronicle record naming

[The generated profile](profile.json) captures event payloads, event schemas and
read-model schemas from `Cratis.Chronicle` 19.268.1. Both naming policies run
against a plain positional record and a positional record with explicit JSON
names. Both records contain a nested record. [Provenance](provenance.json) pins
the SDK, runtime, packages, source revisions and output hash.

## Capture boundary

The harness runs the packaged client options initializer without constructing a
client, then calls `EventSerializer.Serialize`, `JsonSchemaGenerator.Generate`
and `GenerateForReadModel`. Empty artifact and derived-type catalogs prevent
discovery. Event registry access fails the capture. No kernel or database runs.

## Reproduce

Install SDK 10.0.401 and runtime 10.0.12. From `capture/`:

```sh
dotnet restore NamingRecordsCapture.csproj --locked-mode --source https://api.nuget.org/v3/index.json
dotnet run --project NamingRecordsCapture.csproj --no-restore -- ../../../../.ai-work/naming-records-profile.json
```

Create `.ai-work/` at the repository root first. The output path must not exist.
Compare the new file with `profile.json`; never edit the captured output by hand.
