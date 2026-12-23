// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Cratis.Chronicle;
using Cratis.Chronicle.Connections;
using Cratis.Chronicle.Contracts;
using Cratis.Chronicle.Contracts.Clients;
using Cratis.Chronicle.Contracts.Commands;
using Cratis.Chronicle.Contracts.EventTypes;
using Cratis.Chronicle.Events;
using Cratis.Chronicle.Events.Migrations;
using Cratis.Chronicle.Schemas;
using Cratis.Serialization;
using Microsoft.Extensions.DependencyInjection;
using ProtoBuf;
using ClientEventTypes = Cratis.Chronicle.Events.EventTypes;
using KernelEventTypes = Cratis.Chronicle.Contracts.EventTypes.IEventTypes;

if (args.Length != 1) throw new ArgumentException("Usage: EvolutionWitnessCapture.dll OUTPUT.json (must not exist)");
if (Environment.Version.ToString() != "10.0.12") throw new InvalidOperationException("Requires runtime 10.0.12 exactly");
CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
CultureInfo.CurrentUICulture = CultureInfo.InvariantCulture;

var naming = new CamelCaseNamingPolicy();
var derived = new EmptyDerived();
var serializer = Isolation.Serializer(Isolation.ClientOptions(naming), derived);
var generator = new JsonSchemaGenerator(new EmptyMetadata(), naming, derived);
var kernel = DispatchProxy.Create<KernelEventTypes, LocalBoundary>();
var services = LocalBoundary.Return<IServices>(nameof(IServices.EventTypes), kernel);
var connection = LocalBoundary.Return<ICaptureConnection>(nameof(IChronicleServicesAccessor.Services), services);
var store = LocalBoundary.Return<IEventStore>(
    (nameof(IEventStore.Name), new EventStoreName("evolution-witness")),
    (nameof(IEventStore.Connection), connection));
var artifacts = new CaptureArtifacts();
using var provider = new ServiceCollection().BuildServiceProvider();
var registry = new ClientEventTypes(store, generator, artifacts,
    new EventTypeMigrators(artifacts, provider), enableEventTypeGenerationValidation: true, namingPolicy: naming);
await registry.Discover();
await registry.Register();

var request = ((LocalBoundary)(object)kernel).Registration ?? throw new InvalidOperationException("No registration captured");
var fixture = new
{
    runtime = Environment.Version.ToString(),
    chronicle = InformationalVersion(typeof(ChronicleClient)),
    fundamentals = InformationalVersion(typeof(CamelCaseNamingPolicy)),
    policy = naming.GetType().Name,
    registration = request,
    payloads = new
    {
        generation1 = await serializer.Serialize(new UnitsRecordedV1("csharp-legacy", 3)),
        generation2 = await serializer.Serialize(new UnitsRecorded("csharp-current", 5, "imported"))
    }
};
if (ForbiddenRegistry.Calls != 0) throw new InvalidOperationException("Registry access invalidated payload capture");
using var stream = new FileStream(args[0], FileMode.CreateNew, FileAccess.Write);
var resolver = new DefaultJsonTypeInfoResolver();
resolver.Modifiers.Add(info =>
{
    // Exclude CLR-only helpers (e.g. Owner and Source) that protobuf-net never sends.
    if (!info.Type.IsDefined(typeof(ProtoContractAttribute))) return;
    for (var index = info.Properties.Count - 1; index >= 0; index--)
    {
        if (info.Properties[index].AttributeProvider?.IsDefined(typeof(ProtoMemberAttribute), inherit: false) != true)
        {
            info.Properties.RemoveAt(index);
        }
    }
});
JsonSerializer.Serialize(stream, fixture, new JsonSerializerOptions { WriteIndented = true, TypeInfoResolver = resolver });
stream.WriteByte((byte)'\n');

static string InformationalVersion(Type type) =>
    type.Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion;

public interface ICaptureConnection : IChronicleConnection, IChronicleServicesAccessor, IKernelCapabilities;

public class LocalBoundary : DispatchProxy
{
    Dictionary<string, object> _properties = [];

    public RegisterEventTypesRequest? Registration { get; private set; }

    public static T Return<T>(string property, object value) where T : class => Return<T>((property, value));

    public static T Return<T>(params (string Property, object Value)[] properties) where T : class
    {
        var proxy = Create<T, LocalBoundary>();
        ((LocalBoundary)(object)proxy)._properties = properties.ToDictionary(pair => $"get_{pair.Property}", pair => pair.Value);
        return proxy;
    }

    protected override object Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        var method = targetMethod?.Name ?? throw new InvalidOperationException("Missing capture boundary method");
        if (_properties.TryGetValue(method, out var value)) return value;
        switch (method)
        {
            case "get_Capabilities": return new[] { KernelCapabilities.PreciseEventTypeSchemas };
            case "get_CapabilitiesAreKnown": return true;
            case nameof(KernelEventTypes.RegisterEventTypes) when Registration is null:
                Registration = (RegisterEventTypesRequest)args![0]!;
                return Task.FromResult(new CommandResult());
            default:
                throw new InvalidOperationException($"Unexpected capture boundary operation: {method}");
        }
    }
}

public sealed class CaptureArtifacts : IClientArtifactsProvider
{
    static readonly EmptyArtifacts Empty = new();

    public IEnumerable<Type> EventTypes => [typeof(UnitsRecordedV1), typeof(UnitsRecorded)];
    public IEnumerable<Type> EventTypeMigrators => [typeof(UnitsRecordedMigration)];
    public IEnumerable<Type> Projections => Empty.Projections;
    public IEnumerable<Type> ModelBoundProjections => Empty.ModelBoundProjections;
    public IEnumerable<Type> Reactors => Empty.Reactors;
    public IEnumerable<Type> ReadModelReactors => Empty.ReadModelReactors;
    public IEnumerable<Type> Reducers => Empty.Reducers;
    public IEnumerable<Type> ReactorMiddlewares => Empty.ReactorMiddlewares;
    public IEnumerable<Type> ComplianceForTypesProviders => Empty.ComplianceForTypesProviders;
    public IEnumerable<Type> ComplianceForPropertiesProviders => Empty.ComplianceForPropertiesProviders;
    public IEnumerable<Type> AdditionalEventInformationProviders => Empty.AdditionalEventInformationProviders;
    public IEnumerable<Type> ConstraintTypes => Empty.ConstraintTypes;
    public IEnumerable<Type> UniqueConstraints => Empty.UniqueConstraints;
    public IEnumerable<Type> UniqueEventTypeConstraints => Empty.UniqueEventTypeConstraints;
    public IEnumerable<Type> RemoveConstraintEventTypes => Empty.RemoveConstraintEventTypes;
    public IEnumerable<Type> EventSeeders => Empty.EventSeeders;
}
