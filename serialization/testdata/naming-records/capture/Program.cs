// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using Cratis.Chronicle;
using Cratis.Chronicle.Schemas;
using Cratis.Serialization;

if (args.Length != 1) throw new ArgumentException("Usage: NamingRecordsCapture.dll OUTPUT.json (must not exist)");
if (Environment.Version.ToString() != "10.0.12") throw new InvalidOperationException("Requires runtime 10.0.12 exactly");
CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
CultureInfo.CurrentUICulture = CultureInfo.InvariantCulture;

var values = new object[]
{
    new NamingRecord("https://example.test/record", "csharp-record", new("https://example.test/nested", "Nested value")),
    new ExplicitNamingRecord("https://example.test/tagged", "csharp-tagged", new("https://example.test/detail", "Tagged value"))
};
var profiles = new List<object>();
foreach (var naming in new INamingPolicy[] { new DefaultNamingPolicy(), new CamelCaseNamingPolicy() })
{
    var derived = new EmptyDerived();
    var serializer = Isolation.Serializer(Isolation.ClientOptions(naming), derived);
    var generator = new JsonSchemaGenerator(new EmptyMetadata(), naming, derived);
    foreach (var value in values)
    {
        var type = value.GetType();
        profiles.Add(new
        {
            policy = naming.GetType().Name,
            declaredType = type.Name,
            payload = await serializer.Serialize(value),
            eventSchema = JsonNode.Parse(generator.Generate(type).ToJson()),
            readModelSchema = JsonNode.Parse(generator.GenerateForReadModel(type).ToJson())
        });
    }
}
if (ForbiddenRegistry.Calls != 0) throw new InvalidOperationException("Registry access invalidated capture");
var fixture = new
{
    runtime = Environment.Version.ToString(),
    chronicle = InformationalVersion(typeof(ChronicleClient)),
    fundamentals = InformationalVersion(typeof(DefaultNamingPolicy)),
    profiles
};
using var stream = new FileStream(args[0], FileMode.CreateNew, FileAccess.Write);
JsonSerializer.Serialize(stream, fixture, new JsonSerializerOptions { WriteIndented = true });
stream.WriteByte((byte)'\n');

static string InformationalVersion(Type type) =>
    type.Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion;
