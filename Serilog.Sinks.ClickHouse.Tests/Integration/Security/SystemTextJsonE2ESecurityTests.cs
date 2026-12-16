using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using ClickHouse.Driver;
using Serilog.Sinks.ClickHouse.Configuration;
using Serilog.Sinks.ClickHouse.Schema;
using Serilog.Sinks.ClickHouse.Tests.Fixtures;
using Serilog.Sinks.ClickHouse.Tests.Integration.Security.Models;

namespace Serilog.Sinks.ClickHouse.Tests.Integration.Security;

/// <summary>
/// End-to-end regression guard for the System.Text.Json security fix released in 10.0.16: the sink
/// writes a JSON properties payload to a real ClickHouse server, the payload is read back, and only
/// then handed to System.Text.Json, covering the full sink/server/serializer path.
/// Advisories: GHSA-mr7c-36pq-2g89 (https://github.com/advisories/GHSA-mr7c-36pq-2g89) and
/// GHSA-jhxf-6qff-p2jg (https://github.com/advisories/GHSA-jhxf-6qff-p2jg).
/// </summary>
[TestFixture]
[Category("Integration")]
public class SystemTextJsonE2ESecurityTests
{
    private static string UniqueTable(string prefix) => $"{prefix}_{Guid.NewGuid():N}";

    [Test]
    public async Task SinkRoundtrip_LongUnknownPropertyName_IsNotCachedInTypeMetadata()
    {
        var table = UniqueTable("e2e_stj_cache");
        var longName = new string('x', 1000);
        var schema = new SchemaBuilder()
            .WithTableName(table)
            .AddTimestampColumn()
            .AddPropertiesColumn("properties", "String")
            .Build();
        var options = new ClickHouseSinkOptions
        {
            ConnectionString = IntegrationTestFixture.ConnectionString,
            Schema = schema,
        };

        using var sink = new ClickHouseSink(options);
        var logEvent = new LogEventBuilder()
            .WithMessage("Long property name")
            .WithProperty(longName, "value")
            .WithProperty("Value", 42)
            .Build();

        await sink.EmitBatchAsync(new[] { logEvent });

        using var client = new ClickHouseClient(IntegrationTestFixture.ConnectionString);
        var storedJson = (string)await client.ExecuteScalarAsync(
            $"SELECT properties FROM {SqlGenerator.EscapeTableName(table)} LIMIT 1");

        using (var document = JsonDocument.Parse(storedJson))
        {
            using (Assert.EnterMultipleScope())
            {
                Assert.That(document.RootElement.TryGetProperty(longName, out var longProperty), Is.True);
                Assert.That(longProperty.GetString(), Is.EqualTo("value"));
            }
        }

        // Warm up the type metadata cache with a declared property.
        _ = JsonSerializer.Deserialize<E2ESecurityProbe>("{\"Value\":1}");
        var typeInfo = JsonSerializerOptions.Default.GetTypeInfo(typeof(E2ESecurityProbe));
        var initialCacheSize = GetPropertyCacheSize(typeInfo);

        var result = JsonSerializer.Deserialize<E2ESecurityProbe>(storedJson);

        Assert.That(result, Is.Not.Null);
        using (Assert.EnterMultipleScope())
        {
            Assert.That(result!.Value, Is.EqualTo(42));
            Assert.That(GetPropertyCacheSize(typeInfo), Is.EqualTo(initialCacheSize),
                "Long unmatched property names read back from ClickHouse must not be cached by System.Text.Json (GHSA-mr7c-36pq-2g89)");
        }
    }

    private static int GetPropertyCacheSize(JsonTypeInfo typeInfo)
    {
        // System.Text.Json does not expose the unmatched-property-name cache publicly; the private
        // _utf8PropertyCache array on JsonTypeInfo grows by one entry per cached unknown name.
        var field = typeof(JsonTypeInfo).GetField("_utf8PropertyCache", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("System.Text.Json internals changed: JsonTypeInfo._utf8PropertyCache was not found.");
        return ((Array)field.GetValue(typeInfo)!).Length;
    }
}
