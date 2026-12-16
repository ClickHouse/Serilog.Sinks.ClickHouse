using ClickHouse.Driver;
using Serilog.Sinks.ClickHouse.Configuration;
using Serilog.Sinks.ClickHouse.Schema;
using Serilog.Sinks.ClickHouse.Tests.Fixtures;

namespace Serilog.Sinks.ClickHouse.Tests.Integration.Serialization;

/// <summary>
/// End-to-end golden compatibility test: the properties JSON produced by the sink must be stored in
/// and read back from a real ClickHouse server byte-for-byte unchanged after the System.Text.Json update.
/// </summary>
[TestFixture]
[Category("Integration")]
public class JsonSerializationE2ECompatibilityTests
{
    private const string ExpectedGoldenJson =
        "{\"UserId\":123,\"RequestPath\":\"/api/users\",\"Duration\":45.5,\"Success\":true,\"NullValue\":null}";

    private static string UniqueTable(string prefix) => $"{prefix}_{Guid.NewGuid():N}";

    [Test]
    public async Task SinkRoundtrip_PropertiesJson_IsUnchangedByteForByte()
    {
        var table = UniqueTable("e2e_stj_golden");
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
            .WithMessage("Golden properties")
            .WithProperty("UserId", 123)
            .WithProperty("RequestPath", "/api/users")
            .WithProperty("Duration", 45.5)
            .WithProperty("Success", true)
            .WithProperty("NullValue", null)
            .Build();

        await sink.EmitBatchAsync(new[] { logEvent });

        using var client = new ClickHouseClient(IntegrationTestFixture.ConnectionString);
        var storedJson = (string)await client.ExecuteScalarAsync(
            $"SELECT properties FROM {SqlGenerator.EscapeTableName(table)} LIMIT 1");

        Assert.That(storedJson, Is.EqualTo(ExpectedGoldenJson));
    }
}
