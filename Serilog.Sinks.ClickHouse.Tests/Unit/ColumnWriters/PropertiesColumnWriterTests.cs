using System.Text.Json;
using Serilog.Events;
using Serilog.Parsing;
using Serilog.Sinks.ClickHouse.ColumnWriters;
using Serilog.Sinks.ClickHouse.Tests.Fixtures;

namespace Serilog.Sinks.ClickHouse.Tests.Unit.ColumnWriters;

public class PropertiesColumnWriterTests
{
    [Test]
    public void GetValue_ReturnsEmptyJsonObject_WhenNoProperties()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("No properties")
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = writer.GetValue(logEvent);

        Assert.That(result, Is.EqualTo("{}"));
    }

    [Test]
    public void GetValue_ReturnsSingleProperty_AsJson()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("UserId", 123)
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        Assert.That(result, Does.Contain("\"UserId\""));
        Assert.That(result, Does.Contain("123"));

        // Verify it's valid JSON
        var parsed = JsonDocument.Parse(result);
        Assert.That(parsed.RootElement.GetProperty("UserId").GetInt32(), Is.EqualTo(123));
    }

    [Test]
    public void GetValue_ReturnsMultipleProperties_AsJson()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("UserId", 123)
            .WithProperty("RequestPath", "/api/users")
            .WithProperty("Duration", 45.5)
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        var parsed = JsonDocument.Parse(result);
        Assert.That(parsed.RootElement.GetProperty("UserId").GetInt32(), Is.EqualTo(123));
        Assert.That(parsed.RootElement.GetProperty("RequestPath").GetString(), Is.EqualTo("/api/users"));
        Assert.That(parsed.RootElement.GetProperty("Duration").GetDouble(), Is.EqualTo(45.5));
    }

    [Test]
    public void GetValue_HandlesStringProperty_WithQuotes()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("Query", "SELECT * FROM \"users\"")
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        // Verify it's valid JSON (quotes should be escaped)
        var parsed = JsonDocument.Parse(result);
        Assert.That(parsed.RootElement.GetProperty("Query").GetString(), Is.EqualTo("SELECT * FROM \"users\""));
    }

    [Test]
    public void GetValue_HandlesNullProperty()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("NullValue", null)
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        var parsed = JsonDocument.Parse(result);
        Assert.That(parsed.RootElement.GetProperty("NullValue").ValueKind, Is.EqualTo(JsonValueKind.Null));
    }

    [Test]
    public void GetValue_HandlesBooleanProperty()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("IsEnabled", true)
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        var parsed = JsonDocument.Parse(result);
        Assert.That(parsed.RootElement.GetProperty("IsEnabled").GetBoolean(), Is.True);
    }

    [Test]
    public void GetValue_HandlesPropertyNameWithSpecialCharacters()
    {
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("has\nnewline", "value")
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        // Should be valid JSON with escaped newline in property name
        Assert.DoesNotThrow(() => JsonDocument.Parse(result));
    }

    [Test]
    public void Constructor_DefaultColumnNameIsProperties()
    {
        var writer = new PropertiesColumnWriter();
        Assert.That(writer.ColumnName, Is.EqualTo("properties"));
    }

    [Test]
    public void GetValue_ProducesStableJson_ForScalarProperties()
    {
        // Golden test: the serialized JSON must stay byte-for-byte identical across dependency updates
        // (System.Text.Json 10.0.16 / ClickHouse.Driver).
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("UserId", 123)
            .WithProperty("RequestPath", "/api/users")
            .WithProperty("Duration", 45.5)
            .WithProperty("Success", true)
            .WithProperty("NullValue", null)
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        Assert.That(result, Is.EqualTo(
            "{\"UserId\":123,\"RequestPath\":\"/api/users\",\"Duration\":45.5,\"Success\":true,\"NullValue\":null}"));
    }

    [Test]
    public void GetValue_ProducesStableJson_ForSpecialCharactersAndUnicode()
    {
        // Golden test: escaping of quotes, backslashes, newlines and unicode must stay unchanged.
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("Text", "line\n\"quoted\"\\città")
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        Assert.That(result, Is.EqualTo("{\"Text\":\"line\\n\\\"quoted\\\"\\\\città\"}"));
    }

    [Test]
    public void GetValue_ProducesStableJson_ForLargeAndFractionalNumbers()
    {
        // Golden test: numeric formatting must stay unchanged.
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("Count", 9007199254740993L)
            .WithProperty("Ratio", 0.125)
            .WithProperty("Delta", -3.5)
            .WithProperty("Flag", false)
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        Assert.That(result, Is.EqualTo(
            "{\"Count\":9007199254740993,\"Ratio\":0.125,\"Delta\":-3.5,\"Flag\":false}"));
    }

    [Test]
    public void GetValue_ProducesStableJson_ForGuidAndTimestamp()
    {
        // Golden test: Guid and DateTime scalar formatting must stay unchanged.
        var logEvent = new LogEventBuilder()
            .WithMessage("Test")
            .WithProperty("CorrelationId", Guid.Parse("61f0c404-5cb3-11e7-907b-a6006ad3dba0"))
            .WithProperty("Timestamp", new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc))
            .Build();

        var writer = new PropertiesColumnWriter();

        var result = (string)writer.GetValue(logEvent)!;

        Assert.That(result, Is.EqualTo(
            "{\"CorrelationId\":\"61f0c404-5cb3-11e7-907b-a6006ad3dba0\",\"Timestamp\":\"2024-01-02T03:04:05.0000000Z\"}"));
    }

    [Test]
    public void GetValue_ProducesStableJson_ForNestedStructures()
    {
        // Golden test: nested sequences and structures must serialize with the same layout.
        var template = new MessageTemplateParser().Parse("Nested");
        var properties = new[]
        {
            new LogEventProperty("Items", new SequenceValue(new[] { new ScalarValue(1), new ScalarValue("two") })),
            new LogEventProperty("Nested", new StructureValue(new[] { new LogEventProperty("Flag", new ScalarValue(true)) })),
        };
        var logEvent = new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, properties);

        var result = (string)new PropertiesColumnWriter().GetValue(logEvent)!;

        Assert.That(result, Is.EqualTo("{\"Items\":[1,\"two\"],\"Nested\":{\"Flag\":true}}"));
    }
}
