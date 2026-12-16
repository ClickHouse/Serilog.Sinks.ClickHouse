namespace Serilog.Sinks.ClickHouse.Tests.Integration.Security.Models;

/// <summary>
/// Dedicated model type for the end-to-end System.Text.Json security test: the property-name cache is
/// per type, so a type only this test touches keeps its cache state isolated.
/// </summary>
internal sealed class E2ESecurityProbe
{
    public int Value { get; set; }
}
