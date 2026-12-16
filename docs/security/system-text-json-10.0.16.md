# System.Text.Json 10.0.16 security fix

## Problem

The library targets `net6.0;net8.0;net9.0;net10.0` and does not reference `System.Text.Json`
directly. It received `System.Text.Json` **10.0.5** transitively from `ClickHouse.Driver 1.4.0`
(for `net6.0`/`net8.0`/`net9.0`; on `net10.0` the package is provided by the framework). The test
project additionally received **10.0.8** from `Microsoft.Extensions.Configuration.Json` /
`Microsoft.Extensions.DependencyModel`.

Versions **10.0.0 – 10.0.15** are affected by two High-severity advisories fixed in **10.0.16**:

| Advisory | CVE | CWE | Description |
|---|---|---|---|
| `GHSA-mr7c-36pq-2g89` | CVE-2026-136570 | CWE-770 | Unbounded caching of unmatched JSON property names in `JsonTypeInfo`, enum-name sets and `JsonDocument` duplicate sets; long unknown property names from untrusted JSON can exhaust memory. 10.0.16 stops caching names longer than 256 characters. |
| `GHSA-jhxf-6qff-p2jg` | CVE-2026-128145 | CWE-407 | Crafted JSON/CBOR can consume disproportionate CPU during validation. 10.0.16 adds `CborReader` default `MaxDepth` 64 and removes disproportionate map-key revalidation; JSON keeps the default `MaxDepth` 64 guard. |

NuGet Audit reported `NU1903` on several target frameworks.

## Resolution

`Serilog.Sinks.ClickHouse/Serilog.Sinks.ClickHouse.csproj` received a direct reference to the fixed
version, overriding the vulnerable transitive dependency:

```xml
<PackageReference Include="System.Text.Json" Version="10.0.16" />
```

All `project.assets.json` files of the library and tests resolve `System.Text.Json` to **10.0.16**.

## Tests

### Unit tests

- `Serilog.Sinks.ClickHouse.Tests/Unit/SystemTextJsonSecurityTests.cs` — verifies that short unknown
  property names are still cached while a 1000-character unknown name is not cached
  (`JsonTypeInfo._utf8PropertyCache` size unchanged), and that JSON deeper than 64 levels is rejected
  quickly.
- `Serilog.Sinks.ClickHouse.Tests/Unit/ColumnWriters/PropertiesColumnWriterTests.cs` — golden tests
  pinning the exact properties JSON output (scalar properties, special characters/unicode, large and
  fractional numbers, `Guid` and timestamp).
- Model in `Serilog.Sinks.ClickHouse.Tests/Unit/Models/PropertyCacheProbe.cs`.

### End-to-end tests

`Serilog.Sinks.ClickHouse.Tests/Integration/` writes through the real sink to a ClickHouse container:

- `Security/SystemTextJsonE2ESecurityTests.cs` — emits a log event with a 1000-character property
  name, reads the `properties` JSON back from ClickHouse and deserializes it with System.Text.Json,
  asserting the long name is preserved and not cached.
- `Serialization/JsonSerializationE2ECompatibilityTests.cs` — emits scalar properties, reads back
  the stored JSON and verifies it matches the golden JSON byte-for-byte.
- Model in `Integration/Security/Models/E2ESecurityProbe.cs`.

Results (net10.0): new end-to-end tests **2/2 passed**. Existing unit tests passed (180/180); the
full suite had 221 passed / 4 failed, all `ClusterIntegrationTests` requiring a 2-node ClickHouse
cluster on `localhost:8124` that is not running in this environment (pre-existing, unrelated).

## References

- GitHub Security Advisory [GHSA-mr7c-36pq-2g89](https://github.com/advisories/GHSA-mr7c-36pq-2g89) / [CVE-2026-136570](https://nvd.nist.gov/vuln/detail/CVE-2026-136570)
- GitHub Security Advisory [GHSA-jhxf-6qff-p2jg](https://github.com/advisories/GHSA-jhxf-6qff-p2jg) / [CVE-2026-128145](https://nvd.nist.gov/vuln/detail/CVE-2026-128145)

## Branch

- `fix/system-text-json-10.0.16`
