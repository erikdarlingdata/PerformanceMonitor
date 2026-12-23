using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using Darling.Tests;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12817: which client address a log line carries.</summary>
public sealed class PgLogClientAddressTests
{
    [Theory]
    [InlineData("10.0.0.5:54321", "10.0.0.5")]
    [InlineData("2001:db8::1:54321", "2001:db8::1")]
    [InlineData("db.example.internal:54321", "db.example.internal")]
    [InlineData("[local]", "[local]")]
    [InlineData("", null)]
    public void ConnectionFrom_DropsThePortOnly(string field, string? expected)
        => Assert.Equal(expected, PgLogClientAddress.FromConnectionFrom(field));

    [Theory]
    [InlineData("connection received: host=10.0.0.5 port=5432", "10.0.0.5")]
    [InlineData("connection received: host=::1 port=5432", "::1")]
    [InlineData("connection received: host=[local]", "[local]")]
    [InlineData("could not connect to host=10.0.0.5", null)]
    public void TheConnectionReceivedMessage_GivesItsHost(string message, string? expected)
        => Assert.Equal(expected, PgLogClientAddress.FromMessage(message));

    [Theory]
    [InlineData("%t:%r:%u@%d:[%p]:", "2026-01-02 03:04:05 UTC:10.0.0.5(54321):app@db:[77]:", "10.0.0.5")]
    [InlineData("%t:%r:%u@%d:[%p]:", "2026-01-02 03:04:05 UTC:2001:db8::1(54321):app@db:[77]:", "2001:db8::1")]
    [InlineData("%t:%r:%u@%d:[%p]:", "2026-01-02 03:04:05 UTC:[local]:app@db:[77]:", "[local]")]
    [InlineData("%m [%p] user=%u,client=%h ", "2026-01-02 03:04:05.123 UTC [77] user=app,client=2001:db8::1 ", "2001:db8::1")]
    [InlineData("%m [%p] %h:%u ", "2026-01-02 03:04:05.123 UTC [77] fe80::1:app ", null)]
    [InlineData("%m [%p] %u@%d ", "2026-01-02 03:04:05.123 UTC [77] app@10.0.0.5 ", null)]
    public void ThePrefix_IsReadOnlyWhereItsAddressIsClear(string prefix, string text, string? expected)
    {
        var pattern = PgLogClientAddress.PrefixPattern(prefix);
        Assert.Equal(expected, pattern is null ? null : PgLogClientAddress.FromPrefix(pattern, text));
    }

    [Theory]
    [InlineData("user=a,db=b,client=9.9.9.9,app=z,db=real,client=10.0.0.5,app=psql ", null)]
    [InlineData("user=bob,db=real,client=10.0.0.5,app=x,client=9.9.9.9,app=y ", null)]
    [InlineData("user=a,db=b,client=9.9.9.9,app=z,db=real,client=10.0.0.5,app=y,client=9.9.9.9,app=x ", null)]
    [InlineData("user=bob,db=real,client=10.0.0.5,app=psql ", "10.0.0.5")]
    public void AnAddressAClientCanSpellOut_IsNotBelieved(string text, string? expected)
    {
        var reader = PgLogClientAddress.PrefixPattern("user=%u,db=%d,client=%h,app=%a ");
        Assert.Equal(expected, PgLogClientAddress.FromPrefix(reader!, text));
    }

    [Fact]
    public void ACsvlogRecord_KeepsTheAddressWithoutThePort()
    {
        var record = "2026-09-24 01:54:43.008 UTC,\"app\",\"appdb\",83,\"10.0.0.5:35192\",6ab482e3.53,1,\"SELECT\","
            + "2026-09-24 01:54:43 UTC,3/3,0,ERROR,XX001,\"invalid page in block 4 of relation base/1/2\",,,,,,,,,\"\",\"client backend\",,0\n";

        Assert.Equal("10.0.0.5", Stored(PgServerLogCsvParser.Parse(record, out _)).ClientAddress);
    }

    [Fact]
    public void AJsonlogRecord_KeepsTheAddressWithoutThePort()
    {
        var record = "{\"timestamp\":\"2026-09-24 01:54:43.008 UTC\",\"user\":\"app\",\"dbname\":\"appdb\",\"pid\":83,\"remote_host\":\"10.0.0.5\","
            + "\"remote_port\":35192,\"error_severity\":\"ERROR\",\"state_code\":\"XX001\",\"message\":\"invalid page in block 4 of relation base/1/2\"}\n";

        Assert.Equal("10.0.0.5", Stored(PgServerLogJsonParser.Parse(record, out _)).ClientAddress);
    }

    [Fact]
    public void TheDiagnosticsBundle_AliasesAClientAddress_AndLeavesLocal()
    {
        var aliaser = new BundleAliaser();
        aliaser.Harvest(JsonNode.Parse("[{\"client_address\":\"web-07.example.test\"},{\"client_address\":\"[local]\"}]"));

        var text = aliaser.Alias("from web-07.example.test and [local], a local socket");

        Assert.DoesNotContain("web-07", text, StringComparison.Ordinal);
        Assert.Contains("and [local], a local socket", text, StringComparison.Ordinal);
    }

    private static PgLogEvent Stored(IReadOnlyList<PgLogEntry> entries)
        => Assert.Single(new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(entries));

    [Fact]
    public void AStderrEntry_CarriesThePrefixAddress()
    {
        var entry = PgLogEntryAssembler.Assemble(
            "2026-01-02 03:04:05 UTC:10.0.0.5(54321):app@db:[77]:FATAL:  password authentication failed for user \"app\"\n",
            logTimezoneIsUtc: true, "%t:%r:%u@%d:[%p]:", out _).Single();

        Assert.Equal("10.0.0.5", entry.ClientAddress);
    }
}
