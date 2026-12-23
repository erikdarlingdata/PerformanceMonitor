using System.Linq;
using PerformanceMonitor.Collectors;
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

    [Fact]
    public void AStderrEntry_CarriesThePrefixAddress()
    {
        var entry = PgLogEntryAssembler.Assemble(
            "2026-01-02 03:04:05 UTC:10.0.0.5(54321):app@db:[77]:FATAL:  password authentication failed for user \"app\"\n",
            logTimezoneIsUtc: true, "%t:%r:%u@%d:[%p]:", out _).Single();

        Assert.Equal("10.0.0.5", entry.ClientAddress);
    }
}
