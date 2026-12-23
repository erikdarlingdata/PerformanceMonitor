/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12875: the rules for a server's <c>patroni_urls</c> setting.</summary>
public sealed class PatroniUrlsTests
{
    [Theory]
    [InlineData(null, false, null)]
    [InlineData("  ", false, null)]
    [InlineData("https://pg1:8008, http://pg2:8008/", true, null)]
    [InlineData("https://pg1:8008", false, PatroniUrlsSetting.NeedsPostgresMessage)]
    [InlineData("pg1:8008", true, PatroniUrlsSetting.InvalidMessage)]
    [InlineData(",", true, PatroniUrlsSetting.InvalidMessage)]
    [InlineData("https://pg1:8008/patroni", true, PatroniUrlsSetting.InvalidMessage)]
    [InlineData("https://user:secret@pg1:8008", true, PatroniUrlsSetting.InvalidMessage)]
    [InlineData("http://169.254.169.254", true, PatroniUrlsSetting.InvalidMessage)]
    [InlineData("http://a,http://b,http://c,http://d,http://e,http://f", true, PatroniUrlsSetting.InvalidMessage)]
    public void Validate_AnswersOneSentenceOrNothing(string? text, bool isPostgres, string? expected) =>
        Assert.Equal(expected, PatroniUrlsSetting.Validate(text, isPostgres));

    [Fact]
    public void Validate_RefusesAValueOverTheStoredLength()
    {
        /* Five parseable addresses, so only the length refuses them. */
        var host = string.Join('.', new string('a', 63), new string('b', 63), new string('c', 63));
        var tooLong = string.Join(", ", System.Linq.Enumerable.Repeat("https://" + host, 5));
        Assert.True(tooLong.Length > PatroniUrlsSetting.MaxLength);
        Assert.NotNull(PatroniUrlsSetting.Parse(tooLong));
        Assert.Equal(PatroniUrlsSetting.InvalidMessage, PatroniUrlsSetting.Validate(tooLong, isPostgres: true));
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData("   ", null)]
    [InlineData(" https://pg1:8008 ,https://pg2:8008,, ", "https://pg1:8008, https://pg2:8008")]
    [InlineData(" , ", ",")]
    public void Normalize_TrimsAndJoins(string? text, string? expected) => Assert.Equal(expected, PatroniUrlsSetting.Normalize(text));
}
