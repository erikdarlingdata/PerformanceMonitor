/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>#13667: how the session rows of the databases of one Azure SQL Database server become the rows of the server.</summary>
public sealed class SessionStatsPassMergeTests
{
    [Theory]
    [InlineData(null, null, null)]
    [InlineData(null, 7L, 7L)]
    [InlineData(5L, null, 5L)]
    [InlineData(5L, 7L, 12L)]
    public void OneProgramInTwoDatabases_IsOneRow_WithANullSumOnlyWhenBothAreNull(long? first, long? second, long? expected)
    {
        var merged = SessionStatsCollector.Instance.MergePassRows(
        [
            new("Other", 4, 0, 4, 0, 1, 1, 1, 1),
            new("App", 3, 1, 1, 1, first, first, first, first),
            new("APP", 2, 0, 1, 1, second, second, second, second),
        ]);

        /* App is first: 3 + 2 connections are more than 4. */
        Assert.Equal(
            new SessionStatsCollector.Row[]
            {
                new("App", 5, 1, 2, 2, expected, expected, expected, expected),
                new("Other", 4, 0, 4, 0, 1, 1, 1, 1),
            },
            merged);
    }

    [Theory]
    [InlineData("A=5,X=4;B=5,X=4", "X", 8, 2)]
    [InlineData("A=5;;B=3", "A", 5, 2)]
    [InlineData("app=2;APP=2,B=3", "app", 4, 2)]
    [InlineData("B=3;A=3", "A", 3, 2)]
    [InlineData(";", null, null, 0)]
    public void TheTopNameIsPickedOverAllDatabases_AndOnlyADatabaseWithSessionsCounts(
        string databases, string? top, int? connections, int databasesWithConnections)
    {
        var rows = databases.Split(';').Select(Database).ToList();

        var merged = Assert.Single(SessionSummaryStatsCollector.Instance.MergePassRows(rows));

        Assert.Equal(top, merged.TopApplicationName);
        Assert.Equal(connections, merged.TopApplicationConnections);
        Assert.Equal(top, merged.TopHostName);
        Assert.Equal(connections, merged.TopHostConnections);
        Assert.Equal(databasesWithConnections, merged.DatabasesWithConnections);
        Assert.Equal(rows.Sum(r => r.TotalSessions), merged.TotalSessions);
    }

    /* Each row claims 3 databases: a session can name another database than the one it was read in. */
    private static SessionSummaryStatsCollector.Row Database(string counts)
    {
        List<SessionSummaryStatsCollector.NameCount> names = counts.Length == 0
            ? []
            : [.. counts.Split(',').Select(c => c.Split('=')).Select(p =>
                new SessionSummaryStatsCollector.NameCount(p[0], int.Parse(p[1], System.Globalization.CultureInfo.InvariantCulture)))];
        var total = names.Sum(n => n.Connections);
        return new(total, 0, total, 0, 0, 0, 0, 3, null, null, null, null) { Programs = names, Hosts = names };
    }
}
