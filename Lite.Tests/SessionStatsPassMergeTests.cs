/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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

    [Theory]
    [InlineData(30, 5)]
    [InlineData(31, null)]
    public void ADatabaseTheBudgetDidNotReach_CountsWithRowsOfAtMost30Minutes(int minutesLater, int? remembered)
    {
        var memory = new PassRowMemory();
        Pass(memory, 0, ["a", "b"], ("a", 100), ("b", 5));

        Assert.Equal(remembered, Pass(memory, minutesLater, ["A", "B"], ("A", 40)));
    }

    [Fact]
    public void ADatabaseThatLeftTheList_IsForgotten()
    {
        var memory = new PassRowMemory();
        Pass(memory, 0, ["a", "b"], ("a", 100), ("b", 5));

        Assert.Equal(0, Pass(memory, 1, ["a"], ("a", 100)));
        Assert.Null(Pass(memory, 2, ["a", "b"], ("a", 100)));
    }

    [Fact]
    public void ADatabaseWithoutSessions_CountsAsRead()
    {
        var memory = new PassRowMemory();
        Assert.Null(Pass(memory, 0, ["a", "b"], ("a", 0)));

        Assert.Equal(0, Pass(memory, 1, ["a", "b"], ("b", 5)));
    }

    /// <summary>"b" is never read. Its failure excuses it for as long as rows would stand for it.</summary>
    [Theory]
    [InlineData(30, 100)]
    [InlineData(31, null)]
    public void ADatabaseThatFailedWhenLastTried_DoesNotHoldBackAPassThatDoesNotReachIt(int minutesLater, int? remembered)
    {
        var memory = new PassRowMemory();
        Pass(memory, 0, ["a", "b", "c"], ["b"], ("c", 5));
        Pass(memory, minutesLater - 1, ["a", "b", "c"], [], ("a", 100));

        Assert.Equal(remembered, Pass(memory, minutesLater, ["A", "B", "C"], [], ("C", 5)));
    }

    [Fact]
    public void ADatabaseThatFailedAndLeftTheList_IsWaitedForWhenItReturns()
    {
        var memory = new PassRowMemory();
        Pass(memory, 0, ["a", "b"], ["b"], ("a", 100));
        Pass(memory, 1, ["a"], [], ("a", 100));

        Assert.Null(Pass(memory, 2, ["a", "b"], [], ("a", 100)));
    }

    /* The sum of the remembered rows, or null when the pass may not be stored. A database that is listed, not read and not failed is
       one the budget did not reach. */
    private static int? Pass(PassRowMemory memory, int minute, string[] listed, params (string Database, int Sessions)[] read) =>
        Pass(memory, minute, listed, [], read);

    private static int? Pass(
        PassRowMemory memory, int minute, string[] listed, string[] failed, params (string Database, int Sessions)[] read)
    {
        var (rows, mayStore) = memory.Complete(
            "session_stats",
            1,
            listed,
            read.ToDictionary(r => r.Database, r => r.Sessions == 0 ? new List<int>() : [r.Sessions]),
            failed,
            new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddMinutes(minute));
        return mayStore ? rows.Sum() : null;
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
