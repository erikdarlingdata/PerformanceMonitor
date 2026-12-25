/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using Reader = PerformanceMonitor.Darling.Storage.DarlingPgLogSummaryReader;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>The Viewer's Log Summary rows, filters and late-answer rule (#12817).</summary>
public sealed class PgLogSummaryRowsTests
{
    private static readonly DateTime s_at = new(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);

    private static Reader.TopList<T> List<T>(params T[] rows) => new(rows, rows.Length);

    private static Reader.Summary Summary(
        Reader.TopList<Reader.ErrorGroup>? errors = null,
        Reader.TopList<Reader.Named>? applications = null,
        Reader.TopList<Reader.Named>? users = null,
        Reader.TopList<Reader.Named>? databases = null,
        Reader.TopList<Reader.SignIn>? signIns = null,
        Reader.TopList<Reader.LockWait>? locks = null,
        Reader.TopList<Reader.TempFile>? temps = null) =>
        new(TimeSpan.FromMinutes(1), Array.Empty<Reader.Bucket>(), Array.Empty<Reader.Family>(),
            errors ?? List<Reader.ErrorGroup>(), applications ?? List<Reader.Named>(), users ?? List<Reader.Named>(),
            databases ?? List<Reader.Named>(), signIns ?? List<Reader.SignIn>(), locks ?? List<Reader.LockWait>(),
            temps ?? List<Reader.TempFile>(), 0, new Reader.Autovacuum(0, 0, 0));

    private static List<PgLogSummaryRow> Everything() => PgLogSummaryRows.Build(Summary(
        errors: List(new Reader.ErrorGroup("23505", "duplicate key\nsecond line", 7, s_at, s_at, 1)),
        applications: List(new Reader.Named("api", 9, 0)),
        users: List(new Reader.Named("app_user", 8, 3)),
        databases: List(new Reader.Named("shop", 6, 2)),
        signIns: List(new Reader.SignIn("bob", "shop", null, 4, s_at, s_at)),
        locks: List(new Reader.LockWait("orders", 5)),
        temps: List(new Reader.TempFile("shop", 2, 2048, s_at))));

    [Fact]
    public void EachGroup_HasItsRowText_AndOnlyTheCellsItHasAValueFor()
    {
        var rows = Everything();

        Assert.Equal(
            new[] { "Error", "Application", "User", "Database", "Failed sign-in", "Lock wait", "Temp files" },
            rows.Select(r => r.Group));
        Assert.Equal(
            new[]
            {
                "23505: duplicate key", "api", "app_user", "shop", $"bob on shop, client {Reader.NotRecorded}", "orders",
                $"Statement in shop, {PgDisplay.Bytes(2048)}",
            },
            rows.Select(r => r.Name));
        Assert.Equal("23505: duplicate key\nsecond line", rows[0].NameDetail);
        Assert.Equal(new long?[] { 7, 9, 8, 6, 4, 5, 2 }, rows.Select(r => r.Events));
        Assert.Equal(new long?[] { null, null, 3, 2, null, null, null }, rows.Select(r => r.Errors));
        Assert.Equal(new DateTime?[] { s_at, null, null, null, s_at, null, s_at }, rows.Select(r => r.Last));
    }

    [Fact]
    public void ACutGroup_EndsWithHowManyMore_WithinFiveRows()
    {
        var named = Enumerable.Range(1, 5).Select(i => new Reader.Named($"app{i}", 10 - i, 0)).ToArray();

        var rows = PgLogSummaryRows.Build(Summary(applications: new Reader.TopList<Reader.Named>(named, 12)));

        Assert.Equal(new[] { "app1", "app2", "app3", "app4", "and 8 more" }, rows.Select(r => r.Name));
        Assert.Null(rows[^1].Events);
        Assert.Null(rows[^1].Filter);
    }

    [Fact]
    public void ARow_FiltersToWhatItNames()
    {
        Assert.Equal(
            new PgLogFilterChoice?[]
            {
                new(SqlState: "23505"), new(Application: "api"), new(User: "app_user"), new(Database: "shop"),
                new(User: "bob", Database: "shop", Client: PgLogFilters.NoClient), new(Family: "lock_wait"), new(Family: "temp_file"),
            },
            Everything().Select(r => r.Filter));
        Assert.Equal(new PgLogFilters("shop", "bob", null, null), new PgLogFilterChoice(User: "bob", Database: "shop").Filters);
    }

    [Fact]
    public void AMissingName_SaysSo_AndFiltersNothing()
    {
        var rows = PgLogSummaryRows.Build(Summary(
            errors: List(new Reader.ErrorGroup(null, "boom", 1, s_at, s_at, 0)),
            applications: List(new Reader.Named(null, 1, 0)),
            users: List(new Reader.Named(null, 1, 0)),
            databases: List(new Reader.Named(null, 1, 0)),
            signIns: List(new Reader.SignIn(null, null, null, 1, s_at, s_at)),
            locks: List(new Reader.LockWait(null, 1)),
            temps: List(new Reader.TempFile(null, 1, 1, s_at))));

        Assert.All(rows, r => Assert.Contains(Reader.NotRecorded, r.Name, StringComparison.Ordinal));
        Assert.All(rows, r => Assert.DoesNotContain("log line", r.Name, StringComparison.Ordinal));
        Assert.All(rows, r => Assert.Null(r.Filter));
        Assert.Contains(Reader.NotRecorded, new PgLogFilterChoice(User: "bob", Database: "shop", Client: PgLogFilters.NoClient).Describe(), StringComparison.Ordinal);
    }

    [Fact]
    public void ALockWait_SaysItsModeItsObjectAndItsTable_AndFiltersWhenAnyIsKnown()
    {
        var rows = PgLogSummaryRows.Build(Summary(locks: List(
            new Reader.LockWait("orders", 3, "ShareLock", "transaction"),
            new Reader.LockWait(null, 2, "AccessExclusiveLock", "tuple of relation", 16384, 5),
            new Reader.LockWait(null, 1, "ExclusiveLock", "advisory lock"),
            new Reader.LockWait(null, 1))));

        Assert.Equal(
            new[] { "ShareLock on transaction, table orders", "AccessExclusiveLock on tuple of relation 16384 of database 5", "ExclusiveLock on advisory lock", Reader.NotRecorded },
            rows.Select(r => r.Name));
        Assert.Equal(new[] { true, true, true, false }, rows.Select(r => r.Filter is not null));
    }

    [Fact]
    public void AFilter_SurvivesOnlyWhileARowStillCarriesIt()
    {
        var rows = Everything();

        Assert.Equal(new PgLogFilterChoice(Application: "api"), PgLogSummaryRows.Keep(new PgLogFilterChoice(Application: "api"), rows));
        Assert.Null(PgLogSummaryRows.Keep(new PgLogFilterChoice(Application: "gone"), rows));
    }

    [Fact]
    public void ALateAnswer_ForAnOlderRead_IsDropped()
    {
        var reads = new PgLogLatestRead();
        var older = reads.Begin();
        var newer = reads.Begin();

        Assert.False(reads.IsLatest(older));
        Assert.True(reads.IsLatest(newer));
    }

    [Fact]
    public void ARangeLongerThanSevenDays_ReadsItsNewestSevenDays()
    {
        Assert.Equal(s_at.AddDays(-7), PgLogSummaryRows.ReadStart(s_at.AddDays(-30), s_at));
        Assert.Equal(s_at.AddDays(-1), PgLogSummaryRows.ReadStart(s_at.AddDays(-1), s_at));
    }
}
