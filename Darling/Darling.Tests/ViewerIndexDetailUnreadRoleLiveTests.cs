/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test seeds its own scratch database. */
/// <summary>#13879: the Viewer's index drill keeps its rows when the readable-secondary role cannot be read, and says that it is not known.</summary>
public sealed class ViewerIndexDetailUnreadRoleLiveTests
{
    [Fact]
    public async Task ARoleThatCannotBeRead_KeepsTheIndexRows_AndIsNotKnown()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live unread role test of the Viewer.");
        var ct = TestContext.Current.CancellationToken;
        const int serverId = 1387902;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ReadableSecondaryIndexUsageLiveTests.SeedAsync(connection, serverId, "ix-role-unread-viewer", DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), [], ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var healthy = await viewer.GetObjectIndexDetailWithNoteAsync(serverId, "InGroup", "dbo", "T", ct);
        Assert.Single(healthy.Rows);
        Assert.Null(healthy.SecondaryNote);

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE dag_link_states RENAME TO dag_link_states_gone");
        var unread = await viewer.GetObjectIndexDetailWithNoteAsync(serverId, "InGroup", "dbo", "T", ct);
        Assert.Single(unread.Rows);
        Assert.NotNull(unread.SecondaryNote);
        Assert.DoesNotContain(unread.SecondaryNote, new[] { ReadableSecondaryIndexUsage.Note, ReadableSecondaryIndexUsage.RecentNote });
    }
}
