/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12817 against a live store: the log summary and the filtered events read. Skips without <c>DARLING_TEST_PG</c>.</summary>
[Collection("live-postgres")]
public sealed class PgLogSummaryLiveTests
{
    private const string ServerName = "darling-pg-log-summary-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live PostgreSQL log summary tests.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task InsertAsync(
        NpgsqlConnection connection, DateTime occurredAt, string hash, string sqlState, string database, string? user, string? application,
        CancellationToken ct, int reread = 0)
        => DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate,
                                         database_name, user_name, application_name, message, raw_line_hash)
              VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $5::timestamp, 'error', 'FATAL', $6::text, $7::text, $8::text, $9::text, 'boom', $10::text)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(occurredAt.AddSeconds(reread)), ServerId, ServerName,
            DarlingMcpTestData.Naive(occurredAt), sqlState, database, (object?)user ?? DBNull.Value, (object?)application ?? DBNull.Value, hash);

    /* A one hour window draws 120 steps of 30 seconds. s1 is on the window's start, which is outside it. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        await InsertAsync(connection, end.AddMinutes(-60), "s1", "53300", "app", "u1", "web", ct);
        await InsertAsync(connection, end.AddMinutes(-60).AddSeconds(1), "s2", "53300", "app", "u1", "web", ct);
        await InsertAsync(connection, end.AddMinutes(-30), "s3", "28P01", "app", null, null, ct);
        await InsertAsync(connection, end.AddMinutes(-30), "s3", "28P01", "app", null, null, ct, reread: 60);
        await InsertAsync(connection, end.AddMinutes(-20), "s4", "28000", "other", "u2", "job", ct);
        await InsertAsync(connection, end, "s5", "53300", "app", "u1", "web", ct);
    }

    private static Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");

    [Fact]
    public async Task TheSummary_CountsDistinctEvents_KeepsNullsAsAGroup_FillsEveryStep_AndSaysWhatItCut()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEndNotAfterNow();
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);

            var s = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 1, ct);

            Assert.Equal(4, Assert.Single(s.Families).Count);
            Assert.Equal(120, s.Buckets.Count);
            Assert.Equal(1, s.Buckets[0].Families["error"]);
            Assert.Equal(1, s.Buckets[^1].Families["error"]);
            Assert.Equal(4, s.Buckets.Sum(b => b.Families.Values.Sum()));
            Assert.Equal((1, 3), (s.Users.Rows.Count, s.Users.Total));

            var all = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 10, ct);
            /* 28P01 and 28000 only: the two 53300 events are errors, not failed sign-ins. */
            Assert.Equal(2, all.FailedSignIns.Total);
            Assert.Equal(2, all.FailedSignIns.Rows.Sum(x => x.Count));
            Assert.Equal(1, all.Users.Rows.Single(u => u.Name is null).Count);
            Assert.Equal(1, all.Applications.Rows.Single(u => u.Name is null).Count);

            var json = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), top: 1, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal(2, doc.RootElement.GetProperty("other_groups_not_shown").GetProperty("users").GetInt32());
            var named = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct);
            Assert.Contains("\"not in the log line\"", named, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheClientAddress_GroupsFailedSignIns_AndWinsOverACopyWithoutIt()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await SeedAsync(connection, end, ct);
        try
        {
            /* s3 is read again after the upgrade, this time with its address. */
            await InsertAsync(connection, end.AddMinutes(-30), "s3", "28P01", "app", null, null, ct, reread: 120);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE pg_log_events SET client_address = '10.0.0.5' WHERE server_id = $1::int AND raw_line_hash = 's3' AND collection_time = $2::timestamp",
                ServerId, DarlingMcpTestData.Naive(end.AddMinutes(-30).AddSeconds(120)));

            await using var source = NpgsqlDataSource.Create(cs);
            var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 10, ct);
            Assert.Equal("10.0.0.5", summary.FailedSignIns.Rows.Single(r => r.User is null).Client);

            var all = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 20, ct);
            Assert.Single(all.Rows, r => r.ClientAddress == "10.0.0.5");
        }
        finally
        {
            await DeleteRowsAsync(connection, ct);
        }
    }

    [Fact]
    public async Task TheClientFilter_NarrowsBothReads()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await SeedAsync(connection, end, ct);
        try
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE pg_log_events SET client_address = '10.0.0.5' WHERE server_id = $1::int AND raw_line_hash = 's3'", ServerId);

            await using var source = NpgsqlDataSource.Create(cs);
            var filters = PgLogFilters.From(null, null, null, null, "10.0.0.5");
            var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, filters, 10, ct);
            var page = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 10, filters, ct);
            Assert.Equal(1, summary.Families.Sum(f => f.Count));
            Assert.Equal("10.0.0.5", Assert.Single(page.Rows).ClientAddress);
        }
        finally
        {
            await DeleteRowsAsync(connection, ct);
        }
    }

    [Fact]
    public async Task TheFilters_CutTheCountsAndTheLinesAlike()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEndNotAfterNow();
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);

            foreach (var (filters, expected) in new[]
            {
                (new PgLogFilters(Database: "app"), 3),
                (new PgLogFilters(User: "u1"), 2),
                (new PgLogFilters(Application: "job"), 1),
                (new PgLogFilters(SqlState: "28P01"), 1),
            })
            {
                var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, filters, 10, ct);
                var page = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 50, filters, ct);
                Assert.Equal(expected, summary.Families.Sum(f => f.Count));
                Assert.Equal(expected, page.WindowTotal);
                Assert.Equal(expected, page.Rows.Count);
            }

            /* The page narrows with from: the events of one step, and no other. */
            var one = await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 1, as_of: end.ToString("o"),
                from: end.AddSeconds(-30).ToString("o"), cancellationToken: ct);
            using var doc = JsonDocument.Parse(one);
            Assert.Equal(1, doc.RootElement.GetProperty("total_events").GetInt32());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }
}
