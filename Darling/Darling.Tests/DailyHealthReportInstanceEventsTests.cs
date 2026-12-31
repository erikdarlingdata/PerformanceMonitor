/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12056: the Daily Health Report lists the control-plane events of an Aurora or RDS PostgreSQL target. A day with a failover lists it,
/// a day with none leaves the section out, and a SQL Server target never gets the section.
/// </summary>
[Collection("live-postgres")]
public sealed class DailyHealthReportInstanceEventsTests
{
    private static readonly DateTime End = new(2026, 10, 31, 12, 0, 0, DateTimeKind.Utc);

    private static DailyHealthServerReport Quiet(string name) =>
        new(1, name, true, "Healthy", [], [], [], [], [], []);

    [Fact]
    public void ADayWithAFailover_ListsItInTheTextAndTheHtml_AndADayWithNoneOmitsTheSection()
    {
        var failover = new DailyHealthInstanceEvent(End.AddHours(-3), "failover", "aurora-1", "A failover for DB instance <aurora-1> is complete.");
        var withEvents = Quiet("aurora-1") with { InstanceEvents = [failover], InstanceEventTotal = 1 };

        Assert.False(withEvents.IsQuiet);

        var day = DailyHealthReportBuilder.Render(Data(withEvents));
        Assert.Contains("Instance events: Failover 10-31 09:00 UTC", day.Text, StringComparison.Ordinal);
        Assert.Contains("Instance events", day.Html, StringComparison.Ordinal);
        Assert.Contains("Failover - 10-31 09:00 UTC, aurora-1: A failover for DB instance &lt;aurora-1&gt; is complete.", day.Html, StringComparison.Ordinal);
        Assert.DoesNotContain("<aurora-1>", day.Html, StringComparison.Ordinal);

        var none = DailyHealthReportBuilder.Render(Data(Quiet("aurora-1")));
        Assert.DoesNotContain("Instance events", none.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("Instance events", none.Html, StringComparison.Ordinal);
        Assert.Contains("aurora-1: healthy, nothing to report", none.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void AnEventPageCutByTheLimit_SaysHowManyMoreThePeriodHolds()
    {
        var events = Enumerable.Range(0, 5)
            .Select(i => new DailyHealthInstanceEvent(End.AddHours(-10 + i), "restart", "aurora-1", "restarted"))
            .ToList();
        var server = Quiet("aurora-1") with { InstanceEvents = events, InstanceEventTotal = 8 };

        var rendered = DailyHealthReportBuilder.Render(Data(server));

        Assert.Contains("and 3 more", rendered.Text, StringComparison.Ordinal);
        Assert.Contains("and 3 more", rendered.Html, StringComparison.Ordinal);
    }

    [Fact]
    public void MoreEventsThanTheTextShows_KeepTheNewestOnes_NotTheOldest()
    {
        /* The list is oldest first, so the first five would hide the failover of the last hour behind "and N more" (#12056). */
        var events = Enumerable.Range(0, 8)
            .Select(i => new DailyHealthInstanceEvent(End.AddHours(-10 + i), i == 7 ? "failover" : "restart", "aurora-1", "event " + i))
            .ToList();
        var server = Quiet("aurora-1") with { InstanceEvents = events, InstanceEventTotal = 8 };

        var rendered = DailyHealthReportBuilder.Render(Data(server));

        Assert.Contains("Failover " + End.AddHours(-3).ToString("MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture) + " UTC", rendered.Text, StringComparison.Ordinal);
        Assert.Contains("and 3 more", rendered.Text, StringComparison.Ordinal);
    }

    /* #1776 own-store: every row is keyed by these distinctive fake server ids and removed in the cleanup. */
    private const int PgServerId = -120_563;
    private const int SqlServerId = -120_564;
    private const string PgServerName = "darling-12056-aurora";
    private const string SqlServerName = "darling-12056-sql";

    [Fact]
    public async Task Build_ListsTheFailoverOfTheDay_AndLeavesTheSectionOutOfADayWithNone()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the #12056 Daily Health Report live test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, PgServerId, PgServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", PgServerId);
            await DarlingMcpTestData.RegisterServerAsync(connection, SqlServerId, SqlServerName, ct);

            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* Inside the period: a failover and a restart. Outside it: a failover 30 hours ago. */
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddHours(-2), "failover", "A failover is complete.");
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddHours(-5), "restart", "The instance restarted.");
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddHours(-30), "failover", "An earlier failover.");
            /* A SQL Server target has no such source, so a row under its id is never shown. */
            await InsertEventAsync(connection, ct, SqlServerId, SqlServerName, now.AddHours(-2), "failover", "Stray row.");

            var builder = new DailyHealthReportBuilder(dataSource);
            var day = await builder.BuildDataAsync(now, ct);

            var aurora = Assert.Single(day.Servers, s => s.ServerId == PgServerId);
            Assert.Equal(new[] { "restart", "failover" }, aurora.InstanceEvents.Select(e => e.Kind).ToArray());
            Assert.Equal(2, aurora.InstanceEventTotal);
            Assert.Empty(Assert.Single(day.Servers, s => s.ServerId == SqlServerId).InstanceEvents);

            var rendered = DailyHealthReportBuilder.Render(day);
            Assert.Contains("Instance events: Restart", rendered.Text, StringComparison.Ordinal);
            Assert.Contains("A failover is complete.", rendered.Html, StringComparison.Ordinal);
            Assert.DoesNotContain("An earlier failover.", rendered.Html, StringComparison.Ordinal);
            Assert.DoesNotContain("Stray row.", rendered.Html, StringComparison.Ordinal);

            /* A period that ended before any of those events has none to list. */
            var quietDay = await builder.BuildDataAsync(now.AddDays(-5), ct);
            var quietAurora = Assert.Single(quietDay.Servers, s => s.ServerId == PgServerId);
            Assert.Empty(quietAurora.InstanceEvents);
            Assert.DoesNotContain("Instance events", DailyHealthReportBuilder.Render(quietDay).Html, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, CleanupAsync);
        }
    }

    [Fact]
    public async Task Build_LeavesOutTheRoutineOtherEvents_SoAServerWithOnlyTheDailyBackupIsStillQuiet()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the #12056 Daily Health Report live test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, PgServerId, PgServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", PgServerId);

            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* A server that is collecting, so nothing but its events can make the day non-quiet. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, duration_ms, rows_collected)
                  VALUES ($1, $2, $3, 'pg_wait_stats', $4, 'SUCCESS', 10, 5)",
                CollectionIdGenerator.Next(), PgServerId, PgServerName, DarlingMcpTestData.Naive(now.AddMinutes(-1)));

            /* The automated backup RDS reports every day, which Classify files under other. */
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddHours(-3), "other", "Backing up DB instance");
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddHours(-2), "other", "Finished DB instance backup");

            var builder = new DailyHealthReportBuilder(dataSource);
            var day = await builder.BuildDataAsync(now, ct);
            var onlyBackups = Assert.Single(day.Servers, s => s.ServerId == PgServerId);
            Assert.Empty(onlyBackups.InstanceEvents);
            Assert.Equal(0, onlyBackups.InstanceEventTotal);
            Assert.True(onlyBackups.IsQuiet);
            Assert.DoesNotContain("Instance events", DailyHealthReportBuilder.Render(day).Html, StringComparison.Ordinal);

            /* A failover beside them is listed alone, and the other events do not count in the total. */
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddHours(-1), "failover", "A failover is complete.");
            var withFailover = Assert.Single((await builder.BuildDataAsync(now, ct)).Servers, s => s.ServerId == PgServerId);
            Assert.Equal(new[] { "failover" }, withFailover.InstanceEvents.Select(e => e.Kind).ToArray());
            Assert.Equal(1, withFailover.InstanceEventTotal);
            Assert.False(withFailover.IsQuiet);

            /* #13242: RDS files a storage or class change under "configuration change", and it is kept without the backups. */
            await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddMinutes(-30), "other", "Finished applying modification to allocated storage", "configuration change");
            var withChange = await builder.BuildDataAsync(now, ct);
            Assert.Equal(["failover", "configuration_change"], Assert.Single(withChange.Servers, s => s.ServerId == PgServerId).InstanceEvents.Select(e => e.Kind));
            Assert.Contains("Configuration change", DailyHealthReportBuilder.Render(withChange).Html, StringComparison.Ordinal);

            /* #13419: a settings change at Google or Azure is kept by its operation's name, and their routine operations are not. */
            foreach (var (source, category) in new[]
            {
                ("cloudsql-instance", "UPDATE"), ("alloydb-cluster", "update"), ("flexible-server", "flexibleServers/write"),
                ("cloudsql-instance", "CLONE"), ("alloydb-instance", "create"), ("flexible-server", "flexibleServers/backups/write"), ("db-instance", "update"),
            })
            {
                await InsertEventAsync(connection, ct, PgServerId, PgServerName, now.AddMinutes(-20), "other", source + " " + category, category, source);
            }

            var withCloud = Assert.Single((await builder.BuildDataAsync(now, ct)).Servers, s => s.ServerId == PgServerId);
            Assert.Equal(5, withCloud.InstanceEventTotal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, CleanupAsync);
        }
    }

    private static DailyHealthReportData Data(params DailyHealthServerReport[] servers) =>
        new("Daily Health Report", End.AddHours(-24), End, new DateOnly(2026, 10, 31), "UTC", servers);

    private static Task InsertEventAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime eventTimeUtc, string kind, string message, string categories = "test", string source = "db-instance") =>
        DarlingMcpTestData.ExecAsync(
            connection, ct,
            @"INSERT INTO collect.pg_instance_events
                  (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
              VALUES ($1, $2, $3, $4, $5, $9, 'solo', $6, $8, $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow), serverId, serverName,
            DarlingMcpTestData.Naive(eventTimeUtc), kind, message, categories, source);

    private static async Task CleanupAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var serverId in new[] { PgServerId, SqlServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_events WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collection_log WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", serverId);
        }
    }
}
