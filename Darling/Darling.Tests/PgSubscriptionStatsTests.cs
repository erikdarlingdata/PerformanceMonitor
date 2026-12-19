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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class PgSubscriptionStatsGateTests
{
    /* #12101: a standby or an Aurora reader replicates pg_subscription with subenabled true and runs no apply worker, so the collector would read every
       subscription as no_worker and PG_SUBSCRIPTION_STALLED would fire. It collects on a writer only. */
    [Theory]
    [InlineData(17, false, true)]
    [InlineData(17, true, false)]
    [InlineData(10, false, true)]
    [InlineData(10, true, false)]
    public void TheCollector_RunsOnAWriter_AndNotOnAStandby(int major, bool inRecovery, bool applies)
    {
        var target = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql,
            PostgresMajorVersion = major,
            PostgresVersionNum = (major * 10000) + 5,
            IsInRecovery = inRecovery,
        };

        Assert.Equal(applies, CollectorCatalog.AppliesTo(PgSubscriptionStatsCollector.Instance, target));
    }
}

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgSubscriptionStatsLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the subscription stats live tests.");
        return connectionString!;
    }

    private static async Task<List<PgSubscriptionStatsCollector.Row>> ReadCollectorAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var version = new NpgsqlCommand("SELECT current_setting('server_version_num')::int / 10000", connection);
        var major = (int)(await version.ExecuteScalarAsync(ct))!;
        await using var command = new NpgsqlCommand(PgSubscriptionStatsCollector.BuildQueryText(major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgSubscriptionStatsCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task TheCollectorQuery_AnswersNoRowsWithoutSubscriptions_AndOneDisabledRowWithNoWorkerForAnUnconnectedSubscription()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        Assert.Empty(await ReadCollectorAsync(connection, ct));

        /* connect = false and enabled = false: the subscription exists in the catalog and nothing runs, so no publisher is needed. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "CREATE SUBSCRIPTION sub_a CONNECTION 'host=127.0.0.1 port=1 dbname=none' PUBLICATION pub_a WITH (connect = false, enabled = false, create_slot = false, slot_name = NONE)");
        try
        {
            var row = Assert.Single(await ReadCollectorAsync(connection, ct));
            Assert.Equal("sub_a", row.SubscriptionName);
            Assert.False(row.Enabled);
            Assert.Null(row.ApplyPid);
            Assert.Equal(0, row.SyncWorkerCount);
            Assert.Equal(DarlingPgSubscriptionReader.StateDisabled, DarlingPgSubscriptionReader.StateOf(row.Enabled, row.ApplyPid));
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DROP SUBSCRIPTION IF EXISTS sub_a");
        }
    }

    [Fact]
    public async Task TheRead_StatesEachSubscription_SumsErrorsAcrossAResetAndSkipsADroppedOne_AndAnEmptyServerAnswersEmpty()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912101, "subs-srv", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912102, "subs-empty", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task InsertAsync(string name, bool enabled, long? pid, double? lag, long? applyErrors, long? syncErrors, DateTime? reset, DateTime at) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_subscription_stats
    (collection_id, collection_time, server_id, server_name, subscription_name, database_name, enabled, apply_pid, sync_worker_count,
     lag_seconds, apply_error_count, sync_error_count, stats_reset)
VALUES ($1, $2, 912101, 'subs-srv', $3, 'appdb', $4, $5, 0, $6, $7, $8, $9)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), name, enabled, pid, lag, applyErrors, syncErrors,
                reset is null ? DBNull.Value : DarlingMcpTestData.Naive(reset.Value));

        var t0 = now.AddMinutes(-30);
        var t1 = now.AddMinutes(-20);
        var t2 = now.AddMinutes(-10);
        var resetA = now.AddDays(-3);
        /* streaming: 2, 5, then a reset with 1 error since it, so 3 + 1 = 4 in the window. */
        await InsertAsync("streamer", true, 4242, 1.5, 2, 0, resetA, t0);
        await InsertAsync("streamer", true, 4242, 1.5, 5, 0, resetA, t1);
        await InsertAsync("streamer", true, 4242, 2.5, 1, 0, now.AddMinutes(-15), t2);
        /* enabled with no worker: the case the publisher's slot suffers from. */
        await InsertAsync("stalled", true, null, null, 0, 0, resetA, t0);
        await InsertAsync("stalled", true, null, null, 0, 0, resetA, t2);
        await InsertAsync("parked", false, null, null, 0, 0, resetA, t2);
        /* a server older than 15 stores NULL counters, which must stay NULL and not read as zero errors. */
        await InsertAsync("legacy", true, 99, 0.5, null, null, null, t2);
        /* dropped: present in an older capture, absent from the newest. */
        await InsertAsync("dropped", true, 7, 1, 0, 0, resetA, t0);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingPgSubscriptionReader.ReadAsync(dataSource, 912101, now.AddHours(-1), now, null, ct);

        Assert.DoesNotContain(rows, r => r.SubscriptionName == "dropped");
        var streamer = rows.Single(r => r.SubscriptionName == "streamer");
        Assert.Equal(DarlingPgSubscriptionReader.StateStreaming, streamer.State);
        Assert.Equal(4, streamer.ApplyErrorsInWindow);
        Assert.Equal(0, streamer.SyncErrorsInWindow);
        Assert.Equal(DarlingPgSubscriptionReader.StateNoWorker, rows.Single(r => r.SubscriptionName == "stalled").State);
        Assert.Equal(DarlingPgSubscriptionReader.StateDisabled, rows.Single(r => r.SubscriptionName == "parked").State);
        Assert.Null(rows.Single(r => r.SubscriptionName == "legacy").ApplyErrorsInWindow);

        using var doc = JsonDocument.Parse(await DarlingMcpPgSubscriptionTools.GetPgSubscriptions(dataSource, "subs-srv", cancellationToken: ct));
        var summary = doc.RootElement.GetProperty("summary");
        Assert.Equal(4, summary.GetProperty("subscriptions").GetInt32());
        Assert.Equal(1, summary.GetProperty("no_worker").GetInt32());
        var listed = doc.RootElement.GetProperty("subscriptions").EnumerateArray().Select(e => e.GetProperty("subscription").GetString()).ToList();
        Assert.Equal("stalled", listed[0]);
        /* Stalled first, as the Viewer lists them: the streaming subscription with rising errors outranks the healthy disabled one. */
        Assert.True(listed.IndexOf("streamer") < listed.IndexOf("parked"));

        /* A server with no subscriptions answers empty, never not_collected. */
        using var empty = JsonDocument.Parse(await DarlingMcpPgSubscriptionTools.GetPgSubscriptions(dataSource, "subs-empty", cancellationToken: ct));
        Assert.Equal("empty", empty.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task DroppingTheOnlySubscription_EndsItAtTheNextSuccessfulRun_InTheReadTheToolAndTheFact()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912103, "subs-last", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task RunAsync(DateTime at, int rows, bool storeRow)
        {
            if (storeRow)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_subscription_stats
    (collection_id, collection_time, server_id, server_name, subscription_name, database_name, enabled, apply_pid, sync_worker_count, apply_error_count, sync_error_count)
VALUES ($1, $2, 912103, 'subs-last', 'only', 'appdb', true, NULL, 0, 0, 0)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at));
            }

            /* The runner logs the run after it stored the rows, so the log's time is later than the capture's. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, 912103, 'subs-last', 'pg_subscription_stats', $2, 12, 'SUCCESS', $3)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at.AddSeconds(1)), rows);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        async Task<List<DarlingPgSubscriptionReader.PgSubscriptionRow>> ReadAsync(string? name = null) =>
            await DarlingPgSubscriptionReader.ReadAsync(dataSource, 912103, now.AddHours(-1), now, name, ct);

        await RunAsync(now.AddMinutes(-20), 1, storeRow: true);
        var before = Assert.Single(await ReadAsync());
        Assert.Equal("only", before.SubscriptionName);
        Assert.NotNull(PerformanceMonitor.Darling.Analysis.PgTargetSubscriptionStalledFinding.Decide(new[] { before }));

        /* The next successful run finds nothing: it stores no row and logs rows_collected = 0. */
        await RunAsync(now.AddMinutes(-10), 0, storeRow: false);
        var after = await ReadAsync();
        Assert.Empty(after);
        Assert.Null(PerformanceMonitor.Darling.Analysis.PgTargetSubscriptionStalledFinding.Decide(after));
        Assert.Empty(await ReadAsync("only"));
        using var tool = JsonDocument.Parse(await DarlingMcpPgSubscriptionTools.GetPgSubscriptions(dataSource, "subs-last", cancellationToken: ct));
        Assert.Equal("empty", tool.RootElement.GetProperty("status").GetString());

        /* A subscription that appears again is current again. */
        await RunAsync(now.AddMinutes(-5), 1, storeRow: true);
        Assert.Single(await ReadAsync());
    }
}
