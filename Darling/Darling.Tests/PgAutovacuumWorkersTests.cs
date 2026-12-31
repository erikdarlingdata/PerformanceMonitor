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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12132: the autovacuum worker sample and its read. The collector statement runs on a real server (an idle one, since a worker cannot be held open on demand),
/// the two activity-text fragments run on the texts autovacuum.c writes, and the read runs over seeded samples of a migrated store.
/// </summary>
[Collection("live-postgres")]
public sealed class PgAutovacuumWorkersTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the autovacuum worker live tests.");
        return connectionString!;
    }

    [Fact]
    public async Task TheCollectorQuery_OnAServerWithNoWorker_StoresOneRowThatSaysSoAndNamesTheLimit()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        int major;
        await using (var version = new NpgsqlCommand("SELECT current_setting('server_version_num')::int / 10000", connection))
        {
            major = (int)(await version.ExecuteScalarAsync(ct))!;
        }

        await using var command = new NpgsqlCommand(PgAutovacuumWorkersCollector.BuildQueryText(major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var context = new CollectorContext
        {
            CollectionTime = DateTime.UtcNow, ServerId = 912_132, ServerName = "pg-autovacuum-workers-live", Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { PostgresMajorVersion = major },
        };
        var rows = await PgAutovacuumWorkersCollector.Instance.ReadAsync(reader, context, ct);

        /* pg_stat_activity is cluster-wide, and the scratch database is one of many on the shared test server: a worker vacuuming another test's
           database (a CI run showed pid 1800 here) is a real worker, and the query rightly reports it. A sample with a worker has one row per worker, every
           one carrying the same count and the visibility flag. The "no worker" row below needs a cluster with none running, so it is checked on that sample. */
        if (rows.Any(r => r.Pid is not null))
        {
            Assert.All(rows, r =>
            {
                Assert.NotNull(r.Pid);
                Assert.Equal(rows.Count, r.WorkersRunning);
                Assert.True(r.MaxWorkers > 0);
                Assert.True(r.Readable);
            });
            return;
        }

        /* No worker is running, so the sample is the one row of "no worker": no pid, a count of 0, the setting and the visibility flag. */
        var row = Assert.Single(rows);
        Assert.Null(row.Pid);
        Assert.Equal(0, row.WorkersRunning);
        Assert.True(row.MaxWorkers > 0);
        Assert.NotNull(row.AutovacuumOn);
        Assert.True(row.Readable);
        /* The dead tuple pair of the other side of the 17 rename is NULL, never zero. */
        Assert.Null(major >= 17 ? row.MaxDeadTuples : row.MaxDeadTupleBytes);
    }

    [Fact]
    public async Task TheActivityTextFragments_CutTheRelationAndFlagWraparound_AndLeaveOtherTextNull()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var sql = $@"SELECT t.n, {PgAutovacuumWorkersCollector.RelationSql("t.q")}::text, {PgAutovacuumWorkersCollector.WraparoundSql("t.q")}
FROM (VALUES (1, 'autovacuum: VACUUM public.orders'),
             (2, 'autovacuum: VACUUM ANALYZE sales.big_t (to prevent wraparound)'),
             (3, 'autovacuum: ANALYZE public.orders'),
             (4, 'SELECT 1'),
             (5, NULL),
             (6, 'autovacuum: BRIN summarize public.orders_ts_brin 4096'),
             (7, 'autovacuum: BRIN summarize public.sales by day 4096'),
             (8, 'autovacuum: BRIN summarize public.sales by day')) AS t(n, q)
ORDER BY t.n";
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var seen = new System.Collections.Generic.List<(string? Relation, bool? Wraparound)>();
        while (await reader.ReadAsync(ct))
        {
            seen.Add((reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetBoolean(2)));
        }

        Assert.Equal(("public.orders", false), seen[0]);
        Assert.Equal(("sales.big_t", true), seen[1]);
        Assert.Equal(("public.orders", false), seen[2]);
        Assert.Equal((null, false), seen[3]);
        Assert.Equal((null, (bool?)null), seen[4]);
        /* A BRIN summarize work item is the index, not the whole activity text (#12219). */
        Assert.Equal(("public.orders_ts_brin", false), seen[5]);
        /* A name with spaces comes out whole, with or without the block number (#13627). */
        Assert.Equal(("public.sales by day", false), seen[6]);
        Assert.Equal(("public.sales by day", false), seen[7]);
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime at, int? pid, string? relation, string? phase, long? scanned, long? indexPasses,
        bool wraparound, DateTime? xactStart, int running, int max, bool readable = true) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_workers
    (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase, heap_blks_total, heap_blks_scanned, heap_blks_vacuumed,
     index_vacuum_count, max_dead_tuples, num_dead_tuples, max_dead_tuple_bytes, dead_tuple_bytes, to_prevent_wraparound, backend_start, xact_start,
     workers_running, max_workers, autovacuum_on, readable)
VALUES ($1, $2, $3, 'avw-srv', $4, 'appdb', 16400, $5, false, $6, 1000, $7, 0, $8, NULL, NULL, 1000000, 4096, $9, $10, $10, $11, $12, true, $13)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, pid, relation, phase, scanned, indexPasses, wraparound,
            xactStart is { } x ? DarlingMcpTestData.Naive(x) : null, running, max, readable);

    [Fact]
    public async Task TheRead_ReportsTheNewestWorkers_TheSaturatedShare_AndTheLongestRunWithItsMultiPassIndexVacuum()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_133, "avw-srv", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var started = now.AddHours(-3);
        /* Four samples. A big table holds one worker (pid 501) for three hours and makes a second index pass. In the two middle samples both slots (max 2) are busy,
           so half the samples are saturated. The newest sample has pid 501 alone, 50 percent scanned. */
        await InsertAsync(connection, ct, 912_133, now.AddMinutes(-3), 501, "public.big", "scanning heap", 100, 0, false, started, 1, 2);
        await InsertAsync(connection, ct, 912_133, now.AddMinutes(-2), 501, "public.big", "vacuuming indexes", 300, 1, false, started, 2, 2);
        await InsertAsync(connection, ct, 912_133, now.AddMinutes(-2), 502, "public.small", "scanning heap", 10, 0, true, now.AddMinutes(-2), 2, 2);
        await InsertAsync(connection, ct, 912_133, now.AddMinutes(-1), 501, "public.big", "vacuuming indexes", 400, 1, false, started, 2, 2);
        await InsertAsync(connection, ct, 912_133, now.AddMinutes(-1), 502, "public.small", "scanning heap", 20, 0, true, now.AddMinutes(-2), 2, 2);
        await InsertAsync(connection, ct, 912_133, now, 501, "public.big", "scanning heap", 500, 2, false, started, 1, 2);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, "avw-srv", 24, cancellationToken: ct));
        var root = doc.RootElement;

        var workers = root.GetProperty("workers");
        Assert.Equal(1, workers.GetProperty("running").GetInt32());
        Assert.Equal(2, workers.GetProperty("max").GetInt32());
        Assert.False(workers.GetProperty("saturated").GetBoolean());

        var active = Assert.Single(root.GetProperty("active").EnumerateArray());
        Assert.Equal("public.big", active.GetProperty("relation").GetString());
        Assert.Equal(50.0, active.GetProperty("percent_scanned").GetDouble());
        Assert.True(active.GetProperty("multi_pass").GetBoolean());
        Assert.Equal(3 * 3600, active.GetProperty("running_seconds").GetInt64());
        Assert.Equal(1000000, active.GetProperty("dead_tuples").GetProperty("max_dead_tuple_bytes").GetInt64());
        Assert.Equal(JsonValueKind.Null, active.GetProperty("dead_tuples").GetProperty("max_dead_tuples").ValueKind);

        var window = root.GetProperty("window");
        Assert.Equal(4, window.GetProperty("samples").GetInt32());
        Assert.Equal(2, window.GetProperty("saturated_samples").GetInt32());
        Assert.Equal(0.5, window.GetProperty("saturated_share").GetDouble());
        Assert.Equal(2, window.GetProperty("peak_workers").GetInt32());

        var runs = window.GetProperty("longest_runs").EnumerateArray().ToList();
        Assert.Equal(2, runs.Count);
        Assert.Equal(501, runs[0].GetProperty("pid").GetInt32());
        Assert.Equal(2, runs[0].GetProperty("max_index_vacuum_count").GetInt64());
        Assert.True(runs[0].GetProperty("still_running").GetBoolean());
        Assert.False(runs[0].GetProperty("to_prevent_wraparound").GetBoolean());
        Assert.Equal(502, runs[1].GetProperty("pid").GetInt32());
        Assert.True(runs[1].GetProperty("to_prevent_wraparound").GetBoolean());
        Assert.False(runs[1].GetProperty("still_running").GetBoolean());
    }

    [Fact]
    public async Task TheTrend_GivesTheBusyHoursPeakAndMean_AndFlagsTheHourOfUnreadableSamplesUnmeasuredNotZero()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_137, "avw-trend", ct);

        var utcNow = DateTime.UtcNow;
        var hourC = new DateTime(utcNow.Year, utcNow.Month, utcNow.Day, utcNow.Hour, 0, 0, DateTimeKind.Utc).AddHours(-1);
        var hourB = hourC.AddHours(-1);
        var hourA = hourB.AddHours(-1);
        /* Hour A is the busy hour: 1 of 4 slots, 3 of 4, none (an idle sample is one NULL-pid row), and one with no positive max_workers that has no share to take.
           Readable shares 0.25, 0.75 and 0, so peak 0.75 and mean 1/3 over 3 samples. Hour B has two samples and neither is readable: unmeasured. Hour C is a readable idle hour,
           a real 0 that must stay distinct from B. */
        await InsertAsync(connection, ct, 912_137, hourA.AddMinutes(10), 601, "public.t", "scanning heap", 10, 0, false, hourA.AddMinutes(5), 1, 4);
        await InsertAsync(connection, ct, 912_137, hourA.AddMinutes(20), 601, "public.t", "scanning heap", 20, 0, false, hourA.AddMinutes(5), 3, 4);
        await InsertAsync(connection, ct, 912_137, hourA.AddMinutes(30), null, null, null, null, null, false, null, 0, 4);
        await InsertAsync(connection, ct, 912_137, hourA.AddMinutes(40), null, null, null, null, null, false, null, 0, 0);
        await InsertAsync(connection, ct, 912_137, hourB.AddMinutes(10), null, null, null, null, null, false, null, 0, 4, readable: false);
        await InsertAsync(connection, ct, 912_137, hourB.AddMinutes(20), null, null, null, null, null, false, null, 0, 4, readable: false);
        await InsertAsync(connection, ct, 912_137, hourC.AddMinutes(10), null, null, null, null, null, false, null, 0, 4);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var plain = JsonDocument.Parse(await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, "avw-trend", 24, cancellationToken: ct));
        Assert.Equal(JsonValueKind.Null, plain.RootElement.GetProperty("trend").ValueKind);

        using var doc = JsonDocument.Parse(await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, "avw-trend", 24, include_trend: true, cancellationToken: ct));
        var hours = doc.RootElement.GetProperty("trend").GetProperty("hours").EnumerateArray().ToList();
        Assert.Equal(3, hours.Count);

        Assert.Equal(hourA.ToString("o", System.Globalization.CultureInfo.InvariantCulture), hours[0].GetProperty("hour_start").GetString());
        Assert.True(hours[0].GetProperty("measured").GetBoolean());
        Assert.Equal(3, hours[0].GetProperty("readable_samples").GetInt32());
        Assert.Equal(0.75, hours[0].GetProperty("peak_busy_share").GetDouble());
        Assert.Equal(0.333, hours[0].GetProperty("mean_busy_share").GetDouble());

        Assert.False(hours[1].GetProperty("measured").GetBoolean());
        Assert.Equal(0, hours[1].GetProperty("readable_samples").GetInt32());
        Assert.Equal(JsonValueKind.Null, hours[1].GetProperty("peak_busy_share").ValueKind);
        Assert.Equal(JsonValueKind.Null, hours[1].GetProperty("mean_busy_share").ValueKind);

        Assert.True(hours[2].GetProperty("measured").GetBoolean());
        Assert.Equal(1, hours[2].GetProperty("readable_samples").GetInt32());
        Assert.Equal(0.0, hours[2].GetProperty("peak_busy_share").GetDouble());
        Assert.Equal(0.0, hours[2].GetProperty("mean_busy_share").GetDouble());
    }

    [Fact]
    public async Task TheWindow_DividesBySamplesTheLoginCouldRead_ReportsTheUnreadableOnes_AndSaysSoWhenTheRestWereIdle()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_138, "avw-mixed", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_139, "avw-mixed-idle", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* Four samples, two taken by a login that could not see other backends (a zero count that is not a measurement). Both readable samples have every slot busy,
           so the share is 2 of 2 readable, not 2 of 4. */
        await InsertAsync(connection, ct, 912_138, now.AddMinutes(-4), null, null, null, null, null, false, null, 0, 2, readable: false);
        await InsertAsync(connection, ct, 912_138, now.AddMinutes(-3), null, null, null, null, null, false, null, 0, 2, readable: false);
        await InsertAsync(connection, ct, 912_138, now.AddMinutes(-2), 701, "public.big", "scanning heap", 10, 0, false, now.AddMinutes(-2), 2, 2);
        await InsertAsync(connection, ct, 912_138, now.AddMinutes(-2), 702, "public.small", "scanning heap", 10, 0, false, now.AddMinutes(-2), 2, 2);
        await InsertAsync(connection, ct, 912_138, now.AddMinutes(-1), 701, "public.big", "scanning heap", 20, 0, false, now.AddMinutes(-2), 2, 2);
        await InsertAsync(connection, ct, 912_138, now.AddMinutes(-1), 702, "public.small", "scanning heap", 20, 0, false, now.AddMinutes(-2), 2, 2);
        /* An idle server whose earlier samples were unreadable: "idle at every sample" would claim two samples nobody could see. */
        await InsertAsync(connection, ct, 912_139, now.AddMinutes(-3), null, null, null, null, null, false, null, 0, 3, readable: false);
        await InsertAsync(connection, ct, 912_139, now.AddMinutes(-2), null, null, null, null, null, false, null, 0, 3, readable: false);
        await InsertAsync(connection, ct, 912_139, now.AddMinutes(-1), null, null, null, null, null, false, null, 0, 3);
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, "avw-mixed-idle", "pg_autovacuum_workers", now.AddHours(-25), now, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var mixed = JsonDocument.Parse(await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, "avw-mixed", 24, cancellationToken: ct));
        var window = mixed.RootElement.GetProperty("window");
        Assert.Equal(4, window.GetProperty("samples").GetInt32());
        Assert.Equal(2, window.GetProperty("unreadable_samples").GetInt32());
        Assert.Equal(2, window.GetProperty("saturated_samples").GetInt32());
        Assert.Equal(1.0, window.GetProperty("saturated_share").GetDouble());

        using var idle = JsonDocument.Parse(await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, "avw-mixed-idle", 24, cancellationToken: ct));
        Assert.Equal("empty", idle.RootElement.GetProperty("status").GetString());
        var message = idle.RootElement.GetProperty("message").GetString()!;
        Assert.DoesNotContain("idle at every sample", message, StringComparison.Ordinal);
        Assert.Contains("2 of the 3 samples were unreadable", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #12132 review: an ANALYZE-only worker (or the ANALYZE half of a VACUUM ANALYZE) has no pg_stat_progress_vacuum row, so its database must come from
    /// pg_stat_activity. A worker cannot be held open on demand, so the statement runs with the two system views replaced by temp tables that hold one analyze-only
    /// worker row and no progress row. Everything else in the statement runs as shipped.
    /// </summary>
    [Fact]
    public async Task TheCollectorQuery_ForAnAnalyzeOnlyWorkerWithNoProgressRow_TakesTheDatabaseFromTheActivityRow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        const int major = 17;
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TEMP TABLE fake_activity AS
SELECT 4242::int AS pid, 'salesdb'::name AS datname, 'autovacuum worker'::text AS backend_type, now() AS backend_start, now() AS xact_start,
       'autovacuum: ANALYZE public.orders'::text AS query");
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TEMP TABLE fake_progress AS
SELECT 0::int AS pid, 'x'::name AS datname, 0::oid AS relid, 'x'::text AS phase, 0::bigint AS heap_blks_total, 0::bigint AS heap_blks_scanned,
       0::bigint AS heap_blks_vacuumed, 0::bigint AS index_vacuum_count, 0::bigint AS max_dead_tuple_bytes, 0::bigint AS dead_tuple_bytes
WHERE false");

        var text = PgAutovacuumWorkersCollector.BuildQueryText(major);
        var planted = text.Replace("pg_catalog.pg_stat_activity", "pg_temp.fake_activity", StringComparison.Ordinal)
                          .Replace("pg_catalog.pg_stat_progress_vacuum", "pg_temp.fake_progress", StringComparison.Ordinal);
        Assert.NotEqual(text, planted);

        await using var command = new NpgsqlCommand(planted, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var context = new CollectorContext
        {
            CollectionTime = DateTime.UtcNow, ServerId = 912_140, ServerName = "pg-autovacuum-workers-analyze", Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { PostgresMajorVersion = major },
        };
        var rows = await PgAutovacuumWorkersCollector.Instance.ReadAsync(reader, context, ct);

        var row = Assert.Single(rows);
        Assert.Equal(4242, row.Pid);
        Assert.Equal("public.orders", row.Relation);
        Assert.True(row.IsAnalyze);
        Assert.Null(row.Phase);
        Assert.Equal("salesdb", row.Datname);
    }

    /// <summary>#13475: a BRIN summarize work item and the ANALYZE half of a VACUUM ANALYZE both have no progress row, and only the first one is stored as BRIN.</summary>
    [Fact]
    public async Task TheCollectorQuery_MarksABrinSummarizeWorker_AndNotTheAnalyzeHalfOfAVacuum()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TEMP TABLE fake_activity AS
SELECT v.pid, 'salesdb'::name AS datname, 'autovacuum worker'::text AS backend_type, now() AS backend_start, now() AS xact_start, v.query
FROM (VALUES (1, 'autovacuum: BRIN summarize public.orders_ts_brin 4096'), (2, 'autovacuum: VACUUM ANALYZE public.orders'), (3, 'autovacuum: VACUUM public.items')) AS v(pid, query)");
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TEMP TABLE fake_progress AS
SELECT 3::int AS pid, 'salesdb'::name AS datname, 16400::oid AS relid, 'scanning heap'::text AS phase, 0::bigint AS heap_blks_total, 0::bigint AS heap_blks_scanned,
       0::bigint AS heap_blks_vacuumed, 0::bigint AS index_vacuum_count, 0::bigint AS max_dead_tuple_bytes, 0::bigint AS dead_tuple_bytes");

        var planted = PgAutovacuumWorkersCollector.BuildQueryText(17)
            .Replace("pg_catalog.pg_stat_activity", "pg_temp.fake_activity", StringComparison.Ordinal)
            .Replace("pg_catalog.pg_stat_progress_vacuum", "pg_temp.fake_progress", StringComparison.Ordinal);
        await using var command = new NpgsqlCommand(planted, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgAutovacuumWorkersCollector.Instance.ReadAsync(reader, null!, ct);

        Assert.Equal(
            new[] { (1, "public.orders_ts_brin", "summarizing BRIN ranges"), (2, "public.orders", null), (3, "public.items", "scanning heap") },
            rows.OrderBy(r => r.Pid).Select(r => (r.Pid!.Value, r.Relation!, r.Phase)));
    }

    /// <summary>#13475: a BRIN summarize worker is not called a vacuum.</summary>
    [Fact]
    public async Task TheRead_NamesABrinSummarizeWorkerApartFromAVacuum()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_141, "avw-brin", ct);
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await InsertAsync(connection, ct, 912_141, now, 801, "public.orders_ts_brin", "summarizing BRIN ranges", null, null, false, now.AddMinutes(-2), 2, 3);
        await InsertAsync(connection, ct, 912_141, now, 802, "public.orders", "scanning heap", 10, 0, false, now.AddMinutes(-1), 2, 3);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, "avw-brin", 24, cancellationToken: ct));
        Assert.Equal(
            new[] { (801, "brin summarize"), (802, "vacuum") },
            doc.RootElement.GetProperty("active").EnumerateArray().Select(a => (a.GetProperty("pid").GetInt32(), a.GetProperty("operation").GetString()!)).Order());
    }

    [Fact]
    public async Task TheRead_AnswersEachOfTheFourEmptyStatusesForItsOwnReason()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_134, "avw-idle", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_135, "avw-blind", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_136, "avw-none", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_137, "avw-between", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* The idle server: samples with no worker, taken by a login that can see every backend. */
        await InsertAsync(connection, ct, 912_134, now.AddMinutes(-2), null, null, null, null, null, false, null, 0, 3);
        await InsertAsync(connection, ct, 912_134, now.AddMinutes(-1), null, null, null, null, null, false, null, 0, 3);
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, "avw-idle", "pg_autovacuum_workers", now.AddHours(-25), now, ct);
        /* The blind server: the same shape, but the login could not see other backends, so zero is not a measurement. */
        await InsertAsync(connection, ct, 912_135, now.AddMinutes(-1), null, null, null, null, null, false, null, 0, 3, readable: false);
        /* A worker caught between two transactions has no start time, and it did run. */
        await InsertAsync(connection, ct, 912_137, now.AddMinutes(-2), 703, null, null, null, null, false, null, 1, 3);
        await InsertAsync(connection, ct, 912_137, now.AddMinutes(-1), null, null, null, null, null, false, null, 0, 3);
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, "avw-between", "pg_autovacuum_workers", now.AddHours(-25), now, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        async Task<JsonElement> ReadAsync(string server)
        {
            var json = await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(dataSource, server, 24, cancellationToken: ct);
            return JsonDocument.Parse(json).RootElement.Clone();
        }

        var idle = await ReadAsync("avw-idle");
        Assert.Equal("empty", idle.GetProperty("status").GetString());
        Assert.Contains("idle", idle.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal("on", idle.GetProperty("autovacuum_newest_sample").GetString());

        var blind = await ReadAsync("avw-blind");
        Assert.Equal("precondition", blind.GetProperty("status").GetString());
        Assert.Contains("GRANT pg_monitor", blind.GetProperty("message").GetString(), StringComparison.Ordinal);

        var none = await ReadAsync("avw-none");
        Assert.Equal("unavailable", none.GetProperty("status").GetString());

        var between = await ReadAsync("avw-between");
        Assert.Equal(1, between.GetProperty("window").GetProperty("peak_workers").GetInt32());

        /* #13208: the field is the newest sample's setting, whatever an earlier sample of the window held. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_autovacuum_workers SET autovacuum_on = false WHERE server_id = $1 AND collection_time = (SELECT max(collection_time) FROM pg_autovacuum_workers WHERE server_id = $1)", 912_134);
        var off = await ReadAsync("avw-idle");
        Assert.Equal("empty", off.GetProperty("status").GetString());
        Assert.Equal("off", off.GetProperty("autovacuum_newest_sample").GetString());

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_autovacuum_workers SET autovacuum_on = NULL WHERE server_id = $1", 912_134);
        var unrecorded = await ReadAsync("avw-idle");
        Assert.Equal(JsonValueKind.Null, unrecorded.GetProperty("autovacuum_newest_sample").ValueKind);
        Assert.DoesNotContain("Autovacuum is on", unrecorded.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void TheRung_IsNamedAtItsVersion_AndOwnsTheTableTheCollectorFills()
    {
        var rung = Assert.Single(PgMigrations.Scripts, m => m.Version == PgAutovacuumWorkersTable.Version);
        Assert.Equal("pg-autovacuum-workers", rung.Name);
        Assert.Equal(PgAutovacuumWorkersTable.MigrationSql, rung.Sql);
        Assert.Equal(PgAutovacuumWorkersTable.TableName, PgAutovacuumWorkersCollector.Instance.TargetTable);
    }
}
