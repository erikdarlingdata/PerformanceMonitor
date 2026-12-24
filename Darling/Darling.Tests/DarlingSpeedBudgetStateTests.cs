/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 2: the service-state steps of the speed-budget seed (<see cref="DarlingSpeedBudgetState"/>) against a small raw fixture of our
/// own. The fixture is a few days of rows in every table a continuous aggregate or a builder reads, written the way the seeder writes them:
/// a day at a time, the steps called around each day.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres.
   The seed's FinishAsync runs ALTER SYSTEM SET timescaledb.enable_job_execution_logging = on, which changes the whole cluster, so the class runs in the
   pg-cluster-roles collection (alone, like StoreJobRunsToolLiveTests) and puts the setting back when it is done, so no other class sees it change (#11715). */
[Collection("pg-cluster-roles")]
public sealed partial class DarlingSpeedBudgetStateTests(DarlingSpeedBudgetStateTests.QueryStoreSeedFixture seedFixture) : IClassFixture<DarlingSpeedBudgetStateTests.QueryStoreSeedFixture>
{
    private const int FixtureDays = 6;
    private const int RowsPerDayPerTable = 96;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [GeneratedRegex(@"(?:FROM|JOIN)\s+(?:collect\.)?""?([a-z_0-9]+)""?", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex SourceRelation();

    private sealed record Fixture(string ConnectionString, DateTime Start, DateTime End, DarlingSpeedBudgetState State);

    [Fact]
    public async Task TheSteps_LeaveTheStoreAsTheServiceDoes_AggregatesCoverTheStart_ChunksAreCompressedByPolicy_NoRowInDefault()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "The cluster has no TimescaleDB.");

        /* The cluster's own value, read before the seed turns the setting on and put back below. */
        var priorLogging = await PriorLoggingAsync(BaseConnectionString!, ct);
        try
        {
            var fixture = await SeedAsync(scratch, ct);
            await using var connection = new NpgsqlConnection(fixture.ConnectionString);
            await connection.OpenAsync(ct);
            await ExecAsync(connection, "SET TIME ZONE 'UTC'", ct);

            await AssertEveryAggregateCoversTheStartAsync(connection, fixture, ct);
            await AssertChunksAreCompressedExactlyByPolicyAsync(connection, fixture, ct);
            await AssertDefaultPartitionsAreEmptyAsync(connection, ct);
            await AssertEveryClosedDayIsBuiltAsync(connection, fixture, ct);
            await AssertHourlyRollupsCoverEveryClosedHourAsync(connection, fixture, ct);
            await AssertQueryStoreComposeRollupHoldsEveryClosedHourAsync(connection, fixture, ct);
            await AssertQueryStoreEdgeMarginComesFromTheIntervalLengthAsync(connection, fixture, ct);
            await AssertPolicyJobsRanAndNoJobIsDueAsync(connection, fixture, ct);
            await AssertQueryStoreReadIndexesAreValidAsync(fixture, ct);
            await AssertEveryCollectionHasItsSummaryRowAsync(connection, ct);
            await AssertEveryPolicyJobHasASchedulerRunInItsHistoryAsync(connection, ct);
        }
        finally
        {
            await RestoreLoggingAsync(BaseConnectionString!, priorLogging);
        }
    }

    /// <summary>
    /// #11715: TimescaleDB keeps no job history for a <c>CALL run_job</c>, only for the scheduler's runs, so get_store_job_runs answered nothing on a store the
    /// seed ran its jobs on by <c>run_job</c>. Every policy job of the store schema has a finished, successful run in <c>job_history</c>.
    /// </summary>
    private static async Task AssertEveryPolicyJobHasASchedulerRunInItsHistoryAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var without = new List<string>();
        await using (var read = new NpgsqlCommand(
            @"SELECT j.proc_name || ' on ' || j.hypertable_name
              FROM timescaledb_information.jobs j
              WHERE j.proc_name LIKE 'policy\_%' AND j.hypertable_schema = 'collect' AND j.scheduled
                AND NOT EXISTS (SELECT 1 FROM timescaledb_information.job_history h WHERE h.job_id = j.job_id AND h.succeeded)", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                without.Add(reader.GetString(0));
            }
        }

        await using var logging = new NpgsqlCommand("SHOW timescaledb.enable_job_execution_logging", connection);
        var loggingValue = (string?)await logging.ExecuteScalarAsync(ct);
        await using var history = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.job_history", connection);
        var historyRows = (long)(await history.ExecuteScalarAsync(ct))!;
        Assert.True(without.Count == 0, $"{without.Count} policy jobs with no successful scheduler run in job_history (enable_job_execution_logging {loggingValue}, {historyRows} history rows): " + string.Join(", ", without));
    }

    /// <summary>
    /// #11715: the service builds the Query Store read indexes in the background 20 minutes after each start, and a store the first-call pass times is a
    /// settled one. Each of the eight exists and is valid (<c>pg_index.indisvalid</c>), so the pass does not time a store's first 20 minutes.
    /// </summary>
    private static async Task AssertQueryStoreReadIndexesAreValidAsync(Fixture fixture, CancellationToken ct)
    {
        var validity = await DarlingSpeedBudgetState.ReadQueryStoreIndexValidityAsync(fixture.ConnectionString, ct);
        Assert.Equal(8, validity.Count);
        var notValid = validity.Where(v => !v.Value).Select(v => v.Key).ToList();
        Assert.True(notValid.Count == 0, "Query Store read indexes missing or not valid after the seed: " + string.Join(", ", notValid));
    }

    /// <summary>
    /// #11775: the collector writes a summary row per (collection, database) beside every raw query_stats batch and a totals row beside every procedure_stats batch, and the
    /// duration trends read those in place of the raw rows. A store the seed leaves without them makes both trends read a day of raw rows, which a running service's store
    /// never has. Every raw collection has its row, and each table holds rows.
    /// </summary>
    private static async Task AssertEveryCollectionHasItsSummaryRowAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var (raw, summary) in new[] { ("collect.query_stats", "collect.query_stats_collection"), ("collect.procedure_stats", "collect.procedure_stats_totals") })
        {
            await using var read = new NpgsqlCommand(
                $@"SELECT (SELECT count(*) FROM {raw}),
                          (SELECT count(*) FROM {summary}),
                          (SELECT count(*) FROM (SELECT DISTINCT server_id, collection_time, database_name FROM {raw}) r
                           WHERE NOT EXISTS (SELECT 1 FROM {summary} s WHERE s.server_id = r.server_id AND s.collection_time = r.collection_time AND s.database_name IS NOT DISTINCT FROM r.database_name))", connection);
            await using var reader = await read.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            Assert.True(reader.GetInt64(0) > 0, $"{raw} holds no rows after the seed");
            Assert.True(reader.GetInt64(1) > 0, $"{summary} holds no rows after the seed");
            Assert.True(reader.GetInt64(2) == 0, $"{reader.GetInt64(2)} collections of {raw} have no row in {summary}");
        }
    }

    private static async Task<Fixture> SeedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var owner = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
        {
            SearchPath = PgSchemaGenerator.SearchPath,
            Pooling = false,
            CommandTimeout = 600,
        }.ConnectionString;

        /* The worker's own store-object convergence, in order: the hypertables, the continuous aggregates and every policy the service leaves. */
        await using var connection = new NpgsqlConnection(owner);
        await connection.OpenAsync(ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, NullLogger.Instance, ct), "TimescaleDB could not be enabled.");
        foreach (var step in DarlingWorker.StoreObjectConvergence)
        {
            await step.EnsureAsync(connection, NullLogger.Instance, ct);
        }

        var end = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Unspecified);
        end = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Unspecified);
        /* #11715: the live clock has a fraction of a second, so the fixture's end has one too. Every day bound the steps take is cut to the whole second, so the ledger
           still holds each raw collection (AssertBuildersCoverTheWindow compares each built hour's raw rows with the ledger). */
        end = end.AddMilliseconds(593);
        var start = end.AddDays(-FixtureDays);

        var tables = await SourceTablesAsync(connection, ct);
        var serverIds = await InsertServersAsync(connection, ct);

        var state = new DarlingSpeedBudgetState();
        await state.BeforeInsertsAsync(owner, start, end, ct);
        for (var day = 0; day < FixtureDays; day++)
        {
            var dayStart = start.AddDays(day);
            foreach (var table in tables)
            {
                await InsertDayAsync(connection, table, serverIds, dayStart, day, ct);
            }

            await InsertQueryStoreHealthCaptureAsync(connection, dayStart, day, ct);
            await state.AfterDayAsync(owner, dayStart, dayStart.AddDays(1), ct);
        }

        await state.FinishAsync(owner, end, ct);
        return new Fixture(owner, start, end, state);
    }

    /// <summary>The base tables the continuous aggregates read (a hierarchical one reads another aggregate, which is skipped), plus the tables the builders read.</summary>
    private static async Task<IReadOnlyList<string>> SourceTablesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var definitions = new List<string>();
        var caggs = new HashSet<string>(StringComparer.Ordinal);
        await using (var read = new NpgsqlCommand(
            "SELECT view_name, view_definition FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect'", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                caggs.Add(reader.GetString(0));
                definitions.Add(reader.GetString(1));
            }
        }

        var baseTables = new HashSet<string>(StringComparer.Ordinal);
        await using (var read = new NpgsqlCommand(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'collect' AND table_type = 'BASE TABLE'", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                baseTables.Add(reader.GetString(0));
            }
        }

        var found = definitions
            .SelectMany(d => SourceRelation().Matches(d).Select(m => m.Groups[1].Value))
            .Where(n => baseTables.Contains(n) && !caggs.Contains(n) && !n.EndsWith("_built", StringComparison.Ordinal))
            .ToHashSet(StringComparer.Ordinal);

        /* What the builders read, beside what the aggregates read: the Query Store wide and latest tables are the ones with a DEFAULT partition. */
        foreach (var extra in new[] { "query_stats", "procedure_stats", "query_store_interval_wide", "query_store_interval_latest" })
        {
            found.Add(extra);
        }

        return found.OrderBy(t => t, StringComparer.Ordinal).ToList();
    }

    /// <summary>
    /// One Query Store health capture at noon of the day for every database of every server the wide table holds so far, with no interval length, as
    /// the seeder's generic fill leaves it. The seed's day step sets the length (#11715).
    /// </summary>
    private static Task InsertQueryStoreHealthCaptureAsync(NpgsqlConnection connection, DateTime dayStart, int day, CancellationToken ct) =>
        ExecAsync(connection,
            $@"INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name)
               SELECT {day} * 1000000 + row_number() OVER (ORDER BY d.server_id, d.database_name), {Literal(dayStart.AddHours(12))}, d.server_id, 'fixture', d.database_name
               FROM (SELECT DISTINCT server_id, database_name FROM collect.query_store_interval_wide) AS d", ct);

    private static async Task<IReadOnlyList<int>> InsertServersAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await InsertRowsAsync(connection, "servers", new[] { 1, 2 }, "TIMESTAMP '2000-01-01'", "generate_series(1, 2) AS g", ct);

        var ids = new List<int>();
        await using var read = new NpgsqlCommand("SELECT server_id FROM collect.servers ORDER BY server_id", connection);
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            ids.Add(reader.GetInt32(0));
        }

        Assert.Equal(2, ids.Count);
        return ids;
    }

    private static Task InsertDayAsync(
        NpgsqlConnection connection, string table, IReadOnlyList<int> serverIds, DateTime dayStart, int day, CancellationToken ct)
    {
        var first = day * RowsPerDayPerTable;
        return InsertRowsAsync(
            connection, table, serverIds,
            $"{Literal(dayStart)} + (g - {first}) * INTERVAL '15 minutes'",
            $"generate_series({first}, {first + RowsPerDayPerTable - 1}) AS g", ct);
    }

    private static string Literal(DateTime value) =>
        "TIMESTAMP '" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>
    /// One INSERT ... SELECT that fills every NOT NULL column without a default from its type, so the fixture needs no per-table column list: a
    /// table a later migration adds is covered with no edit. Times step from the series, servers alternate, text and numbers are the series value.
    /// </summary>
    private static async Task InsertRowsAsync(
        NpgsqlConnection connection, string table, IReadOnlyList<int> serverIds, string timeExpression, string series, CancellationToken ct)
    {
        var columns = new List<(string Name, string Type, string UdtName)>();
        await using (var read = new NpgsqlCommand(
            @"SELECT column_name, data_type, udt_name FROM information_schema.columns
              WHERE table_schema = 'collect' AND table_name = $1 AND column_default IS NULL AND is_generated = 'NEVER' AND is_identity = 'NO'
                AND (is_nullable = 'NO' OR column_name IN ('server_id', 'collection_time'))
              ORDER BY ordinal_position", connection))
        {
            read.Parameters.AddWithValue(table);
            await using var reader = await read.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                columns.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
            }
        }

        var servers = string.Join(",", serverIds);
        var values = columns.Select(c => c.Name switch
        {
            "server_id" => $"(ARRAY[{servers}])[1 + g % {serverIds.Count}]",
            "is_enabled" => "true",
            _ => c.Type switch
            {
                "integer" or "bigint" or "smallint" or "numeric" or "real" or "double precision" => "g",
                "text" or "character varying" or "character" or "name" => "'v' || g",
                "boolean" => "false",
                "timestamp without time zone" => timeExpression,
                "timestamp with time zone" => $"({timeExpression})::timestamptz",
                "date" => $"({timeExpression})::date",
                "bytea" => "decode(lpad(to_hex(g), 8, '0'), 'hex')",
                "uuid" => "md5(g::text)::uuid",
                "json" or "jsonb" => "'{}'",
                "ARRAY" => $"'{{}}'::{c.UdtName}",
                _ => throw new InvalidOperationException($"No fixture value for collect.{table}.{c.Name} of type {c.Type}."),
            },
        }).ToList();

        var sql = columns.Count == 0
            ? $"INSERT INTO collect.{table} DEFAULT VALUES"
            : $"INSERT INTO collect.{table} ({string.Join(", ", columns.Select(c => "\"" + c.Name + "\""))}) SELECT {string.Join(", ", values)} FROM {series}";
        await ExecAsync(connection, sql, ct);
    }

    private const string LoggingSetting = "timescaledb.enable_job_execution_logging";

    /// <summary>The value postgresql.auto.conf holds for the logging setting, or null when it holds none (the cluster runs on the default).</summary>
    private static async Task<string?> PriorLoggingAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            "SELECT f.setting FROM pg_catalog.pg_file_settings AS f WHERE f.name = @name AND f.sourcefile LIKE '%postgresql.auto.conf' ORDER BY f.seqno DESC LIMIT 1",
            connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue("name", LoggingSetting);
        return await command.ExecuteScalarAsync(ct) as string;
    }

    /// <summary>Puts the logging setting back as <see cref="PriorLoggingAsync"/> found it: the same value, or no postgresql.auto.conf entry at all. It opens its own
    /// connection and ignores the test's cancellation, so a test that failed still leaves the cluster as it found it.</summary>
    private static async Task RestoreLoggingAsync(string connectionString, string? prior)
    {
        await using var fresh = new NpgsqlConnection(connectionString);
        await fresh.OpenAsync(CancellationToken.None);
        var sql = prior is null
            ? $"ALTER SYSTEM RESET {LoggingSetting}"
            : $"ALTER SYSTEM SET {LoggingSetting} = '{prior.Replace("'", "''", StringComparison.Ordinal)}'";
        await ExecAsync(fresh, sql, CancellationToken.None);
        await ExecAsync(fresh, "SELECT pg_reload_conf()", CancellationToken.None);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Every aggregate that holds rows holds them from the fixture's start, and enough hold rows for the check to mean something.</summary>
    private static async Task AssertEveryAggregateCoversTheStartAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        var views = new List<(string Schema, string Name, string View)>();
        await using (var read = new NpgsqlCommand(
            @"SELECT materialization_hypertable_schema, materialization_hypertable_name, view_name FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect'",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                views.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
            }
        }

        var withJob = new HashSet<string>(StringComparer.Ordinal);
        await using (var jobs = new NpgsqlCommand(
            "SELECT hypertable_name FROM timescaledb_information.jobs WHERE proc_name = 'policy_refresh_continuous_aggregate'", connection))
        await using (var jobReader = await jobs.ExecuteReaderAsync(ct))
        {
            while (await jobReader.ReadAsync(ct))
            {
                withJob.Add(jobReader.GetString(0));
            }
        }

        var late = new List<string>();
        var empty = new List<string>();
        var withRows = 0;
        foreach (var (schema, name, view) in views)
        {
            string column;
            await using (var dimension = new NpgsqlCommand(
                "SELECT column_name FROM timescaledb_information.dimensions WHERE hypertable_schema = $1 AND hypertable_name = $2 AND dimension_number = 1", connection))
            {
                dimension.Parameters.AddWithValue(schema);
                dimension.Parameters.AddWithValue(name);
                column = (string)(await dimension.ExecuteScalarAsync(ct))!;
            }

            await using var min = new NpgsqlCommand($"SELECT min(\"{column}\") FROM \"{schema}\".\"{name}\"", connection);
            var first = await min.ExecuteScalarAsync(ct);
            if (first is not DateTime && withJob.Contains(view))
            {
                /* A refreshed aggregate whose view shows rows (the real-time tail) while nothing is materialized was never refreshed over the fixture. */
                await using var shown = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM collect.\"{view}\")", connection) { CommandTimeout = 600 };
                if ((bool)(await shown.ExecuteScalarAsync(ct))!)
                {
                    empty.Add(view);
                }
            }

            if (first is DateTime bucket)
            {
                withRows++;
                if (bucket > fixture.Start)
                {
                    late.Add($"{view} starts {bucket:u}");
                }
            }
        }

        Assert.True(late.Count == 0, "Aggregates that start after the fixture's start " + fixture.Start.ToString("u", CultureInfo.InvariantCulture) + ": " + string.Join("; ", late));
        Assert.True(empty.Count == 0, "Refreshed aggregates that show rows but hold none materialized: " + string.Join(", ", empty));
        Assert.True(withRows >= withJob.Count / 2, $"Only {withRows} aggregates hold rows against {withJob.Count} refresh jobs: the refresh did not run.");
    }

    /// <summary>No compressed chunk is newer than its policy's compress_after, no uncompressed one is older, and some are compressed.
    /// The policy job runs on the store's own clock, so a chunk that comes of age after the seed's end can be compressed already.</summary>
    private static async Task AssertChunksAreCompressedExactlyByPolicyAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $@"SELECT count(*) FILTER (WHERE c.is_compressed AND c.range_end > cut.latest),
                      count(*) FILTER (WHERE NOT c.is_compressed AND c.range_end <= cut.at),
                      count(*) FILTER (WHERE c.is_compressed),
                      COALESCE(string_agg(DISTINCT c.hypertable_name, ',') FILTER (WHERE NOT c.is_compressed AND c.range_end <= cut.at), '')
               FROM timescaledb_information.jobs j
               LEFT JOIN timescaledb_information.continuous_aggregates ca ON ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name
               JOIN timescaledb_information.chunks c
                 ON c.hypertable_schema = COALESCE(ca.materialization_hypertable_schema, j.hypertable_schema)
                AND c.hypertable_name = COALESCE(ca.materialization_hypertable_name, j.hypertable_name)
               CROSS JOIN LATERAL (SELECT ({Literal(fixture.End)} - (j.config->>'compress_after')::interval)::timestamptz AS at,
                                          (GREATEST({Literal(fixture.End)}::timestamptz, now()) - (j.config->>'compress_after')::interval)::timestamptz AS latest) AS cut
               WHERE j.proc_name = 'policy_compression'", connection);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        var tooNew = reader.GetInt64(0);
        var tooOld = reader.GetInt64(1);
        var compressed = reader.GetInt64(2);
        var leftOver = reader.GetString(3);

        Assert.True(tooNew == 0, $"{tooNew} compressed chunks are newer than their policy's compress_after.");
        Assert.True(tooOld == 0, $"{tooOld} chunks older than their policy's compress_after are not compressed: {leftOver}");
        Assert.True(compressed > 0, "No chunk is compressed.");
    }

    /// <summary>The seeded rows are in the day partitions, and the DEFAULT of each partitioned collect table holds none.</summary>
    private static async Task AssertDefaultPartitionsAreEmptyAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var defaults = new List<string>();
        await using (var read = new NpgsqlCommand(
            @"SELECT format('%I.%I', n.nspname, c.relname)
              FROM pg_inherits i
              JOIN pg_class c ON c.oid = i.inhrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
              JOIN pg_class p ON p.oid = i.inhparent
              WHERE n.nspname = 'collect' AND p.relkind = 'p' AND pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT'", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                defaults.Add(reader.GetString(0));
            }
        }

        Assert.NotEmpty(defaults);
        foreach (var partition in defaults)
        {
            await using var count = new NpgsqlCommand($"SELECT count(*) FROM {partition}", connection);
            Assert.True((long)(await count.ExecuteScalarAsync(ct))! == 0, $"{partition} holds rows.");
        }

        await using var seeded = new NpgsqlCommand("SELECT count(*) FROM collect.query_store_interval_wide", connection);
        Assert.True((long)(await seeded.ExecuteScalarAsync(ct))! > 0, "The wide table holds no seeded row, so an empty DEFAULT proves nothing.");
    }

    /// <summary>
    /// The builders ran at the seed's end: the Query Store closed-day rollup has stamped each of the last three closed days (it decides which older
    /// days are due from the retention and the raw it holds, so only the days next to the end are a fixed expectation), and the compose rollup
    /// has built hours.
    /// </summary>
    private static async Task AssertEveryClosedDayIsBuiltAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        /* #11715: the stamp a day gets here is the clutter day fold's (QueryStoreClutterDayFold.PlanSql). It takes a day once its 24 hours are built:
           the hours run from the first whole hour inside raw's retention (QueryStoreClutterHourly.PlanSql: the hour after the end less the days raw keeps, four on a hypertable raw)
           through the last hour QueryStoreClutterHourly.Grace has passed, on the clock the seed hands every builder (fixture.End). So the newest day
           is the one before the end less the grace (the day before the end's date, except when the seed ends at 00:00, as a run pinned to 00:30 UTC
           does, and that day is still in its grace), and the oldest is the first whole day after the retention edge. The edge is a fixed expectation
           of the clock only for the days next to the end: three days back from the newest, fewer when the edge cuts them. */
        var none = Array.Empty<ScheduleOverride>();
        var newestClosed = (fixture.End - QueryStoreClutterHourly.Grace).Date.AddDays(-1);
        var rawDays = await QueryStoreClutterHourly.RawHeldDaysAsync(connection, DarlingRetention.QueryStoreStatsPurgeRetentionDays(none), ct) ?? DarlingRetention.QueryStoreStatsPurgeRetentionDays(none);
        var oldestWhole = QueryStoreClosedDayRollup.FirstWholeDay(fixture.End.AddHours(1), rawDays).ToDateTime(TimeOnly.MinValue);
        var missing = new List<string>();
        var expected = 0;
        for (var back = 0; back < 3 && newestClosed.AddDays(-back) >= oldestWhole; back++)
        {
            expected++;
            var day = newestClosed.AddDays(-back);
            await using var read = new NpgsqlCommand("SELECT count(*) FROM collect.query_store_clutter_day_built WHERE day_utc = $1", connection);
            read.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Date, day);
            if ((long)(await read.ExecuteScalarAsync(ct))! == 0)
            {
                missing.Add(day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
            }
        }

        Assert.True(expected >= 2, $"Only {expected} closed days inside the retention at {fixture.End:yyyy-MM-dd HH:mm}, so the check proves little.");
        Assert.True(missing.Count == 0, "Closed days the Query Store closed-day rollup did not stamp: " + string.Join(", ", missing)
            + $" (seed end {fixture.End:yyyy-MM-dd HH:mm}, raw retention {rawDays} days, expected {oldestWhole:yyyy-MM-dd} through {newestClosed:yyyy-MM-dd})");

        await using var compose = new NpgsqlCommand("SELECT count(*) FROM collect.query_store_compose_stamp_built", connection);
        Assert.True((long)(await compose.ExecuteScalarAsync(ct))! > 0, "The compose rollup built no hour.");

        foreach (var (name, ticks) in fixture.State.BuilderTicks)
        {
            Assert.True(ticks >= 1, $"{name} did not run.");
        }

        Assert.True(fixture.State.BuilderTicks.Count >= 10, $"Only {fixture.State.BuilderTicks.Count} builders ran.");
    }

    /// <summary>
    /// #11715: the compose rollup holds every closed hour the service would build, comparison rows included. <see cref="QueryStoreComposeStamp.MaxBuildsPerTick"/>
    /// caps a tick's plan and Deferred counts only the planned hours, so a builder loop that stopped when Deferred read 0 left all but one tick's hours
    /// unbuilt, and the comparison reads took their slow paths. A plan made after the finish is empty, and more hours are built than one tick takes.
    /// </summary>
    private static async Task AssertQueryStoreComposeRollupHoldsEveryClosedHourAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        var plan = await QueryStoreComposeStamp.PlanAsync(connection, fixture.End, DarlingRetention.QueryStoreIntervalWideRetentionDays, ct);
        var left = plan.Builds.Concat(plan.ExtraBacklog ?? []).Select(b => b.Hour.ToString("yyyy-MM-dd HH", CultureInfo.InvariantCulture)).Distinct().ToList();
        Assert.True(left.Count == 0, $"{left.Count} hours the compose rollup would still build after the finish (first {left.FirstOrDefault()}), {fixture.State.BuilderTicks["query_store_compose_stamp"]} ticks ran.");

        await using var read = new NpgsqlCommand(
            @"SELECT count(DISTINCT hour), count(*) FILTER (WHERE built_seq IS NOT DISTINCT FROM late_seq AND cmp_built_seq IS DISTINCT FROM late_seq)
              FROM collect.query_store_compose_stamp_built", connection);
        await using var reader = await read.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        Assert.True(reader.GetInt64(0) > QueryStoreComposeStamp.MaxBuildsPerTick, $"Only {reader.GetInt64(0)} hours built, so the check proves nothing about the plan's cap.");
        Assert.True(reader.GetInt64(1) == 0, $"{reader.GetInt64(1)} built (hour, server) pairs have their rollup rows built and trail the late sequence in the comparison table.");
    }

    /// <summary>
    /// #11715: a read's edge margin comes from the Query Store interval length of the server's health captures, and falls back to the 26 hour
    /// purge margin when a database has none. The seed gives every capture a 60 minute length, so the margin is the one a 60 minute server's read takes.
    /// </summary>
    private static async Task AssertQueryStoreEdgeMarginComesFromTheIntervalLengthAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        var serverIds = new List<int>();
        await using (var read = new NpgsqlCommand("SELECT DISTINCT server_id FROM collect.query_store_interval_wide ORDER BY server_id", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                serverIds.Add(reader.GetInt32(0));
            }
        }

        Assert.NotEmpty(serverIds);
        var expected = QueryStoreIntervalWide.EdgeMarginFor(TimeSpan.FromMinutes(DarlingSpeedBudgetState.QueryStoreIntervalLengthMinutes));
        Assert.True(expected < QueryStoreIntervalWide.PurgeEdgeMargin, "The margin of a 60 minute interval is not under the purge margin, so the check proves nothing.");
        foreach (var serverId in serverIds)
        {
            var (margin, _) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(connection, serverId, fixture.End.AddDays(-1), fixture.End, 120, ct);
            Assert.True(margin == expected, $"Server {serverId}'s edge margin is {margin.TotalMinutes:0} minutes, not the {expected.TotalMinutes:0} of a 60 minute interval.");
        }
    }

    /// <summary>
    /// #11715 (F11): the host hourly rollup and the heatmap table, which the 24 hour top-queries read and the heatmap read take their closed hours from. A
    /// store that collected for the whole window has a ledger from the window's start, so both builders build every closed hour of it: from the later of the
    /// window's first whole hour and the first whole hour inside raw's retention, to the last hour the grace has passed. The V164 rung puts the ledger's
    /// <c>counted_since</c> after the store's creation, so a seed that left it there had both tables empty and every budget call read raw.
    /// </summary>
    private static async Task AssertHourlyRollupsCoverEveryClosedHourAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        var none = Array.Empty<ScheduleOverride>();
        var statsDays = DarlingRetention.EffectivePurgeRetentionDays("query_stats", StoreConfigProvider.ResolveFleetRetentionDays("query_stats", none));

        /* On a hypertable raw the rollup is kept for the days raw is (four), not the collector's retention: the hours older than that are the hourly aggregate's. */
        var horizonDays = await QueryStatsHostHourly.HorizonDaysAsync(connection, statsDays, ct);
        var first = fixture.Start;
        var insideRetention = new DateTime(fixture.End.Year, fixture.End.Month, fixture.End.Day, fixture.End.Hour, 0, 0).AddDays(-horizonDays).AddHours(1);
        if (insideRetention > first)
        {
            first = insideRetention;
        }

        var expected = new List<DateTime>();
        for (var hour = first; hour.AddHours(1) + QueryStatsHostHourly.Grace <= fixture.End; hour = hour.AddHours(1))
        {
            expected.Add(hour);
        }

        Assert.True(expected.Count >= 24, $"Only {expected.Count} closed hours expected from {first:yyyy-MM-dd HH:mm} to {fixture.End:yyyy-MM-dd HH:mm}, so the check proves little.");

        await using var ledger = new NpgsqlCommand($"SELECT count(*), coalesce(sum(n), 0) FROM {QueryStatsHourLedger.LedgerTable}", connection);
        await using (var ledgerReader = await ledger.ExecuteReaderAsync(ct))
        {
            await ledgerReader.ReadAsync(ct);
            Assert.True(ledgerReader.GetInt64(0) >= expected.Count, $"The query_stats hour ledger holds {ledgerReader.GetInt64(0)} rows ({ledgerReader.GetInt64(1)} counted) for {expected.Count} closed hours.");
        }

        foreach (var (table, built) in new[] { ("query_stats_host_hourly", QueryStatsHostHourly.BuiltTable), ("query_heatmap_hourly", QueryHeatmapHourly.BuiltTable) })
        {
            /* Every enabled server has a built row for every closed hour (a server with no raw rows in one gets a row of zero), and each build counted what the ledger holds. */
            var builtHours = new Dictionary<int, HashSet<DateTime>>();
            var mismatched = 0L;
            await using (var read = new NpgsqlCommand($"SELECT server_id, bucket, raw_rows <> ledger_rows FROM {built}", connection))
            await using (var reader = await read.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    if (!builtHours.TryGetValue(reader.GetInt32(0), out var hours))
                    {
                        builtHours[reader.GetInt32(0)] = hours = [];
                    }

                    hours.Add(reader.GetDateTime(1));
                    mismatched += reader.GetBoolean(2) ? 1 : 0;
                }
            }

            await using var servers = new NpgsqlCommand("SELECT server_id FROM collect.servers WHERE is_enabled ORDER BY server_id", connection);
            var enabled = new List<int>();
            await using (var serverReader = await servers.ExecuteReaderAsync(ct))
            {
                while (await serverReader.ReadAsync(ct))
                {
                    enabled.Add(serverReader.GetInt32(0));
                }
            }

            Assert.True(enabled.Count > 0, "The fixture has no enabled server.");
            foreach (var server in enabled)
            {
                var have = builtHours.TryGetValue(server, out var hours) ? hours : new HashSet<DateTime>();
                var missing = expected.Where(h => !have.Contains(h)).ToList();
                if (missing.Count > 0)
                {
                    Assert.Fail($"{table} has no built row for server {server} in {missing.Count} of {expected.Count} closed hours (first {missing[0]:yyyy-MM-dd HH:mm}), {have.Count} hours built: the ledger did not cover the window.");
                }
            }

            Assert.True(mismatched == 0, $"{mismatched} built hours of {table} counted a different number of raw rows than the ledger holds.");
        }
    }

    /// <summary>
    /// #11715: after the finish every policy job of the store has a successful run (so no long job is left for the first restart to run inside a
    /// timed call), and no scheduled job is due within the hour (a restart finds none). Jobs stay scheduled: the store's job-state reads need them.
    /// </summary>
    private static async Task AssertPolicyJobsRanAndNoJobIsDueAsync(NpgsqlConnection connection, Fixture fixture, CancellationToken ct)
    {
        var neverRan = new List<string>();
        var due = new List<string>();
        var scheduled = 0;
        await using (var read = new NpgsqlCommand(
            @"SELECT j.job_id, j.proc_name, coalesce(j.hypertable_name, ''), j.scheduled, j.next_start < now() + interval '1 hour',
                     s.last_successful_finish IS NOT NULL
              FROM timescaledb_information.jobs j
              LEFT JOIN timescaledb_information.job_stats s ON s.job_id = j.job_id",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var label = $"{reader.GetString(1)} on {reader.GetString(2)} ({reader.GetInt32(0)})";
                /* #4299: the three raw retention jobs are never on the scheduler. The service's own purge drops their chunks (SettleRawRetentionAsync runs it), so they have no
                   successful run in a real store either. */
                var neverScheduledRaw = reader.GetString(1) == "policy_retention" && TimescaleSupport.RawRelations.Contains(reader.GetString(2));
                if (reader.GetString(1).StartsWith("policy_", StringComparison.Ordinal) && reader.GetString(2).Length > 0 && !reader.GetBoolean(5) && !neverScheduledRaw)
                {
                    neverRan.Add(label);
                }

                if (reader.GetBoolean(3))
                {
                    scheduled++;
                    if (!reader.IsDBNull(4) && reader.GetBoolean(4))
                    {
                        due.Add(label);
                    }
                }
            }
        }

        Assert.True(neverRan.Count == 0, "Policy jobs with no successful run: " + string.Join(", ", neverRan));
        Assert.True(due.Count == 0, "Scheduled jobs due within the hour: " + string.Join(", ", due));
        Assert.True(scheduled > 0, "No job is scheduled: the store's job-state reads would see none.");
        Assert.True(fixture.State.Timings.ContainsKey("policy_jobs_run"), "The finish did not record the time the policy jobs took.");

        /* #11715: the scheduler's runs are waited for together. Measured on the fixture the whole step takes about 6 s, one scheduler pickup. Waiting for each job's
           run on its own took a pickup per job (613 s at scale 0.01 for the store's jobs), so a bound far under the sum of the pickups catches it. */
        var took = fixture.State.Timings["policy_jobs_run"];
        Assert.True(took < TimeSpan.FromSeconds(30), "The policy jobs took " + took.TotalSeconds.ToString("0.0", CultureInfo.InvariantCulture) + " s: the scheduler's runs were not waited for together. " + string.Join(", ", fixture.State.Timings.Select(t => t.Key + " " + t.Value.TotalSeconds.ToString("0.0", CultureInfo.InvariantCulture))));
    }
}
