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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11885: a statement that fails with SQLSTATE class XX makes Npgsql close the connection, and the continuous aggregate sweep went on
/// with the closed connection, so every view after the failed one stayed missing until the next start. The sweep reopens the
/// connection and tries a class XX failure once more. A <c>to_regclass</c> in the test's own scratch database, ahead of the system one on the
/// search path, fails the sweep's "does this baseline exist" read for one view with an XX error, either the first time only or every
/// time. (Event triggers do not see a continuous aggregate's CREATE or its indexes, so they cannot fail those steps.)
/// </summary>
/* #1776 own-store, like FrozenRollupLiveTests: ScratchPostgres gives this class its own database, so it is not [Collection("live-postgres")]. */
public sealed class RollupCreateRetryLiveTests
{
    /// <summary>A raw-sourced baseline that nothing is built on, so a view that stays missing takes no other view down with it.</summary>
    private const string BrokenView = TimescaleSupport.BlockedProcessBaselineView;

    [Fact]
    public Task AClassXxFailureOnOneCreate_IsRetriedOnAReopenedConnection_AndEveryViewExists()
        => RunAsync(failures: 1, async (connection, logger, ready, ct) =>
        {
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Empty(await MissingAsync(connection, ct));
            Assert.Equal(AllViews().Count, ready);
            Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));
            Assert.Contains(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal)
                && line.Contains(BrokenView, StringComparison.Ordinal) && line.Contains("second", StringComparison.Ordinal));
        });

    [Fact]
    public Task AClassXxFailureOnEveryTry_LeavesThatViewMissingWithItsWarning_AndTheLaterViewsExist()
        => RunAsync(failures: 1_000_000, async (connection, logger, ready, ct) =>
        {
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(new[] { BrokenView }, await MissingAsync(connection, ct));
            Assert.Equal(AllViews().Count - 1, ready);
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
            Assert.Contains(logger.Lines, line => line.StartsWith("Warning:", StringComparison.Ordinal)
                && line.Contains(BrokenView, StringComparison.Ordinal));
            Assert.DoesNotContain(logger.Lines, line => line.Contains("Connection is not open", StringComparison.Ordinal));
        });

    /// <summary>The refill marker and the Blocking baseline's floor are written in steps that hide their own failure. One that closes the
    /// connection must not cost the view its refresh policy, so every view still counts as ready.</summary>
    [Fact]
    public Task AClassXxFailureInAStepThatHidesIt_StillAttachesEveryPolicy()
        => RunAsync(failures: 0, async (connection, logger, ready, ct) =>
        {
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Empty(await MissingAsync(connection, ct));
            Assert.Equal(AllViews().Count, ready);
            var warnings = logger.Lines.Where(line => line.StartsWith("Warning:", StringComparison.Ordinal)).ToList();
            Assert.Equal(2, warnings.Count);
            Assert.Contains(warnings, line => line.Contains("refill marker for " + CpuHourlyRollup.SqlServerView, StringComparison.Ordinal));
            Assert.Contains(warnings, line => line.Contains("where the " + BrokenView + " supply begins", StringComparison.Ordinal));
        },
        "INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) "
            + "VALUES (1, (now() AT TIME ZONE 'UTC') - interval '1 day', 7, 'srv-7', (now() AT TIME ZONE 'UTC') - interval '1 day', 10, 0)",
        "INSERT INTO collect.blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms) "
            + "VALUES (1, (now() AT TIME ZONE 'UTC') - interval '1 day', 7, 'srv-7', (now() AT TIME ZONE 'UTC') - interval '1 day', 'db', 51, 52, 10)",
        "CREATE FUNCTION public.inject_11885_marker() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'marker write fails' USING ERRCODE = 'XX000'; END $$",
        "CREATE TRIGGER inject_11885_marker BEFORE INSERT ON collect.collector_state FOR EACH ROW WHEN (NEW.collector_name = 'rebuilt_rollup_refill') EXECUTE FUNCTION public.inject_11885_marker()",
        "CREATE FUNCTION public.inject_11885_floor() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN IF current_query() LIKE 'COMMENT ON VIEW collect." + BrokenView + " %' THEN RAISE EXCEPTION 'floor write fails' USING ERRCODE = 'XX000'; END IF; END $$",
        "CREATE EVENT TRIGGER inject_11885_floor ON ddl_command_start WHEN TAG IN ('COMMENT') EXECUTE FUNCTION public.inject_11885_floor()");

    private static List<string> AllViews()
        => TimescaleSupport.HourlyAggregates.Select(a => a.View)
            .Concat(TimescaleSupport.DailyAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.BaselineAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.OffGridAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.FrozenRollupAggregates.Select(a => a.View))
            .ToList();

    private static async Task<string[]> MissingAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            "SELECT v FROM unnest($1::text[]) AS v WHERE to_regclass('collect.' || v) IS NULL ORDER BY v", connection);
        read.Parameters.AddWithValue(AllViews().ToArray());
        var missing = new List<string>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            missing.Add(reader.GetString(0));
        }

        return missing.ToArray();
    }

    /// <summary>
    /// Builds a scratch store with TimescaleDB, installs a <c>to_regclass</c> that fails the existence read of <see cref="BrokenView"/> with an XX error
    /// for the first <paramref name="failures"/> tries (a sequence counts them, because a counter row would roll back with the failed
    /// statement), runs <paramref name="setup"/> and the sweep, and hands the result to <paramref name="assert"/>.
    /// </summary>
    private static async Task RunAsync(int failures, Func<NpgsqlConnection, CapturingTestLogger, int, CancellationToken, Task> assert, params string[] setup)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live rollup create retry test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live rollup create retry test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        foreach (var sql in new[]
        {
            /* The migrations leave this view in place, and the sweep reads "does it exist" only to decide whether it is creating it. */
            "DROP MATERIALIZED VIEW IF EXISTS collect." + BrokenView,
            "CREATE SEQUENCE public.inject_11885_seq",
            @"CREATE FUNCTION public.to_regclass(text) RETURNS regclass LANGUAGE plpgsql AS $$
BEGIN
    IF current_query() LIKE 'SELECT to_regclass(%' AND $1 = 'collect.' || '" + BrokenView + @"' THEN
        IF nextval('public.inject_11885_seq') <= " + failures + @" THEN
            RAISE EXCEPTION 'more than one invalidation threshold watermark found' USING ERRCODE = 'XX000';
        END IF;
    END IF;
    RETURN pg_catalog.to_regclass($1);
END $$",
            "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET search_path = public, pg_catalog', current_database()); END $$",
            "SET search_path = public, pg_catalog",
        }.Concat(setup))
        {
            await using var create = new NpgsqlCommand(sql, connection);
            await create.ExecuteNonQueryAsync(ct);
        }

        /* A connection the sweep reopens may lease an idle pooled backend that started before the database default above, so the idle ones go. */
        NpgsqlConnection.ClearPool(connection);

        var logger = new CapturingTestLogger();
        var ready = await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, logger, ct);

        await assert(connection, logger, ready, ct);
    }
}
