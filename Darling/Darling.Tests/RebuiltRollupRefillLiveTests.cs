/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10320: the Query Store interval hourly is dropped while raw <c>query_store_stats</c> holds ten days of rows, and the ensure sweep
/// rebuilds it and every rollup on it WITH NO DATA. The housekeeping pass's refill (<see cref="TimescaleSupport.RefillRebuiltRollupsAsync"/>)
/// then has to bring every day raw holds back into the hourly and into each rollup on it, with no operator verb and no hand refresh.
///
/// <para>A real migrated store with its real continuous aggregates. The background workers are stopped, so no refresh policy runs: every
/// bucket the rebuilt rollups hold after the passes came from the refill.</para>
///
/// <para><b>#1776 own-store</b>: deliberately NOT <c>[Collection("live-postgres")]</c>. Goes through
/// <see cref="ScratchPostgres.CreateAsync"/> and never touches the shared database's tables.</para>
/// </summary>
public sealed class RebuiltRollupRefillLiveTests
{
    private const string Raw = "query_store_stats";

    private const string Dropped = TimescaleSupport.QueryStoreStatsIntervalHourlyView;

    private const int SetupTimeoutSeconds = 120;

    /// <summary>One raw row an hour, this many hours back.</summary>
    private const int RawHours = 10 * 24;

    /// <summary>Passes the refill may take before the test calls it stuck: ten days of the hourly and of each rollup on it, at the
    /// product's slices per pass, need well under this.</summary>
    private const int MaxPasses = 40;

    [Fact]
    public async Task DroppedIntervalHourly_TheSweepRebuilds_ThePassesRefillEveryDayRawHolds()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var marked = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default);
            Assert.True(marked.SetEquals(RebuiltChain()),
                $"the sweep must mark the dropped hourly and every rollup on it; marked [{string.Join(", ", marked.OrderBy(v => v))}], expected [{string.Join(", ", RebuiltChain().OrderBy(v => v))}]");

            var passes = await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            Assert.True(passes <= MaxPasses, $"the refill must finish within {MaxPasses} passes");

            await AssertEveryRawDayHeldAsync(connection, now);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    [Fact]
    public async Task ARefillCutOffAfterOneSlice_ResumesOnTheNextPass_AndFinishes()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            /* A pass whose slice cap is one: it refreshes the top slice of the hourly and leaves every marker. */
            var first = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, maxSlices: 1, default);
            Assert.Equal(1, first.SlicesRun);
            Assert.Equal(0, first.Completed);
            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                "a pass cut at its slice cap must leave every marker");

            /* A pass cut by its budget right after its first slice: the hook cancels the pass's token. */
            using (var budget = new CancellationTokenSource())
            {
                var slices = 0;
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, budget.Token,
                    afterSlice: (_, _, _) =>
                    {
                        slices++;
                        budget.Cancel();
                    }));
                Assert.Equal(1, slices);
            }

            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                "a pass cut by its budget must leave every marker");

            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            await AssertEveryRawDayHeldAsync(connection, now);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    [Fact]
    public async Task ARebuildOverAnEmptyRaw_WritesNoMarker()
    {
        await RunAsync(async (connection, _) =>
        {
            await DropAndSweepAsync(connection);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    [Fact]
    public async Task AfterTheOperatorVerbRefilled_TheNextPass_RunsNoSlice_AndClearsTheMarkers()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var configPath = Path.Combine(Path.GetTempPath(), $"darling-10320-{Guid.NewGuid():N}.json");
            await File.WriteAllTextAsync(
                configPath,
                $$"""{"postgres":{"managed":false,"connectionString":{{System.Text.Json.JsonSerializer.Serialize(connectionString)}}},"servers":[]}""");
            try
            {
                var output = new StringWriter();
                var error = new StringWriter();
                var exit = await DarlingCliCommands.BackfillRollupsAsync(configPath, dryRun: false, output, error, default, freeSpaceBytes: 200L * 1024 * 1024 * 1024);
                Assert.True(exit == 0, $"the verb reported failure.\nSTDOUT:\n{output}\nSTDERR:\n{error}");
            }
            finally
            {
                if (File.Exists(configPath))
                {
                    File.Delete(configPath);
                }
            }

            var slices = new List<string>();
            var pass = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, default,
                afterSlice: (view, from, to) => slices.Add($"{view} [{from:O}, {to:O})"));
            Assert.True(slices.Count == 0, $"the refill must refresh nothing the verb already filled; it ran {string.Join("; ", slices)}");
            Assert.Equal(RebuiltChain().Count, pass.Completed);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            await AssertEveryRawDayHeldAsync(connection, now);
        });
    }

    /// <summary>The dropped hourly and every backfill target whose source chain reaches it.</summary>
    private static HashSet<string> RebuiltChain()
    {
        var chain = new HashSet<string>(StringComparer.Ordinal) { Dropped };
        foreach (var target in RollupBackfill.Targets)
        {
            var source = target.Source;
            for (var hop = 0; hop < TimescaleSupport.RollupViews.Length; hop++)
            {
                if (chain.Contains(source))
                {
                    chain.Add(target.View);
                    break;
                }

                var current = source;
                var parent = Array.FindIndex(TimescaleSupport.RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
                if (parent < 0)
                {
                    break;
                }

                source = TimescaleSupport.RollupViews[parent].Source;
            }
        }

        return chain;
    }

    /// <summary>Only the refill, pass after pass, until no marker is left. Returns the passes it took.</summary>
    private static async Task<int> RunPassesAsync(NpgsqlConnection connection, int slicesPerPass)
    {
        for (var pass = 1; pass <= MaxPasses; pass++)
        {
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, slicesPerPass, default);
            Assert.Equal(0, summary.Failures);
            if (summary.MarkersLeft == 0)
            {
                return pass;
            }
        }

        Assert.Fail($"the refill still had markers after {MaxPasses} passes: {string.Join(", ", await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default))}");
        return MaxPasses;
    }

    /// <summary>Every day raw holds before today's (the open day is the refresh policy's) is held by the rebuilt hourly and by
    /// each rollup on it.</summary>
    private static async Task AssertEveryRawDayHeldAsync(NpgsqlConnection connection, DateTime now)
    {
        var today = now.Date;
        var rawDays = (await DaysAsync(connection, Raw, "collection_time")).Where(d => d < today).ToHashSet();
        Assert.True(rawDays.Count >= 9, $"raw must hold at least nine whole days before today; it holds {rawDays.Count}");

        foreach (var view in RebuiltChain().OrderBy(v => v, StringComparer.Ordinal))
        {
            var held = (await DaysAsync(connection, view, "bucket")).ToHashSet();
            var missing = rawDays.Where(d => !held.Contains(d)).OrderBy(d => d).ToList();
            Assert.True(missing.Count == 0,
                $"{view} must hold every day raw holds; it misses {missing.Count} of {rawDays.Count}: {string.Join(", ", missing.Select(d => d.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)))}");
        }
    }

    private static async Task<List<DateTime>> DaysAsync(NpgsqlConnection connection, string relation, string column)
    {
        var days = new List<DateTime>();
        await using var read = new NpgsqlCommand($"SELECT DISTINCT date_trunc('day', {column}) FROM collect.{relation}", connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    /// <summary>The issue's drop: the interval hourly and every rollup on it, deepest first (TimescaleDB refuses a CASCADE through a
    /// continuous aggregate that has another one on it), then the ensure sweep the next start runs.</summary>
    private static async Task DropAndSweepAsync(NpgsqlConnection connection)
    {
        var chain = RebuiltChain();
        foreach (var view in RollupBackfill.Targets.Select(t => t.View).Where(chain.Contains).Reverse())
        {
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{view} CASCADE");
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
        Assert.True(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default) is null,
            "the sweep must rebuild the dropped hourly WITH NO DATA");
    }

    /// <summary>One raw row an hour over <see cref="RawHours"/> hours. Returns the hour-aligned "now" the rows were placed against.</summary>
    private static async Task<DateTime> SeedRawAsync(NpgsqlConnection connection)
    {
        var now = TimescaleSupport.AlignDown(DateTime.UtcNow, TimeSpan.FromHours(1));
        await using var seed = new NpgsqlCommand($@"
INSERT INTO collect.{Raw}
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
SELECT
    n, $1::timestamp - (n * INTERVAL '1 hour'), 1, 'SQL01', 'RefillDb', 'dbo.RefillProc', '0xABCD',
    7, 9, 'Regular', 'PRIMARY',
    100000 - n, $1::timestamp - (n * INTERVAL '1 hour'), $1::timestamp - (n * INTERVAL '1 hour'),
    10, 1000, 500, 900, 400
FROM generate_series(1, $2) AS n", connection) { CommandTimeout = SetupTimeoutSeconds };
        seed.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
        seed.Parameters.AddWithValue(RawHours);
        await seed.ExecuteNonQueryAsync();
        return now;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task RunAsync(Func<NpgsqlConnection, string, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10320 rebuilt rollup refill tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync();
            await PgMigrations.MigrateAsync(connection, default);

            var enabled = await TimescaleSupport.TryEnableAsync(connection, null, default);
            Assert.SkipWhen(!enabled, "The live #10320 rebuilt rollup refill tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, default);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
            await TimescaleSupport.EnsureMaterializationChunkIntervalAsync(connection, null, default);
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()");

            /* A fresh store's sweep runs over an empty raw table, so it marks nothing. */
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

            await body(connection, scratch.ConnectionString);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
