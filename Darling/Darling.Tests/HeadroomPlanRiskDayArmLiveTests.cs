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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11206: the plan_risk rank reads its rollup's full days from the io daily (the days whose 24 hours all hold a CPU sample, inside the io
/// daily's floor and materialization ceiling) and every other hour from the io hourly. On a TimescaleDB store with both rollups refreshed
/// and compressed, its rows are the rows of the rank over the io hourly alone, ties included.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomPlanRiskDayArmLiveTests
{
    private const int ServerId = -1120601;
    private const string ServerName = "a11206-day-arm";
    private const int Limit = 8;
    private const string IoHourly = "collect." + TimescaleSupport.QueryStatsIoHourlyView + " AS f";

    private static readonly DateTime Start = new(2026, 11, 20, 10, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = new(2026, 11, 27, 15, 30, 0, DateTimeKind.Unspecified);

    /// <summary>The io hourly holds [11-20 00:00, 11-27 12:00), so the rollup's whole hours are [11-20 11:00, 11-27 12:00).</summary>
    private static readonly DateTime HourlyFloor = new(2026, 11, 20, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime HourlyCeiling = new(2026, 11, 27, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime RollupFrom = new(2026, 11, 20, 11, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime RollupTo = HourlyCeiling;

    /// <summary>The io daily is refreshed over [11-20, 11-26), so 11-26 is past its ceiling.</summary>
    private static readonly DateTime DailyFloor = new(2026, 11, 20, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime DailyCeiling = new(2026, 11, 26, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The one hour of the window with no CPU sample, in 11-23, which is then not a full day.</summary>
    private static readonly DateTime GapHour = new(2026, 11, 23, 7, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A full day the io daily serves.</summary>
    private static readonly DateTime FullDay = new(2026, 11, 22, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The hours that hold a CPU sample: every hour the window touches but <see cref="GapHour"/>.</summary>
    private static readonly DateTime[] Hours = Enumerable.Range(0, (int)(new DateTime(2026, 11, 27, 16, 0, 0) - new DateTime(2026, 11, 20, 10, 0, 0)).TotalHours)
        .Select(h => new DateTime(2026, 11, 20, 10, 0, 0, DateTimeKind.Unspecified).AddHours(h))
        .Where(h => h != GapHour)
        .ToArray();

    /// <summary>
    /// A coverage with the interval and io hourlies over [<see cref="HourlyFloor"/>, <see cref="HourlyCeiling"/>) and the io daily from
    /// <see cref="DailyFloor"/> to below <paramref name="dailyCeiling"/>, so the route reads the io hourly alone and the io daily serves days.
    /// </summary>
    private static RollupCoverage Coverage(DateTime? dailyFloor, DateTime dailyCeiling, params (DateTime From, DateTime To)[] unsettled)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalHourlyView] = HourlyFloor,
            [TimescaleSupport.QueryStatsIoHourlyView] = HourlyFloor,
        };
        if (dailyFloor is DateTime floor)
        {
            floors[TimescaleSupport.QueryStatsIoDailyView] = floor;
        }

        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalHourlyView] = HourlyCeiling,
            [TimescaleSupport.QueryStatsIoHourlyView] = HourlyCeiling,
            [TimescaleSupport.QueryStatsIoDailyView] = dailyCeiling,
        };
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings)
        {
            IoDailyUnsettled = new Dictionary<string, IReadOnlyList<(DateTime From, DateTime To)>>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIoDailyView] = unsettled },
        };
    }

    /// <summary>
    /// Raw rows every hour of [11-20, 11-28), collected at half past with a one-hour interval, each worth a fraction of a ms more in some hours
    /// than others so the sums carry fractions:
    /// <list type="bullet">
    /// <item>0xA01 in Sales and App, 0xA02 in Sales, 0xA05 in App and Ops with the same CPU each hour (App is the ordinal pick).</item>
    /// <item>0xA03 in Ops and 0xA04 in Zulu, tied.</item>
    /// <item>0xB01 to 0xB05 in Kilo, tied at the cut: the three smallest hashes are kept.</item>
    /// <item>0xC01: 400 s in <see cref="GapHour"/> alone, an hour with no CPU sample, so it is never counted.</item>
    /// <item>0xD01: 100 s on 11-26, past the io daily's ceiling, so it is counted from the io hourly.</item>
    /// </list>
    /// </summary>
    private static async Task SeedRawAsync(NpgsqlConnection c, CancellationToken ct)
    {
        const string columns = "(collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, max_grant_kb)";
        await DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO collect.query_stats {columns}
SELECT extract(epoch FROM t)::bigint * 100 + p.n, t + interval '30 minutes', $1, $2, p.db, p.hash, p.hash || '_SQL', 0, 400,
       p.cpu + ((extract(hour FROM t)::bigint * 7 + extract(day FROM t)::bigint * 13) % 50) * 1001, 1000, 10, 0, 3600, 1024
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES
    (1, 'Sales', '0xA01', 2000000::bigint), (2, 'App', '0xA01', 500000::bigint), (3, 'Sales', '0xA02', 1800000::bigint),
    (4, 'Ops', '0xA03', 1200000::bigint), (5, 'Zulu', '0xA04', 1200000::bigint), (6, 'App', '0xA05', 900000::bigint), (7, 'Ops', '0xA05', 900000::bigint),
    (8, 'Kilo', '0xB01', 300000::bigint), (9, 'Kilo', '0xB02', 300000::bigint), (10, 'Kilo', '0xB03', 300000::bigint),
    (11, 'Kilo', '0xB04', 300000::bigint), (12, 'Kilo', '0xB05', 300000::bigint)) AS p(n, db, hash, cpu)",
            ServerId, ServerName, HourlyFloor, new DateTime(2026, 11, 28, 0, 0, 0, DateTimeKind.Unspecified));
        await DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO collect.query_stats {columns}
VALUES (90, $3, $1, $2, 'Sales', '0xC01', '0xC01_SQL', 0, 400, 400000000, 1000, 10, 0, 3600, 1024),
       (91, $4, $1, $2, 'Ops', '0xD01', '0xD01_SQL', 0, 400, 100000000, 1000, 10, 0, 3600, 1024)",
            ServerId, ServerName, GapHour.AddMinutes(30), new DateTime(2026, 11, 26, 9, 30, 0, DateTimeKind.Unspecified));
    }

    /// <summary>The raw rows and the refreshed io rollups, before a test's own marks. Its dates are fixed, so it does not age.</summary>
    private static readonly PreparedStore Seeded = new(PreparedStore.Aggregates, async (c, _, ct) =>
    {
        await TimescaleSupport.EnsureAggregateCompressionAsync(c, null, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await SeedRawAsync(c, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}', TIMESTAMP '2026-11-20 00:00:00', TIMESTAMP '2026-11-28 00:00:00')");
        await DarlingMcpTestData.ExecAsync(c, ct,
            $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoDailyView}', TIMESTAMP '2026-11-20 00:00:00', TIMESTAMP '2026-11-26 00:00:00')");
    });

    /// <summary>
    /// A TimescaleDB store with the raw rows, the io hourly refreshed over [11-20, 11-28) and the io daily over [11-20, <see cref="DailyCeiling"/>),
    /// <paramref name="mark"/> run on the materializations, the raw rows inside the rollup's whole hours deleted (so only a rollup answers for
    /// them), and both rollups compressed.
    /// </summary>
    private static async Task WithStoreAsync(
        Func<NpgsqlConnection, (string IoHourly, string IoDaily), CancellationToken, Task>? mark, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the plan risk day arm live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await Seeded.CloneAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hourly = await MaterializationAsync(c, TimescaleSupport.QueryStatsIoHourlyView, ct);
            var daily = await MaterializationAsync(c, TimescaleSupport.QueryStatsIoDailyView, ct);
            Assert.True(await CountAsync(c, $"SELECT count(*) FROM {daily} WHERE server_id = {ServerId} AND bucket >= TIMESTAMP '2026-11-26 00:00:00'", ct) == 0,
                "the io daily must hold no day past its ceiling");
            Assert.True(await CountAsync(c, $"SELECT count(*) FROM {daily} WHERE server_id = {ServerId} AND bucket = TIMESTAMP '2026-11-25 00:00:00'", ct) > 0,
                "the io daily must hold the day below its ceiling");
            if (mark is not null)
            {
                await mark(c, (hourly, daily), ct);
            }

            await DarlingMcpTestData.ExecAsync(c, ct,
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", ServerId, RollupFrom, RollupTo);
            foreach (var relation in new[] { hourly, daily })
            {
                Assert.True(await CountAsync(c, $"SELECT count(compress_chunk(k, if_not_compressed => true)) FROM show_chunks('{relation}'::regclass) AS k", ct) > 0,
                    $"{relation} must have a chunk to compress");
                await DarlingMcpTestData.ExecAsync(c, ct, $"ANALYZE {relation}");
            }

            await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_stats");
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<string> MaterializationAsync(NpgsqlConnection c, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(c, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    private static async Task<long> CountAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static string Row(string hash, double cpuMs, string? database, int others, bool unnamed) => string.Join("|",
        hash, cpuMs.ToString("R", CultureInfo.InvariantCulture), database ?? "", others.ToString(CultureInfo.InvariantCulture), unnamed.ToString(CultureInfo.InvariantCulture));

    /// <summary>The rank as the reader routes it over <see cref="Coverage"/>.</summary>
    private static async Task<List<string>> RankAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, CancellationToken ct, DateTime? start = null, DateTime? end = null) =>
        (await DarlingHeadroomReader.ReadPlanRiskCandidatesOverCpuHoursAsync(
            postgres, ServerId, start ?? Start, end ?? End, Hours, Limit, 120, (_, _) => ValueTask.FromResult(coverage), ct))
        .Select(r => Row(r.QueryHash, r.CpuMs, r.DatabaseName, r.OtherDatabases, r.UnnamedCpu))
        .ToList();

    /// <summary>The oracle: the stitched rank over the io hourly alone for the rollup's whole hours.</summary>
    private static async Task<List<string>> HourlyRankAsync(
        NpgsqlDataSource postgres, CancellationToken ct, DateTime? start = null, DateTime? end = null, DateTime? rollupFrom = null, DateTime? rollupTo = null)
    {
        await using var command = postgres.CreateCommand(
            DarlingHeadroomReader.PlanRiskRankStitchedGivenHoursSql.Replace("$ROLLUP$", IoHourly, StringComparison.Ordinal));
        command.CommandTimeout = 120;
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(start ?? Start);
        command.Parameters.AddWithValue(end ?? End);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Hours);
        command.Parameters.AddWithValue(Limit);
        command.Parameters.AddWithValue(rollupFrom ?? RollupFrom);
        command.Parameters.AddWithValue(rollupTo ?? RollupTo);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(Row(reader.GetString(0), reader.GetDouble(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetInt32(3), reader.GetBoolean(4)));
        }

        return rows;
    }

    [Fact]
    public async Task TheDayArm_GivesTheRowsOfTheIoHourlyRank_TiesIncluded()
    {
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var oracle = await HourlyRankAsync(postgres, ct);
            var ranked = await RankAsync(postgres, Coverage(DailyFloor, DailyCeiling), ct);
            Assert.Equal(Limit, oracle.Count);
            Assert.Equal(new[] { "0xA01", "0xA05", "0xA02", "0xA03", "0xA04", "0xD01", "0xB01", "0xB02" }, oracle.Select(r => r.Split('|')[0]));
            Assert.Equal(oracle, ranked);
        });
    }

    /// <summary>11-23 lacks a CPU sample in <see cref="GapHour"/>, so it is read from the io hourly, and 0xC01's bucket in that hour is not
    /// counted, as in the io hourly rank. Its io daily row holds that bucket.</summary>
    [Fact]
    public async Task ADayWithAnHourLackingACpuSample_IsReadFromTheIoHourly_AndThatHoursBucketIsNotCounted()
    {
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var ranked = await RankAsync(postgres, Coverage(DailyFloor, DailyCeiling), ct);
            Assert.DoesNotContain(ranked, r => r.StartsWith("0xC01|", StringComparison.Ordinal));
            Assert.Equal(await HourlyRankAsync(postgres, ct), ranked);
        });
    }

    /// <summary>11-26 is past the io daily's ceiling, so 0xD01's 100 s that day are read from the io hourly.</summary>
    [Fact]
    public async Task ADayPastTheIoDailysCeiling_IsReadFromTheIoHourly()
    {
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var ranked = await RankAsync(postgres, Coverage(DailyFloor, DailyCeiling), ct);
            Assert.Contains("0xD01|100000|Ops|0|False", ranked);
            Assert.Equal(await HourlyRankAsync(postgres, ct), ranked);
        });
    }

    /// <summary>
    /// A row only the io daily holds, 0xE01 on the full day 11-22, is counted, and a row only the io hourly holds, 0xE02 in an hour of that day,
    /// is not: the full day is read from the io daily and the io hourly does not read it. The io hourly rank counts 0xE02 and not 0xE01.
    /// </summary>
    [Fact]
    public async Task AFullDay_IsReadFromTheIoDaily_AndNotFromTheIoHourly()
    {
        await WithStoreAsync(
            async (c, rollups, ct) =>
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    $"INSERT INTO {rollups.IoDaily} (server_id, server_name, database_name, query_hash, sql_handle, bucket, worker_time_sum) VALUES ($1, $2, 'Sales', '0xE01', '0xE01_SQL', $3, 600000000)",
                    ServerId, ServerName, FullDay);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    $"INSERT INTO {rollups.IoHourly} (server_id, server_name, database_name, query_hash, sql_handle, bucket, worker_time_sum) VALUES ($1, $2, 'Sales', '0xE02', '0xE02_SQL', $3, 700000000)",
                    ServerId, ServerName, FullDay.AddHours(5));
            },
            async (postgres, ct) =>
            {
                var ranked = await RankAsync(postgres, Coverage(DailyFloor, DailyCeiling), ct);
                Assert.Contains("0xE01|600000|Sales|0|False", ranked);
                Assert.DoesNotContain(ranked, r => r.StartsWith("0xE02|", StringComparison.Ordinal));
                var hourly = await HourlyRankAsync(postgres, ct);
                Assert.Contains("0xE02|700000|Sales|0|False", hourly);
                Assert.DoesNotContain(hourly, r => r.StartsWith("0xE01|", StringComparison.Ordinal));
            });
    }

    /// <summary>
    /// A window whose whole hours, [11-21 03:00, 11-21 21:00), hold no midnight has no day range, so its first midnight (11-22) is never sent
    /// above its last (11-21), where the io hourly's ranges below and above the days would overlap and count hours twice. Its rows are the io
    /// hourly rank's.
    /// </summary>
    [Fact]
    public async Task AWindowHoldingNoWholeDay_CountsEachHourOnce()
    {
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var start = new DateTime(2026, 11, 21, 2, 30, 0, DateTimeKind.Unspecified);
            var end = new DateTime(2026, 11, 21, 21, 30, 0, DateTimeKind.Unspecified);
            var oracle = await HourlyRankAsync(postgres, ct, start, end,
                new DateTime(2026, 11, 21, 3, 0, 0, DateTimeKind.Unspecified), new DateTime(2026, 11, 21, 21, 0, 0, DateTimeKind.Unspecified));
            Assert.NotEmpty(oracle);
            Assert.Equal(oracle, await RankAsync(postgres, Coverage(DailyFloor, DailyCeiling), ct, start, end));
        });
    }

    /// <summary>
    /// The day range the route takes: the midnights inside the rollup's whole hours, from the io daily's first day, each day ending at or below
    /// its ceiling, and only on a read of the io hourly alone with the io daily's floor and ceiling measured.
    /// </summary>
    [Fact]
    public void TheDayRange_IsTheRollupsMidnightsInsideTheIoDailysCoverage_OnAnIoHourlyReadOnly()
    {
        var coverage = Coverage(DailyFloor, DailyCeiling);
        Assert.Equal((new DateTime(2026, 11, 21), new DateTime(2026, 11, 26)), DarlingHeadroomReader.PlanRiskDayRange(coverage, IoHourly, RollupFrom, RollupTo));
        Assert.Equal((new DateTime(2026, 11, 23), new DateTime(2026, 11, 26)),
            DarlingHeadroomReader.PlanRiskDayRange(Coverage(new DateTime(2026, 11, 22, 6, 0, 0), DailyCeiling), IoHourly, RollupFrom, RollupTo));
        Assert.Equal((new DateTime(2026, 11, 21), new DateTime(2026, 11, 27)),
            DarlingHeadroomReader.PlanRiskDayRange(Coverage(DailyFloor, new DateTime(2026, 11, 28)), IoHourly, RollupFrom, RollupTo));
        Assert.Null(DarlingHeadroomReader.PlanRiskDayRange(coverage, "collect." + TimescaleSupport.QueryStatsHourlyView + " AS f", RollupFrom, RollupTo));
        Assert.Null(DarlingHeadroomReader.PlanRiskDayRange(coverage, null, RollupFrom, RollupTo));

        /* #13613: the longest run of days with nothing left to rebuild. */
        Assert.Equal((new DateTime(2026, 11, 23), new DateTime(2026, 11, 26)),
            DarlingHeadroomReader.PlanRiskDayRange(
                Coverage(DailyFloor, DailyCeiling, (new DateTime(2026, 11, 22, 5, 0, 0), new DateTime(2026, 11, 22, 6, 0, 0)), (DailyCeiling, DateTime.MaxValue)),
                IoHourly, RollupFrom, RollupTo));
        Assert.Null(DarlingHeadroomReader.PlanRiskDayRange(Coverage(DailyFloor, DailyCeiling, (DateTime.MinValue, DateTime.MaxValue)), IoHourly, RollupFrom, RollupTo));
        var unmeasured = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIoDailyView] = DailyFloor },
            new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIoDailyView] = DailyCeiling });
        Assert.Null(DarlingHeadroomReader.PlanRiskDayRange(unmeasured, IoHourly, RollupFrom, RollupTo));
        Assert.Null(DarlingHeadroomReader.PlanRiskDayRange(Coverage(null, DailyCeiling), IoHourly, RollupFrom, RollupTo));
        Assert.Null(DarlingHeadroomReader.PlanRiskDayRange(coverage, IoHourly, new DateTime(2026, 11, 21, 3, 0, 0), new DateTime(2026, 11, 21, 20, 0, 0)));
    }
}
