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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11127: the plan_risk rank cuts its top hashes on per-hash sums, then groups the kept hashes' rows by database. Its rows must be the
/// rows of the one-pass rank that groups every hash by database first (<see cref="OracleSql"/>), ties included, on the raw and the
/// stitched form.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomPlanRiskRankLiveTests
{
    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private const string Rollup = "collect.rank_test_hourly";
    private const string Daily = "collect.rank_test_daily";
    private const int Limit = 10;

    private static readonly DateTime Start = new(2026, 11, 9, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The stitched form's whole hours: [11-12, 11-26) from the rollup, the raw rows below and above.</summary>
    private static readonly DateTime RollupFrom = new(2026, 11, 12, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime RollupTo = new(2026, 11, 26, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime Low = new(2026, 11, 10, 10, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Mid = new(2026, 11, 20, 10, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime High = new(2026, 11, 27, 10, 30, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// One-hour samples at half past the hour, so each row counts whole, in ms. Rows at <see cref="Mid"/> are read from the rollup on the
    /// stitched form, the others from the raw rows.
    /// <list type="bullet">
    /// <item>0xT00: 2000 in each of six databases. "App" sorts first by ordinal, "app" first in a linguistic collation.</item>
    /// <item>0xT01: alpha 5000 and Beta 5000. Beta is the ordinal pick.</item>
    /// <item>0xT02: no name 3000 and Gamma 3000. Gamma, the named database, beats the unnamed rows.</item>
    /// <item>0xT03: Delta 0 and no name 2000. Delta holds no CPU and is not picked.</item>
    /// <item>0xT04: Echo 2000 in the rollup and 2000 raw, Foxtrot 1000, Golf 0. Echo, with one other database.</item>
    /// <item>0xT05: Hotel 0, left out.</item>
    /// <item>0xT06: India -1000 and Juliet 1800. Juliet, the negative row not counted as a database.</item>
    /// <item>0xT14: Mike 5000 in the rollup and -4600 raw, 400 in all, below the cut. Its rollup rows alone would rank second.</item>
    /// <item>0xT20 to 0xT31: twelve hashes tied at 700 at the cut place, Kilo 300 raw and Lima 400 in the rollup, inserted in reverse hash
    /// order. The four smallest hashes are kept.</item>
    /// </list>
    /// </summary>
    private static readonly (DateTime At, string? Database, string Hash, long CpuMs)[] Rows = BuildRows();

    private static (DateTime, string?, string, long)[] BuildRows()
    {
        var rows = new List<(DateTime, string?, string, long)>();
        foreach (var (database, at) in new[] { ("Sales", Low), ("app", Mid), ("App", High), ("Zulu", Low), ("billing", Mid), ("Ops", High) })
        {
            rows.Add((at, database, "0xT00", 2000));
        }

        rows.Add((Low, "alpha", "0xT01", 5000));
        rows.Add((High, "Beta", "0xT01", 5000));
        rows.Add((Low, null, "0xT02", 3000));
        rows.Add((High, "Gamma", "0xT02", 3000));
        rows.Add((Low, "Delta", "0xT03", 0));
        rows.Add((High, null, "0xT03", 2000));
        rows.Add((Mid, "Echo", "0xT04", 2000));
        rows.Add((High, "Echo", "0xT04", 2000));
        rows.Add((Low, "Foxtrot", "0xT04", 1000));
        rows.Add((High, "Golf", "0xT04", 0));
        rows.Add((Low, "Hotel", "0xT05", 0));
        rows.Add((Low, "India", "0xT06", -1000));
        rows.Add((High, "Juliet", "0xT06", 1800));
        rows.Add((Mid, "Mike", "0xT14", 5000));
        rows.Add((High, "Mike", "0xT14", -4600));
        for (int h = 31; h >= 20; h--)
        {
            string hash = "0xT" + h.ToString(CultureInfo.InvariantCulture);
            rows.Add((Low, "Kilo", hash, 300));
            rows.Add((Mid, "Lima", hash, 400));
        }

        return rows.ToArray();
    }

    /// <summary>What both forms return: hash, cpu_ms, database, other_databases, unnamed_cpu.</summary>
    private static readonly string[] Expected =
    [
        "0xT00|12000|App|5|False",
        "0xT01|10000|Beta|1|False",
        "0xT02|6000|Gamma|0|True",
        "0xT04|5000|Echo|1|False",
        "0xT03|2000||0|True",
        "0xT06|800|Juliet|0|False",
        "0xT20|700|Lima|1|False",
        "0xT21|700|Lima|1|False",
        "0xT22|700|Lima|1|False",
        "0xT23|700|Lima|1|False",
    ];

    /// <summary>
    /// The seed, with query_stats.database_name and the rollup's under a linguistic collation where the cluster has one, so a pick that
    /// orders names by the column's collation differs from the ordinal pick. The rollup holds the raw rows inside [RollupFrom, RollupTo),
    /// summed per hour, hash and database, as the io hourly holds them, with worker_time_sum numeric as the store's is (#11311).
    /// </summary>
    private static Task SeedAsync(NpgsqlConnection c, CancellationToken ct) => SeedRowsAsync(c, ct, Rows);

    private static async Task SeedRowsAsync(NpgsqlConnection c, CancellationToken ct, (DateTime At, string? Database, string Hash, long CpuMs)[] rows)
    {
        string? linguistic = await LinguisticCollationAsync(c, ct);
        string collate = linguistic is null ? "" : $" COLLATE \"{linguistic.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
        if (linguistic is not null)
        {
            /* A column's type cannot change under a view that reads it. The rank reads the table, so the views over the column are dropped. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"DO $$
DECLARE r record;
BEGIN
    FOR r IN
        SELECT v.oid::regclass::text AS name, v.relkind
        FROM pg_depend AS d
        JOIN pg_rewrite AS w ON w.oid = d.objid
        JOIN pg_class AS v ON v.oid = w.ev_class
        WHERE d.refobjid = 'collect.query_stats'::regclass
          AND d.refobjsubid = (SELECT attnum FROM pg_attribute WHERE attrelid = 'collect.query_stats'::regclass AND attname = 'database_name')
          AND v.oid <> d.refobjid
    LOOP
        EXECUTE format('DROP %s %s CASCADE', CASE r.relkind WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'VIEW' END, r.name);
    END LOOP;
END $$");
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.query_stats ALTER COLUMN database_name TYPE text" + collate);
        }

        for (int i = 0; i < rows.Length; i++)
        {
            var (at, database, hash, cpuMs) = rows[i];
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, max_grant_kb)
VALUES ($3, $4, $1, $2, $5, $6, $6 || '_SQL', 0, 400, $7, $7, 10, 0, 3600, 1024)",
                BoxId, BoxServer, 100L + i, at, database, hash, cpuMs * 1000);
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            $"CREATE TABLE {Rollup} (server_id integer NOT NULL, bucket timestamp NOT NULL, query_hash text, database_name text{collate}, worker_time_sum numeric)");
        await DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO {Rollup} (server_id, bucket, query_hash, database_name, worker_time_sum)
SELECT s.server_id, date_trunc('hour', s.collection_time), s.query_hash, s.database_name, sum(s.delta_worker_time)
FROM collect.query_stats AS s
WHERE s.server_id = $1 AND s.collection_time >= $2 AND s.collection_time < $3
GROUP BY 1, 2, 3, 4",
            BoxId, RollupFrom, RollupTo);
        await DarlingMcpTestData.ExecAsync(c, ct,
            $"CREATE TABLE {Daily} (server_id integer NOT NULL, bucket timestamp NOT NULL, query_hash text, database_name text{collate}, worker_time_sum numeric)");
        await DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO {Daily} (server_id, bucket, query_hash, database_name, worker_time_sum)
SELECT f.server_id, date_trunc('day', f.bucket), f.query_hash, f.database_name, sum(f.worker_time_sum)
FROM {Rollup} AS f
GROUP BY 1, 2, 3, 4");
        await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_stats");
        await DarlingMcpTestData.ExecAsync(c, ct, $"ANALYZE {Rollup}");
        await DarlingMcpTestData.ExecAsync(c, ct, $"ANALYZE {Daily}");
    }

    private static async Task<string?> LinguisticCollationAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var candidates = new List<string>();
        await using (var names = new NpgsqlCommand(
            "SELECT collname FROM pg_collation WHERE collname NOT IN ('C', 'POSIX', 'ucs_basic', 'default') AND collencoding IN (-1, pg_char_to_encoding('UTF8')) ORDER BY collprovider DESC, collname", c))
        await using (var reader = await names.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                candidates.Add(reader.GetString(0));
            }
        }

        foreach (var name in candidates)
        {
            await using var probe = new NpgsqlCommand($"SELECT 'a' < 'B' COLLATE \"{name.Replace("\"", "\"\"", StringComparison.Ordinal)}\"", c);
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                return name;
            }
        }

        return null;
    }

    /// <summary>The raw form's or the stitched form's statement, the stitched one over <see cref="Rollup"/>.</summary>
    private static string Built(bool stitched) => stitched
        ? DarlingHeadroomReader.PlanRiskRankStitchedGivenHoursSql.Replace("$ROLLUP$", Rollup + " AS f", StringComparison.Ordinal)
        : DarlingHeadroomReader.PlanRiskRankRawGivenHoursSql;

    /// <summary>#11206: the stitched form with the full days of [RollupFrom, RollupTo) read from <see cref="Daily"/>.</summary>
    private static string BuiltDays() => DarlingHeadroomReader.PlanRiskRankStitchedDaysGivenHoursSql
        .Replace("$ROLLUP$", Rollup + " AS f", StringComparison.Ordinal)
        .Replace(DarlingHeadroomReader.PlanRiskDailyPlaceholder, Daily + " AS d", StringComparison.Ordinal);

    /// <summary>#11311: the days form that takes its hours from the CPU stats (<see cref="DarlingHeadroomReader.PlanRiskRankStitchedDaysSql"/>),
    /// whose $4 is the lookback hours the CPU rows are filtered to.</summary>
    private static string BuiltDaysFromCpuStats() => DarlingHeadroomReader.PlanRiskRankStitchedDaysSql
        .Replace("$ROLLUP$", Rollup + " AS f", StringComparison.Ordinal)
        .Replace(DarlingHeadroomReader.PlanRiskDailyPlaceholder, Daily + " AS d", StringComparison.Ordinal);

    /// <summary>The seed and one SQL Server CPU sample at half past every hour of [Start, End), as the CPU read's hours come from.</summary>
    private static async Task SeedWithCpuSamplesAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await SeedAsync(c, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT 900000 + g.n, g.h + interval '30 minutes', $1, $2, g.h + interval '30 minutes', g.h + interval '30 minutes', 20, 5
FROM (SELECT h, row_number() OVER (ORDER BY h) AS n FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS h) AS g",
            BoxId, BoxServer, Start, End);
    }

    private static string OracleRawArm(string time) => $@"
    SELECT
        s.query_hash AS consumer_key,
        s.database_name,
        {PerfCastRawCpu.SumMs("s.")} AS cpu_ms
    FROM collect.query_stats AS s
    WHERE s.server_id = $1
    AND   {time}
    AND   date_trunc('hour', s.collection_time) IN (SELECT h.hour_utc FROM hours AS h)
    AND   s.delta_worker_time IS NOT NULL
    AND   s.sample_interval_seconds IS DISTINCT FROM 0
    AND   {PerfCastRawCpu.Counts("s.")}
    AND   s.query_hash IS NOT NULL
    GROUP BY 1, 2";

    /// <summary>
    /// The oracle: the one-pass rank, which groups every hash's rows by hash and database, sums each hash across its databases and cuts
    /// the top hashes on those totals, picking each one's database from the same rows.
    /// </summary>
    private static string OracleSql(bool stitched) => $@"
WITH hours AS (
    SELECT DISTINCT h.hour_utc
    FROM unnest($4::timestamp[]) AS h (hour_utc)
),
per AS ({(stitched ? $@"
{OracleRawArm("s.collection_time >= $2 AND s.collection_time < $6")}
    UNION ALL
    SELECT
        f.query_hash AS consumer_key,
        f.database_name,
        sum(f.worker_time_sum)::double precision / 1000.0 AS cpu_ms
    FROM {Rollup} AS f
    WHERE f.server_id = $1
    AND   f.bucket >= $6
    AND   f.bucket < $7
    AND   f.bucket IN (SELECT h.hour_utc FROM hours AS h)
    AND   f.worker_time_sum IS NOT NULL
    AND   f.query_hash IS NOT NULL
    GROUP BY f.query_hash, f.database_name
    UNION ALL
{OracleRawArm("s.collection_time >= $7 AND s.collection_time <= $3")}" : OracleRawArm("s.collection_time >= $2 AND s.collection_time <= $3"))}
),
by_database AS (
    SELECT p.consumer_key, p.database_name, sum(p.cpu_ms) AS cpu_ms
    FROM per AS p
    GROUP BY p.consumer_key, p.database_name
)
SELECT
    r.consumer_key,
    r.cpu_ms,
    r.database_name,
    greatest(r.named_databases - CASE WHEN r.database_name IS NULL THEN 0 ELSE 1 END, 0)::integer AS other_databases,
    r.unnamed_cpu
FROM (
    SELECT
        b.consumer_key,
        sum(b.cpu_ms) AS cpu_ms,
        (array_agg(b.database_name ORDER BY b.cpu_ms DESC, b.database_name COLLATE ""C"" NULLS LAST) FILTER (WHERE b.cpu_ms > 0))[1] AS database_name,
        count(*) FILTER (WHERE b.cpu_ms > 0 AND b.database_name IS NOT NULL) AS named_databases,
        coalesce(bool_or(b.database_name IS NULL AND b.cpu_ms > 0), false) AS unnamed_cpu
    FROM by_database AS b
    GROUP BY b.consumer_key
    HAVING sum(b.cpu_ms) > 0
) AS r
ORDER BY r.cpu_ms DESC, r.consumer_key
LIMIT $5";

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, bool stitched, bool days = false, int limit = Limit)
    {
        var hours = Enumerable.Range(0, (int)(End - Start).TotalHours).Select(h => Start.AddHours(h)).ToArray();
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = 120;
        command.Parameters.AddWithValue(BoxId);
        command.Parameters.AddWithValue(Start);
        command.Parameters.AddWithValue(End);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, hours);
        command.Parameters.AddWithValue(limit);
        if (stitched)
        {
            command.Parameters.AddWithValue(RollupFrom);
            command.Parameters.AddWithValue(RollupTo);
        }

        if (days)
        {
            command.Parameters.AddWithValue(RollupFrom);
            command.Parameters.AddWithValue(RollupTo);
        }

        return command;
    }

    private static async Task<List<string>> RowsAsync(NpgsqlDataSource postgres, string sql, bool stitched, CancellationToken ct, bool days = false, int limit = Limit)
    {
        await using var command = Command(postgres, sql, stitched, days, limit);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|",
                reader.GetString(0),
                reader.GetDouble(1).ToString("R", CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.GetInt32(3).ToString(CultureInfo.InvariantCulture),
                reader.GetBoolean(4).ToString(CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRank_KeepsTheSameHashesAndDatabasesAsTheOnePassRank_TiesIncluded(bool stitched)
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var oracle = await RowsAsync(postgres, OracleSql(stitched), stitched, ct);
            var built = await RowsAsync(postgres, Built(stitched), stitched, ct);
            Assert.Equal(Expected, oracle);
            Assert.Equal(oracle, built);
        });
    }

    /// <summary>#11206: the stitched form with every whole day of the rollup read from the daily gives the stitched form's rows, ties
    /// included.</summary>
    [Fact]
    public async Task TheDaysForm_KeepsTheStitchedFormsRows_TiesIncluded()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var stitched = await RowsAsync(postgres, Built(true), true, ct);
            var days = await RowsAsync(postgres, BuiltDays(), true, ct, days: true);
            Assert.Equal(Expected, stitched);
            Assert.Equal(stitched, days);
        });
    }

    /// <summary>
    /// #11311: the days form that finds its hours in the CPU stats (the form the CPU read's hours are not handed to) gives the same rows
    /// as the form handed those hours, over a CPU sample in every hour of the window.
    /// </summary>
    [Fact]
    public async Task TheDaysFormOverTheCpuStatsHours_KeepsTheStitchedFormsRows_TiesIncluded()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedWithCpuSamplesAsync, async (postgres, ct) =>
        {
            var days = await RowsAsync(postgres, BuiltDaysFromCpuStats(), true, ct, days: true);
            Assert.Equal(Expected, days);
        });
    }

    /// <summary>
    /// #11311: a hash whose CPU adds up below zero is not ranked, in the raw, stitched and days forms. 0xC01 holds 300 ms. 0xC02 holds
    /// -200 alone and 0xC03 holds 500 in one database and -900 in the other (-400 in all). Their totals are strictly negative, so with
    /// room for all three under the limit of 5 only 0xC01 is returned.
    /// </summary>
    [Theory]
    [InlineData("raw")]
    [InlineData("stitched")]
    [InlineData("days")]
    public async Task AHashWithAStrictlyNegativeTotal_IsNotRanked(string form)
    {
        (DateTime, string?, string, long)[] rows =
        [
            (Low, "Sales", "0xC01", 300),
            (Mid, "Sales", "0xC02", -200),
            (Low, "Sales", "0xC03", 500), (Mid, "Ops", "0xC03", -900),
        ];

        await HeadroomCeilingsReadLiveTests.WithStoreAsync((c, ct) => SeedRowsAsync(c, ct, rows), async (postgres, ct) =>
        {
            bool stitched = form != "raw";
            bool days = form == "days";
            var built = await RowsAsync(postgres, days ? BuiltDays() : Built(stitched), stitched, ct, days: days, limit: 5);
            Assert.Equal(new[] { "0xC01|300|Sales|0|False" }, built);
            Assert.Equal(built, await RowsAsync(postgres, OracleSql(stitched), stitched, ct, limit: 5));
        });
    }

    /// <summary>
    /// #11206: four hashes with CPU in all three arms (the raw rows below the rollup, the rollup and the raw rows above it) the days form
    /// ranks in one step. Three tie at 600 ms with their CPU split differently across the arms, one holds 590. The limit of 2 cuts inside
    /// the tie, so the kept hashes, their databases and their order are the one-pass rank's only when each hash's three sums add up.
    /// </summary>
    [Fact]
    public async Task TheDaysForm_RanksAHashWithCpuInAllThreeArms_AsTheOnePassRankDoes()
    {
        (DateTime, string?, string, long)[] rows =
        [
            (Low, "Sales", "0xA01", 100), (Mid, "Ops", "0xA01", 200), (High, "Sales", "0xA01", 300),
            (Low, "Sales", "0xA02", 250), (Mid, "Sales", "0xA02", 250), (High, "Ops", "0xA02", 100),
            (Low, "Ops", "0xA03", 150), (Mid, "Ops", "0xA03", 150), (High, "Sales", "0xA03", 300),
            (Low, "Ops", "0xA04", 200), (Mid, "Ops", "0xA04", 200), (High, "Ops", "0xA04", 190),
        ];

        await HeadroomCeilingsReadLiveTests.WithStoreAsync((c, ct) => SeedRowsAsync(c, ct, rows), async (postgres, ct) =>
        {
            var oracle = await RowsAsync(postgres, OracleSql(true), true, ct, limit: 2);
            var days = await RowsAsync(postgres, BuiltDays(), true, ct, days: true, limit: 2);
            string[] expected = ["0xA01|600|Sales|1|False", "0xA02|600|Sales|1|False"];
            Assert.Equal(expected, oracle);
            Assert.Equal(oracle, days);
        });
    }

    /// <summary>
    /// #11206: the days form's one-step rank keeps a hash with CPU only in the raw arms (0xB01 in both, 0xB02 above the rollup) and one
    /// with CPU only in the rollup (0xB03), as the one-pass rank does. The three outrank 0xB04, which holds CPU in both sides, so a join
    /// that keeps only the hashes both sides hold returns 0xB04 alone.
    /// </summary>
    [Fact]
    public async Task TheDaysForm_KeepsAHashWithCpuOnlyInTheRawArms_AsTheOnePassRankDoes()
    {
        (DateTime, string?, string, long)[] rows =
        [
            (Low, "Sales", "0xB01", 400), (High, "Ops", "0xB01", 300),
            (High, "Ops", "0xB02", 680),
            (Mid, "Ops", "0xB03", 650),
            (Low, "Ops", "0xB04", 100), (Mid, "Ops", "0xB04", 500),
        ];

        await HeadroomCeilingsReadLiveTests.WithStoreAsync((c, ct) => SeedRowsAsync(c, ct, rows), async (postgres, ct) =>
        {
            var oracle = await RowsAsync(postgres, OracleSql(true), true, ct, limit: 3);
            var days = await RowsAsync(postgres, BuiltDays(), true, ct, days: true, limit: 3);
            string[] expected = ["0xB01|700|Sales|1|False", "0xB02|680|Ops|0|False", "0xB03|650|Ops|0|False"];
            Assert.Equal(expected, oracle);
            Assert.Equal(oracle, days);
        });
    }

    /// <summary>
    /// #11404: the days form's one aggregate over the rollup's rows and the raw arms' rows ranks each hash on its combined total, in ms.
    /// 0xP01 holds rollup CPU only and 0xP02 raw only. 0xP03 holds both (950 in all, ahead of 0xP01's 900, with 400 rollup and 550 raw
    /// alone). 0xP04 holds 700 rollup and 100 raw and ties 0xP02 at 800, so the smaller hash ranks first and a limit of 3 keeps 0xP02.
    /// 0xP05 holds 1000 rollup and -950 raw, so its rollup rows alone would rank first and its total, 50, ranks last. 0xP06 holds 2000
    /// raw and -1700 rollup, 300 in all. 0xP07 adds up to 0 and is not ranked.
    /// </summary>
    [Fact]
    public async Task TheDaysForm_RanksEachHashOnItsRollupAndRawTotalTogether_TiesAndTheCutIncluded()
    {
        (DateTime, string?, string, long)[] rows =
        [
            (Mid, "Ops", "0xP01", 900),
            (High, "Sales", "0xP02", 800),
            (Low, "Sales", "0xP03", 300), (Mid, "Ops", "0xP03", 400), (High, "Sales", "0xP03", 250),
            (Mid, "Ops", "0xP04", 700), (Low, "Sales", "0xP04", 100),
            (Mid, "Sales", "0xP05", 1000), (High, "Sales", "0xP05", -950),
            (High, "Sales", "0xP06", 2000), (Mid, "Sales", "0xP06", -1700),
            (Mid, "Sales", "0xP07", 500), (Low, "Sales", "0xP07", -500),
        ];

        string[] all =
        [
            "0xP03|950|Sales|1|False",
            "0xP01|900|Ops|0|False",
            "0xP02|800|Sales|0|False",
            "0xP04|800|Ops|1|False",
            "0xP06|300|Sales|0|False",
            "0xP05|50|Sales|0|False",
        ];

        await HeadroomCeilingsReadLiveTests.WithStoreAsync((c, ct) => SeedRowsAsync(c, ct, rows), async (postgres, ct) =>
        {
            var cutInTheTie = await RowsAsync(postgres, BuiltDays(), true, ct, days: true, limit: 3);
            var cutAfterTheTie = await RowsAsync(postgres, BuiltDays(), true, ct, days: true, limit: 5);
            var everyHash = await RowsAsync(postgres, BuiltDays(), true, ct, days: true, limit: 10);
            Assert.Equal(all.Take(3), cutInTheTie);
            Assert.Equal(all.Take(5), cutAfterTheTie);
            Assert.Equal(all, everyHash);
            Assert.Equal(everyHash, await RowsAsync(postgres, OracleSql(true), true, ct, limit: 10));
        });
    }

    /// <summary>
    /// The database pass reads only the kept hashes: each arm's scan in it takes the kept hashes as a condition on query_hash, and the
    /// hash pass's scans take none, so the plan holds as many scans with the condition as without. The days form (#11206) scans the raw
    /// rows twice, the rollup three times (below and above the days, and the hours of a day that is not full) and the daily once, which the
    /// database pass probes per kept hash.
    /// </summary>
    [Theory]
    [InlineData("raw", 1)]
    [InlineData("stitched", 3)]
    [InlineData("days", 6)]
    public async Task TheDatabasePass_FiltersEachArmToTheKeptHashes(string form, int arms)
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            bool stitched = form != "raw";
            bool days = form == "days";
            await using var command = Command(postgres, "EXPLAIN (FORMAT JSON) " + (days ? BuiltDays() : Built(stitched)), stitched, days);
            var json = (string)(await command.ExecuteScalarAsync(ct))!;
            var plan = JsonDocument.Parse(json).RootElement[0].GetProperty("Plan");
            var scans = new List<(string Relation, bool Kept)>();
            Scans(plan, scans);
            Assert.True(scans.Count(s => s.Kept) == arms, json);
            Assert.True(scans.Count(s => !s.Kept) == arms, json);
        });
    }

    /// <summary>Each scan of query_stats or the rollup (a bitmap scan's index child included) and whether a condition on it holds the
    /// kept hashes.</summary>
    private static void Scans(JsonElement node, List<(string Relation, bool Kept)> scans)
    {
        string relation = node.TryGetProperty("Relation Name", out var r) ? r.GetString() ?? "" : "";
        if (relation is "query_stats" or "rank_test_hourly" or "rank_test_daily")
        {
            scans.Add((relation, Conditions(node).Any(t =>
                t.Contains("query_hash = ANY (", StringComparison.Ordinal) || t.Contains("query_hash = k.consumer_key", StringComparison.Ordinal))));
            return;
        }

        if (node.TryGetProperty("Plans", out var plans))
        {
            foreach (var child in plans.EnumerateArray())
            {
                Scans(child, scans);
            }
        }
    }

    private static IEnumerable<string> Conditions(JsonElement node)
    {
        foreach (var key in new[] { "Filter", "Index Cond", "Recheck Cond" })
        {
            if (node.TryGetProperty(key, out var text) && text.GetString() is string s)
            {
                yield return s;
            }
        }

        if (node.TryGetProperty("Plans", out var plans))
        {
            foreach (var child in plans.EnumerateArray().Where(p => p.TryGetProperty("Node Type", out var t) && t.GetString() == "Bitmap Index Scan"))
            {
                foreach (var s in Conditions(child))
                {
                    yield return s;
                }
            }
        }
    }
}
