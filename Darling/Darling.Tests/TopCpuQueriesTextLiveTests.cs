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
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3959: the top-CPU drill-down resolves statement text for the five groups it PRINTS, not for every
/// plan-cache row in the analysis window.
///
/// <para>The read projected <c>query_text</c> from <c>v_query_stats</c> inside its window, and that column is
/// <c>COALESCE(f.query_text, qtd.query_text)</c> over a LEFT JOIN to <c>query_text_dim</c>, the whole fleet's
/// text dimension. The planner resolved text for every row the window read and carried it through the
/// <c>ROW_NUMBER</c> sort, to print <c>LEFT(MAX(query_text), 500)</c> for five groups.</para>
///
/// <para>Two halves, both live. The shipped read must return exactly what the oracle returns, every column
/// of every row in order. The oracle is the old single-pass SQL with #11246's text rule (the greatest text at the
/// group's newest collection_time) written as a window function, and the seed is built to break a restriction
/// that is almost right:
/// <list type="bullet">
/// <item>Three of the five printed groups have a NULL key: NULL database, NULL hash, both NULL. GROUP BY
/// groups them, and equality matches none of them.</item>
/// <item>Every printed group changed text inside the window, and the greatest text sorts to its OLDEST row, so
/// the old whole-window maximum prints a different text than the newest time does.</item>
/// <item>One printed group's newest text is the inline legacy text beside a digest, which the view's COALESCE
/// prefers.</item>
/// <item>One printed group (a NULL key one) has a digest with no dimension row yet at its NEWEST row, so it
/// prints no text and never falls back to an older row's.</item>
/// <item>One printed group has a text past the 500-character cut.</item>
/// <item>Trap rows carry a text that would win MAX but lies outside the read's own filter: zero CPU, before the
/// window, another server.</item>
/// </list>
/// The second half is that the plan resolves text only for the printed groups' rows. The oracle runs through
/// the same measurement as the positive control, so a measurement that could not see a dimension read would
/// fail there instead of passing here.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class TopCpuQueriesTextLiveTests
{
    /// <summary>Distinctive fake ids — a real server_id is a storage-name hash, never these.</summary>
    private const int TestServerId = -395901;
    private const int OtherServerId = -395902;
    private const string TestServerName = "TopCpuTextSrv";

    /// <summary>Rows per printed group inside the window, all of them spending CPU.</summary>
    private const int RowsPerPrintedGroup = 4;

    /// <summary>Groups ranked below the five that print.</summary>
    private const int CrowdGroups = 40;

    /// <summary>Rows per crowd group inside the window.</summary>
    private const int RowsPerCrowdGroup = 3;

    /// <summary>
    /// The pre-#3959 read with #11246's text rule (<c>newest_time</c> over the group, a window function) — the windowed statement
    /// #11897 replaced, and the oracle the shipped read must match row for row. It is the slow shape by construction (two window functions and
    /// text resolved and sorted for every window row), which is why it is the oracle and not the read. The text compares <c>COLLATE "C"</c>, as the shipped read does.
    /// </summary>
    private const string OracleSql = @"
WITH windowed AS
(
    SELECT database_name, query_hash, query_plan_hash, collection_time, max_dop,
           delta_worker_time, delta_execution_count, delta_spills, query_text,
           ROW_NUMBER() OVER
           (
               PARTITION BY database_name, query_hash
               ORDER BY collection_time DESC, creation_time DESC NULLS LAST, delta_worker_time DESC NULLS LAST
           ) AS newest_rn,
           MAX(max_dop) OVER (PARTITION BY database_name, query_hash) AS max_dop_any_plan,
           MAX(collection_time) OVER (PARTITION BY database_name, query_hash) AS newest_time
    FROM v_query_stats
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
    AND   delta_worker_time > 0
)
SELECT database_name, query_hash,
       SUM(delta_worker_time)::BIGINT AS total_cpu_us,
       SUM(delta_execution_count)::BIGINT AS exec_count,
       MAX(CASE WHEN newest_rn = 1 THEN max_dop END) AS max_dop,
       SUM(delta_spills)::BIGINT AS spills,
       LEFT(MAX(CASE WHEN collection_time = newest_time THEN query_text END COLLATE ""C""), 500) AS query_text,
       COUNT(DISTINCT query_plan_hash) AS plan_count,
       MAX(max_dop_any_plan) AS max_dop_any_plan,
       MAX(CASE WHEN max_dop = max_dop_any_plan THEN collection_time END) AS max_dop_any_plan_last_seen
FROM windowed
GROUP BY database_name, query_hash
ORDER BY total_cpu_us DESC
LIMIT 5";

    /// <summary>Every command here is a sentinel-scoped seed, read or cleanup — seconds of work.</summary>
    private const int LiveTimeoutSeconds = 60;

    /// <summary>The five printed groups, in rank order: (database, hash, per-row CPU).</summary>
    private static readonly (string? Database, string? Hash, long CpuUs)[] Printed =
    [
        (null, "0xQH_TC_NULLDB", 2_500_000),
        ("TcTextDb1", null, 2_400_000),
        (null, null, 2_300_000),
        ("TcTextDb2", "0xQH_TC_LONG", 2_200_000),
        ("TcTextDb3", "0xQH_TC_PLAIN", 2_100_000),
    ];

    private static DateTime TruncateToSeconds(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    [Fact]
    public async Task TheDrillDown_ReturnsTheOraclesRows_AndResolvesTextForThePrintedGroupsOnly_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #3959 top-CPU text test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var windowEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var windowStart = windowEnd.AddHours(-4);
            var context = new AnalysisContext
            {
                ServerId = TestServerId,
                ServerName = TestServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                await SeedAsync(connection, windowStart, windowEnd, ct);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var shipped = await DrillDownRowsAsync(postgres, context);

            List<object?[]> oracle;
            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                oracle = await ReadOracleAsync(connection, windowStart, windowEnd, ct);
            }

            Assert.Equal(Printed.Length, oracle.Count);
            Assert.Equal(oracle.Count, shipped.Count);

            for (var i = 0; i < oracle.Count; i++)
            {
                AssertSameAsOracle(oracle[i], shipped[i]);
            }

            /* The text cases, pinned by value as well as by agreement with the oracle, so an oracle that had
               drifted with the read could not carry them both. A group without a query hash shows the sentence for several statements. */
            Assert.Equal(DimText(0, 0), shipped[0].GetProperty("query_text").GetString());
            Assert.Equal(QueryHashIdentity.SharedText, shipped[1].GetProperty("query_text").GetString());
            Assert.Equal(QueryHashIdentity.SharedText, shipped[2].GetProperty("query_text").GetString());
            Assert.Equal(DimText(3, 0)[..500], shipped[3].GetProperty("query_text").GetString());
            Assert.Equal(DimText(4, 0), shipped[4].GetProperty("query_text").GetString());

            /* The read shape: rows resolved against the text dimension. The shipped read resolves the printed
               groups' rows; the old one resolved every window row it read. */
            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                var shippedResolved = await RowsResolvedAgainstTheDimensionAsync(
                    connection, PgDrillDownCollector.TopCpuQueriesSql, windowStart, windowEnd, ct, upperBound: true);
                var oracleResolved = await RowsResolvedAgainstTheDimensionAsync(connection, OracleSql, windowStart, windowEnd, ct, upperBound: false);

                Assert.True(
                    shippedResolved <= Printed.Length * RowsPerPrintedGroup,
                    $"the drill-down resolved text for {shippedResolved} row(s) to print {Printed.Length} groups of "
                    + $"{RowsPerPrintedGroup}: text is being resolved for window rows that never print (#3959).");
                Assert.True(
                    oracleResolved >= (Printed.Length * RowsPerPrintedGroup) + (CrowdGroups * RowsPerCrowdGroup),
                    $"positive control: the old read resolved text for only {oracleResolved} row(s), so this "
                    + "measurement cannot tell the two shapes apart.");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>One printed row against the oracle's row, all ten columns. A NULL DOP or time must arrive as null, never 0 or a value of another row.</summary>
    private static void AssertSameAsOracle(object?[] o, JsonElement s)
    {
        Assert.Equal((string?)o[0] ?? "", s.GetProperty("database").GetString());
        Assert.Equal((string?)o[1] ?? "", s.GetProperty("query_hash").GetString());
        Assert.Equal(Convert.ToDouble(o[2], CultureInfo.InvariantCulture) / 1000.0, s.GetProperty("total_cpu_ms").GetDouble());
        Assert.Equal(Convert.ToInt64(o[3], CultureInfo.InvariantCulture), s.GetProperty("execution_count").GetInt64());
        AssertNullableInt(o[4], s.GetProperty("max_dop"));
        Assert.Equal(Convert.ToInt64(o[5], CultureInfo.InvariantCulture), s.GetProperty("spills").GetInt64());
        Assert.Equal(QueryHashIdentity.TextFor((string?)o[1], (string?)o[6] ?? ""), s.GetProperty("query_text").GetString());
        Assert.Equal(Convert.ToInt64(o[7], CultureInfo.InvariantCulture), s.GetProperty("plan_count").GetInt64());
        AssertNullableInt(o[8], s.GetProperty("max_dop_any_plan"));
        var lastSeen = s.GetProperty("max_dop_any_plan_last_seen");
        if (o[9] is null)
            Assert.Equal(JsonValueKind.Null, lastSeen.ValueKind);
        else
            Assert.Equal(DateTime.SpecifyKind((DateTime)o[9]!, DateTimeKind.Utc).ToString("o"), lastSeen.GetString());
    }

    private static void AssertNullableInt(object? expected, JsonElement actual)
    {
        if (expected is null)
            Assert.Equal(JsonValueKind.Null, actual.ValueKind);
        else
            Assert.Equal(Convert.ToInt32(expected, CultureInfo.InvariantCulture), actual.GetInt32());
    }

    /// <summary>
    /// #11897: the read ranks on CPU alone and reads every other figure for the five groups by key, so each of its per-group reads has to find
    /// the group's rows however the key is NULL, and has to pick the same newest row the windowed oracle picks. The five printed groups:
    /// <list type="bullet">
    /// <item>A: a NULL database, whose newest row has a NULL max_dop above older rows that have one. It prints null, not an older row's reading.</item>
    /// <item>B: a NULL hash, with no max_dop on any row, so the maximum and when it was last seen are null.</item>
    /// <item>C: a newest row with a NULL max_dop, with a zero-CPU row newer still, a row exactly at the window start and a row before it.</item>
    /// <item>D: four rows tied at the newest collection_time, told apart by compile time (a NULL one last), then by CPU spent, and a text tie at that time.</item>
    /// <item>E: a NULL database and a NULL hash together, not to be mixed with A or B. Another server has rows under the same keys as A.</item>
    /// </list>
    /// A sixth group ranks below the cut. One row of B sits exactly at the window end, which the window keeps.
    /// </summary>
    [Fact]
    public async Task TheDrillDown_ReturnsTheOraclesRows_ForNullKeysNullDopsTiesAndRowsItMustSkip_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #11897 top-CPU ranking test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var windowEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var windowStart = windowEnd.AddHours(-4);
            var context = new AnalysisContext
            {
                ServerId = TestServerId,
                ServerName = TestServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                await SeedRankingCasesAsync(connection, windowStart, windowEnd, ct);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var shipped = await DrillDownRowsAsync(postgres, context);

            List<object?[]> oracle;
            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                oracle = await ReadOracleAsync(connection, windowStart, windowEnd, ct);
            }

            Assert.Equal(5, oracle.Count);
            Assert.Equal(oracle.Count, shipped.Count);
            for (var i = 0; i < oracle.Count; i++)
            {
                AssertSameAsOracle(oracle[i], shipped[i]);
            }

            /* Pinned by value as well, so an oracle that had drifted with the read could not carry them both. */
            JsonElement Group(string? database, string? hash) =>
                shipped.Single(r => r.GetProperty("database").GetString() == (database ?? "") && r.GetProperty("query_hash").GetString() == (hash ?? ""));

            var a = Group(null, "0xQH_N2_A");
            Assert.Equal(JsonValueKind.Null, a.GetProperty("max_dop").ValueKind);
            Assert.Equal(6, a.GetProperty("max_dop_any_plan").GetInt32());
            Assert.Equal(3, a.GetProperty("execution_count").GetInt64() / 10);

            var b = Group("N2Db", null);
            Assert.Equal(JsonValueKind.Null, b.GetProperty("max_dop").ValueKind);
            Assert.Equal(JsonValueKind.Null, b.GetProperty("max_dop_any_plan").ValueKind);
            Assert.Equal(JsonValueKind.Null, b.GetProperty("max_dop_any_plan_last_seen").ValueKind);

            var c = Group("N2Db", "0xQH_N2_C");
            Assert.Equal(JsonValueKind.Null, c.GetProperty("max_dop").ValueKind);
            Assert.Equal(8, c.GetProperty("max_dop_any_plan").GetInt32());

            var d = Group("N2Db", "0xQH_N2_D");
            Assert.Equal(7, d.GetProperty("max_dop").GetInt32());
            Assert.Equal("a-text", d.GetProperty("query_text").GetString());

            var e = Group(null, null);
            Assert.Equal(5, e.GetProperty("max_dop_any_plan").GetInt32());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    private static async Task SeedRankingCasesAsync(
        NpgsqlConnection connection, DateTime windowStart, DateTime windowEnd, CancellationToken ct)
    {
        DateTime M(int minutes) => windowEnd.AddMinutes(-minutes);
        var seq = 0;

        async Task Row(DateTime at, string? database, string? hash, string plan, long cpu, long? dop, string? text,
            DateTime? creation = null, bool nullCreation = false, int serverId = TestServerId)
        {
            seq++;
            await InsertRowAsync(connection, serverId, at, database, hash, plan, cpu, dop, text, Digest(200, seq), ct,
                creationTime: creation, nullCreationTime: nullCreation);
        }

        /* A: NULL database. The newest row has no max_dop, the older two do. */
        await Row(M(10), null, "0xQH_N2_A", "0xPH_N2_A1", 3_000_000, null, "A text");
        await Row(M(40), null, "0xQH_N2_A", "0xPH_N2_A2", 3_000_001, 4, "A text");
        await Row(M(70), null, "0xQH_N2_A", "0xPH_N2_A1", 3_000_002, 6, "A text");
        await Row(M(10), null, "0xQH_N2_A", "0xPH_N2_A1", 90_000_000, 77, "other server", serverId: OtherServerId);

        /* B: NULL hash. No row has a max_dop. One row sits exactly at the window end. */
        await Row(M(0), "N2Db", null, "0xPH_N2_B1", 2_900_000, null, "B text");
        await Row(M(30), "N2Db", null, "0xPH_N2_B2", 2_900_001, null, "B text");
        await Row(M(60), "N2Db", null, "0xPH_N2_B1", 2_900_002, null, "B text");

        /* C: the newest row that spent CPU has no max_dop. Skipped: a newer row with no CPU, a row exactly at the window start, a row before it. */
        await Row(M(5), "N2Db", "0xQH_N2_C", "0xPH_N2_C1", 0, 99, "C zero");
        await Row(M(20), "N2Db", "0xQH_N2_C", "0xPH_N2_C1", 2_800_000, null, "C text");
        await Row(M(50), "N2Db", "0xQH_N2_C", "0xPH_N2_C2", 2_800_001, 8, "C text");
        await Row(M(80), "N2Db", "0xQH_N2_C", "0xPH_N2_C1", 2_800_002, 4, "C text");
        await Row(windowStart, "N2Db", "0xQH_N2_C", "0xPH_N2_C3", 50_000_000, 99, "C start");
        await Row(windowStart.AddMinutes(-1), "N2Db", "0xQH_N2_C", "0xPH_N2_C3", 50_000_000, 99, "C before");

        /* D: four rows tied at one collection_time. Compile time first (the NULL one last), then CPU spent. */
        var tie = M(30);
        await Row(tie, "N2Db", "0xQH_N2_D", "0xPH_N2_D1", 2_700_000, 3, "B-text", creation: tie.AddDays(-10));
        await Row(tie, "N2Db", "0xQH_N2_D", "0xPH_N2_D1", 2_700_001, 5, "a-text", creation: tie.AddDays(-5));
        await Row(tie, "N2Db", "0xQH_N2_D", "0xPH_N2_D2", 2_700_500, 7, "C-text", creation: tie.AddDays(-5));
        await Row(tie, "N2Db", "0xQH_N2_D", "0xPH_N2_D2", 2_800_000, 9, "Z-text", nullCreation: true);
        await Row(M(90), "N2Db", "0xQH_N2_D", "0xPH_N2_D1", 2_700_002, 2, "D old");

        /* E: both keys NULL. */
        await Row(M(15), null, null, "0xPH_N2_E1", 2_500_000, 2, "E text");
        await Row(M(45), null, null, "0xPH_N2_E2", 2_500_001, 5, "E text");
        await Row(M(75), null, null, "0xPH_N2_E1", 2_500_002, 2, "E text");

        /* Below the cut. */
        await Row(M(25), "N2Db", "0xQH_N2_F", "0xPH_N2_F1", 1_000_000, 2, "F text");
        await Row(M(55), "N2Db", "0xQH_N2_F", "0xPH_N2_F1", 1_000_001, 2, "F text");
    }

    private static async Task<double> RowsResolvedAgainstTheDimensionAsync(
        NpgsqlConnection connection, string sql, DateTime windowStart, DateTime windowEnd, CancellationToken ct, bool upperBound)
    {
        await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection)
        {
            CommandTimeout = LiveTimeoutSeconds
        };
        AddWindowParameters(cmd, windowStart, windowEnd);

        /* #9943: PostgreSQL 17 writes each loop's average row count rounded to a whole number (18 writes the fraction), so a
           plan that resolved 20 rows over 8 loops reads as 22 there. The shipped read is bounded from above, so the
           rounding slack is taken out of its count. The old read is a floor, so its count stays as written. */
        return ExplainJoinProbe.RowsResolvedAgainst((string)(await cmd.ExecuteScalarAsync(ct))!, PayloadDimensions.QueryTextDimTable,
            rowAveragesRounded: upperBound && connection.PostgreSqlVersion.Major < 18);
    }

    private static async Task<List<JsonElement>> DrillDownRowsAsync(NpgsqlDataSource postgres, AnalysisContext context)
    {
        var finding = new AnalysisFinding
        {
            RootFactKey = "CPU_SQL_PERCENT",
            StoryPath = "CPU_SQL_PERCENT",
            /* #3859: the collector matches on PathKeys, not on a split of the rendered path. */
            PathKeys = ["CPU_SQL_PERCENT"],
            /* Past the display gate — below it the expensive drill-downs are skipped wholesale. */
            Severity = 1.0,
        };

        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);

        Assert.NotNull(finding.DrillDown);
        Assert.True(finding.DrillDown.TryGetValue("top_cpu_queries", out var raw), "top_cpu_queries was not collected");
        return [.. JsonSerializer.SerializeToElement(raw).EnumerateArray()];
    }

    private static async Task<List<object?[]>> ReadOracleAsync(
        NpgsqlConnection connection, DateTime windowStart, DateTime windowEnd, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(OracleSql, connection) { CommandTimeout = LiveTimeoutSeconds };
        AddWindowParameters(cmd, windowStart, windowEnd);

        var rows = new List<object?[]>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var row = new object?[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
            {
                row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            rows.Add(row);
        }

        return rows;
    }

    private static void AddWindowParameters(NpgsqlCommand cmd, DateTime windowStart, DateTime windowEnd)
    {
        cmd.Parameters.AddWithValue(TestServerId);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
    }

    /* ── The seed ──────────────────────────────────────────────────────────────────────────────────────
       Printed group g (0..4): four rows inside the window over two plans, row k pointing at dimension text
       DimText(g, k), which sorts by k, and row k sits k half hours before the newest, so the whole-window MAX
       wins on the group's OLDEST row (k = 3) and the newest time's text is row 0's. Group 1's newest row also
       carries inline legacy text, which the view's COALESCE prefers. Group 2's newest row points at a digest with
       no dimension row, so it prints no text although three older rows have one. Group 3's texts run past the
       500-character cut. Group 4 has three traps: a zero-CPU row inside the window that is NEWER than the newest
       row that spent CPU, a row before the window, and the same keys on another server, each with a text above
       every other. Crowd group c: three rows at a CPU below every printed group. */

    private static async Task SeedAsync(
        NpgsqlConnection connection, DateTime windowStart, DateTime windowEnd, CancellationToken ct)
    {
        for (var g = 0; g < Printed.Length; g++)
        {
            var (database, hash, cpu) = Printed[g];
            for (var k = 0; k < RowsPerPrintedGroup; k++)
            {
                var missingDimRow = g == 2 && k == 0;
                if (!missingDimRow)
                {
                    await InsertDimRowAsync(connection, Digest(g, k), DimText(g, k), ct);
                }

                await InsertRowAsync(connection, TestServerId, windowEnd.AddMinutes(-10 - (30 * k)), database, hash,
                    planHash: "0xPH_TC_" + g.ToString(CultureInfo.InvariantCulture) + "_" + (k % 2).ToString(CultureInfo.InvariantCulture),
                    cpuUs: cpu + k, maxDop: 1 + k,
                    inlineText: g == 1 && k == 0 ? InlineText(g) : null,
                    digest: Digest(g, k), ct);
            }
        }

        var (trapDatabase, trapHash, _) = Printed[4];
        await InsertDimRowAsync(connection, TrapDigest, TrapText, ct);
        await InsertRowAsync(connection, TestServerId, windowEnd.AddMinutes(-5), trapDatabase, trapHash,
            "0xPH_TC_TRAP", cpuUs: 0, maxDop: 1, inlineText: null, TrapDigest, ct);
        await InsertRowAsync(connection, TestServerId, windowStart.AddMinutes(-1), trapDatabase, trapHash,
            "0xPH_TC_TRAP", cpuUs: 50_000_000, maxDop: 1, inlineText: null, TrapDigest, ct);
        await InsertRowAsync(connection, OtherServerId, windowEnd.AddMinutes(-5), trapDatabase, trapHash,
            "0xPH_TC_TRAP", cpuUs: 50_000_000, maxDop: 1, inlineText: null, TrapDigest, ct);

        for (var c = 0; c < CrowdGroups; c++)
        {
            for (var k = 0; k < RowsPerCrowdGroup; k++)
            {
                var digest = Digest(100 + c, k);
                await InsertDimRowAsync(connection, digest, DimText(100 + c, k), ct);
                await InsertRowAsync(connection, TestServerId, windowEnd.AddMinutes(-15 - (30 * k)),
                    "TcTextDb" + (c % 3).ToString(CultureInfo.InvariantCulture),
                    "0xQH_TC_CROWD_" + c.ToString(CultureInfo.InvariantCulture),
                    "0xPH_TC_CROWD_" + c.ToString(CultureInfo.InvariantCulture),
                    cpuUs: 1_000_000 + c, maxDop: 2, inlineText: null, digest, ct);
            }
        }
    }

    private static async Task InsertRowAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTime, string? database, string? hash,
        string planHash, long cpuUs, long? maxDop, string? inlineText, byte[] digest, CancellationToken ct,
        DateTime? creationTime = null, bool nullCreationTime = false)
    {
        await using var cmd = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     creation_time, max_dop, delta_execution_count, delta_worker_time, delta_spills, query_text, query_text_digest)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 10, $10, $11, $12, $13)", connection) { CommandTimeout = LiveTimeoutSeconds };
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(serverId);
        cmd.Parameters.AddWithValue(TestServerName);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)database ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)hash ?? DBNull.Value });
        cmd.Parameters.AddWithValue(planHash);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
            Value = nullCreationTime ? DBNull.Value : DateTime.SpecifyKind(creationTime ?? collectionTime.AddDays(-1), DateTimeKind.Unspecified)
        });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = (object?)maxDop ?? DBNull.Value });
        cmd.Parameters.AddWithValue(cpuUs);
        cmd.Parameters.AddWithValue(cpuUs % 3);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)inlineText ?? DBNull.Value });
        cmd.Parameters.AddWithValue(digest);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertDimRowAsync(NpgsqlConnection connection, byte[] digest, string text, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3) ON CONFLICT (digest) DO NOTHING",
            connection) { CommandTimeout = LiveTimeoutSeconds };
        cmd.Parameters.AddWithValue(digest);
        cmd.Parameters.AddWithValue(text);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A digest unique to this class, so its dimension rows can be cleaned up by value.</summary>
    private static byte[] Digest(int group, int row) =>
        SHA256.HashData(Encoding.UTF8.GetBytes(
            string.Create(CultureInfo.InvariantCulture, $"#3959 top cpu text {TestServerId} {group} {row}")));

    private static byte[] TrapDigest => Digest(-1, -1);

    /// <summary>Sorts above every other text in the seed, so it wins if any trap row is read.</summary>
    private const string TrapText = "zzz /* a row outside the read's own filter */";

    /// <summary>Row <paramref name="row"/>'s text sorts by the row number, so MAX over the window is the group's
    /// oldest row, row 3, and the newest row, row 0, sorts lowest. Group 3's run past the 500-character cut.</summary>
    private static string DimText(int group, int row)
    {
        var head = string.Create(CultureInfo.InvariantCulture, $"SELECT /* group {group:D3} row {row} */ col FROM dbo.TopCpu{group}");
        return group == 3 ? head + " WHERE " + string.Concat(Enumerable.Repeat("col = 1 AND ", 60)) + "1 = 1" : head;
    }

    private static string InlineText(int group) =>
        string.Create(CultureInfo.InvariantCulture, $"WITH /* inline legacy text of group {group:D3} */ x AS (SELECT 1) SELECT * FROM x");

    private static async Task<NpgsqlConnection> OpenWithSearchPathAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection);
        await setPath.ExecuteNonQueryAsync(ct);
        return connection;
    }

    private static async Task DeleteTestRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var cmd = new NpgsqlCommand("DELETE FROM query_stats WHERE server_id IN ($1, $2)", connection)
        {
            CommandTimeout = LiveTimeoutSeconds
        })
        {
            cmd.Parameters.AddWithValue(TestServerId);
            cmd.Parameters.AddWithValue(OtherServerId);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        var digests = new List<byte[]> { TrapDigest };
        for (var g = 0; g < Printed.Length; g++)
        {
            for (var k = 0; k < RowsPerPrintedGroup; k++)
                digests.Add(Digest(g, k));
        }

        for (var c = 0; c < CrowdGroups; c++)
        {
            for (var k = 0; k < RowsPerCrowdGroup; k++)
                digests.Add(Digest(100 + c, k));
        }

        await using (var cmd = new NpgsqlCommand("WITH stamps AS (DELETE FROM query_text_dim_seen WHERE digest = ANY($1)) DELETE FROM query_text_dim WHERE digest = ANY($1)", connection)
        {
            CommandTimeout = LiveTimeoutSeconds
        })
        {
            cmd.Parameters.AddWithValue(digests.ToArray());
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }
}
