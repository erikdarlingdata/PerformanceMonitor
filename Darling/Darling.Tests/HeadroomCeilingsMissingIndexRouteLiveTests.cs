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
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11191: the missing_index plan read on a TimescaleDB store whose query_stats is a hypertable of one-day chunks, the older ones
/// compressed, with its io hourly refreshed over them. Where the measured coverage gives an hourly plan, the read finds each (hash,
/// database) pair and its newest hour in that relation and the raw rows at its edges, and reads one hour of raw rows per pair, then reads
/// the pairs whose newest hour holds no resolving plan together in two passes over the window. It answers the rows the raw read
/// (<see cref="DarlingHeadroomReader.CeilingsNewestPlansSql"/>) answers, except in the two cases its doc comment states, and a coverage
/// with no hourly plan, one that is not measured included, runs the raw read itself.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomCeilingsMissingIndexRouteLiveTests
{
    private const string BoxServer = "darling-headroom-mi-route-box";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);

    /* The clock: every read is anchored here, never the wall clock. */
    private static readonly DateTime End = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>A window start inside its hour: the rollup's first whole hour is 11-24 01:00, so [00:20, 01:00) reads raw.</summary>
    private static readonly DateTime StartInsideAnHour = new(2026, 11, 24, 0, 20, 0, DateTimeKind.Utc);

    /// <summary>A window start on the hour, below the raw floor, so the rollup's buckets start at the raw floor's hour.</summary>
    private static readonly DateTime StartBelowTheRawFloor = new(2026, 11, 22, 0, 0, 0, DateTimeKind.Utc);

    /* The io hourly is refreshed over [RollupFloor, RollupCeiling): the hours at and above the ceiling are raw only. */
    private static readonly DateTime RollupFloor = new(2026, 11, 21, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime RollupCeiling = new(2026, 11, 29, 12, 0, 0, DateTimeKind.Utc);

    /* Chunks (one day each) older than this are compressed: 11-22 to 11-27, and 11-28 and 11-29 are not. */
    private static readonly DateTime CompressBefore = new(2026, 11, 28, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>The oldest raw row once the older-than-the-raw-floor pair's raw rows are gone: 0xC3's.</summary>
    private static readonly DateTime OldestRaw = new(2026, 11, 24, 0, 40, 0, DateTimeKind.Utc);

    private static readonly Dictionary<string, string> Plans = new(StringComparer.Ordinal)
    {
        ["a_old"] = HeadroomCeilingsLinksLiveTests.Plan(("a_old", 10)),
        ["a_new"] = HeadroomCeilingsLinksLiveTests.Plan(("a_new", 11)),
        ["b"] = HeadroomCeilingsLinksLiveTests.Plan(("b", 12)),
        ["c"] = HeadroomCeilingsLinksLiveTests.Plan(("c", 13)),
        ["d_old"] = HeadroomCeilingsLinksLiveTests.Plan(("d_old", 14)),
        ["d_gone"] = HeadroomCeilingsLinksLiveTests.Plan(("d_gone", 15)),
        ["e_gz"] = HeadroomCeilingsLinksLiveTests.Plan(("e_gz", 16)),
        ["f_sales"] = HeadroomCeilingsLinksLiveTests.Plan(("f_sales", 17)),
        ["f_app_old"] = HeadroomCeilingsLinksLiveTests.Plan(("f_app_old", 18)),
        ["f_app"] = HeadroomCeilingsLinksLiveTests.Plan(("f_app", 19)),
        ["h_expired"] = HeadroomCeilingsLinksLiveTests.Plan(("h_expired", 20)),
        ["z_zero"] = HeadroomCeilingsLinksLiveTests.Plan(("z_zero", 21)),
        ["z_sales"] = HeadroomCeilingsLinksLiveTests.Plan(("z_sales", 22)),
        ["n_counted"] = HeadroomCeilingsLinksLiveTests.Plan(("n_counted", 23)),
        ["n_baseline"] = HeadroomCeilingsLinksLiveTests.Plan(("n_baseline", 24)),
        ["g_late"] = HeadroomCeilingsLinksLiveTests.Plan(("g_late", 25)),
        ["k_app"] = HeadroomCeilingsLinksLiveTests.Plan(("k_app", 26)),
        ["k_deep"] = HeadroomCeilingsLinksLiveTests.Plan(("k_deep", 27)),
        ["k_deeper"] = HeadroomCeilingsLinksLiveTests.Plan(("k_deeper", 28)),
        ["m_edge"] = HeadroomCeilingsLinksLiveTests.Plan(("m_edge", 29)),
        ["m_below"] = HeadroomCeilingsLinksLiveTests.Plan(("m_below", 30)),
        ["q_app"] = HeadroomCeilingsLinksLiveTests.Plan(("q_app", 31)),
        ["q_unstored"] = HeadroomCeilingsLinksLiveTests.Plan(("q_unstored", 32)),
        ["r_deep"] = HeadroomCeilingsLinksLiveTests.Plan(("r_deep", 33)),
        ["r_near"] = HeadroomCeilingsLinksLiveTests.Plan(("r_near", 34)),
        ["s_far"] = HeadroomCeilingsLinksLiveTests.Plan(("s_far", 35)),
        ["s_near"] = HeadroomCeilingsLinksLiveTests.Plan(("s_near", 36)),
        ["none"] = HeadroomCeilingsLinksLiveTests.Plan(),
    };

    /// <summary>The hashes the same-rows cases list: 0x07 stores no plan and 0x08's rows are older than the raw floor.</summary>
    private static readonly string[] SameRowHashes = ["0xA1", "0xB2", "0xC3", "0xD4", "0xE5", "0xF6", "0x07", "0x08"];

    private static int s_id;

    /// <summary>The scratch store's connection string with its password, which a data source's own ConnectionString leaves out.</summary>
    private static readonly AsyncLocal<string?> s_scratchConnectionString = new();

    private static async Task RowAsync(
        NpgsqlConnection c, CancellationToken ct, DateTime at, string database, string hash, int interval, string? plan = null, byte[]? digest = null)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml, query_plan_digest)
VALUES ($1, $2, $3, $4, $5, $6, $6 || '_SQL', 1000, 1000, 1, $7, $8, $9)", c);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, 5000L + Interlocked.Increment(ref s_id));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(at));
        command.Parameters.AddWithValue(BoxId);
        command.Parameters.AddWithValue(BoxServer);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(hash);
        command.Parameters.AddWithValue(interval);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = plan is null ? DBNull.Value : Plans[plan] });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = digest is null ? DBNull.Value : digest });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DimensionAsync(NpgsqlConnection c, CancellationToken ct, byte[] digest, byte[]? gz)
    {
        await using var command = new NpgsqlCommand("INSERT INTO collect.query_plan_dim (digest, query_plan_gz, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", c);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = digest });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = gz is null ? DBNull.Value : gz });
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(End));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static DateTime At(int day, int hour, int minute) => new(2026, 11, day, hour, minute, 0, DateTimeKind.Utc);

    /// <summary>
    /// The rows: 0xA1 in the rollup's hours and in raw rows above them, 0xB2 only above the rollup's ceiling, 0xC3 only in the hour the
    /// inside-an-hour start cuts, 0xD4 whose newest hour's rows name a digest whose dimension row holds neither text nor gz, over an older
    /// inline plan, 0xE5 resolving through a gz dimension row, 0xF6 in two databases, 0x07 with no plan, and 0x08 whose raw rows are gone,
    /// so only the rollup holds its hour. 0x0D's only rows in Zero are zero-interval rows, and 0x0E's newest plan is on a zero-interval row
    /// in a rollup hour after its newest counted hour. 0x31 to 0x33 give the pairs whose newest hour holds no plan a plan, none, or one far
    /// below that hour, and 0x41 and 0x42 name a digest with no dimension row.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await RowAsync(c, ct, At(25, 10, 30), "Sales", "0xA1", 60, "a_old");
        await RowAsync(c, ct, At(29, 15, 30), "Sales", "0xA1", 60, "a_new");
        await RowAsync(c, ct, At(29, 16, 30), "Sales", "0xA1", 60);
        await RowAsync(c, ct, At(29, 20, 10), "Sales", "0xB2", 60, "b");
        await RowAsync(c, ct, OldestRaw, "Sales", "0xC3", 60, "c");
        await RowAsync(c, ct, At(26, 10, 30), "Sales", "0xD4", 60, "d_old");
        var gone = PayloadDimensions.Digest(Plans["d_gone"]);
        await DimensionAsync(c, ct, gone, null);
        await RowAsync(c, ct, At(27, 10, 15), "Sales", "0xD4", 60, digest: gone);
        await RowAsync(c, ct, At(27, 10, 45), "Sales", "0xD4", 60, digest: gone);
        var gz = PayloadDimensions.Digest(Plans["e_gz"]);
        await DimensionAsync(c, ct, gz, PayloadDimensions.CompressContent(Plans["e_gz"]));
        await RowAsync(c, ct, At(26, 8, 30), "Sales", "0xE5", 60, digest: gz);
        await RowAsync(c, ct, At(25, 12, 30), "Sales", "0xF6", 60, "f_sales");
        await RowAsync(c, ct, At(27, 9, 30), "App", "0xF6", 60, "f_app_old");
        await RowAsync(c, ct, At(28, 13, 30), "App", "0xF6", 60, "f_app");
        await RowAsync(c, ct, At(25, 14, 30), "Sales", "0x07", 60);
        await RowAsync(c, ct, At(25, 15, 30), "App", "0x07", 60);
        await RowAsync(c, ct, At(23, 10, 30), "Sales", "0x08", 60, "h_expired");
        await RowAsync(c, ct, At(26, 11, 30), "Zero", "0x0D", 0, "z_zero");
        await RowAsync(c, ct, At(26, 12, 30), "Sales", "0x0D", 60, "z_sales");
        await RowAsync(c, ct, At(26, 14, 30), "Sales", "0x0E", 60, "n_counted");
        await RowAsync(c, ct, At(27, 14, 30), "Sales", "0x0E", 0, "n_baseline");

        /* 0x31: three databases, no plan in any row. */
        await RowAsync(c, ct, At(27, 15, 30), "Sales", "0x31", 60);
        await RowAsync(c, ct, At(26, 9, 10), "Sales", "0x31", 60);
        await RowAsync(c, ct, At(27, 16, 30), "App", "0x31", 60);
        await RowAsync(c, ct, At(25, 3, 10), "App", "0x31", 60);
        await RowAsync(c, ct, At(28, 3, 30), "Tenant01", "0x31", 60);

        /* 0x32: Sales' newest hour (11-27 12:00) holds no plan and its plans are 6 h 10 min and more below that hour, App's newest hour holds one. */
        await RowAsync(c, ct, At(27, 12, 30), "Sales", "0x32", 60);
        await RowAsync(c, ct, At(27, 5, 50), "Sales", "0x32", 60, "k_deep");
        await RowAsync(c, ct, At(26, 20, 0), "Sales", "0x32", 60, "k_deeper");
        await RowAsync(c, ct, At(27, 12, 20), "App", "0x32", 60, "k_app");

        /* 0x33: Sales' newest hour (11-27 14:00) holds no plan, one plan is on the hour 6 hours below the oldest newest hour of the unanswered
           pairs (11-27 06:00), and an older one a minute below it. */
        await RowAsync(c, ct, At(27, 14, 30), "Sales", "0x33", 60);
        await RowAsync(c, ct, At(27, 6, 0), "Sales", "0x33", 60, "m_edge");
        await RowAsync(c, ct, At(27, 5, 59), "Sales", "0x33", 60, "m_below");

        /* 0x41: Sales' only digest has no dimension row, App holds a plan. 0x42: its only digest has no dimension row. */
        var unstored = PayloadDimensions.Digest(Plans["q_unstored"]);
        await RowAsync(c, ct, At(27, 10, 30), "Sales", "0x41", 60, digest: unstored);
        await RowAsync(c, ct, At(27, 11, 30), "Sales", "0x41", 60, digest: unstored);
        await RowAsync(c, ct, At(27, 11, 20), "App", "0x41", 60, "q_app");
        await RowAsync(c, ct, At(27, 9, 30), "Sales", "0x42", 60, digest: unstored);

        /* 0x51 and 0x54 (#11315): Sales' newest hour (11-27 12:00) holds a row with no plan, and its older plan is on a row that holds only a
           digest, whose dimension row holds gz. 0x51's is 9 hours below that hour, in the second pass (the first pass's floor is 11-27 06:00),
           0x54's is 4 hours below it, in the first. */
        var deep = PayloadDimensions.Digest(Plans["r_deep"]);
        await DimensionAsync(c, ct, deep, PayloadDimensions.CompressContent(Plans["r_deep"]));
        await RowAsync(c, ct, At(27, 12, 30), "Sales", "0x51", 60);
        await RowAsync(c, ct, At(27, 3, 30), "Sales", "0x51", 60, digest: deep);
        var near = PayloadDimensions.Digest(Plans["r_near"]);
        await DimensionAsync(c, ct, near, PayloadDimensions.CompressContent(Plans["r_near"]));
        await RowAsync(c, ct, At(27, 12, 30), "Sales", "0x54", 60);
        await RowAsync(c, ct, At(27, 8, 30), "Sales", "0x54", 60, digest: near);

        /* 0x52 and 0x53 (#11315): rows of Sales' pair share one digest whose dimension row holds no text. The newer holds only the digest
           and does not resolve, the oldest holds its own text and does. 0x52's rows below the newest hour are in the second pass, 0x53's
           in the first. */
        var far = PayloadDimensions.Digest(Plans["s_far"]);
        await DimensionAsync(c, ct, far, null);
        await RowAsync(c, ct, At(27, 12, 30), "Sales", "0x52", 60, digest: far);
        await RowAsync(c, ct, At(27, 4, 0), "Sales", "0x52", 60, digest: far);
        await RowAsync(c, ct, At(27, 3, 0), "Sales", "0x52", 60, "s_far", far);
        var nearText = PayloadDimensions.Digest(Plans["s_near"]);
        await DimensionAsync(c, ct, nearText, null);
        await RowAsync(c, ct, At(27, 12, 30), "Sales", "0x53", 60, digest: nearText);
        await RowAsync(c, ct, At(27, 8, 0), "Sales", "0x53", 60, "s_near", nearText);
    }

    /// <summary>The seeded, refreshed and compressed store every test clones. Its dates are fixed, so it does not age.</summary>
    private static readonly PreparedStore Seeded = new(PreparedStore.Aggregates, async (c, _, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(c, ct, "SELECT set_chunk_time_interval('collect.query_stats', INTERVAL '1 day')");
        await DarlingMcpTestData.ExecAsync(c, ct, TimescaleSupport.EnableCompressionSql(QueryStatsCollector.Instance));
        await PgTableTuning.ApplyAsync(c, NullLogger.Instance, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, BoxId, BoxServer, ct);
        await SeedAsync(c, ct);
        await RefreshAsync(c, ct, RollupFloor, RollupCeiling);
        /* 0x08's raw rows expire after the rollup holds their hour, as raw retention drops them. */
        await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats WHERE query_hash = '0x08'");
        await DarlingMcpTestData.ExecAsync(c, ct,
            "SELECT compress_chunk(k, if_not_compressed => true) FROM show_chunks('collect.query_stats', older_than => $1::timestamp) AS k",
            DarlingMcpTestData.Naive(CompressBefore));
        await using (var count = new NpgsqlCommand(
            "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats' AND is_compressed", c))
        {
            Assert.True(Convert.ToInt64(await count.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) >= 2, "fewer than two compressed query_stats chunks");
        }

        await using (var oldest = new NpgsqlCommand("SELECT min(collection_time) FROM collect.query_stats", c))
        {
            Assert.Equal(DarlingMcpTestData.Naive(OldestRaw), (DateTime)(await oldest.ExecuteScalarAsync(ct))!);
        }

        await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_stats");
    });

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the missing_index route live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await Seeded.CloneAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            s_scratchConnectionString.Value = scratch.ConnectionString;
            await body(postgres, c, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task RefreshAsync(NpgsqlConnection c, CancellationToken ct, DateTime from, DateTime to)
    {
        await using var refresh = new NpgsqlCommand(
            $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", c);
        refresh.Parameters.AddWithValue(DarlingMcpTestData.Naive(from));
        refresh.Parameters.AddWithValue(DarlingMcpTestData.Naive(to));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A measured coverage: the interval and io hourlies holding [<paramref name="floor"/>, <paramref name="ceiling"/>), the legacy
    /// hourlies empty, and the oldest raw query_stats row at <paramref name="rawOldest"/>, or none measured when it is null.</summary>
    private static Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> Measured(DateTime floor, DateTime ceiling, DateTime? rawOldest)
    {
        string[] views =
        [
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
        ];
        var oldest = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (rawOldest is DateTime raw)
        {
            oldest["query_stats"] = DarlingMcpTestData.Naive(raw);
        }

        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(floor), StringComparer.Ordinal),
            oldest,
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(ceiling), StringComparer.Ordinal));
        return (_, _) => ValueTask.FromResult(coverage);
    }

    private static readonly Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> Unmeasured = (_, _) => ValueTask.FromResult(
        new RollupCoverage(new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal)));

    private static string Label(DarlingHeadroomReader.CeilingsNewestPlan p) =>
        FormattableString.Invariant($"{p.Hash} {p.Database} {p.SeenUtc:MM-dd HH:mm} {Plans.FirstOrDefault(x => x.Value == p.Xml).Key ?? "unknown plan"}");

    private static string[] Labels(IEnumerable<DarlingHeadroomReader.CeilingsNewestPlan> plans) =>
        plans.Select(Label).OrderBy(x => x, StringComparer.Ordinal).ToArray();

    private static async Task<(string[] Routed, string[] Raw, string? Relation)> BothAsync(
        NpgsqlDataSource postgres, DateTime start, string[] hashes, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        CancellationToken ct)
    {
        var (routed, relation) = await DarlingHeadroomReader.ReadCeilingsNewestPlansAsync(postgres, BoxId, start, End, hashes, 30, coverageOf, ct);
        var raw = await DarlingHeadroomReader.ReadCeilingsNewestPlansRawAsync(postgres, BoxId, start, End, hashes, 30, ct);
        return (Labels(routed), Labels(raw), relation);
    }

    /// <summary>The rows both windows answer: every case's pair, 0x07 (no plan) and 0x08 (raw rows gone) with none.</summary>
    private static readonly string[] Expected =
    [
        "0xA1 Sales 11-29 15:30 a_new",
        "0xB2 Sales 11-29 20:10 b",
        "0xC3 Sales 11-24 00:40 c",
        "0xD4 Sales 11-26 10:30 d_old",
        "0xE5 Sales 11-26 08:30 e_gz",
        "0xF6 App 11-28 13:30 f_app",
        "0xF6 Sales 11-25 12:30 f_sales",
    ];

    /// <summary>
    /// The routed read answers the raw read's rows in both windows: a start inside an hour (0xC3 read from the raw rows below the
    /// rollup's first whole hour) and a start below the raw floor (0xC3 in the rollup's first bucket, and 0x08's bucket, older than the
    /// raw floor, not read). 0xA1's newest hour and 0xB2's only hour are above the rollup's ceiling, 0xD4's newest hour holds no
    /// resolving plan so its older one is found, 0xE5's plan resolves through gz, and 0xF6 has a row per database. WithoutPlan counts
    /// 0x07 and 0x08.
    /// </summary>
    [Fact]
    public async Task TheRoutedReadAnswersTheRawReadsRows_InAWindowStartingInsideAnHour_AndBelowTheRawFloor()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            foreach (var start in new[] { StartInsideAnHour, StartBelowTheRawFloor })
            {
                var (routed, raw, relation) = await BothAsync(postgres, start, SameRowHashes, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.NotNull(relation);
                Assert.Contains(TimescaleSupport.QueryStatsIoHourlyView, relation, StringComparison.Ordinal);
                Assert.Equal(Expected, raw);
                Assert.Equal(raw, routed);

                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, start, End, SameRowHashes, 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(2, read.WithoutPlan);
                Assert.Contains("a_new", Assert.Single(read.Links["0xA1"]).Index!.Table, StringComparison.Ordinal);
                Assert.Equal(new[] { "App", "Sales" }, read.Links["0xF6"].Select(l => l.DatabaseName).OrderBy(x => x, StringComparer.Ordinal));
            }
        });
    }

    /// <summary>
    /// The two stated differences: 0x0D's only rows in Zero inside the rollup's hours are zero-interval rows, which the io hourly leaves
    /// out, so the routed read has no Zero pair and shows no plan there, while the raw read does. 0x0E's newest plan is on a zero-interval
    /// row a day after its newest counted hour, so the routed read shows the counted hour's plan, and the raw read the newer one.
    /// </summary>
    [Fact]
    public async Task AZeroIntervalOnlyDatabaseHasNoPair_AndANewerZeroIntervalPlanGivesWayToTheNewestCountedHour()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var (routed, raw, relation) = await BothAsync(postgres, StartInsideAnHour, ["0x0D", "0x0E"], Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
            Assert.NotNull(relation);
            Assert.Equal(new[] { "0x0D Sales 11-26 12:30 z_sales", "0x0D Zero 11-26 11:30 z_zero", "0x0E Sales 11-27 14:30 n_baseline" }, raw);
            Assert.Equal(new[] { "0x0D Sales 11-26 12:30 z_sales", "0x0E Sales 11-26 14:30 n_counted" }, routed);
        });
    }

    /// <summary>
    /// A measured rollup that serves no whole hour of the window gives no hourly plan, so the raw read runs, with the raw read's answer. A
    /// coverage that is not measured runs the raw read too: the io hourly, refreshed here to an hour before the window's end, is never
    /// trusted to hold a pair, so 0x09, seen only in raw rows after that refresh, keeps its row and its link.
    /// </summary>
    [Fact]
    public async Task AMeasuredRollupServingNoWholeHour_AndAnUnmeasuredCoverage_RunTheRawRead()
    {
        await WithStoreAsync(async (postgres, c, ct) =>
        {
            var none = await BothAsync(postgres, StartInsideAnHour, SameRowHashes, Measured(RollupFloor, StartInsideAnHour, OldestRaw), ct);
            Assert.Null(none.Relation);
            Assert.Equal(Expected, none.Raw);
            Assert.Equal(none.Raw, none.Routed);
            var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                postgres, BoxId, StartInsideAnHour, End, SameRowHashes, 30, Measured(RollupFloor, StartInsideAnHour, OldestRaw), ct);
            Assert.Equal(2, read.WithoutPlan);

            await RefreshAsync(c, ct, RollupCeiling, End.AddHours(-1));
            await RowAsync(c, ct, At(29, 23, 30), "Sales", "0x09", 60, "g_late");
            string[] hashes = [.. SameRowHashes, "0x09"];
            var unmeasured = await BothAsync(postgres, StartInsideAnHour, hashes, Unmeasured, ct);
            Assert.Equal(Expected.Append("0x09 Sales 11-29 23:30 g_late").OrderBy(x => x, StringComparer.Ordinal), unmeasured.Raw);
            Assert.Equal(unmeasured.Raw, unmeasured.Routed);
            Assert.Null(unmeasured.Relation);
            var links = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(postgres, BoxId, StartInsideAnHour, End, hashes, 30, Unmeasured, ct);
            Assert.Contains("g_late", Assert.Single(links.Links["0x09"]).Index!.Table, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A measured coverage that measured no oldest raw query_stats row reads the rollup's buckets from the plan's first hour, with no
    /// clip, and answers the raw read's rows: 0xC3's only row is in the rollup's first buckets, and 0x08's bucket, whose raw rows are
    /// gone, finds no plan.
    /// </summary>
    [Fact]
    public async Task AMeasuredCoverageWithNoOldestRawRow_ReadsTheRollupWithNoClip_AndAnswersTheRawReadsRows()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var (routed, raw, relation) = await BothAsync(postgres, StartBelowTheRawFloor, SameRowHashes, Measured(RollupFloor, RollupCeiling, null), ct);
            Assert.NotNull(relation);
            Assert.Contains(TimescaleSupport.QueryStatsIoHourlyView, relation, StringComparison.Ordinal);
            Assert.Equal(Expected, raw);
            Assert.Equal(raw, routed);
            var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                postgres, BoxId, StartBelowTheRawFloor, End, SameRowHashes, 30, Measured(RollupFloor, RollupCeiling, null), ct);
            Assert.Equal(2, read.WithoutPlan);
        });
    }

    /// <summary>
    /// The pairs whose newest hour holds no resolving plan are read together and answer the raw read's rows (#11191). 0x31 has three
    /// databases and no plan in any row, so none of its pairs has a row. 0x32's Sales pair holds its plans more than 6 hours below its
    /// newest hour, below the first pass's floor (6 hours below the oldest newest hour of the unanswered pairs, 11-27 06:00), so the second
    /// pass answers it with the newest of them, while its App pair is answered inside its newest hour. 0x33 holds a plan on the first pass's
    /// floor and an older one a minute below it, and its answer is the one on the floor.
    /// </summary>
    [Fact]
    public async Task UnansweredPairsOfOneHashWithNoPlan_AndAPairWhosePlanIsBelowTheFirstPass_AnswerTheRawReadsRows()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            string[] hashes = ["0x31", "0x32", "0x33"];
            foreach (var start in new[] { StartInsideAnHour, StartBelowTheRawFloor })
            {
                var (routed, raw, relation) = await BothAsync(postgres, start, hashes, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.NotNull(relation);
                Assert.Equal(new[] { "0x32 App 11-27 12:20 k_app", "0x32 Sales 11-27 05:50 k_deep", "0x33 Sales 11-27 06:00 m_edge" }, raw);
                Assert.Equal(raw, routed);

                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, start, End, hashes, 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(1, read.WithoutPlan);
                Assert.Empty(read.Links["0x31"]);
                Assert.Equal(new[] { "App", "Sales" }, read.Links["0x32"].Select(l => l.DatabaseName).OrderBy(x => x, StringComparer.Ordinal));
                Assert.Contains("k_deep", read.Links["0x32"].Single(l => l.DatabaseName == "Sales").Index!.Table, StringComparison.Ordinal);
                Assert.Contains("m_edge", Assert.Single(read.Links["0x33"]).Index!.Table, StringComparison.Ordinal);
            }
        });
    }

    /// <summary>
    /// A pair whose only digest has no dimension row has no plan to find (#11191): 0x41's Sales rows name such a digest, and its App row holds
    /// a plan, so only App answers. 0x42's only digest has no dimension row, so it has no row and no link.
    /// </summary>
    [Fact]
    public async Task APairWhoseOnlyDigestHasNoDimensionRow_HasNoRow_AndItsSiblingDatabaseKeepsItsPlan()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            string[] hashes = ["0x41", "0x42"];
            foreach (var start in new[] { StartInsideAnHour, StartBelowTheRawFloor })
            {
                var (routed, raw, relation) = await BothAsync(postgres, start, hashes, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.NotNull(relation);
                Assert.Equal(new[] { "0x41 App 11-27 11:20 q_app" }, raw);
                Assert.Equal(raw, routed);

                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, start, End, hashes, 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(1, read.WithoutPlan);
                Assert.Equal("App", Assert.Single(read.Links["0x41"]).DatabaseName);
                Assert.Empty(read.Links["0x42"]);
            }
        });
    }

    /// <summary>
    /// A pair's older answer can be a row that holds only a digest, whose dimension row holds the plan (#11315). The pairs' newest hour holds
    /// no plan, so the read goes to the two passes: 0x54's answer is a digest-only row in the first pass and 0x51's one in the second.
    /// </summary>
    [Fact]
    public async Task AnOlderAnswerOnARowHoldingOnlyADigest_IsFound_InEachPass()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            string[] hashes = ["0x51", "0x54"];
            foreach (var start in new[] { StartInsideAnHour, StartBelowTheRawFloor })
            {
                var (routed, raw, relation) = await BothAsync(postgres, start, hashes, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.NotNull(relation);
                Assert.Equal(new[] { "0x51 Sales 11-27 03:30 r_deep", "0x54 Sales 11-27 08:30 r_near" }, raw);
                Assert.Equal(raw, routed);
            }
        });
    }

    /// <summary>
    /// Two rows of one pair with one digest, the newer holding only the digest (whose dimension row holds no text, so it does not resolve)
    /// and the older holding its own text, answer with the older row (#11315). The groups are told apart by whether the row holds its own
    /// text, else the newer row stands for both and the pair has no answer. 0x53's older row is in the first pass, 0x52's in the second.
    /// </summary>
    [Fact]
    public async Task TwoRowsOfOnePairWithOneDigest_OneHoldingItsOwnText_AnswerWithTheRowThatResolves()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            string[] hashes = ["0x52", "0x53"];
            foreach (var start in new[] { StartInsideAnHour, StartBelowTheRawFloor })
            {
                var (routed, raw, relation) = await BothAsync(postgres, start, hashes, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.NotNull(relation);
                Assert.Equal(new[] { "0x52 Sales 11-27 03:00 s_far", "0x53 Sales 11-27 08:00 s_near" }, raw);
                Assert.Equal(raw, routed);
            }
        });
    }

    /// <summary>Every seeded hash the raw read and the routed read answer alike (0x0D and 0x0E are the stated differences).</summary>
    private static readonly string[] EveryAlikeHash =
        [.. SameRowHashes, "0x31", "0x32", "0x33", "0x41", "0x42", "0x51", "0x52", "0x53", "0x54"];

    /// <summary>
    /// #11191: the two-statement read answers the raw read's rows, in the raw read's order, over every seeded shape at once: pairs with no
    /// plan (0x31, 0x07), pairs answered by the first older-plan pass and by the second (0x32, 0x33, 0x51, 0x52, 0x53, 0x54), a pair whose
    /// only digest has no dimension row (0x41, 0x42), and pairs the first statement answers. Order is compared as returned.
    /// </summary>
    [Fact]
    public async Task TheTwoStatementRead_AnswersTheRawReadsRowsInTheRawReadsOrder_OverEveryShapeAtOnce()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            foreach (var start in new[] { StartInsideAnHour, StartBelowTheRawFloor })
            {
                var (routed, relation) = await DarlingHeadroomReader.ReadCeilingsNewestPlansAsync(
                    postgres, BoxId, start, End, EveryAlikeHash, 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                var raw = await DarlingHeadroomReader.ReadCeilingsNewestPlansRawAsync(postgres, BoxId, start, End, EveryAlikeHash, 30, ct);
                Assert.NotNull(relation);
                Assert.Contains("0x51 Sales 11-27 03:30 r_deep", raw.Select(Label));
                Assert.Contains("0x33 Sales 11-27 06:00 m_edge", raw.Select(Label));
                Assert.Equal(raw.Select(Label).ToArray(), routed.Select(Label).ToArray());
            }
        });
    }

    /// <summary>
    /// #11191: the older-plan statement is sent only when the first one returned a pair with no plan in its newest hour. Counted through the
    /// seam that runs before each send: 0xB2, 0xC3 and 0xF6 hold a plan in their newest hour, so the first statement answers them and the
    /// second is not sent, and 0x31 sends it once.
    /// </summary>
    [Fact]
    public async Task TheOlderPlanStatement_IsNotSent_WhenNoPairIsMissed_AndIsSentOnce_WhenOneIs()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var sends = 0;
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ =>
            {
                sends++;
                return Task.CompletedTask;
            };
            try
            {
                var answered = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, ["0xB2", "0xC3", "0xF6"], 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(0, sends);
                Assert.Equal(0, answered.NotSearched);
                Assert.Equal(0, answered.WithoutPlan);
                Assert.All(answered.Links.Values, l => Assert.NotEmpty(l));

                var missed = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, ["0xB2", "0x31"], 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(1, sends);
                Assert.Equal(0, missed.NotSearched);
                Assert.Equal(1, missed.WithoutPlan);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>A row like <see cref="RowAsync"/>'s with no plan and the size its plan had when it was measured.</summary>
    private static async Task SizedRowAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string database, string hash, long bytes)
    {
        await RowAsync(c, ct, at, database, hash, 60);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "UPDATE collect.query_stats SET query_plan_xml_bytes = $4 WHERE server_id = $1 AND query_hash = $2 AND collection_time = $3",
            BoxId, hash, DarlingMcpTestData.Naive(at), bytes);
    }

    /* Rows above the rollup's ceiling, which are raw only: 0x61's newest plan is over the capture cap, with a stored plan 5 hours older. 0x62's
       newest row holds no plan and no size, with a stored plan 5 hours older. */
    private static async Task SeedOverCapAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await RowAsync(c, ct, At(29, 15, 30), "Sales", "0x61", 60, "b");
        await SizedRowAsync(c, ct, At(29, 20, 30), "Sales", "0x61", QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes + 1L);
        await RowAsync(c, ct, At(29, 15, 30), "Sales", "0x62", 60, "c");
        await RowAsync(c, ct, At(29, 20, 30), "Sales", "0x62", 60);
    }

    /// <summary>
    /// #14205: 0x61's newest plan is over the capture cap, so its older stored plan is not the one it runs with. The older-plan statement is
    /// not sent, no link shows, and the hash counts as too large and not as having no stored plan, on the routed and on the raw read.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APairWhoseNewestPlanIsOverTheCap_IsNotSearchedForAnOlderOne_AndCountsAsTooLarge(bool routed)
    {
        await WithStoreAsync(async (postgres, c, ct) =>
        {
            await SeedOverCapAsync(c, ct);
            var sends = 0;
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ =>
            {
                sends++;
                return Task.CompletedTask;
            };
            try
            {
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, ["0x61"], 30, routed ? Measured(RollupFloor, RollupCeiling, OldestRaw) : Unmeasured, ct);
                Assert.Equal(0, sends);
                Assert.Empty(read.Links["0x61"]);
                Assert.Equal((0, 0, 1), (read.WithoutPlan, read.NotSearched, read.PlanTooLarge));

                /* A stored plan earlier in the newest hour still gives its link, and then nothing counts as too large. */
                await RowAsync(c, ct, At(29, 20, 10), "Sales", "0x61", 60, "a_new");
                read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, ["0x61"], 30, routed ? Measured(RollupFloor, RollupCeiling, OldestRaw) : Unmeasured, ct);
                Assert.Contains("a_new", Assert.Single(read.Links["0x61"]).Index!.Table, StringComparison.Ordinal);
                Assert.Equal((0, 0, 0), (read.WithoutPlan, read.NotSearched, read.PlanTooLarge));
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>
    /// #14205: beside an over-cap pair, a pair whose newest row holds no plan and no size is still searched, alone. A second database of the
    /// over-cap hash that holds a plan keeps its link, or has none when that plan asks for no index. The hash counts as too large in both cases,
    /// because the first database's link may be missing. The raw read answers the same.
    /// </summary>
    [Fact]
    public async Task BesideAnOverCapPair_APairWithNoPlanAndNoSize_IsStillSearched_AndASiblingDatabaseKeepsItsLink()
    {
        await WithStoreAsync(async (postgres, c, ct) =>
        {
            await SeedOverCapAsync(c, ct);
            var sends = 0;
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ =>
            {
                sends++;
                return Task.CompletedTask;
            };
            try
            {
                async Task<string> AnswerAsync(Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf)
                {
                    var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                        postgres, BoxId, StartInsideAnHour, End, ["0x61", "0x62"], 30, coverageOf, ct);
                    var links = read.Links.OrderBy(p => p.Key, StringComparer.Ordinal).SelectMany(p => p.Value.Select(l => $"{p.Key} {l.DatabaseName}"));
                    return FormattableString.Invariant($"{string.Join(", ", links)} | without {read.WithoutPlan} | too large {read.PlanTooLarge} | not searched {read.NotSearched}");
                }

                const string Before = "0x62 Sales | without 0 | too large 1 | not searched 0";
                Assert.Equal(Before, await AnswerAsync(Measured(RollupFloor, RollupCeiling, OldestRaw)));
                Assert.Equal(1, sends);
                Assert.Equal(Before, await AnswerAsync(Unmeasured));

                await RowAsync(c, ct, At(29, 20, 10), "App", "0x61", 60, "f_app");
                const string WithSibling = "0x61 App, 0x62 Sales | without 0 | too large 1 | not searched 0";
                Assert.Equal(WithSibling, await AnswerAsync(Measured(RollupFloor, RollupCeiling, OldestRaw)));
                Assert.Equal(WithSibling, await AnswerAsync(Unmeasured));

                await RowAsync(c, ct, At(29, 20, 15), "App", "0x61", 60, "none");
                Assert.Equal(Before, await AnswerAsync(Measured(RollupFloor, RollupCeiling, OldestRaw)));
                Assert.Equal(Before, await AnswerAsync(Unmeasured));

                /* A third database of 0x61 needs the search and the search fails: both reasons count the hash. */
                await RowAsync(c, ct, At(29, 20, 30), "Ops", "0x61", 60);
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ => throw new InvalidOperationException("the older-plan statement fails");
                Assert.Equal(" | without 0 | too large 1 | not searched 2", await AnswerAsync(Measured(RollupFloor, RollupCeiling, OldestRaw)));
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>
    /// #11191: the older-plan statement fails, or stalls until the read's bound cancels it (a 2 s bound the read owns, the caller's own
    /// token untouched). The first statement's links stand: 0xB2's, and 0x32's App link answered in its newest hour. 0x31 and 0x32 are counted
    /// as not searched, and not as having no stored plan, though 0x31 has none. The links_note sentence carries the count. With the older
    /// statement allowed, 0x32 also shows its Sales link and 0x31 counts as having no plan.
    /// </summary>
    [Fact]
    public async Task AnOlderPlanStatement_ThatFailsOrRunsPastTheBound_KeepsTheFirstStatementsLinks_AndCountsTheHashesNotSearched()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            string[] hashes = ["0xB2", "0x31", "0x32"];
            var coverage = Measured(RollupFloor, RollupCeiling, OldestRaw);
            var control = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(postgres, BoxId, StartInsideAnHour, End, hashes, 30, coverage, ct);
            Assert.Equal(1, control.WithoutPlan);
            Assert.Equal(0, control.NotSearched);
            Assert.Equal(2, control.Links["0x32"].Count);

            var seams = new (Func<CancellationToken, Task> Seam, OlderPlanEnd End)[]
            {
                (_ => throw new InvalidOperationException("the older-plan statement fails"), OlderPlanEnd.Failed),
                (token => Task.Delay(Timeout.Infinite, token), OlderPlanEnd.Bound),
            };
            try
            {
                foreach (var (seam, expectedEnd) in seams)
                {
                    DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = seam;
                    var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                        postgres, BoxId, StartInsideAnHour, End, hashes, 30, coverage, TimeSpan.FromSeconds(2), ct);
                    Assert.Single(read.Links["0xB2"]);
                    Assert.Equal("App", Assert.Single(read.Links["0x32"]).DatabaseName);
                    Assert.Empty(read.Links["0x31"]);
                    Assert.Equal(2, read.NotSearched);
                    Assert.Equal(0, read.WithoutPlan);
                    Assert.Equal(expectedEnd, read.NotSearchedEnd);
                    Assert.StartsWith("2 listed queries may lack a missing_index link from a stored plan the search did not reach", DarlingMcpHeadroomCeilings.NotSearchedNote(read.NotSearched, read.NotSearchedEnd), StringComparison.Ordinal);
                }
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }

            using var cancelled = CancellationTokenSource.CreateLinkedTokenSource(ct);
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = token =>
            {
                cancelled.Cancel();
                token.ThrowIfCancellationRequested();
                return Task.CompletedTask;
            };
            try
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, hashes, 30, coverage, cancelled.Token));
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    private sealed class OlderPlanLog : ILogger
    {
        public List<(LogLevel Level, Exception? Exception, string Message)> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add((logLevel, exception, formatter(state, exception)));
    }

    private static readonly string[] OlderPlanHashes = ["0xB2", "0x31", "0x32"];

    /// <summary>
    /// #11385: the older-plan statement throws something that is not the read's own time. The first statement's links stand (0xB2's, and
    /// 0x32's App link), 0x31 and 0x32 are not searched, the note says the older-plan search failed and to see the service log, and the
    /// failure is logged once, at Warning, with its exception.
    /// </summary>
    [Fact]
    public async Task AFailedOlderPlanStatement_KeepsTheFirstStatementsLinks_SaysItFailed_AndLogsOneWarning()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var log = new OlderPlanLog();
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ => throw new InvalidOperationException("the older-plan statement fails");
            try
            {
                var (read, note) = await DarlingMcpHeadroomCeilings.ReadMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, OlderPlanHashes, 30, log, ct, ct, Measured(RollupFloor, RollupCeiling, OldestRaw));
                Assert.Null(note);
                Assert.NotNull(read);
                Assert.Single(read.Links["0xB2"]);
                Assert.Equal("App", Assert.Single(read.Links["0x32"]).DatabaseName);
                Assert.Equal(2, read.NotSearched);
                Assert.Equal(OlderPlanEnd.Failed, read.NotSearchedEnd);
                var sentence = DarlingMcpHeadroomCeilings.NotSearchedNote(read.NotSearched, read.NotSearchedEnd);
                Assert.Contains("the older-plan search failed, see the service log", sentence, StringComparison.Ordinal);
                Assert.DoesNotContain("ran out of time", sentence, StringComparison.Ordinal);
                var warning = Assert.Single(log.Lines, l => l.Level >= LogLevel.Warning);
                Assert.IsType<InvalidOperationException>(warning.Exception);
                Assert.Single(log.Lines);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>
    /// #11385: the older-plan statement waits on its token and the read's bound (shortened to 2 s) ends it. The note says the older-plan
    /// search ran out of time, and nothing is logged at Warning, as the bound is the read's own time and not a failure.
    /// </summary>
    [Fact]
    public async Task AnOlderPlanStatementEndedByTheBound_SaysItRanOutOfTime_AndLogsNothing()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var log = new OlderPlanLog();
            DarlingMcpHeadroomCeilings.TestOnlyMissingIndexBound.Value = TimeSpan.FromSeconds(2);
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = token => Task.Delay(Timeout.Infinite, token);
            try
            {
                var (read, note) = await DarlingMcpHeadroomCeilings.ReadMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, OlderPlanHashes, 30, log, ct, ct, Measured(RollupFloor, RollupCeiling, OldestRaw));
                Assert.Null(note);
                Assert.NotNull(read);
                Assert.Equal(2, read.NotSearched);
                Assert.Equal(OlderPlanEnd.Bound, read.NotSearchedEnd);
                Assert.Null(read.OlderPlanFailure);
                var sentence = DarlingMcpHeadroomCeilings.NotSearchedNote(read.NotSearched, read.NotSearchedEnd);
                Assert.Contains("the older-plan search ran out of time", sentence, StringComparison.Ordinal);
                Assert.DoesNotContain("see the service log", sentence, StringComparison.Ordinal);
                Assert.Empty(log.Lines);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyMissingIndexBound.Value = null;
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>
    /// #11385: the section's deadline ends while the older-plan statement waits. The first statement's links are in the reply (0xB2's
    /// and 0x32's App link) and the two hashes are not searched, as the bound ended. The request's own token is not cancelled.
    /// </summary>
    [Fact]
    public async Task TheSectionDeadlineEndingDuringTheOlderPlanStatement_KeepsTheFirstStatementsLinks()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            using var section = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var log = new OlderPlanLog();
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = token =>
            {
                section.Cancel();
                return Task.Delay(Timeout.Infinite, token);
            };
            try
            {
                var (read, note) = await DarlingMcpHeadroomCeilings.ReadMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, OlderPlanHashes, 30, log, ct, section.Token, Measured(RollupFloor, RollupCeiling, OldestRaw));
                Assert.Null(note);
                Assert.NotNull(read);
                Assert.Single(read.Links["0xB2"]);
                Assert.Equal("App", Assert.Single(read.Links["0x32"]).DatabaseName);
                Assert.Equal(2, read.NotSearched);
                Assert.Equal(OlderPlanEnd.Bound, read.NotSearchedEnd);
                Assert.Empty(log.Lines);
                Assert.False(ct.IsCancellationRequested);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>
    /// #11385: 0x32 is not searched in its Sales database and still shows its App link. The sentence that counts it says it may lack a
    /// link from a plan the search did not reach, and does not say it shows none.
    /// </summary>
    [Fact]
    public async Task ANotSearchedHashWithASiblingDatabaseLink_IsNotSaidToShowNoLink()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ => throw new InvalidOperationException("the older-plan statement fails");
            try
            {
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, ["0x32"], 30, Measured(RollupFloor, RollupCeiling, OldestRaw), TimeSpan.FromSeconds(2), ct);
                Assert.Equal("App", Assert.Single(read.Links["0x32"]).DatabaseName);
                Assert.Equal(1, read.NotSearched);
                foreach (var end in new[] { OlderPlanEnd.Bound, OlderPlanEnd.Failed })
                {
                    foreach (var sentence in new[] { DarlingMcpHeadroomCeilings.NotSearchedNote(1, end)!, DarlingMcpHeadroomCeilings.NotSearchedNote(2, end)! })
                    {
                        Assert.Contains("may lack a missing_index link", sentence, StringComparison.Ordinal);
                        Assert.DoesNotContain("shows no missing_index link", sentence, StringComparison.Ordinal);
                        Assert.DoesNotContain("show no missing_index link", sentence, StringComparison.Ordinal);
                    }
                }
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }
        });
    }

    /// <summary>
    /// #11385: the plan parse stops at the read's bound. 0xB2 and 0xC3 each answer in their newest hour, so there is no older-plan
    /// statement, and the bound ends before the second plan is parsed: one link stands, the other hash is not searched and not counted as
    /// having no plan.
    /// </summary>
    [Fact]
    public async Task TheParse_StopsAtTheBound_AndCountsTheHashesItDidNotReachAsNotSearched()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            DarlingHeadroomReader.TestOnlyBeforeCeilingsPlanParse.Value = (index, bound) =>
            {
                if (index == 1)
                {
                    bound.Cancel();
                }
            };
            try
            {
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, ["0xB2", "0xC3"], 30, Measured(RollupFloor, RollupCeiling, OldestRaw), TimeSpan.FromSeconds(30), ct);
                Assert.Equal(1, read.Links.Values.Sum(l => l.Count));
                Assert.Equal(1, read.NotSearched);
                Assert.Equal(0, read.WithoutPlan);
                Assert.Equal(OlderPlanEnd.Bound, read.NotSearchedEnd);
                Assert.Null(read.OlderPlanFailure);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeCeilingsPlanParse.Value = null;
            }
        });
    }

    /// <summary>
    /// #11385: the read has used its whole bound by the time the older-plan statement would be sent (a clock past the 30 s). The statement
    /// is not sent, the first statement's links stand, and 0x31 and 0x32 are not searched with the bound's end.
    /// </summary>
    [Fact]
    public async Task WithNoTimeLeft_TheOlderPlanStatementIsNotSent_AndTheHashesAreNotSearched()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var sends = 0;
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ =>
            {
                sends++;
                return Task.CompletedTask;
            };
            DarlingHeadroomReader.TestOnlyReadElapsed.Value = () => TimeSpan.FromSeconds(30.5);
            try
            {
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, OlderPlanHashes, 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(0, sends);
                Assert.Single(read.Links["0xB2"]);
                Assert.Equal("App", Assert.Single(read.Links["0x32"]).DatabaseName);
                Assert.Equal(2, read.NotSearched);
                Assert.Equal(0, read.WithoutPlan);
                Assert.Equal(OlderPlanEnd.Bound, read.NotSearchedEnd);
                Assert.Null(read.OlderPlanFailure);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
                DarlingHeadroomReader.TestOnlyReadElapsed.Value = null;
            }
        });
    }

    /// <summary>
    /// #11385: the older-plan statement's command timeout is what the first statement left of the read's seconds: 30 less the whole
    /// seconds the read has used (a clock at 7.5 s), 23.
    /// </summary>
    [Fact]
    public async Task TheOlderPlanStatement_IsSentWithTheSecondsTheFirstLeft()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var timeouts = new List<int>();
            DarlingHeadroomReader.TestOnlyReadElapsed.Value = () => TimeSpan.FromSeconds(7.5);
            DarlingHeadroomReader.TestOnlyOlderPlansCommandTimeout.Value = timeouts.Add;
            try
            {
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, StartInsideAnHour, End, OlderPlanHashes, 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(23, Assert.Single(timeouts));
                Assert.Equal(0, read.NotSearched);
                Assert.Equal(2, read.Links["0x32"].Count);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyReadElapsed.Value = null;
                DarlingHeadroomReader.TestOnlyOlderPlansCommandTimeout.Value = null;
            }
        });
    }

    /// <summary>
    /// #11191: the older-plan statement's <c>SET LOCAL</c> settings end with its transaction. On a data source with one pooled connection,
    /// the connection a send of the statement used reads the store's defaults afterwards, and inside the transaction it reads the settings.
    /// </summary>
    [Fact]
    public async Task TheOlderPlanStatementsSettings_DoNotOutliveTheRead_OnThePooledConnection()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            var builder = new NpgsqlConnectionStringBuilder(s_scratchConnectionString.Value!) { MaxPoolSize = 1, Pooling = true };
            await using var one = NpgsqlDataSource.Create(builder.ConnectionString);
            string defaultIndexScan;
            string defaultSetupCost;
            await using (var connection = await one.OpenConnectionAsync(ct))
            {
                defaultIndexScan = await ShowAsync(connection, "enable_indexscan", ct);
                defaultSetupCost = await ShowAsync(connection, "parallel_setup_cost", ct);
                await using var transaction = await PrefetchingScanRead.BeginAsync(connection, 30, ct);
                Assert.Equal("off", await ShowAsync(connection, "enable_indexscan", ct, transaction));
                Assert.Equal("0", await ShowAsync(connection, "parallel_setup_cost", ct, transaction));
                Assert.Equal("0", await ShowAsync(connection, "min_parallel_table_scan_size", ct, transaction));
            }

            var sends = 0;
            DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = _ =>
            {
                sends++;
                return Task.CompletedTask;
            };
            try
            {
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    one, BoxId, StartInsideAnHour, End, ["0x32"], 30, Measured(RollupFloor, RollupCeiling, OldestRaw), ct);
                Assert.Equal(1, sends);
                Assert.Equal(2, read.Links["0x32"].Count);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeOlderPlansRead.Value = null;
            }

            await using var after = await one.OpenConnectionAsync(ct);
            Assert.Equal(defaultIndexScan, await ShowAsync(after, "enable_indexscan", ct));
            Assert.Equal(defaultSetupCost, await ShowAsync(after, "parallel_setup_cost", ct));
            Assert.Equal("on", defaultIndexScan);
            Assert.NotEqual("0", defaultSetupCost);
        });
    }

    private static async Task<string> ShowAsync(NpgsqlConnection connection, string setting, CancellationToken ct, NpgsqlTransaction? transaction = null)
    {
        await using var command = new NpgsqlCommand("SHOW " + setting, connection, transaction);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }
}
