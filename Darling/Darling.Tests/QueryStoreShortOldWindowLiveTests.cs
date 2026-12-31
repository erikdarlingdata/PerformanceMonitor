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
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12998: a window under the readers' 24-hour minimum that raw no longer holds is answered from the interval table, and one
/// raw holds is answered from raw. The seed: queries 1 and 2 on day S (six days back), query 3 at S + 25 h.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test works inside its own ScratchPostgres database. */
[Collection("gap-cache-serial")]
[Trait("Cost", "Slow")]
public sealed class QueryStoreShortOldWindowLiveTests
{
    internal const int ServerId = -1299801;
    private const string ServerName = "qs-short-old-window";

    /* #10422: a day start with whole-day offsets, six days back: older than raw's retention, inside the interval table's. */
    internal static readonly DateTime S = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-6), DateTimeKind.Unspecified);

    internal sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }
        public required bool Timescale { get; init; }

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    /// <summary>#13010: the gate still chooses the table, and every read of it fails.</summary>
    internal const string BrokenRead = "ALTER TABLE collect.query_store_interval_wide RENAME COLUMN avg_duration_us TO avg_duration_us_gone";

    /// <summary>#13010: the gate cannot decide.</summary>
    internal const string BrokenDecision = "ALTER TABLE collect.query_store_interval_wide_pending RENAME TO query_store_interval_wide_pending_gone";

    /// <summary>#13070: the gate cannot decide, and the failure ends its connection.</summary>
    internal const string BrokenConnection = BrokenDecision + @";
CREATE VIEW collect.query_store_interval_wide_pending AS
SELECT CASE WHEN pg_terminate_backend(pg_backend_pid()) AND pg_sleep(1)::text = '' THEN 0 END AS server_id";

    /// <summary>#13070: a pool of one connection, so a read that asks for a second while it holds the first fails.</summary>
    internal static string OneConnection(Rig rig) =>
        new NpgsqlConnectionStringBuilder(rig.Scratch.ConnectionString) { Pooling = true, MaxPoolSize = 1, Timeout = 15 }.ConnectionString;

    /// <summary>Each read's answer over the range that ends at <paramref name="end"/>, or the name of what it threw.</summary>
    internal static async Task<Dictionary<string, string>> AnswersAsync(Dictionary<string, Func<DateTime, Task<string>>> reads, DateTime end)
    {
        var answers = new Dictionary<string, string>();
        foreach (var (name, read) in reads)
        {
            try
            {
                answers[name] = await read(end);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                TestContext.Current.TestOutputHelper?.WriteLine($"{name}: {ex}");
                answers[name] = IsLostConnection(ex) ? nameof(PostgresException) : ex.GetType().Name;
            }
        }

        return answers;
    }

    /// <summary>A backend that ends itself can close the socket before the client has read its last message, and the client then has an I/O error in
    /// place of the server's own. A pool with no connection left has a <see cref="TimeoutException"/> inside and stays apart (#13070).</summary>
    private static bool IsLostConnection(Exception ex) => ex is NpgsqlException { InnerException: IOException };

    internal static string Ids(IEnumerable<long> queryIds) => string.Join(',', queryIds.Order());

    /* Six hours ending S + 6 h: day S only, all of it below raw's floor once day S is dropped. */
    private static readonly DateTime OldEnd = S.AddHours(6);

    /* 23 h 45 min holding query 2 (below raw's floor) and query 3 (above it). */
    private static readonly DateTime PartStart = S.AddMinutes(90);
    private static readonly DateTime PartEnd = S.AddHours(25).AddMinutes(15);

    private static string AsOf(DateTime at) => DateTime.SpecifyKind(at, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    private static async Task<JsonElement> TopAsync(Rig rig, DateTime asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(rig.Postgres, ServerName, 6, 50, as_of: AsOf(asOf), cancellationToken: ct)).RootElement;

    private static async Task<string> PartAsync(Rig rig, CancellationToken ct)
    {
        var read = await DarlingDataReader.GetQueryStoreTopWithReachAsync(rig.Postgres, ServerId, PartStart, PartEnd, 50, (string?)null, null, null, ct);
        return $"{(read.Table is null ? "raw" : "table")}: {string.Join(',', read.Rows.Select(r => r.QueryId).OrderBy(id => id))}";
    }

    [Fact]
    public async Task Top_OverEveryDatabase_KeepsItsAnswer_AfterRawDropsAShortOldWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        var before = await TopAsync(rig, OldEnd, ct);
        Assert.Equal("raw", before.GetProperty("history_source").GetString());
        Assert.NotEqual(0, before.GetProperty("queries").GetArrayLength());

        await DropDaySFromRawAsync(rig, ct);

        var after = await TopAsync(rig, OldEnd, ct);
        Assert.Equal("interval_table", after.GetProperty("history_source").GetString());
        Assert.Equal(before.GetProperty("queries").GetRawText(), after.GetProperty("queries").GetRawText());
    }

    /// <summary>A plain store has no chunk floor to show what its purge deleted, so an old start asks the table by age alone.</summary>
    [Fact]
    public async Task Top_OnAPlainStore_KeepsItsAnswer_AfterThePurgeDeletesAShortOldWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        var before = await TopAsync(rig, OldEnd, ct);
        Assert.NotEqual(0, before.GetProperty("queries").GetArrayLength());

        await DropDaySFromRawAsync(rig, ct);

        var after = await TopAsync(rig, OldEnd, ct);
        Assert.Equal("interval_table", after.GetProperty("history_source").GetString());
        Assert.Equal(before.GetProperty("queries").GetRawText(), after.GetProperty("queries").GetRawText());
    }

    [Fact]
    public async Task Top_OnAPlainStore_StaysOnRaw_WhereTheTableCannotProveTheWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        await SetCoverageSinceAsync(rig, S.AddDays(3), ct);

        Assert.Equal("raw: 2,3", await PartAsync(rig, ct));
    }

    [Fact]
    public async Task Top_OverAPartlyDroppedShortWindow_IsWhole()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        Assert.Equal("raw: 2,3", await PartAsync(rig, ct));

        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal("table: 2,3", await PartAsync(rig, ct));
    }

    [Theory]
    [InlineData("pending batch", "raw: 3")]
    [InlineData("coverage began later", "raw: 3")]
    [InlineData("slow cadence", "table: 3")] /* the table read is held at raw's floor */
    public async Task Top_KeepsWhatRawHolds_WhereTheTableCannotProveTheDroppedPart(string why, string expected)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, cadenceMinutes: why == "slow cadence" ? 61 : null);
        await DropDaySFromRawAsync(rig, ct);
        if (why == "pending batch")
        {
            await ExecAsync(rig,
                "INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at) VALUES (@server_id, @at, 'qsA', @at)", S, ct);
        }
        else if (why == "coverage began later")
        {
            await SetCoverageSinceAsync(rig, S.AddDays(3), ct);
        }

        /* Raw still holds query 3's part of the window. */
        Assert.Equal(expected, await PartAsync(rig, ct));
    }

    [Fact]
    public async Task Top_OverALiveShortWindow_StaysOnRaw_ThoughTheTableHoldsItToo()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        /* Two days back: a pinned test clock can run a day ahead, and the tool refuses an as_of after the real time. */
        var at = S.AddDays(4).AddHours(2);
        await WriteAsync(rig, 8, at, ct);
        await DropDaySFromRawAsync(rig, ct);

        var gate = await QueryStoreIntervalWide.ResolveReadAsync(
            rig.Connection, ServerId, at.AddHours(-2), at.AddHours(2), null, TimeSpan.Zero, 60, null, QueryStoreIntervalWide.LegacyRows.Allow, ct);
        Assert.True(gate.UseTable, "the table must be able to answer, or this shows nothing");

        var answer = await TopAsync(rig, at.AddHours(2), ct);
        Assert.Equal("raw", answer.GetProperty("history_source").GetString());
        Assert.Equal(8, Assert.Single(answer.GetProperty("queries").EnumerateArray()).GetProperty("query_id").GetInt64());
    }

    [Fact]
    public async Task WindowProbe_SaysTheShortOldWindowHasRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await DropDaySFromRawAsync(rig, ct);

        Assert.True(await DarlingDataReader.QueryStoreWindowHasRowsAsync(rig.Postgres, ServerId, S, OldEnd, DatabaseFilter.All, ct));
        Assert.False(await DarlingDataReader.QueryStoreWindowHasRowsAsync(rig.Postgres, ServerId, S.AddHours(6), S.AddHours(12), DatabaseFilter.All, ct));
    }

    [Fact]
    public async Task Aborts_KeepTheirAnswer_AfterRawDropsAShortOldWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        async Task<JsonElement> ReadAsync() => JsonDocument.Parse(
            await DarlingMcpQueryStoreAbortsTools.GetQueryStoreAborts(rig.Postgres, ServerName, 6, 20, null, AsOf(OldEnd), cancellationToken: ct)).RootElement;

        var before = await ReadAsync();
        Assert.Equal(2, Assert.Single(before.GetProperty("queries").EnumerateArray()).GetProperty("query_id").GetInt64());
        await DropDaySFromRawAsync(rig, ct);

        var after = await ReadAsync();
        Assert.Equal("interval_table", after.GetProperty("history_source").GetString());
        Assert.Equal(before.GetProperty("queries").GetRawText(), after.GetProperty("queries").GetRawText());
    }

    [Fact]
    public async Task QueryHistory_KeepsItsPoints_AfterRawDropsAShortOldWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        async Task<JsonElement> ReadAsync() => JsonDocument.Parse(
            await DarlingMcpQueryStoreHistoryTools.GetQueryStoreQueryHistory(rig.Postgres, "qsA", 1, ServerName, 6, AsOf(OldEnd), cancellationToken: ct)).RootElement;

        var before = await ReadAsync();
        Assert.Equal(1, before.GetProperty("points").GetArrayLength());
        await DropDaySFromRawAsync(rig, ct);

        var after = await ReadAsync();
        Assert.Equal(before.GetProperty("points").GetRawText(), after.GetProperty("points").GetRawText());
    }

    /// <summary>#13010: a failed table read or source decision is the answer where raw holds none of the range, and raw answers where it holds any of it.</summary>
    [Theory]
    [InlineData(BrokenRead)]
    [InlineData(BrokenDecision)]
    [InlineData(BrokenConnection)]
    public async Task AFailedTableRead_ReachesTheCaller_OnlyWhereRawHoldsNoneOfTheRange(string fault)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        await WriteAsync(rig, 6, S.AddDays(-2), ct, executions: 1000);
        await WriteAsync(rig, 6, S.AddHours(3), ct, executions: 1000, avgCpuUs: 4000, intervalId: 601);
        await ExecAsync(rig, fault, null, ct);
        await using var store = NpgsqlDataSource.Create(OneConnection(rig));

        /* The history read hands its caller null to read raw. */
        var reads = new Dictionary<string, Func<DateTime, Task<string>>>
        {
            ["top"] = async end => Ids((await DarlingDataReader.GetQueryStoreTopWithReachAsync(store, ServerId, S, end, 50, (string?)null, null, null, ct)).Rows.Select(r => r.QueryId)),
            ["regressions"] = async end => Ids((await DarlingQueryStoreRegressionReader.ReadQueryStoreRegressionsAsync(
                store, ServerId, S, end, DatabaseFilter.All, 50, S.AddDays(-7), ct)).Rows.Select(r => r.QueryId)),
            ["history"] = async end => await DarlingMcpQueryStoreHistoryTools.TryReadFromTableAsync(store, ServerId, "qsA", 1, S, end, ct) is null ? "raw" : "table",
        };
        /* These two read nothing that BrokenRead takes away. */
        if (fault != BrokenRead)
        {
            reads["window probe"] = async end => (await DarlingDataReader.QueryStoreWindowHasRowsAsync(store, ServerId, S, end, DatabaseFilter.All, ct)).ToString();
            reads["custom view panel"] = async end => (await ComposePanelRunner.ResolveQueryStoreWideEligibleAsync(store, null, S, end, end, ct)).Eligible ? "table" : "raw";
        }

        /* This one goes on in the transaction of its decision, so it has no answer once the connection is gone. */
        if (fault == BrokenDecision)
        {
            reads["recent plans"] = async end => Ids((await DarlingStoredPlanReader.ReadRecentQueryStorePlansAsync(store, ServerId, [("qsA", 1)], S, end, ct)).Keys.Select(k => k.QueryId));
        }

        var held = await AnswersAsync(reads, OldEnd);
        Assert.Multiple(
            () => Assert.Equal("1,2,6", held["top"]),
            () => Assert.Equal("True", held.GetValueOrDefault("window probe", "True")),
            () => Assert.Equal("raw", held.GetValueOrDefault("custom view panel", "raw")),
            () => Assert.Equal("1", held.GetValueOrDefault("recent plans", "1")),
            () => Assert.Equal("2,6", held["regressions"]),
            () => Assert.Equal("raw", held["history"]));

        await DropDaySFromRawAsync(rig, ct);
        Assert.All(await AnswersAsync(reads, OldEnd), answer => Assert.Equal((answer.Key, nameof(PostgresException)), (answer.Key, answer.Value)));

        /* Query 3 is what raw still holds of the longer range. */
        var part = await AnswersAsync(reads, PartEnd);
        Assert.Equal("3", part["top"]);
        Assert.Equal("raw", part["history"]);
        var tool = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(rig.Postgres, ServerName, 25, 50, as_of: AsOf(PartEnd), cancellationToken: ct)).RootElement;
        Assert.Equal("raw", tool.GetProperty("history_source").GetString());
        Assert.True(tool.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(S.AddHours(25).AddMinutes(10), DateTime.Parse(tool.GetProperty("effective_start").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal));
    }

    /// <summary>#13010: a store without raw chunks can keep raw past the usual retention, and raw then still answers for a failed table read.</summary>
    [Fact]
    public async Task AFailedTableRead_IsAnsweredFromRaw_WhereAPlainStoreKeepsRawLonger()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        await ExecAsync(rig, BrokenRead, null, ct);

        var read = await DarlingDataReader.GetQueryStoreTopWithReachAsync(rig.Postgres, ServerId, S, OldEnd, 50, (string?)null, null, null, ct);
        Assert.Equal("1,2", Ids(read.Rows.Select(r => r.QueryId)));
    }

    /// <summary>#13010: a plan regression pass over an old range that cannot decide its source says so where raw holds none of the range. Where raw holds it, raw answers.
    /// The cost read decides on the latest table, the read of failed runs on the wide one. #13070: a recent range is raw's, also when the failure ended the connection.</summary>
    [Theory]
    [InlineData("ALTER TABLE collect.query_store_interval_latest_coverage RENAME TO query_store_interval_latest_coverage_gone", false)]
    [InlineData("ALTER TABLE collect.query_store_interval_wide_coverage RENAME TO query_store_interval_wide_coverage_gone", false)]
    [InlineData(BrokenConnection, true)]
    public async Task AFailedPlanRegressionDecision_IsRecorded_OnlyWhereRawHoldsNoneOfTheRange(string fault, bool recent)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await ExecAsync(rig, fault, null, ct);
        await using var store = NpgsqlDataSource.Create(OneConnection(rig));

        async Task<int> UnreadAsync()
        {
            var end = DateTime.SpecifyKind(recent ? S.AddDays(5).AddHours(6) : OldEnd, DateTimeKind.Utc);
            var pass = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = end.AddHours(-4),
                TimeRangeEnd = end,
                ServerUtcOffset = TimeSpan.Zero,
                AsOfUtc = end,
            };
            await new PgFactCollector(store).CollectFactsAsync(pass);
            return pass.CollectionFailures.Count(f => f.IsUnread && f.Read == "CollectPlanRegressionFactsAsync");
        }

        Assert.Equal(0, await UnreadAsync());

        await DropDaySFromRawAsync(rig, ct);
        Assert.Equal(recent ? 0 : 1, await UnreadAsync());
    }

    /* ---- the store ---------------------------------------------------------------------------------------- */

    /// <summary>The hypertables, no aggregates, and the collection log the gate's cadence check reads around the table's oldest interval.</summary>
    private static readonly PreparedStore HypertablesStore = new(parent: null, async (connection, _, ct) =>
    {
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await SeedCollectionLogAsync(connection, ct);
    });

    private static async Task SeedCollectionLogAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
SELECT row_number() OVER (ORDER BY t), @server_id, 'qs-short-old-window', 'query_store', t, 'SUCCESS'
FROM generate_series(@at - INTERVAL '60 days', @at + INTERVAL '4 days', INTERVAL '5 minutes') AS t", connection);
        seed.Parameters.AddWithValue("server_id", ServerId);
        seed.Parameters.AddWithValue("at", S);
        await seed.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<Rig> StartAsync(CancellationToken ct, int? cadenceMinutes = null, bool timescale = true)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12998 live tests.");

        var scratch = timescale ? await HypertablesStore.CloneAsync(baseCs!, ct) : await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        if (!timescale)
        {
            await SeedCollectionLogAsync(connection, ct);
        }

        var rig = new Rig { Scratch = scratch, Connection = connection, Postgres = NpgsqlDataSource.Create(scratch.ConnectionString), Timescale = timescale };

        /* An old interval keeps the table's own floor far below the window, as on a server watched for a while. */
        await WriteAsync(rig, 900, S.AddDays(-45), ct);
        await WriteAsync(rig, 1, S.AddHours(1), ct);
        await WriteAsync(rig, 2, S.AddHours(2), ct, "Aborted");
        await WriteAsync(rig, 3, S.AddHours(25), ct);

        await ExecAsync(rig, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, 'qs-short-old-window', 'qs-short-old-window', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE", null, ct);
        if (cadenceMinutes is int cadence)
        {
            await ExecAsync(rig, $"INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES (@server_id, 'query_store', {cadence})", null, ct);
        }

        await SetCoverageSinceAsync(rig, S.AddDays(-1), ct);
        return rig;
    }

    /// <summary>Drops raw's chunks that end by S + 1 day, as raw's retention does, or deletes their rows on a plain store.</summary>
    internal static async Task DropDaySFromRawAsync(Rig rig, CancellationToken ct)
    {
        await ExecAsync(rig, rig.Timescale
            ? "SELECT drop_chunks('collect.query_store_stats', older_than => @at)"
            : "DELETE FROM collect.query_store_stats WHERE collection_time < @at", S.AddDays(1), ct);
        await using var left = new NpgsqlCommand("SELECT MIN(collection_time) FROM collect.query_store_stats", rig.Connection);
        Assert.True((DateTime)(await left.ExecuteScalarAsync(ct))! > S.AddDays(1), "raw must hold nothing of day S");
    }

    internal static Task SetCoverageSinceAsync(Rig rig, DateTime since, CancellationToken ct) =>
        ExecAsync(rig, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @at WHERE server_id = @server_id", since, ct);

    internal static Task SetAppliedThroughAsync(Rig rig, DateTime through, CancellationToken ct) =>
        ExecAsync(rig, "UPDATE collect.query_store_interval_wide_coverage SET applied_through = @at WHERE server_id = @server_id", through, ct);

    internal static async Task ExecAsync(Rig rig, string sql, DateTime? at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, rig.Connection);
        if (sql.Contains("@server_id", StringComparison.Ordinal))
        {
            command.Parameters.AddWithValue("server_id", ServerId);
        }

        if (at is DateTime value)
        {
            command.Parameters.AddWithValue("at", value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One query's one interval at <paramref name="at"/>, collected <paramref name="collectedAfterMinutes"/> later and written to
    /// raw and the table by the collector's own path.</summary>
    internal static async Task WriteAsync(
        Rig rig, long queryId, DateTime at, CancellationToken ct, string outcome = "Regular", int collectedAfterMinutes = 10, long executions = 3,
        long avgCpuUs = 400, long? intervalId = null, int lastRunAfterMinutes = 9, bool forced = false)
    {
        var runner = new DarlingCollectorRunner(rig.Postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName, CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Server=" + ServerName,
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = ServerName,
            ServerId = ServerId,
            EngineEdition = 3,
        };
        var row = new QueryStoreCollector.Row
        {
            DatabaseName = "qsA",
            QueryId = queryId,
            PlanId = queryId * 10,
            ExecutionTypeDesc = outcome,
            FirstExecutionTime = at,
            LastExecutionTime = at.AddMinutes(lastRunAfterMinutes),
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
            QueryPlanHash = "0x" + (queryId * 10).ToString("X8", CultureInfo.InvariantCulture),
            ExecutionCount = executions,
            AvgCpuTimeUs = avgCpuUs,
            AvgDurationUs = 800,
            IsForcedPlan = forced,
            ForceFailureCount = 0,
            RuntimeStatsIntervalId = intervalId ?? queryId * 100,
            IntervalStartTimeUtc = at,
            IntervalEndTimeUtc = at.AddHours(1),
        };
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, new List<QueryStoreCollector.Row> { row }, server, at.AddMinutes(collectedAfterMinutes), context, ct);
    }
}
