using System;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13667: each database of an Azure SQL Database server (edition 5) numbers its own sessions, so one pair of ids blocked at one time in
/// two databases is two waits there. On any other engine (edition 3) the same rows are one wait.
/// </summary>
[Collection(SeparatelyMonitoredProviderCollection.Name)]
public sealed class BlockingCountsPerDatabaseTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = -13_667_01;
    private const int OtherServerId = -13_667_02;
    private const int Blocked = 82;
    private const int Blocker = 61;
    private const int AzureSqlDatabase = 5;
    private const int Enterprise = 3;

    private readonly DuckDbInitializer _duckDb;
    private readonly DateTime _end;
    private long _nextId = -1;

    public BlockingCountsPerDatabaseTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        var now = DateTime.UtcNow;
        _end = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }

    private DateTime EventTime => _end.AddMinutes(-30);

    private async Task ExecAsync(string sql, params object[] args)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var arg in args)
            cmd.Parameters.Add(new DuckDBParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private Task EditionAsync(int edition, int serverId = ServerId) => ExecAsync(
        "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES ($1, $2, $3, 'TestServer', 'E', '16.0.1000.6', 'RTM', $4, 0)",
        _nextId--, _end.AddHours(-1), serverId, edition);

    private Task ReportAsync(string database, int serverId = ServerId, DateTime? at = null, long waitMs = 10000) => ExecAsync(
        "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, database_name, wait_time_ms, blocked_spid, blocking_spid, lock_mode) VALUES ($1, $2, $2, $3, 'TestServer', $4, $7, $5, $6, 'S')",
        _nextId--, at ?? EventTime, serverId, database, Blocked, Blocker, waitMs);

    private Task SnapshotAsync(string? database, DateTime? at = null, long waitMs = 10000, int? blocked = Blocked, int blocker = Blocker) => ExecAsync(
        "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, event_time, server_id, server_name, database_name, monitor_loop, wait_time_ms, blocked_spid, blocking_spid, lock_mode) VALUES ($1, $2, $2, $3, 'TestServer', $4, 1, $7, $5, $6, 'S')",
        _nextId--, at ?? EventTime, ServerId, (object?)database ?? DBNull.Value, (object?)blocked ?? DBNull.Value, blocker, waitMs);

    private AnalysisContext Context() => new()
    {
        ServerId = ServerId, ServerName = "TestServer", TimeRangeStart = _end.AddHours(-4), TimeRangeEnd = _end,
    };

    private async Task<JsonElement[]> DrillAsync(string factKey, string section)
    {
        var finding = new AnalysisFinding { ServerId = ServerId, RootFactKey = factKey, StoryPath = factKey, PathKeys = [factKey], Severity = 1.0 };
        await new DrillDownCollector(_duckDb).EnrichFindingsAsync([finding], Context());
        return JsonSerializer.SerializeToElement(finding.DrillDown![section]).EnumerateArray().ToArray();
    }

    /* The tab badge, the daily summary, the overview card and the slicer's distinct sessions, in that order. */
    private async Task<int[]> CountsAsync()
    {
        var service = new LocalDataService(_duckDb);
        var badge = (await service.GetAlertCountsAsync(ServerId, hoursBack: 2, fromDate: null, toDate: null)).blockingCount;
        var days = await service.GetDailySummaryRangeAsync(ServerId, _end.Date.AddDays(-1), _end.Date.AddDays(2));
        var overview = await service.GetServerSummaryAsync(ServerId, "TestServer", registeredAtUtc: null);
        var slice = Assert.Single(await service.GetBlockingSlicerDataAsync(ServerId, hoursBack: 2));
        return [badge, (int)days.Sum(d => d.BlockingEvents), overview!.BlockingCount, (int)slice.TotalElapsed, (int)slice.TotalReads];
    }

    [Theory]
    [InlineData(AzureSqlDatabase, 2)]
    [InlineData(Enterprise, 1)]
    public async Task OnePairOfIdsReportedInTwoDatabases_IsAWaitPerDatabaseOnlyOnAzureSqlDatabase(int edition, int expected)
    {
        await EditionAsync(edition);
        await ReportAsync("DbA");
        await ReportAsync("DbB");
        /* The fact needs an observed window. */
        for (var i = 0; i <= 16; i++)
            await ExecAsync(
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, wait_time_ms, signal_wait_time_ms, waiting_tasks_count, delta_wait_time_ms, delta_signal_wait_time_ms, delta_waiting_tasks) VALUES ($1, $2, $3, 'TestServer', 'CXPACKET', 1000, 0, 1, 1000, 0, 1)",
                _nextId--, _end.AddHours(-4).AddMinutes(15 * i), ServerId);

        Assert.Equal(Enumerable.Repeat(expected, 5), await CountsAsync());

        var fact = (await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context())).First(f => f.Key == "BLOCKING_EVENTS");
        Assert.Equal(expected, (int)fact.Metadata["event_count"]);
        Assert.Equal(expected, (int)fact.Metadata["distinct_head_blockers"]);

        Assert.Equal(expected, (await DrillAsync("BLOCKING_EVENTS", "top_blocking_chains")).Length);
    }

    [Theory]
    [InlineData(AzureSqlDatabase, 2)]
    [InlineData(Enterprise, 1)]
    public async Task OnePairOfIdsSampledInTwoDatabases_IsAWaitPerDatabaseOnlyOnAzureSqlDatabase(int edition, int expected)
    {
        await EditionAsync(edition);
        await SnapshotAsync("DbA");
        await SnapshotAsync("DbB");

        Assert.Equal(Enumerable.Repeat(expected, 5), await CountsAsync());
        Assert.Equal(expected, (await DrillAsync("BLOCKING_EVENTS", "top_blocking_chains")).Length);
    }

    /// <summary>A report of one database covers a snapshot row of its own database only.</summary>
    [Theory]
    [InlineData(AzureSqlDatabase, new[] { "DbA", "DbB" })]
    [InlineData(Enterprise, new[] { "DbA" })]
    public async Task AReportInOneDatabase_DoesNotHideTheSnapshotOfAnother(int edition, string[] expected)
    {
        await EditionAsync(edition);
        await ReportAsync("DbA");
        await SnapshotAsync("DbA");
        await SnapshotAsync("DbB");

        var rows = await new LocalDataService(_duckDb).GetRecentBlockedProcessReportsAsync(ServerId, hoursBack: 2);

        Assert.Equal(expected, rows.Select(r => r.DatabaseName).Order().ToArray());
    }

    /// <summary>The badge, the daily summary and the overview card take each database's reports, else its snapshot waits, as the alert does.</summary>
    [Theory]
    [InlineData(AzureSqlDatabase, 2)]
    [InlineData(Enterprise, 1)]
    public async Task AReportInOneDatabase_LeavesTheSnapshotWaitOfAnotherInTheCounts(int edition, int expected)
    {
        await EditionAsync(edition);
        await ReportAsync("DbA");
        await SnapshotAsync("DbA");
        await SnapshotAsync("DbB");

        Assert.Equal(Enumerable.Repeat(expected, 3), (await CountsAsync()).Take(3));
    }

    /// <summary>The blocking charts take each database's reports, else its snapshot rows: DbA has reports, DbB and a row without a database have none.</summary>
    [Theory]
    [InlineData(AzureSqlDatabase)]
    [InlineData(Enterprise)]
    public async Task TheCharts_TakeReportsOrSnapshotsPerDatabase(int edition)
    {
        const string Report = "blocked-process-report";
        const string Snapshot = "DMV snapshot";
        const string Both = "blocked-process-report and DMV snapshot";
        var minute = EventTime.AddTicks(-(EventTime.Ticks % TimeSpan.TicksPerMinute));
        await EditionAsync(edition);
        await SnapshotAsync("DbB", minute.AddSeconds(3), 4000);
        await SnapshotAsync(null, minute.AddSeconds(3), 4000);
        await ReportAsync("DbA", at: minute.AddSeconds(61), waitMs: 6000);
        await ReportAsync("DbA", at: minute.AddSeconds(62), waitMs: 6000);
        await SnapshotAsync("DbB", minute.AddSeconds(63), 12000);
        await ReportAsync("DbA", at: minute.AddSeconds(121), waitMs: 6000);
        await SnapshotAsync("DbA", minute.AddSeconds(183), 9000);
        var service = new LocalDataService(_duckDb);
        var azure = edition == AzureSqlDatabase;

        /* minute | rows | source */
        var trend = await service.GetBlockingTrendAsync(ServerId, hoursBack: 2);
        Assert.Equal(
            azure
                ? ["0|2|" + Snapshot, "1|3|" + Both, "2|1|" + Report, "3|1|" + Snapshot]
                : new[] { "0|1|" + Snapshot, "1|2|" + Report, "2|1|" + Report, "3|1|" + Snapshot },
            trend.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.Count}|{p.Source}"));

        /* minute | rows | total | longest | average | source */
        var stats = await service.GetBlockingDurationStatsAsync(ServerId, hoursBack: 2);
        Assert.Equal(
            azure
                ? ["0|2|8000|4000|4000|" + Snapshot, "1|3|24000|12000|8000|" + Both, "2|1|6000|6000|6000|" + Report, "3|1|9000|9000|9000|" + Snapshot]
                : new[] { "0|1|4000|4000|4000|" + Snapshot, "1|2|12000|6000|6000|" + Report, "2|1|6000|6000|6000|" + Report, "3|1|9000|9000|9000|" + Snapshot },
            stats.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.EventCount}|{p.TotalDurationMs}|{p.MaxDurationMs}|{p.AvgDurationMs:0.##}|{p.Source}"));

        /* #14516, #14539: a narrower window before or after the reports holds no point the wider one lacks. */
        foreach (var (from, to) in new[] { (-20, 1), (3, 4) })
        {
            var narrow = Assert.Single(await service.GetBlockingTrendAsync(ServerId, 0, minute.AddMinutes(from), minute.AddMinutes(to)));
            Assert.Contains(trend, p => (p.Time, p.Count, p.Source) == (narrow.Time, narrow.Count, narrow.Source));
            Assert.Contains(Assert.Single(await service.GetBlockingDurationStatsAsync(ServerId, 0, minute.AddMinutes(from), minute.AddMinutes(to))), stats);
        }

        /* minute | rows | seconds | blockers | blocked | databases, over a window short enough for one-minute buckets */
        var slicer = await service.GetBlockingSlicerDataAsync(ServerId, hoursBack: 1, fromDate: minute.AddMinutes(-5), toDate: minute.AddMinutes(10));
        Assert.Equal(
            azure ? ["0|2|8|2|2|1", "1|3|24|2|2|2", "2|1|6|1|1|1", "3|1|9|1|1|1"] : new[] { "0|1|4|1|1|1", "1|2|12|1|1|1", "2|1|6|1|1|1", "3|1|9|1|1|1" },
            slicer.Select(b => $"{(b.BucketTime - minute).TotalMinutes:0}|{b.SessionCount}|{b.TotalCpu:0.##}|{b.TotalElapsed}|{b.TotalReads}|{b.TotalLogicalReads}"));
        Assert.Equal([true, azure, false, true], slicer.Select(b => b.FromSnapshots));
    }

    /// <summary>A session that waits for several blockers counts once in each snapshot. Every blocker stays in the slicer's count.</summary>
    [Theory]
    [InlineData(AzureSqlDatabase)]
    [InlineData(Enterprise)]
    public async Task TheCharts_CountAWaitingSessionOncePerSnapshot(int edition)
    {
        var minute = EventTime.AddTicks(-(EventTime.Ticks % TimeSpan.TicksPerMinute));
        await EditionAsync(edition);
        foreach (var blocker in new[] { 90, 91, 92 })
        {
            await SnapshotAsync("DbB", minute.AddSeconds(3), 4000, 82, blocker);
            await SnapshotAsync("DbB", minute.AddSeconds(33), 34000, 82, blocker);
        }

        await SnapshotAsync("DbB", minute.AddSeconds(3), 1000, 83, 93);
        /* One sample of one session id in two databases, then rows that name no blocked session. */
        await SnapshotAsync("DbA", minute.AddSeconds(63), 2000);
        await SnapshotAsync("DbB", minute.AddSeconds(63), 2000);
        foreach (var blocker in new[] { 90, 91 })
        {
            await SnapshotAsync("DbB", minute.AddSeconds(123), 500, 0, blocker);
            await SnapshotAsync("DbB", minute.AddSeconds(123), 500, null, blocker);
        }

        var service = new LocalDataService(_duckDb);
        var azure = edition == AzureSqlDatabase;

        var trend = await service.GetBlockingTrendAsync(ServerId, hoursBack: 2);
        var stats = await service.GetBlockingDurationStatsAsync(ServerId, hoursBack: 2);
        var slicer = await service.GetBlockingSlicerDataAsync(ServerId, hoursBack: 1, fromDate: minute.AddMinutes(-5), toDate: minute.AddMinutes(10));

        Assert.Multiple(
            /* minute | sessions */
            () => Assert.Equal(["0|3", azure ? "1|2" : "1|1", "2|4"], trend.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.Count}")),
            /* minute | sessions | total | longest | average */
            () => Assert.Equal(
                ["0|3|39000|34000|13000", azure ? "1|2|4000|2000|2000" : "1|1|2000|2000|2000", "2|4|2000|500|500"],
                stats.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.EventCount}|{p.TotalDurationMs}|{p.MaxDurationMs}|{p.AvgDurationMs:0.##}")),
            /* minute | sessions | seconds | blockers | blocked | databases */
            () => Assert.Equal(
                ["0|3|39|4|2|1", azure ? "1|2|4|2|2|2" : "1|1|2|1|1|2", "2|4|2|2|1|1"],
                slicer.Select(b => $"{(b.BucketTime - minute).TotalMinutes:0}|{b.SessionCount}|{b.TotalCpu:0.##}|{b.TotalElapsed}|{b.TotalReads}|{b.TotalLogicalReads}")));
    }

    [Theory]
    [InlineData(AzureSqlDatabase, 2)]
    [InlineData(Enterprise, 1)]
    public async Task TheActiveQueriesFact_CountsOneSessionIdInTwoDatabases_OnlyOnAzureSqlDatabase(int edition, int expected)
    {
        await EditionAsync(edition);
        foreach (var database in new[] { "DbA", "DbB" })
        {
            /* The row without a session id is no session. */
            foreach (var session in new[] { "57", "57", "NULL" })
                await ExecAsync(
                    "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, total_elapsed_time_ms, program_name) VALUES ($1, $2, $3, 'TestServer', " + session + ", $4, 'SELECT 1', 'running', 1000, 'Orders.Api')",
                    _nextId--, EventTime, ServerId, database);
        }

        var fact = (await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context())).Single(f => f.Key == "ACTIVE_QUERIES");

        Assert.Equal(6, (int)fact.Metadata["total_snapshots"]);
        Assert.Equal(expected, (int)fact.Metadata["distinct_sessions"]);
    }

    [Fact]
    public async Task TheTagRollUpOverTwoServers_ScopesOnlyTheAzureSqlDatabase()
    {
        await EditionAsync(AzureSqlDatabase);
        await EditionAsync(Enterprise, OtherServerId);
        foreach (var server in new[] { ServerId, OtherServerId })
        {
            await ReportAsync("DbA", server);
            await ReportAsync("DbB", server);
        }

        var data = await new LocalDataService(_duckDb).GetQueryTagRollupDataAsync([ServerId, OtherServerId], _end.AddHours(-2), _end);

        /* Values: blocked_ms, caused_ms, blocked_reports, caused_reports. */
        double[] Totals(int server)
        {
            var facts = data.Sections["blocking_reports"].Where(f => f.ServerId == server).ToList();
            return [facts.Sum(f => f.Values[2]), facts.Sum(f => f.Values[3])];
        }

        Assert.Equal([2, 2], Totals(ServerId));
        Assert.Equal([1, 1], Totals(OtherServerId));
    }

    [Theory]
    [InlineData(AzureSqlDatabase, 2)]
    [InlineData(Enterprise, 1)]
    public async Task TheRcsiFigures_CountTheWaitOfEachDatabaseOnlyOnAzureSqlDatabase(int edition, int expected)
    {
        await EditionAsync(edition);
        await ReportAsync("DbA");
        await ReportAsync("DbB");
        using (_duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var database in new[] { "DbA", "DbB" })
                await LatestValueSeed.InsertDatabaseConfigAsync(connection, ServerId, _end.AddHours(-1), database, autoShrink: false, rcsiOn: false);
        }

        var issues = await DrillAsync("DB_CONFIG", "config_issues");

        Assert.Equal(2, issues.Length);
        Assert.Equal(expected, issues.Sum(i => i.GetProperty("rcsi_blocking_events").GetInt32()));
    }
}
