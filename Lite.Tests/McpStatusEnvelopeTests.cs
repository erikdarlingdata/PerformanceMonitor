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
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Behavioral tests for the structured non-data envelope (McpHelpers.Status) added to Lite's MCP
/// tools. These invoke the real tool methods against a seeded temp DuckDB + a real ServerManager,
/// asserting that a legitimate miss is machine-readable: an uncollected perfmon counter returns
/// "not_collected" with the list of counters that ARE collected, while a genuine absence (no
/// deadlocks) returns "empty". Successful, data-bearing results are intentionally not exercised
/// here — this change does not touch them.
/// </summary>
public class McpStatusEnvelopeTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = -1;
    private DuckDBConnection? _seedConn;

    public McpStatusEnvelopeTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        /* The temp dir stays test-local for the ServerManager's config directory;
           only the database is shared through the class fixture. */
        _tempDir = Path.Combine(Path.GetTempPath(), "McpStatusTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);

        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);

        _dataService = new LocalDataService(_duckDb);

        /* A real ServerManager with one enabled, Windows-auth server. Windows auth means AddServer
           never touches the credential store, so no DPAPI / OS keychain side effects in the test. */
        _serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = "TestServer", DisplayName = "TestServer" };
        _serverManager.AddServer(server);

        /* The server_id the tools resolve to — same derivation ServerResolver uses. */
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    /// <summary>
    /// One connection reused for every seeded row — opening a fresh connection per
    /// single-row INSERT measured ~90ms/row and dominated this class's runtime.
    /// </summary>
    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    // ── helpers ──

    private async Task SeedPerfmonCountersAsync(params string[] counterNames)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();

        foreach (var name in counterNames)
        {
            using var cmd = conn.CreateCommand();
            cmd.CommandText = @"INSERT INTO perfmon_stats
                (collection_id, collection_time, server_id, server_name, object_name, counter_name,
                 instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
                VALUES ($1, $2, $3, 'TestServer', 'SQLServer:Buffer Manager', $4, '', 100, 5, 15)";
            void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
            P(_nextId--);
            P(DateTime.UtcNow.AddMinutes(-5));
            P(_serverId);
            P(name);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private async Task SeedWaitStatsAsync(params string[] waitTypes)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();

        foreach (var wt in waitTypes)
        {
            using var cmd = conn.CreateCommand();
            cmd.CommandText = @"INSERT INTO wait_stats
                (collection_id, collection_time, server_id, server_name, wait_type,
                 waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
                 delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
                VALUES ($1, $2, $3, 'TestServer', $4, 10, 1000, 100, 5, 500, 50)";
            void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
            P(_nextId--);
            P(DateTime.UtcNow.AddMinutes(-5));
            P(_serverId);
            P(wt);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static List<string> CollectedCounters(JsonElement root) =>
        root.GetProperty("hints").GetProperty("collected_counters")
            .EnumerateArray().Select(e => e.GetString() ?? "").ToList();

    // ── tests ──

    [Fact]
    public async Task GetPerfmonTrend_UncollectedCounter_ReturnsNotCollectedWithCollectedList()
    {
        await SeedPerfmonCountersAsync("Batch Requests/sec", "SQL Compilations/sec");

        var json = await McpPerfmonTools.GetPerfmonTrend(_dataService, _serverManager, "Buffer cache hit ratio");
        var root = Parse(json);

        Assert.Equal("not_collected", root.GetProperty("status").GetString());

        var collected = CollectedCounters(root);
        Assert.Contains("Batch Requests/sec", collected);
        Assert.Contains("SQL Compilations/sec", collected);
    }

    [Fact]
    public async Task GetPerfmonTrend_PageLifeExpectancy_ReturnsNotCollectedWithLegacyNote()
    {
        await SeedPerfmonCountersAsync("Batch Requests/sec");

        var json = await McpPerfmonTools.GetPerfmonTrend(_dataService, _serverManager, "Page life expectancy");
        var root = Parse(json);

        Assert.Equal("not_collected", root.GetProperty("status").GetString());

        var message = root.GetProperty("message").GetString() ?? "";
        Assert.Contains("legacy", message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("get_memory_stats", message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task GetPerfmonTrend_NoCountersCollectedAtAll_ReturnsUnavailable()
    {
        // Schema + views come from the class fixture; no perfmon rows seeded.

        var json = await McpPerfmonTools.GetPerfmonTrend(_dataService, _serverManager, "Batch Requests/sec");
        var root = Parse(json);

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
    }

    [Fact]
    public async Task GetWaitTrend_UncollectedWaitType_ReturnsNotCollectedWithCollectedList()
    {
        await SeedWaitStatsAsync("CXPACKET", "PAGEIOLATCH_SH");

        var json = await McpWaitTools.GetWaitTrend(_dataService, _serverManager, "SLEEP_TASK");
        var root = Parse(json);

        Assert.Equal("not_collected", root.GetProperty("status").GetString());

        var collected = root.GetProperty("hints").GetProperty("collected_wait_types")
            .EnumerateArray().Select(e => e.GetString() ?? "").ToList();
        Assert.Contains("CXPACKET", collected);
        Assert.Contains("PAGEIOLATCH_SH", collected);
    }

    [Fact]
    public async Task GetDeadlocks_NoDeadlocks_ReturnsEmpty()
    {
        // Schema comes from the class fixture; no deadlock rows seeded. #10250: a successful run that found nothing is the true negative
        // (with no run logged the answer is unavailable, pinned by StatusWordParityLiteTests).
        await SeedCollectionLogAsync("deadlocks", "SUCCESS", null);

        var json = await McpBlockingTools.GetDeadlocks(_dataService, _serverManager);
        var root = Parse(json);

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }

    /// <summary>
    /// #2546, Lite's side, through the real tool: the deadlock table is empty in BOTH states, and the only
    /// thing that differs is what the last <c>running_jobs</c> run recorded. That single difference has to
    /// turn "no running SQL Agent jobs found" — an affirmative claim about the server's Agent — into "we
    /// were denied msdb, here is the grant".
    /// </summary>
    [Fact]
    public async Task GetRunningJobs_AfterADeniedRun_ReturnsPreconditionNamingTheDenial()
    {
        await SeedCollectionLogAsync("running_jobs", "PERMISSIONS",
            "The server principal is not able to access the database \"msdb\" under the current security context.");

        var root = Parse(await McpJobTools.GetRunningJobs(_dataService, _serverManager));

        Assert.Equal("precondition", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("msdb", message, StringComparison.Ordinal);
        Assert.Contains("the SQL Agent running-job snapshot", message, StringComparison.Ordinal);
        Assert.Contains("re-derives it on EVERY call", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The other direction, and the one that keeps the branch from becoming a blanket rule: a collector that
    /// ran and found nothing keeps the read's own <c>empty</c>. Without this, a precondition answer that had
    /// stopped distinguishing anything would still pass the assertion above.
    /// </summary>
    [Fact]
    public async Task GetRunningJobs_AfterASuccessfulRun_KeepsItsEmptyMiss()
    {
        await SeedCollectionLogAsync("running_jobs", "SUCCESS", null);

        var root = Parse(await McpJobTools.GetRunningJobs(_dataService, _serverManager));

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }

    /// <summary>
    /// running_jobs is due at the server's first collection plus its default cadence plus the first-run slack.
    /// Before that, a server with no running_jobs run is told "not yet", with no cause; once it is due, the
    /// shared possible cause. Both instants are seeded, so the wall clock plays no part.
    /// </summary>
    private static int RunningJobsDueMinutes =>
        CollectorScheduleDefaults.All["running_jobs"].FrequencyMinutes + CollectorRuntimePrecondition.FirstRunSlackMinutes;

    [Fact]
    public async Task GetRunningJobs_JustBeforeTheCollectorIsDue_SaysNotYet_WithNoCause()
    {
        var first = DateTime.UtcNow.AddHours(-2);
        await SeedCollectionLogAtAsync("wait_stats", "SUCCESS", null, first);
        await SeedCollectionLogAtAsync("wait_stats", "SUCCESS", null, first.AddMinutes(RunningJobsDueMinutes).AddSeconds(-1));

        var root = Parse(await McpJobTools.GetRunningJobs(_dataService, _serverManager));
        var message = root.GetProperty("message").GetString()!;

        /* Nothing is in the way of a collector that is not due yet, so this is unavailable, not precondition. */
        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Contains("has not run against", message, StringComparison.Ordinal);
        Assert.DoesNotContain("AWS RDS", message, StringComparison.Ordinal);
        Assert.DoesNotContain("switched off", message, StringComparison.Ordinal);
        Assert.DoesNotContain("#2559", message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task GetRunningJobs_OnceTheCollectorIsDue_NamesThePossibleCause()
    {
        var first = DateTime.UtcNow.AddHours(-2);
        await SeedCollectionLogAtAsync("wait_stats", "SUCCESS", null, first);
        await SeedCollectionLogAtAsync("wait_stats", "SUCCESS", null, first.AddMinutes(RunningJobsDueMinutes));

        var root = Parse(await McpJobTools.GetRunningJobs(_dataService, _serverManager));
        var message = root.GetProperty("message").GetString()!;

        Assert.Equal("precondition", root.GetProperty("status").GetString());
        Assert.Contains("has never run against", message, StringComparison.Ordinal);
        Assert.Contains(CollectorRuntimePrecondition.RunningJobsPossibleCauses, message, StringComparison.Ordinal);
        Assert.DoesNotContain("#2559", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The grace is measured against the server's last collection, not the wall clock: a server that collected
    /// for five minutes three days ago is still inside it, so it is told "not yet" rather than given a cause.
    /// </summary>
    [Fact]
    public async Task GetRunningJobs_ServerWhoseLastCollectionIsStale_StaysInsideTheGrace()
    {
        var first = DateTime.UtcNow.AddDays(-3);
        await SeedCollectionLogAtAsync("wait_stats", "SUCCESS", null, first);
        await SeedCollectionLogAtAsync("wait_stats", "SUCCESS", null, first.AddMinutes(5));

        var root = Parse(await McpJobTools.GetRunningJobs(_dataService, _serverManager));
        var message = root.GetProperty("message").GetString()!;

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Contains("has not run against", message, StringComparison.Ordinal);
        Assert.Contains(
            "last collected at " + first.AddMinutes(5).ToString("u", System.Globalization.CultureInfo.InvariantCulture),
            message, StringComparison.Ordinal);
        Assert.DoesNotContain("AWS RDS", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The Query Store half, whose evidence is a collected SNAPSHOT rather than a log status. Both SKUs used
    /// to say "Query Store may not be enabled on target databases" — a guess, and equally true of a server
    /// where it IS enabled. The hourly health collector has recorded the answer all along.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreTop_WithQueryStoreOff_StatesItFromTheSnapshot()
    {
        await SeedQueryStoreHealthAsync("OffDb", "OFF");

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager, database_name: "OffDb"));

        Assert.Equal("precondition", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("OffDb", message, StringComparison.Ordinal);
        Assert.Contains("SET QUERY_STORE = ON", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Scope is part of the evidence: a read narrowed to a database whose Query Store IS collecting must keep
    /// its own miss, or the branch would claim a precondition about every empty window on the server.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreTop_WithQueryStoreOn_KeepsItsUnavailableMiss()
    {
        await SeedQueryStoreHealthAsync("OnDb", "READ_WRITE");

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager, database_name: "OnDb"));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
    }

    /// <summary>
    /// #6554: a server whose every Query Store database is a readable secondary (readonly_reason bit 8) collects no Query Store, so
    /// the read says not_collected and names the secondary, not "Query Store is READ_ONLY". A storage-cap READ_ONLY (65536) is a
    /// different state with its own remedy and keeps the precondition answer.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreTop_OnAReadableSecondary_AnswersNotCollected_NotReadOnly()
    {
        await SeedQueryStoreHealthAsync("SalesDb", "READ_ONLY", readonlyReason: 8);

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.Equal("not_collected", root.GetProperty("status").GetString());
        Assert.Contains("readable secondary", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// A Secondary role with a health row for a database that is not flagged secondary (a database outside any availability group,
    /// Query Store READ_WRITE): Query Store is still collected there, so the read must not say the server is a readable secondary.
    /// The role decides only when the newest health capture is empty.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreTop_OnASecondaryRole_WithANonSecondaryDatabase_DoesNotAnswerNotCollected()
    {
        await SeedAgReplicaRoleAsync("Secondary");
        await SeedQueryStoreHealthAsync("StandaloneDb", "READ_WRITE", readonlyReason: 0);

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.NotEqual("not_collected", root.GetProperty("status").GetString());
    }

    /// <summary>
    /// The on-prem health capture always holds tempdb with Query Store OFF, and leaves out the availability-group databases a
    /// secondary does not own. That capture is a readable secondary's normal shape: it still answers not_collected, not a
    /// precondition to turn Query Store on for tempdb.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreTop_OnASecondaryRole_WithOnlyTempdbOffInTheCapture_AnswersNotCollected()
    {
        var capture = DateTime.UtcNow.AddMinutes(-5);
        await SeedAgReplicaRoleAsync("Secondary");
        await SeedQueryStoreHealthAsync("tempdb", "OFF", readonlyReason: 0, captureTime: capture);

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.Equal("not_collected", root.GetProperty("status").GetString());
        Assert.Contains("readable secondary", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>#7584: get_query_store_health on a readable secondary with no health rows answers the readable-secondary text, as the other Query Store reads do.</summary>
    [Fact]
    public async Task GetQueryStoreHealth_OnASecondaryRole_WithNoHealthRows_AnswersNotCollected()
    {
        await SeedAgReplicaRoleAsync("Secondary");

        var root = Parse(await McpConfigTools.GetQueryStoreHealth(_dataService, _serverManager, runTimes: new McpCollectorRunTimes(null, _serverManager)));

        Assert.Equal("not_collected", root.GetProperty("status").GetString());
        Assert.Contains("readable secondary", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #7584: the on-prem health capture always holds a tempdb row, so a readable secondary's snapshot is never empty. A capture of only
    /// tempdb has no database Query Store is read for and answers the readable-secondary text, not a tempdb-only OFF row.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreHealth_OnASecondaryRole_WithOnlyTempdbInTheCapture_AnswersNotCollected()
    {
        await SeedAgReplicaRoleAsync("Secondary");
        await SeedQueryStoreHealthAsync("tempdb", "OFF", readonlyReason: 0, captureTime: DateTime.UtcNow.AddMinutes(-5));

        var root = Parse(await McpConfigTools.GetQueryStoreHealth(_dataService, _serverManager, runTimes: new McpCollectorRunTimes(null, _serverManager)));

        Assert.Equal("not_collected", root.GetProperty("status").GetString());
        Assert.Contains("readable secondary", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>#7584: a primary whose capture holds only tempdb keeps its rows (the secondary check answers null for it).</summary>
    [Fact]
    public async Task GetQueryStoreHealth_OnAPrimary_WithOnlyTempdbInTheCapture_KeepsTheRows()
    {
        await SeedAgReplicaRoleAsync("Primary");
        await SeedQueryStoreHealthAsync("tempdb", "OFF", readonlyReason: 0, captureTime: DateTime.UtcNow.AddMinutes(-5));

        var json = await McpConfigTools.GetQueryStoreHealth(_dataService, _serverManager, runTimes: new McpCollectorRunTimes(null, _serverManager));

        Assert.DoesNotContain("readable secondary", json, StringComparison.Ordinal);
        Assert.Contains("tempdb", json, StringComparison.Ordinal);
    }

    /// <summary>Tempdb (OFF) beside the secondary-flagged rows of a pre-#6252 capture: the flagged rows are every database Query Store is read for.</summary>
    [Fact]
    public async Task GetQueryStoreTop_WithTempdbOffBesideSecondaryFlaggedRows_AnswersNotCollected()
    {
        var capture = DateTime.UtcNow.AddMinutes(-5);
        await SeedQueryStoreHealthAsync("tempdb", "OFF", readonlyReason: 0, captureTime: capture);
        await SeedQueryStoreHealthAsync("SalesDb", "READ_ONLY", readonlyReason: 8, captureTime: capture);

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.Equal("not_collected", root.GetProperty("status").GetString());
    }

    /// <summary>A READ_WRITE database outside any availability group still vetoes the answer, with tempdb (OFF) in the same capture.</summary>
    [Fact]
    public async Task GetQueryStoreTop_OnASecondaryRole_WithTempdbOffAndAReadWriteDatabase_DoesNotAnswerNotCollected()
    {
        var capture = DateTime.UtcNow.AddMinutes(-5);
        await SeedAgReplicaRoleAsync("Secondary");
        await SeedQueryStoreHealthAsync("tempdb", "OFF", readonlyReason: 0, captureTime: capture);
        await SeedQueryStoreHealthAsync("StandaloneDb", "READ_WRITE", readonlyReason: 0, captureTime: capture);

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.NotEqual("not_collected", root.GetProperty("status").GetString());
    }

    [Fact]
    public async Task GetQueryStoreTop_OnASecondaryRole_WithNoHealthCapture_AnswersNotCollected()
    {
        await SeedAgReplicaRoleAsync("Secondary");

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.Equal("not_collected", root.GetProperty("status").GetString());
        Assert.Contains("readable secondary", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task GetQueryStoreTop_WithAStorageCapReadOnly_KeepsThePreconditionAnswer()
    {
        await SeedQueryStoreHealthAsync("SalesDb", "READ_ONLY", readonlyReason: 65536);

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));

        Assert.Equal("precondition", root.GetProperty("status").GetString());
    }

    /// <summary>
    /// #6181: a newly added server stores no Query Store row until its first interval closes. With Query Store READ_WRITE in the
    /// health snapshot and a successful query_store run, the three reads say Query Store is on and when its data arrives,
    /// not "may be OFF" or "may not be enabled".
    /// </summary>
    [Fact]
    public async Task QueryStoreReads_BeforeTheFirstIntervalCloses_SayQueryStoreIsOn()
    {
        await SeedQueryStoreHealthAsync("OnDb", "READ_WRITE");
        await SeedCollectionLogAsync("query_store", "SUCCESS", null);

        var top = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));
        var trend = Parse(await McpQueryTools.GetQueryStoreDurationTrend(_dataService, _serverManager));
        var regressions = Parse(await McpQueryTools.GetQueryStoreRegressions(_dataService, _serverManager));

        foreach (var root in new[] { top, trend, regressions })
        {
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("Query Store is on", message, StringComparison.Ordinal);
            Assert.Contains("interval closes", message, StringComparison.Ordinal);
            Assert.Contains("60 minutes", message, StringComparison.Ordinal);
            Assert.DoesNotContain("may be OFF", message, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("may not be enabled", message, StringComparison.OrdinalIgnoreCase);
        }
    }

    /// <summary>
    /// #6181: the "may be OFF" text stays wherever the evidence does not say Query Store is on and the collector healthy: no
    /// health snapshot, or a failed collector run.
    /// </summary>
    [Fact]
    public async Task QueryStoreReads_WithoutHealthyEvidence_KeepTheMayBeOffText()
    {
        /* State unknown: no snapshot, no collector run. */
        var unknown = Parse(await McpQueryTools.GetQueryStoreDurationTrend(_dataService, _serverManager));
        Assert.Contains("Query Store may be OFF", unknown.GetProperty("message").GetString()!, StringComparison.Ordinal);

        /* Query Store on, but the collector's latest run failed. */
        await SeedQueryStoreHealthAsync("OnDb", "READ_WRITE");
        await SeedCollectionLogAsync("query_store", "ERROR", "login failed");
        var failed = Parse(await McpQueryTools.GetQueryStoreDurationTrend(_dataService, _serverManager));
        Assert.Contains("Query Store may be OFF", failed.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    private Task SeedCollectionLogAsync(string collectorName, string status, string? errorMessage) =>
        SeedCollectionLogAtAsync(collectorName, status, errorMessage, DateTime.UtcNow.AddMinutes(-1));

    private async Task SeedCollectionLogAtAsync(string collectorName, string status, string? errorMessage, DateTime collectionTimeUtc)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();

        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO collection_log
            (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status,
             error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
            VALUES ($1, $2, 'TestServer', $3, $4, 0, $5, $6, 0, 0, 0)";
        void P(object? v) => cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        P(_nextId--);
        P(_serverId);
        P(collectorName);
        P(collectionTimeUtc);
        P(status);
        P(errorMessage);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedAgReplicaRoleAsync(string role)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();

        using var cmd = conn.CreateCommand();
        cmd.CommandText = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, ag_replica_role) VALUES ($1, $2, $3, 'TestServer', 'Enterprise', '16.0.1000.6', 'RTM', 3, $4)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(DateTime.UtcNow.AddMinutes(-5));
        P(_serverId);
        P(role);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// #7675: the top-queries tool is where rows from a Query Store stopped on an internal error reach a caller as if they were current.
    /// The answer carries a note that names the ERROR databases the returned rows come from, and no other. A call narrowed to a healthy
    /// database carries none. Drives the tool itself: the note's own unit tests never reach <c>McpQueryTools.GetQueryStoreTop</c>'s call.
    /// </summary>
    [Fact]
    public async Task GetQueryStoreTop_WithRowsFromAnErrorStore_CarriesTheNote_NamingOnlyThatDatabase()
    {
        /* One capture, as the collector writes it: the newest capture_time is the whole snapshot. */
        var capture = DateTime.UtcNow.AddMinutes(-5);
        await SeedQueryStoreHealthAsync("ErrDb", "ERROR", captureTime: capture);
        await SeedQueryStoreHealthAsync("OkDb", "READ_WRITE", captureTime: capture);
        await SeedQueryStoreStatsRowAsync("ErrDb", queryId: 1);
        await SeedQueryStoreStatsRowAsync("OkDb", queryId: 2);

        var both = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager));
        Assert.Equal(2, both.GetProperty("queries").GetArrayLength());
        var note = both.GetProperty(McpRuntimePrecondition.QueryStoreErrorNoteKey).GetString()!;
        Assert.Contains("ERROR state", note, StringComparison.Ordinal);
        Assert.Contains("ErrDb", note, StringComparison.Ordinal);
        Assert.DoesNotContain("OkDb", note, StringComparison.Ordinal);

        var healthy = Parse(await McpQueryTools.GetQueryStoreTop(_dataService, _serverManager, database_name: "OkDb"));
        Assert.Equal(1, healthy.GetProperty("queries").GetArrayLength());
        Assert.False(healthy.TryGetProperty(McpRuntimePrecondition.QueryStoreErrorNoteKey, out _));
    }

    private async Task SeedQueryStoreStatsRowAsync(string databaseName, long queryId)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();

        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO query_store_stats
            (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, execution_type_desc,
             execution_count, avg_duration_us, last_execution_time, runtime_stats_interval_id, interval_start_time_utc)
            VALUES ($1, $2, $3, 'TestServer', $4, $5, $5, '0x00000000000000AA', 'Regular', 3, 1000, $2, $6, $2)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(DateTime.UtcNow.AddMinutes(-30));
        P(_serverId);
        P(databaseName);
        P(queryId);
        P(queryId);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedQueryStoreHealthAsync(string databaseName, string actualState, int readonlyReason = 0, DateTime? captureTime = null)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();

        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO query_store_health
            (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state,
             readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode,
             stale_query_threshold_days, max_plans_per_query, interval_length_minutes)
            VALUES ($1, $2, $3, 'TestServer', $4, $5, 'READ_WRITE', $6, 0, 1000, 'AUTO', 30, 200, 60)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(captureTime ?? DateTime.UtcNow.AddMinutes(-5));
        P(_serverId);
        P(databaseName);
        P(actualState);
        P(readonlyReason);
        await cmd.ExecuteNonQueryAsync();
    }
}
