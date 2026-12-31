using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9340: the alert engine's blocking read leaves out a pair whose two sessions are both the monitor's own (the monitor's collectors queued
/// behind each other), on the blocked-process-report arm and the DMV snapshot arm. A pair with a user's session on either side, or with no
/// program name recorded, still alerts. The blocking grids still show every pair.
/// </summary>
[Collection("app-alert-statics")]
public sealed class MonitorOwnBlockingAlertReadTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = -9340_02;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private DuckDBConnection? _conn;
    private long _nextId = -1;

    public MonitorOwnBlockingAlertReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose() => _conn?.Dispose();

    /* Blocked spid is 100 + n on the report arm and 200 + n on the snapshot arm, so the two arms never cover the same pair. */
    private async Task SeedAsync(bool report, int n, string? blockedApp, string? blockingApp)
    {
        var at = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-10 - n), DateTimeKind.Unspecified);
        using var readLock = _duckDb.AcquireReadLock();
        _conn ??= _duckDb.CreateConnection();
        if (_conn.State != System.Data.ConnectionState.Open) await _conn.OpenAsync();
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = report
            ? @"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, wait_time_ms, blocked_spid, blocking_spid, blocked_client_app, blocking_client_app)
                VALUES ($1,$2,$2,$3,'TestServer',12000,$4,50,$5,$6)"
            : @"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, event_time, server_id, server_name, wait_time_ms, blocked_spid, blocking_spid, blocked_client_app, blocking_client_app, monitor_loop)
                VALUES ($1,$2,$2,$3,'TestServer',12000,$4,50,$5,$6,1)";
        foreach (var arg in new object?[] { _nextId--, at, ServerId, (report ? 100 : 200) + n, blockedApp, blockingApp })
            cmd.Parameters.Add(new DuckDBParameter { Value = arg ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<List<int>> AlertBlockedSpidsAsync() =>
        (await new LiteAlertReadAdapter(_service).GetRecentBlockedProcessReportsAsync(ServerId.ToString(), 4))
            .Select(r => r.BlockedSpid).OrderBy(s => s).ToList();

    /// <summary>#12630: the alert read is one row per wait, so more than 200 reports do not cut the hour's count.</summary>
    [Fact]
    public async Task TheAlertRead_CountsEveryWait_PastTwoHundredReports()
    {
        await SeedAsync(true, 0, "OrderEntry", "OrderEntry");
        using (var readLock = _duckDb.AcquireReadLock())
        {
            using var cmd = _conn!.CreateCommand();
            cmd.CommandText = @"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, wait_time_ms, blocked_spid, blocking_spid)
                SELECT w.n * 100 + r.k, $1, $1 - INTERVAL 30 MINUTE + INTERVAL (w.n * 20 + r.k * 5) SECOND, $2, 'TestServer', r.k * 5000, 1000 + w.n, 50
                FROM range(0, 60) AS w(n), range(1, 6) AS r(k)";
            cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified) });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            await cmd.ExecuteNonQueryAsync();
        }

        Assert.Equal(61, (await AlertBlockedSpidsAsync()).Count);
    }

    /// <summary>#12630: every deadlock is counted, and only the newest 50 carry their graph.</summary>
    [Fact]
    public async Task TheAlertDeadlockRead_CountsSixty_AndTheFiftyFirstNewestCarriesNoGraph()
    {
        await SeedAsync(true, 0, "OrderEntry", "OrderEntry");
        using (var readLock = _duckDb.AcquireReadLock())
        {
            using var cmd = _conn!.CreateCommand();
            cmd.CommandText = @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
                SELECT 9000000 + d.n, $1, $2, 'TestServer', $1 - INTERVAL (d.n) SECOND, 'p' || d.n, 'x', '<deadlock n=""' || d.n || '""/>'
                FROM range(1, 61) AS d(n)";
            cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified) });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            await cmd.ExecuteNonQueryAsync();
        }

        var rows = await new LiteAlertReadAdapter(_service).GetRecentDeadlocksAsync(ServerId.ToString(), 1);

        Assert.Equal(60, rows.Count);
        Assert.True(rows[49].HasDeadlockXml);
        Assert.False(rows[50].HasDeadlockXml);
    }

    /// <summary>#12699: the rows past the newest 50 have no graph, and the alert's count still leaves out the ones in an
    /// excluded database and the ones where the monitor's own session was the victim.</summary>
    [Fact]
    public async Task TheDeadlockAlertCount_LeavesOutExcludedAndMonitorVictimDeadlocks_ThatHaveNoGraph()
    {
        /* Newest first by n: 1-50 ordinary, 51-53 excluded database, 54-55 monitor victim, 56-60 ordinary. */
        await SeedAsync(true, 0, "OrderEntry", "OrderEntry");
        using (var readLock = _duckDb.AcquireReadLock())
        {
            using var cmd = _conn!.CreateCommand();
            cmd.CommandText = @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
                SELECT 9100000 + d.n, $1, $2, 'TestServer', $1 - INTERVAL (d.n) SECOND, 'p1', 'x',
                       '<deadlock><process-list><process id=""p1"" clientapp=""'
                       || CASE WHEN d.n IN (54, 55) THEN 'PerformanceMonitorLite' ELSE 'OrderEntry' END
                       || '"" currentdbname=""' || CASE WHEN d.n BETWEEN 51 AND 53 THEN 'StageDb' ELSE 'Sales' END
                       || '""/></process-list></deadlock>'
                FROM range(1, 61) AS d(n)";
            cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified) });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            await cmd.ExecuteNonQueryAsync();
        }

        var beforeEnabled = App.AlertsEnabled;
        var beforeDeadlock = App.AlertDeadlockEnabled;
        var beforeCount = App.AlertDeadlockThreshold;
        var beforeExcluded = App.AlertExcludedDatabases;
        try
        {
            App.AlertsEnabled = true;
            App.AlertDeadlockEnabled = true;
            App.AlertDeadlockThreshold = 1;
            App.AlertExcludedDatabases = new List<string> { "StageDb" };

            var deliverer = new RecordingDeliverer();
            var now = DateTime.UtcNow;
            var engine = new AlertEngine(
                new AppAlertEngineSettings(), new LiteAlertReadAdapter(_service),
                DispatchProxy.Create<IAlertStateStore, BlockingHeldRowLiteTests.ReadAdapterProxy>(), deliverer,
                isAlertMuted: _ => false, utcNow: () => now);

            await engine.EvaluateServerAsync(
                new AlertServerSnapshot(ServerId.ToString(), "TestServer", true, null, null, false, false, now),
                TestContext.Current.CancellationToken);

            var fired = Assert.Single(deliverer.Outcomes, o => o.MetricName == "Deadlocks Detected");
            Assert.Equal(55d, fired.NumericCurrentValue); /* 60, less 3 excluded and 2 monitor victims */
        }
        finally
        {
            App.AlertsEnabled = beforeEnabled;
            App.AlertDeadlockEnabled = beforeDeadlock;
            App.AlertDeadlockThreshold = beforeCount;
            App.AlertExcludedDatabases = beforeExcluded;
        }
    }

    internal sealed class RecordingDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Outcomes { get; } = new();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            return Task.CompletedTask;
        }

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return null;
        }
    }

    [Fact]
    public async Task OnlyTheMonitorsOwnPairs_RaiseNoAlertRows_ButTheGridStillShowsThem()
    {
        await SeedAsync(true, 0, "PerformanceMonitorDarling", "PerformanceMonitorDarling");
        await SeedAsync(true, 1, "PerformanceMonitorDarling-Remediation", "PerformanceMonitorDarling");
        await SeedAsync(false, 0, "PerformanceMonitorLite", "PerformanceMonitorLite");

        Assert.Empty(await AlertBlockedSpidsAsync());
        Assert.Equal(3, (await _service.GetRecentBlockedProcessReportsAsync(ServerId, 4)).Count);
    }

    [Fact]
    public async Task APairWithAUserSession_OrNoProgramName_StillRaisesAnAlertRow()
    {
        foreach (var report in new[] { true, false })
        {
            await SeedAsync(report, 0, "PerformanceMonitorDarling", "PerformanceMonitorDarling");   // left out
            await SeedAsync(report, 1, "PerformanceMonitorDarling", "OrderEntry");                 // monitor blocked by a user
            await SeedAsync(report, 2, "OrderEntry", "PerformanceMonitorDarling");                 // user blocked by the monitor
            await SeedAsync(report, 3, null, null);                                               // no name recorded: never hidden
            await SeedAsync(report, 4, "PerformanceMonitorDarling", null);
            await SeedAsync(report, 5, "MyPerformanceMonitorTool", "MyPerformanceMonitorTool");    // contains the words, does not begin with them
        }

        Assert.Equal(new[] { 101, 102, 103, 104, 105, 201, 202, 203, 204, 205 }, await AlertBlockedSpidsAsync());
    }
}
