/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Real-DuckDB round-trip pins for the System Events tab's readers (LocalDataService.SystemEvents). The
/// Common SystemHealthParser shred and the shared SystemHealthSignificance / DefaultTraceEventSignificance
/// predicates are already unit-tested; these prove the LITE glue end-to-end against a freshly initialized
/// store: seed the v_ archive views' base tables with the same fixture XML shapes Darling uses, read back
/// through the reader, and assert (1) the reader keeps exactly the significant set, (2) the column
/// projection, (3) the Severe-Errors database_id -> name resolution (DuckDB QUALIFY), (4) the #1319 database
/// filter, (5) the event_time window bounding, and (6) the Default Trace server-local -> UTC de-skew.
/// </summary>
/* ServerTimeHelper.UtcOffsetMinutes / CurrentDisplayMode are process-wide mutable statics, and the
   server-time projection test below SETS them for its duration. xUnit runs test CLASSES in parallel, so
   without this shared collection that write lands underneath any sibling class reading the offset —
   CollectionHealthWindowTests computes a query window from it and would silently look for its seeded rows
   hours away, failing "expected 2, actual 0" at random. The three classes that touch ServerTimeHelper share
   one collection so they serialize against each other (and only each other). */
[Collection("server-time-helper")]
public sealed class SystemEventsReaderTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 7777;

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public SystemEventsReaderTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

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

    private static string LoadFixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name));

    private static DateTime Truncate(DateTime t) =>
        new(t.Year, t.Month, t.Day, t.Hour, t.Minute, t.Second, DateTimeKind.Unspecified);

    // ── End-to-end significant set across every system_health category ──

    [Fact]
    public async Task SystemHealthCategories_ReadThroughVView_KeepOnlyTheSignificantSet()
    {
        var service = new LocalDataService(_duckDb);

        /* Store each fixture at a recent event_time so a 24h window includes it. The WINDOW filters on the
           stored event_time column; the ROW's own EventTimeLocal comes from the XML @timestamp (a Stage-2a
           parser concern, tested there). */
        var eventTime = Truncate(DateTime.UtcNow.AddHours(-1));
        await SeedHealthEventAsync(SystemHealthParser.SchedulerMonitorEvent, LoadFixture("scheduler_monitor_high_sql_cpu.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, LoadFixture("error_reported.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_system.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_resource.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_query_processing.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_query_processing_warning.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_io_subsystem.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.MemoryBrokerEvent, LoadFixture("memory_broker.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.MemoryNodeOomEvent, LoadFixture("memory_node_oom.xml"), eventTime);
        await SeedHealthEventAsync(SystemHealthParser.WaitInfoEvent, LoadFixture("wait_info.xml"), eventTime);

        // Scheduler (WARNING), Severe Error (sev 24), Memory Node OOM (ungated), and the wait pass.
        Assert.Single(await service.GetSchedulerIssuesAsync(ServerId));
        Assert.Single(await service.GetSevereErrorsAsync(ServerId));
        Assert.Single(await service.GetMemoryNodeOomAsync(ServerId));
        Assert.Single(await service.GetSignificantWaitsAsync(ServerId));
        // The memory-conditions fixture is RESOURCE_MEMPHYSICAL_HIGH and the broker fixture is STABLE — the gates drop them.
        Assert.Empty(await service.GetMemoryConditionsAsync(ServerId));
        Assert.Empty(await service.GetMemoryBrokerAsync(ServerId));
        // CPU: the WARNING+15-pending event passes, the CLEAN one is dropped. I/O: both WARNING file rows pass.
        Assert.Single(await service.GetCpuTasksAsync(ServerId));
        Assert.Equal(2, (await service.GetIoIssuesAsync(ServerId)).Count);
        // System Health (Corruption + Contention charts) has NO significance filter — the CLEAN SYSTEM
        // snapshot is kept so the counter charts plot it (contrast with the dropped HIGH memory rows).
        Assert.Single(await service.GetSystemHealthAsync(ServerId));
    }

    [Fact]
    public async Task WorkerThreadWait_WithSessionZeroAndNoStatement_IsReturned()
    {
        await SeedHealthEventAsync(SystemHealthParser.WaitInfoEvent,
            "<event name=\"wait_info\" timestamp=\"2026-07-05T12:04:30.900Z\">" +
        "<data name=\"wait_type\"><value>196</value><text>SOS_WORKER</text></data>" +
        "<data name=\"duration\"><value>1500</value></data>" +
        "<action name=\"session_id\"><value>0</value></action></event>", Truncate(DateTime.UtcNow.AddMinutes(-10)));

        var row = Assert.Single(await new LocalDataService(_duckDb).GetSignificantWaitsAsync(ServerId));
        Assert.Equal("SOS_WORKER", row.WaitType);
        Assert.Null(row.QueryText);
    }

    [Fact]
    public void MemoryBrokerRow_ShowsEightKbPagesAsMegabytes() =>
        Assert.Equal(1920.9m, new MemoryBrokerRow(new MemoryBrokerRecord { NewTarget = 245879 }, SystemEventRowFormat.Local).NewTarget);

    [Fact]
    public async Task SevereErrors_ProjectColumns_AndResolveDatabaseNameFromSizeStats()
    {
        var service = new LocalDataService(_duckDb);

        var eventTime = Truncate(DateTime.UtcNow.AddHours(-1));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(eventTime, databaseId: 6), eventTime);
        /* error_reported.xml carries database_id 6; map it via the size-stats snapshot at the error's time (#5373: the
           newest snapshot at or before the error). An older row for the same id under another name, and a newer one,
           prove neither "oldest" nor "latest" wins. */
        await SeedDatabaseSizeAsync(databaseId: 6, databaseName: "OldName", collectionTime: eventTime.AddHours(-2));
        await SeedDatabaseSizeAsync(databaseId: 6, databaseName: "ProdDB", collectionTime: eventTime.AddMinutes(-30));
        await SeedDatabaseSizeAsync(databaseId: 6, databaseName: "NewerName", collectionTime: eventTime.AddMinutes(30));

        var rows = await service.GetSevereErrorsAsync(ServerId);
        var row = Assert.Single(rows);
        Assert.Equal(823, row.ErrorNumber);
        Assert.Equal(24, row.Severity);
        Assert.Equal(6, row.DatabaseId);
        Assert.Equal("ProdDB", row.DatabaseName);
        Assert.Contains("operating system returned error", row.Message);
    }

    /// <summary>#7466: the broker gate keeps SHRINK, and the counts report the whole window by notification value.</summary>
    [Fact]
    public async Task MemoryBroker_KeepsShrinkAndCountsEveryNotification_7466()
    {
        var service = new LocalDataService(_duckDb);
        var xml = LoadFixture("memory_broker.xml");
        Assert.Contains(">STABLE<", xml, StringComparison.Ordinal);
        foreach (var (notification, minutesAgo) in new[] { ("STABLE", 10), ("GROW", 20), ("GROW", 30), ("SHRINK", 40) })
        {
            await SeedHealthEventAsync(SystemHealthParser.MemoryBrokerEvent,
                xml.Replace(">STABLE<", ">" + notification + "<", StringComparison.Ordinal), Truncate(DateTime.UtcNow.AddMinutes(-minutesAgo)));
        }

        var (rows, _, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId);
        Assert.Equal(4, raw);

        var row = Assert.Single(rows);
        Assert.Equal("SHRINK", row.Notification);
        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 2, ["SHRINK"] = 1, ["STABLE"] = 1 }, counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Single(await service.GetMemoryBrokerAsync(ServerId));
    }

    [Fact]
    public async Task SevereErrors_ReusedDatabaseId_NamesEachErrorByTheDatabaseOfItsTime_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);

        /* id 7 is A (snapshots 20h, 16h, 12h ago, two files each), is dropped, and is B from 6h ago. id 8 appears only
           after the whole error range (as C). */
        foreach (var h in new[] { 20, 16, 12 }) { await SeedDatabaseSizeAsync(7, "A", now.AddHours(-h)); await SeedDatabaseSizeAsync(7, "A", now.AddHours(-h)); }
        foreach (var h in new[] { 6, 2 }) await SeedDatabaseSizeAsync(7, "B", now.AddHours(-h));
        await SeedDatabaseSizeAsync(8, "C", now.AddMinutes(-30));

        async Task Error(int hoursAgo, int databaseId, int number)
        {
            var at = now.AddHours(-hoursAgo);
            await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(at, databaseId, number), at);
        }
        await Error(22, 7, 50001);   /* before any snapshot: the oldest one after it, A */
        await Error(14, 7, 50002);   /* A */
        await Error(4, 7, 50003);    /* B */
        await Error(1, 7, 50004);    /* B, after the last snapshot */
        await Error(10, 8, 50005);   /* id 8 seen only after the range: C */
        await Error(3, 99, 50006);   /* never seen: the raw id */

        var rows = await service.GetSevereErrorsAsync(ServerId, hoursBack: 48);
        var names = rows.ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("A", names[50001]);
        Assert.Equal("A", names[50002]);
        Assert.Equal("B", names[50003]);
        Assert.Equal("B", names[50004]);
        Assert.Equal("C", names[50005]);
        Assert.Equal("database_id 99", names[50006]);

        /* The database filter matches the time-correct name: A keeps the old errors, B does not. */
        var onlyA = await service.GetSevereErrorsAsync(ServerId, hoursBack: 48, databaseNames: new[] { "A" });
        Assert.Equal(new[] { 50001, 50002 }, onlyA.Select(r => r.ErrorNumber ?? 0).OrderBy(n => n).ToArray());
        var onlyB = await service.GetSevereErrorsAsync(ServerId, hoursBack: 48, databaseNames: new[] { "B" });
        Assert.Equal(new[] { 50003, 50004 }, onlyB.Select(r => r.ErrorNumber ?? 0).OrderBy(n => n).ToArray());
        /* #5244: an id the history never saw is in no chosen database (its "database_id N" label is not a name), and the match is ordinal. */
        Assert.Empty(await service.GetSevereErrorsAsync(ServerId, hoursBack: 48, databaseNames: new[] { "database_id 99" }));
        Assert.Empty(await service.GetSevereErrorsAsync(ServerId, hoursBack: 48, databaseNames: new[] { "a" }));
    }

    [Fact]
    public async Task SevereErrors_AnIdAbsentFromTheFloorSnapshot_KeepsItsLastEarlierName_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);

        /* The floor snapshot is server-wide: database 5 went offline (not collected), so its last snapshot is before
           the whole error range and it is in no snapshot of the range. */
        foreach (var h in new[] { 40, 30, 20, 10, 2 }) await SeedDatabaseSizeAsync(1, "master", now.AddHours(-h));
        foreach (var h in new[] { 40, 30 }) await SeedDatabaseSizeAsync(5, "Offline1", now.AddHours(-h));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-10), 5, 50101), now.AddHours(-10));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-3), 5, 50102), now.AddHours(-3));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-3), 1, 50103), now.AddHours(-3));

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("Offline1", names[50101]);
        Assert.Equal("Offline1", names[50102]);
        Assert.Equal("master", names[50103]);
    }

    [Fact]
    public async Task SevereErrors_AReusedIdWhoseFirstOwnerWentOfflineBeforeTheRange_StillNamesBothOwners_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);

        /* A has id 7 until 5 days ago, then goes offline and is dropped. B gets id 7 10 hours ago. */
        foreach (var h in new[] { 130, 120, 100, 50, 30, 10, 4 }) await SeedDatabaseSizeAsync(1, "master", now.AddHours(-h));
        foreach (var h in new[] { 130, 125, 120 }) await SeedDatabaseSizeAsync(7, "A", now.AddHours(-h));
        foreach (var h in new[] { 10, 4 }) await SeedDatabaseSizeAsync(7, "B", now.AddHours(-h));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-26), 7, 50111), now.AddHours(-26));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-5), 7, 50112), now.AddHours(-5));

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("A", names[50111]);
        Assert.Equal("B", names[50112]);
    }

    [Fact]
    public async Task SevereErrors_AnErrorWithNoTime_ShowsTheNewestNameOfItsId_NotTheRawId_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);

        foreach (var h in new[] { 20, 16 }) await SeedDatabaseSizeAsync(7, "A", now.AddHours(-h));
        foreach (var h in new[] { 12, 2 }) await SeedDatabaseSizeAsync(7, "B", now.AddHours(-h));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-14), 7, 50121), now.AddHours(-14));
        /* The row's event_time is set, but its XML carries no timestamp: the parsed error has no time. */
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, WithoutTimestamp(ErrorReportedAt(now.AddHours(-3), 7, 50122)), now.AddHours(-3));

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("A", names[50121]);
        Assert.Equal("B", names[50122]);

        /* Only the untimed error is in the window: there is no time range at all, and the newest name is still found. */
        var onlyUntimed = Assert.Single(await service.GetSevereErrorsAsync(ServerId, hoursBack: 4));
        Assert.Equal(50122, onlyUntimed.ErrorNumber);
        Assert.Equal("B", onlyUntimed.DatabaseName);
    }

    [Fact]
    public async Task SevereErrors_AnIdLastSeenBeyond14DaysBeforeTheFloor_ShowsTheRawId_Within14DaysItsName_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);

        /* Ids 5 and 6 are in no snapshot of the range. 5 was last collected 20 days before the floor snapshot (outside
           the 14-day look-back), 6 ten days before it (inside). */
        foreach (var h in new[] { 40, 30, 20, 10, 2 }) await SeedDatabaseSizeAsync(1, "master", now.AddHours(-h));
        await SeedDatabaseSizeAsync(5, "Gone20", now.AddHours(-10).AddDays(-20));
        await SeedDatabaseSizeAsync(6, "Gone10", now.AddHours(-10).AddDays(-10));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-3), 5, 50131), now.AddHours(-3));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(now.AddHours(-3), 6, 50132), now.AddHours(-3));

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("database_id 5", names[50131]);
        Assert.Equal("Gone10", names[50132]);
    }

    [Fact]
    public async Task SevereErrors_AnIdFirstSeenBeyond14DaysAfterTheRange_ShowsTheRawId_Within14DaysItsName_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);
        var errorAt = now.AddHours(-150);

        foreach (var h in new[] { 160, 100, 2 }) await SeedDatabaseSizeAsync(1, "master", now.AddHours(-h));
        await SeedDatabaseSizeAsync(8, "Late10", errorAt.AddDays(10));
        await SeedDatabaseSizeAsync(9, "Late20", errorAt.AddDays(20));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(errorAt, 8, 50141), errorAt);
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(errorAt, 9, 50142), errorAt);

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("Late10", names[50141]);
        Assert.Equal("database_id 9", names[50142]);
    }

    [Fact]
    public async Task SevereErrors_AnErrorWithNoTime_LooksOnlyTheLast14DaysForItsIdsNewestName_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);

        await SeedDatabaseSizeAsync(5, "Gone20", now.AddDays(-20));
        await SeedDatabaseSizeAsync(6, "Gone10", now.AddDays(-10));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, WithoutTimestamp(ErrorReportedAt(now.AddHours(-3), 5, 50151)), now.AddHours(-3));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, WithoutTimestamp(ErrorReportedAt(now.AddHours(-3), 6, 50152)), now.AddHours(-3));

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("database_id 5", names[50151]);
        Assert.Equal("Gone10", names[50152]);
    }

    [Fact]
    public async Task SevereErrors_TwoNamesForOneIdAtOneInstant_BeforeTheFloorAndAfterTheRange_GiveTheLargerName_5373()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);
        var errorAt = now.AddHours(-100);

        foreach (var h in new[] { 120, 110, 90, 2 }) await SeedDatabaseSizeAsync(1, "master", now.AddHours(-h));
        /* Id 7 is offline: two names on one instant before the floor (the smaller name is inserted first). */
        await SeedDatabaseSizeAsync(7, "AAA", now.AddHours(-130));
        await SeedDatabaseSizeAsync(7, "ZZZ", now.AddHours(-130));
        /* Id 8 first appears after the range, again two names on one instant. */
        await SeedDatabaseSizeAsync(8, "BBB", errorAt.AddDays(3));
        await SeedDatabaseSizeAsync(8, "YYY", errorAt.AddDays(3));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(errorAt, 7, 50161), errorAt);
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(errorAt, 8, 50162), errorAt);

        var names = (await service.GetSevereErrorsAsync(ServerId, hoursBack: 200)).ToDictionary(r => r.ErrorNumber ?? 0, r => r.DatabaseName);
        Assert.Equal("ZZZ", names[50161]);
        Assert.Equal("YYY", names[50162]);
    }

    [Fact]
    public async Task SevereErrors_UnmappedDatabaseId_SurfacesTheRawId()
    {
        var service = new LocalDataService(_duckDb);

        // No size-stats rows at all — database_id 6 can't resolve, so it surfaces as "database_id 6".
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, LoadFixture("error_reported.xml"), Truncate(DateTime.UtcNow.AddHours(-1)));

        var row = Assert.Single(await service.GetSevereErrorsAsync(ServerId));
        Assert.Equal("database_id 6", row.DatabaseName);
    }

    [Fact]
    public async Task SevereErrors_DatabaseFilter_1319_FiltersOnResolvedName()
    {
        var service = new LocalDataService(_duckDb);

        var eventTime = Truncate(DateTime.UtcNow.AddHours(-1));
        await SeedHealthEventAsync(SystemHealthParser.ErrorReportedEvent, ErrorReportedAt(eventTime, databaseId: 6), eventTime);
        await SeedDatabaseSizeAsync(databaseId: 6, databaseName: "ProdDB", collectionTime: eventTime);

        // Selecting the resolved name keeps the row; selecting a different DB filters it out.
        Assert.Single(await service.GetSevereErrorsAsync(ServerId, databaseNames: new[] { "ProdDB" }));
        Assert.Empty(await service.GetSevereErrorsAsync(ServerId, databaseNames: new[] { "SomethingElse" }));
    }

    [Fact]
    public async Task IoIssues_ProjectWarningRows_WithFilePathAndSummedDuration()
    {
        var service = new LocalDataService(_duckDb);

        await SeedHealthEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_io_subsystem.xml"), Truncate(DateTime.UtcNow.AddHours(-1)));

        var rows = await service.GetIoIssuesAsync(ServerId);
        Assert.Equal(2, rows.Count);
        Assert.All(rows, r => Assert.Equal("WARNING", r.State));
        Assert.All(rows, r => Assert.False(string.IsNullOrEmpty(r.LongestPendingRequestsFilePath)));
    }

    [Fact]
    public async Task SystemHealthWindow_ExcludesEventsOutsideTheEventTimeBounds()
    {
        var service = new LocalDataService(_duckDb);

        // One in-window scheduler warning, one stored 48h ago — a 24h read must return only the recent one.
        await SeedHealthEventAsync(SystemHealthParser.SchedulerMonitorEvent, LoadFixture("scheduler_monitor_high_sql_cpu.xml"), Truncate(DateTime.UtcNow.AddHours(-1)));
        await SeedHealthEventAsync(SystemHealthParser.SchedulerMonitorEvent, LoadFixture("scheduler_monitor_high_sql_cpu.xml"), Truncate(DateTime.UtcNow.AddHours(-48)));

        Assert.Single(await service.GetSchedulerIssuesAsync(ServerId, hoursBack: 24));
    }

    // ── Default Trace: significant set, projection, de-skew, DB filter ──

    [Fact]
    public async Task DefaultTrace_KeepsSignificantSet_ProjectsCategoryAndGrowth()
    {
        var service = new LocalDataService(_duckDb);

        var offset = ServerTimeHelper.UtcOffsetMinutes;
        var serverLocal = Truncate(DateTime.UtcNow.AddMinutes(offset).AddHours(-1)); // in the server-local window

        // Auto-grow stall (256 pages -> 2 MB), severe ErrorLog (sev 20, kept), routine ErrorLog (sev 10, DROPPED).
        await SeedDefaultTraceAsync(serverLocal, "Data File Auto Grow", databaseName: "SalesDB", durationUs: 1_500_000, integerData: 256, severity: null, errorNumber: null, textData: null);
        await SeedDefaultTraceAsync(serverLocal, "ErrorLog", databaseName: null, durationUs: null, integerData: null, severity: 20, errorNumber: 9002, textData: "severe");
        await SeedDefaultTraceAsync(serverLocal, "ErrorLog", databaseName: null, durationUs: null, integerData: null, severity: 10, errorNumber: 50000, textData: "routine");

        var rows = await service.GetDefaultTraceEventsAsync(ServerId);
        Assert.Equal(2, rows.Count);   // the sev-10 ErrorLog is dropped by the severity floor
        Assert.DoesNotContain(rows, r => r.Category == "ErrorLog" && r.Severity == 10);

        var grow = Assert.Single(rows, r => r.Category == "AutoGrowShrink");
        Assert.Equal("Data File Auto Grow", grow.EventName);
        Assert.Equal("SalesDB", grow.DatabaseName);
        Assert.Equal(1500m, grow.DurationMs);   // 1_500_000 us / 1000
        Assert.Equal(2.0m, grow.GrowthMb);       // 256 pages * 8 KB / 1024
    }

    [Fact]
    public async Task DefaultTrace_DeSkewsServerLocalStartTimeToUtc_RendersConsistentlyWithSystemHealth()
    {
        var service = new LocalDataService(_duckDb);

        /* Force a known non-zero offset + server-time display so the de-skew is genuinely exercised: the
           stored server-local StartTime is de-skewed to UTC on read, then FormatServerTime renders it back
           to the server-local wall clock — so EventTimeLocal must equal the stored server-local time. */
        var savedOffset = ServerTimeHelper.UtcOffsetMinutes;
        var savedMode = ServerTimeHelper.CurrentDisplayMode;
        try
        {
            ServerTimeHelper.UtcOffsetMinutes = 330; // UTC+5:30
            ServerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;

            var serverLocal = Truncate(DateTime.UtcNow.AddMinutes(330).AddHours(-1));
            await SeedDefaultTraceAsync(serverLocal, "Server Memory Change", databaseName: null, durationUs: null, integerData: null, severity: null, errorNumber: null, textData: "mem");

            var row = Assert.Single(await service.GetDefaultTraceEventsAsync(ServerId));
            Assert.Equal(serverLocal.ToString("yyyy-MM-dd HH:mm:ss"), row.EventTimeLocal);
            Assert.Equal("MemoryChange", row.Category);
        }
        finally
        {
            ServerTimeHelper.UtcOffsetMinutes = savedOffset;
            ServerTimeHelper.CurrentDisplayMode = savedMode;
        }
    }

    [Fact]
    public async Task DefaultTrace_DatabaseFilter_1319_FiltersOnDatabaseNameInSql()
    {
        var service = new LocalDataService(_duckDb);

        var offset = ServerTimeHelper.UtcOffsetMinutes;
        var serverLocal = Truncate(DateTime.UtcNow.AddMinutes(offset).AddHours(-1));
        await SeedDefaultTraceAsync(serverLocal, "Object:Altered", databaseName: "SalesDB", durationUs: null, integerData: null, severity: null, errorNumber: null, textData: "ALTER");
        await SeedDefaultTraceAsync(serverLocal, "Object:Altered", databaseName: "OtherDB", durationUs: null, integerData: null, severity: null, errorNumber: null, textData: "ALTER");

        Assert.Equal(2, (await service.GetDefaultTraceEventsAsync(ServerId)).Count);
        var filtered = await service.GetDefaultTraceEventsAsync(ServerId, databaseNames: new[] { "SalesDB" });
        Assert.All(filtered, r => Assert.Equal("SalesDB", r.DatabaseName));
        Assert.Single(filtered);
    }

    // The pure id -> name-at-the-error's-time rule is pinned in Darling.Tests.DatabaseNameHistoryTests (#5373); the store read is below.

    // ── Row VM projection (machine-local time, shared UTC frame) ──

    [Fact]
    public void Rows_EventTimeLocal_SharesTheSameUtcFrame_AndNullRendersEmpty()
    {
        var utc = new DateTime(2026, 7, 9, 12, 0, 5, DateTimeKind.Utc);
        var expected = ServerTimeHelper.FormatServerTime(utc, "yyyy-MM-dd HH:mm:ss");

        var scheduler = new SchedulerIssueRow(new SchedulerIssueRecord { EventTime = utc });
        var defaultTrace = new DefaultTraceEventRow(
            utc, DefaultTraceEventCategory.AutoGrowShrink, "Data File Auto Grow", "SalesDB", null,
            "app", "APPHOST", "SqlClient", 55, 1_500_000, 256, null, null, null);

        Assert.Equal(expected, scheduler.EventTimeLocal);
        Assert.Equal(scheduler.EventTimeLocal, defaultTrace.EventTimeLocal);

        Assert.Equal(string.Empty, new MemoryBrokerRow(new MemoryBrokerRecord { EventTime = null }, SystemEventRowFormat.Local).EventTimeLocal);
        Assert.Equal(string.Empty, new DefaultTraceEventRow(
            null, DefaultTraceEventCategory.ErrorLog, "ErrorLog", null, null, null, null, null, null, null, null, 20, 823, "x").EventTimeLocal);
    }

    // ── Seeding helpers (raw INSERT via the shared initializer's connection, closed before each read) ──

    /// <summary>The error_reported fixture with its own timestamp (and database id, error number) set, so the error
    /// happened at <paramref name="at"/> the way a collected one does (the row's time comes from the XML).</summary>
    private static string ErrorReportedAt(DateTime at, int databaseId, int? errorNumber = null)
    {
        var none = System.Text.RegularExpressions.RegexOptions.None;
        var limit = TimeSpan.FromSeconds(5);
        var xml = System.Text.RegularExpressions.Regex.Replace(
            LoadFixture("error_reported.xml"), "timestamp=\"[^\"]*\"", $"timestamp=\"{at:yyyy-MM-ddTHH:mm:ss.fffZ}\"", none, limit);
        xml = System.Text.RegularExpressions.Regex.Replace(
            xml, "(<action name=\"database_id\".*?<value>)[^<]*(</value>)", "${1}" + databaseId + "${2}", none, limit);
        if (errorNumber is { } number)
            xml = System.Text.RegularExpressions.Regex.Replace(
                xml, "(<data name=\"error_number\"><value>)[^<]*(</value>)", "${1}" + number + "${2}", none, limit);
        return xml;
    }

    private static string WithoutTimestamp(string xml) => System.Text.RegularExpressions.Regex.Replace(
        xml, " timestamp=\"[^\"]*\"", "", System.Text.RegularExpressions.RegexOptions.None, TimeSpan.FromSeconds(5));

    private async Task SeedHealthEventAsync(string eventType, string eventXml, DateTime eventTimeUtc)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO system_health_events
    (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestSrv" });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventTimeUtc });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventType });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventXml });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedDefaultTraceAsync(
        DateTime eventTimeServerLocal, string eventName, string? databaseName, long? durationUs,
        long? integerData, int? severity, int? errorNumber, string? textData)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name,
     database_name, duration_us, integer_data, severity, error_number, text_data)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestSrv" });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventTimeServerLocal });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventName });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)databaseName ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)durationUs ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)integerData ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)severity ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)errorNumber ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)textData ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedDatabaseSizeAsync(int databaseId, string databaseName, DateTime collectionTime)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        /* database_size_stats is the id -> name mapping source; provide its NOT NULL columns. */
        cmd.CommandText = @"
INSERT INTO database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, database_id,
     file_id, file_type_desc, file_name, physical_name, total_size_mb)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestSrv" });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseName });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseId });
        cmd.Parameters.Add(new DuckDBParameter { Value = 1 });
        cmd.Parameters.Add(new DuckDBParameter { Value = "ROWS" });
        cmd.Parameters.Add(new DuckDBParameter { Value = "data" });
        cmd.Parameters.Add(new DuckDBParameter { Value = @"D:\data\prod.mdf" });
        cmd.Parameters.Add(new DuckDBParameter { Value = 1024.00m });
        await cmd.ExecuteNonQueryAsync();
    }
}
