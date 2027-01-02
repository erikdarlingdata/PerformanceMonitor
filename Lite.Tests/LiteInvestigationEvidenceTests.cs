/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common.Investigations;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.TestsShared;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Investigations;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Lite's evidence capture and its schema step (#6010, the DuckDB twins of Darling's #6001 and #6002 behaviours): a section
/// freezes once its collector has run and later collection never changes it, a missing section is pending and then
/// <c>evidence_ready</c> is journaled once, the deadlock and blocking sections carry their rows, and the v72 step applies to a new and
/// an existing database and changes nothing the second time.
/// </summary>
public sealed class LiteInvestigationEvidenceTests : IDisposable
{
    private static readonly DateTime T0 = new(2026, 10, 14, 12, 0, 0, DateTimeKind.Utc);
    private const int Server = 7;

    private readonly string _tempDir;
    private readonly DuckDbInitializer _db;
    private readonly DuckDbInvestigationStore _store;
    private DateTime _now = T0;

    public LiteInvestigationEvidenceTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteInvestigationEvidenceTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _db = new DuckDbInitializer(Path.Combine(_tempDir, "lite.duckdb"));
        _db.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _store = new DuckDbInvestigationStore(_db, () => _now, DuckDbInvestigationStoreTests.TestLockBudget);
    }

    public void Dispose()
    {
        _db.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /* #9873: the capture's statement filter runs on a budget whose clock never moves unless a test hands in another, so a loaded runner
       cannot spend the 1.5 second read budget and have the filter withhold a graph, report or plan whole under a test that asserts what
       the row keeps. A test of the withheld path hands in a budget that is already spent. */
    private LiteInvestigationEvidenceCapture Capture(Func<SensitiveStatements.JudgeBudget>? judgeBudget = null, Func<string, int, int>? intervalMinutes = null) =>
        new(_db, _store, null, () => _now, intervalMinutes, null, judgeBudget ?? FrozenClockBudget);

    private static SensitiveStatements.JudgeBudget FrozenClockBudget() =>
        new(SensitiveStatements.ReadBudget, judge: null, clock: static () => TimeSpan.Zero);

    /// <summary>A statement-filter budget that is already spent (#9873): the filter withholds every document it is asked to judge
    /// whole, whatever the runner's speed.</summary>
    private static SensitiveStatements.JudgeBudget SpentBudget()
    {
        var budget = new SensitiveStatements.JudgeBudget(TimeSpan.Zero);
        budget.AddElapsed(TimeSpan.FromHours(1));
        Assert.True(budget.Spent);
        return budget;
    }

    private async Task<(Guid RequestId, int X)> Open(string metric, string family)
    {
        var result = await _store.OpenOrJoinAsync(
            new InvestigationAlert(1, Server, "srv", family, metric, T0, new[] { "k-" + metric }, null, 20, 100, 15, 240), Ct);
        return (result.RequestId!.Value, 0);
    }

    private void Exec(string sql)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private string? Scalar(string sql)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = command.ExecuteScalar();
        return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    private static string Ts(DateTime t) => t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private int _logId;

    private void CollectorRan(string collector, DateTime at) =>
        Exec($"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES ({++_logId}, {Server}, 'srv', '{collector}', '{Ts(at)}', 'SUCCESS')");

    private int _deadlockId;

    private void DeadlockRow(DateTime at, string firstStatement = "UPDATE a SET x = 1", DateTime? collectedAt = null) =>
        Exec($@"INSERT INTO deadlocks (deadlock_id, collection_time, deadlock_time, server_id, server_name, database_name, victim_process_id, deadlock_graph_xml)
VALUES ({++_deadlockId}, '{Ts(collectedAt ?? at)}', '{Ts(at)}', {Server}, 'srv', 'AppDb', 'p1',
'<deadlock><victim-list><victimProcess id=""p1""/></victim-list><process-list><process id=""p1"" spid=""55"" currentdbname=""AppDb""><inputbuf>{firstStatement}</inputbuf></process><process id=""p2"" spid=""56"" currentdbname=""AppDb""><inputbuf>UPDATE b SET x = 1</inputbuf></process></process-list><resource-list><keylock objectname=""AppDb.dbo.Orders"" indexname=""PK_Orders"" mode=""X""/></resource-list></deadlock>')");

    [Fact]
    public async Task DeadlockSection_IsPendingUntilItsCollectorRuns_ThenFrozenWithTheRowsAndTheEventIsJournaledOnce()
    {
        var opened = await Open("Deadlocks Detected", "blocking");
        DeadlockRow(T0.AddSeconds(-30));

        /* The collector has not completed a run since the window end: the section is pending and nothing is journaled. */
        _now = T0.AddMinutes(2);
        await Capture().CaptureOnceAsync(Ct);
        var pending = await _store.ReadEvidenceAsync(opened.RequestId, Ct);
        Assert.Equal("pending", Assert.Single(pending).State);
        Assert.Equal("0", Scalar("SELECT count(*) FROM investigation_journal WHERE event = 'evidence_ready'"));

        CollectorRan("deadlocks", T0.AddMinutes(2));
        await Capture().CaptureOnceAsync(Ct);
        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        Assert.Equal(("deadlocks", "ready"), (ready.Section, ready.State));
        var rows = JsonNode.Parse(ready.ContentJson!)!["rows"]!.AsArray();
        var deadlock = Assert.Single(rows)!.AsObject();
        Assert.Equal("p1", deadlock["victim_process_id"]!.GetValue<string>());
        Assert.Equal(2, deadlock["parties"]!.AsArray().Count);
        Assert.Null(deadlock["graph_withheld"]);
        Assert.Equal("ready", Scalar($"SELECT evidence_state FROM investigation_requests WHERE request_id = '{opened.RequestId}'"));

        /* A second pass writes no second journal row. */
        await Capture().CaptureOnceAsync(Ct);
        Assert.Equal("1", Scalar("SELECT count(*) FROM investigation_journal WHERE event = 'evidence_ready'"));
    }

    [Fact]
    public async Task DeadlockSection_WhoseGraphTheFilterWithholdsWhole_SaysSo_AndKeepsTheRowsOwnColumns()
    {
        // #9873: the filter's budget is spent before it reads the graph, so it returns the withheld marker for the whole document.
        var opened = await Open("Deadlocks Detected", "blocking");
        DeadlockRow(T0.AddSeconds(-30));
        CollectorRan("deadlocks", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture(SpentBudget).CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        var deadlock = OnlyRow(JsonNode.Parse(ready.ContentJson!)!);
        Assert.Equal(InvestigationEvidenceWithheld.GraphReason, deadlock["graph_withheld"]!.GetValue<string>());
        Assert.Empty(deadlock["parties"]!.AsArray());
        Assert.Empty(deadlock["objects"]!.AsArray());
        Assert.Null(deadlock["parties_dropped"]);
        Assert.Null(deadlock["is_parallel"]);
        Assert.Equal("AppDb", deadlock["database_name"]!.GetValue<string>());
        Assert.Equal("p1", deadlock["victim_process_id"]!.GetValue<string>());
        Assert.Equal(T0.AddSeconds(-30), DateTime.Parse(deadlock["deadlock_time"]!.GetValue<string>(), CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal));
    }

    [Fact]
    public async Task DeadlockSection_WhoseGraphHoldsAStatementTheFilterNames_KeepsItsParties_AndIsNotSaidToBeWithheld()
    {
        // #9873: a statement withheld inside the graph is not the whole graph withheld.
        var opened = await Open("Deadlocks Detected", "blocking");
        DeadlockRow(T0.AddSeconds(-30), "UPDATE dbo.Vault SET v = 1 WHERE PWDCOMPARE(N''hunter2'', h) = 1");
        CollectorRan("deadlocks", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        Assert.DoesNotContain("hunter2", ready.ContentJson!, StringComparison.Ordinal);
        var deadlock = OnlyRow(JsonNode.Parse(ready.ContentJson!)!);
        Assert.Null(deadlock["graph_withheld"]);
        Assert.Equal(2, deadlock["parties"]!.AsArray().Count);
        Assert.Equal(SensitiveStatements.PlaceholderText, deadlock["parties"]!.AsArray()[0]!["sql_text"]!.GetValue<string>());
    }

    [Fact]
    public void DeadlockRow_WithAGraphTheFilterWithheldWhole_HasNoPartiesAndTheReason_AndOneItOnlyCutIsReadAsUsual()
    {
        var graph = "<deadlock><victim-list><victimProcess id=\"p1\"/></victim-list><process-list><process id=\"p1\" spid=\"55\"><inputbuf>UPDATE a SET x = 1</inputbuf></process></process-list></deadlock>";
        var withheld = LiteInvestigationEvidenceCapture.DeadlockRow(T0, "AppDb", "p1", SensitiveStatements.PlaceholderText);
        Assert.Equal(InvestigationEvidenceWithheld.GraphReason, withheld["graph_withheld"]!.GetValue<string>());
        Assert.Empty(withheld["parties"]!.AsArray());

        var read = LiteInvestigationEvidenceCapture.DeadlockRow(T0, "AppDb", "p1", graph);
        Assert.Null(read["graph_withheld"]);
        Assert.Single(read["parties"]!.AsArray());

        /* No graph, or one that does not parse, is not a graph the filter withheld. */
        Assert.Null(LiteInvestigationEvidenceCapture.DeadlockRow(T0, "AppDb", null, "")["graph_withheld"]);
        Assert.Null(LiteInvestigationEvidenceCapture.DeadlockRow(T0, "AppDb", null, "<deadlock><process-list>")["graph_withheld"]);
    }

    [Fact]
    public async Task HeadBlockerSection_WhoseReportTheFilterWithholdsWhole_SaysSo_AndKeepsTheChainsOwnColumns()
    {
        // #9873
        var opened = await Open("Blocking Detected", "blocking");
        BlockedReportRow(T0.AddSeconds(-20), T0);
        BlockingCollectorsRan();
        _now = T0.AddMinutes(3);
        await Capture(SpentBudget).CaptureOnceAsync(Ct);

        var sections = (await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ToDictionary(r => r.Section);
        var head = OnlyRow(JsonNode.Parse(sections["head_blocker"].ContentJson!)!);
        Assert.Equal(InvestigationEvidenceWithheld.ReportReason, head["report_withheld"]!.GetValue<string>());
        Assert.Equal(55, head["spid"]!.GetValue<int>());
        Assert.Equal("inferred", head["statement_source"]!.GetValue<string>());
        Assert.Null(head["input_buffer"]);
    }

    [Fact]
    public async Task RegressionTargetsSection_WhosePlansTheFilterWithholdsWhole_SaysSo_InsteadOfReadingAsMissingPlans()
    {
        // #9873
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        PlantRegression();
        await Capture(SpentBudget).CaptureOnceAsync(Ct);

        var target = OnlyRow(JsonNode.Parse(Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ContentJson!)!);
        Assert.Equal(InvestigationEvidenceWithheld.PlanReason, target["good_plan_withheld"]!.GetValue<string>());
        Assert.Equal(InvestigationEvidenceWithheld.PlanReason, target["bad_plan_withheld"]!.GetValue<string>());
        Assert.Null(target["good_compiled"]);
        Assert.Null(target["bad_compiled"]);
        Assert.Equal(2L, target["bad_plan_id"]!.GetValue<long>());
    }

    [Fact]
    public async Task RegressionTargetsSection_WhosePlansTheFilterKeeps_DoesNotSayTheyWereWithheld()
    {
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        PlantRegression();
        await Capture().CaptureOnceAsync(Ct);

        var target = OnlyRow(JsonNode.Parse(Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ContentJson!)!);
        Assert.Null(target["good_plan_withheld"]);
        Assert.Null(target["bad_plan_withheld"]);
    }

    /// <summary>A regressed query with a stored plan for its good and bad plan ids, and the collector's run after the window.</summary>
    private void PlantRegression()
    {
        var seen = T0.AddMinutes(-5);
        void Plan(int id, int plan, long avgCpu, long executions) =>
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id, query_plan_text)
VALUES ({id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', 7, {plan}, 'Regular', '{Ts(seen.AddHours(-1))}', '{Ts(seen.AddMinutes(plan))}', {executions}, {avgCpu}, {avgCpu}, '0xHASH{plan}', {plan}, '<ShowPlanXML><StmtSimple StatementText=""SELECT 1""/></ShowPlanXML>')");
        Plan(1, 1, 100, 50);
        Plan(2, 2, 1000, 40);
        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
    }

    [Fact]
    public void TheCapturesPublicConstructor_FiltersEachDocumentUnderTheReadBudgetOnARealClock()
    {
        // #9873: every capture test above hands in its own budget, so the default the public constructor uses is checked here.
        var budget = LiteInvestigationEvidenceCapture.DefaultJudgeBudget();
        Assert.Equal(SensitiveStatements.ReadBudget, budget.Limit);
        Assert.False(budget.Spent);
        budget.AddElapsed(SensitiveStatements.ReadBudget - TimeSpan.FromMilliseconds(1));
        Assert.False(budget.Spent);
        budget.AddElapsed(TimeSpan.FromMilliseconds(2));
        Assert.True(budget.Spent);

        var other = LiteInvestigationEvidenceCapture.DefaultJudgeBudget();
        Assert.NotSame(budget, other);
        Assert.False(other.Spent);

        var clock = other.Clock;
        var first = clock();
        Assert.True(SpinWait.SpinUntil(() => clock() > first, TimeSpan.FromSeconds(10)), "the default budget's clock never moved");
    }

    [Fact]
    public async Task ReadySection_DoesNotChange_WhenMoreRowsAreCollectedLater()
    {
        var opened = await Open("Deadlocks Detected", "blocking");
        DeadlockRow(T0.AddSeconds(-30));
        CollectorRan("deadlocks", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);
        var frozen = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));

        /* Another deadlock lands inside the same window, and the collector runs again. */
        DeadlockRow(T0.AddSeconds(-10));
        CollectorRan("deadlocks", T0.AddMinutes(4));
        _now = T0.AddMinutes(5);
        await Capture().CaptureOnceAsync(Ct);
        Assert.Equal(frozen.ContentJson, Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ContentJson);

        /* The store itself refuses to rewrite a frozen section too. */
        await _store.RecordEvidenceAsync(opened.RequestId, Server,
            new[] { new LiteEvidenceWrite("deadlocks", "ready", "{\"rows\":[]}") }, null, false, Ct);
        Assert.Equal(frozen.ContentJson, Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ContentJson);
    }

    [Fact]
    public async Task BlockingSections_AreReadyWithTheChainAndHead_WhenTheBlockedProcessReportRan()
    {
        var opened = await Open("Blocking Detected", "blocking");
        Exec($@"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, database_name, blocked_spid, blocking_spid, wait_time_ms, blocked_process_report_xml)
VALUES (1, '{Ts(T0)}', '{Ts(T0.AddSeconds(-20))}', {Server}, 'srv', 'AppDb', 60, 55, 9000, '<blocked-process-report><blocked-process><process spid=""60""/></blocked-process><blocking-process><process status=""sleeping"" spid=""55""><inputbuf>BEGIN TRAN</inputbuf></process></blocking-process></blocked-process-report>')");
        BlockingCollectorsRan();
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var sections = (await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ToDictionary(r => r.Section);
        Assert.Equal(new[] { "blocking_chains", "head_blocker" }, sections.Keys.OrderBy(k => k).ToArray());
        Assert.All(sections.Values, s => Assert.Equal("ready", s.State));
        var chain = JsonNode.Parse(sections["blocking_chains"].ContentJson!)!["rows"]![0]!;
        Assert.Equal(60, chain["blocked_spid"]!.GetValue<int>());
        Assert.Equal(55, chain["head_blocker_spid"]!.GetValue<int>());
        var head = JsonNode.Parse(sections["head_blocker"].ContentJson!)!["rows"]![0]!;
        Assert.Equal(55, head["spid"]!.GetValue<int>());
        Assert.Equal("inferred", head["statement_source"]!.GetValue<string>());
        Assert.Null(head["report_withheld"]);
    }

    private const string BlockedReportXml =
        "<blocked-process-report><blocked-process><process spid=\"60\"/></blocked-process><blocking-process><process status=\"sleeping\" spid=\"55\"><inputbuf>BEGIN TRAN</inputbuf></process></blocking-process></blocked-process-report>";

    private int _reportId;

    private void BlockedReportRow(DateTime eventAt, DateTime collectedAt, int blockedSpid = 60, int blockingSpid = 55, string database = "AppDb", string clientApp = "App") =>
        Exec($@"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, database_name, blocked_spid, blocking_spid, wait_time_ms, blocked_process_report_xml, blocked_client_app, blocking_client_app)
VALUES ({++_reportId}, '{Ts(collectedAt)}', '{Ts(eventAt)}', {Server}, 'srv', '{database}', {blockedSpid}, {blockingSpid}, 9000, '{BlockedReportXml}', '{clientApp}', '{clientApp}')");

    private int _snapshotId;

    private void BlockingSnapshotRow(DateTime at, int blockedSpid, int blockingSpid, int waitMs) =>
        Exec($@"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, event_time, server_id, server_name, monitor_loop, database_name, blocked_spid, blocking_spid, wait_time_ms, blocking_status, blocking_sql_text, blocking_login_name)
VALUES ({++_snapshotId}, '{Ts(at)}', '{Ts(at)}', {Server}, 'srv', 1, 'AppDb', {blockedSpid}, {blockingSpid}, {waitMs}, 'sleeping', 'UPDATE dbo.Orders SET x = 1', 'app_login')");

    private void BlockingCollectorsRan()
    {
        CollectorRan("blocked_process_report", T0.AddMinutes(2));
        CollectorRan("dmv_blocking_snapshot", T0.AddMinutes(2));
    }

    /// <summary>Opens a request on <paramref name="metric"/>, captures it once and returns its ready sections.</summary>
    private async Task<Dictionary<string, JsonNode>> CapturedSectionsAsync(string metric)
    {
        var opened = await Open(metric, "blocking");
        CollectorRan("deadlocks", T0.AddMinutes(2));
        BlockingCollectorsRan();
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);
        return (await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ToDictionary(r => r.Section, r => JsonNode.Parse(r.ContentJson!)!);
    }

    private static int[] Spids(JsonNode section, string column) =>
        section["rows"]!.AsArray().Select(r => r![column]!.GetValue<int>()).ToArray();

    private static string WindowStartText(DateTime at) => at.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    [Fact]
    public async Task DeadlockSection_HoldsWhatWasCollectedInTheAlertsHour()
    {
        DeadlockRow(T0.AddMinutes(-40), "UPDATE inthehour SET x = 1", T0.AddMinutes(-39));
        DeadlockRow(T0.AddMinutes(-70), "UPDATE collectedlate SET x = 1", T0.AddMinutes(-5));
        DeadlockRow(T0.AddMinutes(-65), "UPDATE beforethehour SET x = 1", T0.AddMinutes(-64));
        var section = (await CapturedSectionsAsync("Deadlocks Detected"))["deadlocks"];

        var rows = section["rows"]!.AsArray();
        Assert.Equal(2, rows.Count);
        Assert.Contains("inthehour", rows[0]!.ToJsonString(), StringComparison.Ordinal);
        Assert.Contains("collectedlate", rows[1]!.ToJsonString(), StringComparison.Ordinal);
        Assert.Equal(WindowStartText(T0.AddHours(-1)), section["window_start"]!.GetValue<string>());
    }

    [Fact]
    public async Task BlockingSections_HoldWhatWasCollectedInTheAlertsHour()
    {
        BlockedReportRow(T0.AddMinutes(-40), T0.AddMinutes(-39), 70, 55);
        BlockedReportRow(T0.AddMinutes(-70), T0.AddMinutes(-5), 71, 56);
        BlockedReportRow(T0.AddMinutes(-65), T0.AddMinutes(-64), 72, 57);
        var sections = await CapturedSectionsAsync("Blocking Detected");

        Assert.Equal(new[] { 70, 71 }, Spids(sections["blocking_chains"], "blocked_spid"));
        Assert.Equal(new[] { 55, 56 }, Spids(sections["head_blocker"], "spid"));
        Assert.Equal(WindowStartText(T0.AddHours(-1)), sections["blocking_chains"]["window_start"]!.GetValue<string>());
    }

    /// <summary>A report between two of the monitor's own sessions does not alert, so it does not hide the snapshots either.</summary>
    [Fact]
    public async Task BlockingSections_ReadTheSnapshots_WhenTheHourHasNoReportThatAlerts()
    {
        BlockedReportRow(T0.AddMinutes(-3), T0.AddMinutes(-2), 90, 91, clientApp: PerformanceMonitor.Common.MonitorApplicationNames.Lite);
        BlockingSnapshotRow(T0.AddMinutes(-31), 70, 55, 9000);
        BlockingSnapshotRow(T0.AddMinutes(-30), 70, 55, 69000);
        BlockingSnapshotRow(T0.AddMinutes(-30), 71, 71, 99000);
        var sections = await CapturedSectionsAsync("Blocking Detected");

        var chain = OnlyRow(sections["blocking_chains"]);
        Assert.Equal((70, 55, 55, 69000L), (chain["blocked_spid"]!.GetValue<int>(), chain["blocking_spid"]!.GetValue<int>(),
            chain["head_blocker_spid"]!.GetValue<int>(), chain["wait_time_ms"]!.GetValue<long>()));
        Assert.Equal("dmv_snapshot", chain["source"]!.GetValue<string>());
        var head = OnlyRow(sections["head_blocker"]);
        Assert.Equal(55, head["spid"]!.GetValue<int>());
        Assert.Equal("app_login", head["login_name"]!.GetValue<string>());
        Assert.Equal("UPDATE dbo.Orders SET x = 1", head["statement_text"]!.GetValue<string>());
        Assert.Equal("dmv_snapshot", head["source"]!.GetValue<string>());
    }

    /// <summary>The alert counts a snapshot wait beside the reports of other sessions, also when the report comes in after the alert.</summary>
    [Theory]
    [InlineData(-180)]
    [InlineData(30)]
    public async Task BlockingSections_HoldASnapshotWait_BesideAReportOfAnotherPair(int reportSecondsAfterAlert)
    {
        var reportAt = T0.AddSeconds(reportSecondsAfterAlert);
        BlockedReportRow(reportAt, reportAt.AddSeconds(5), 70, 55);
        BlockingSnapshotRow(T0.AddMinutes(-2), 80, 65, 99000);
        var sections = await CapturedSectionsAsync("Blocking Detected");

        Assert.Equal(new[] { (80, 65, 99000L, "dmv_snapshot"), (70, 55, 9000L, "blocked_process_report") },
            sections["blocking_chains"]["rows"]!.AsArray().Select(r => (r!["blocked_spid"]!.GetValue<int>(), r["head_blocker_spid"]!.GetValue<int>(),
                r["wait_time_ms"]!.GetValue<long>(), r["source"]!.GetValue<string>())).ToArray());
        Assert.Equal(new[] { (65, "dmv_snapshot"), (55, "blocked_process_report") },
            sections["head_blocker"]["rows"]!.AsArray().Select(r => (r!["spid"]!.GetValue<int>(), r["source"]!.GetValue<string>())).ToArray());
    }

    /// <summary>A snapshot in the report's minute is the same wait, and one in a later minute is another row of the same pair.</summary>
    [Fact]
    public async Task BlockingSections_KeepTheReportOfAPair_WithTheLongestWaitOfBothSources()
    {
        var minute = T0.AddMinutes(-10).AddSeconds(-T0.Second);
        BlockedReportRow(minute.AddSeconds(10), minute.AddSeconds(15), 70, 55);
        BlockingSnapshotRow(minute.AddSeconds(40), 70, 55, 99000);
        BlockingSnapshotRow(minute.AddSeconds(100), 70, 55, 69000);
        var sections = await CapturedSectionsAsync("Blocking Detected");

        var chain = OnlyRow(sections["blocking_chains"]);
        Assert.Equal((70, 99000L, "blocked_process_report"),
            (chain["blocked_spid"]!.GetValue<int>(), chain["wait_time_ms"]!.GetValue<long>(), chain["source"]!.GetValue<string>()));
        Assert.NotNull(chain["report_xml"]);
        var head = OnlyRow(sections["head_blocker"]);
        Assert.Equal((55, 2, 99000L, "blocked_process_report"), (head["spid"]!.GetValue<int>(), head["reports_in_chain"]!.GetValue<int>(),
            head["max_wait_time_ms"]!.GetValue<long>(), head["source"]!.GetValue<string>()));
    }

    /// <summary>Two waits of one pair: the row must not show the report of the short one with the time of the long one.</summary>
    [Fact]
    public async Task BlockingSections_KeepALaterLongerWaitOfAPair_ApartFromItsEarlierReport()
    {
        BlockedReportRow(T0.AddMinutes(-43), T0.AddMinutes(-42), 70, 55);
        BlockingSnapshotRow(T0.AddMinutes(-3), 70, 55, 99000);
        var sections = await CapturedSectionsAsync("Blocking Detected");

        var chain = OnlyRow(sections["blocking_chains"]);
        Assert.Equal((99000L, "dmv_snapshot"), (chain["wait_time_ms"]!.GetValue<long>(), chain["source"]!.GetValue<string>()));
        Assert.Null(chain["report_xml"]);
    }

    /// <summary>Either blocking collector can open the request, so either one's run is enough once the grace is over.</summary>
    [Theory]
    [InlineData("blocked_process_report", "dmv_blocking_snapshot")]
    [InlineData("dmv_blocking_snapshot", "blocked_process_report")]
    public async Task BlockingSections_AreReadyAfterTheGrace_WhenOneCollectorRan_AndNameTheOther(string ran, string notRun)
    {
        var opened = await Open("Blocking Detected", "blocking");
        if (ran == "blocked_process_report")
            BlockedReportRow(T0.AddMinutes(-3), T0.AddMinutes(-2), 70, 55);
        else
            BlockingSnapshotRow(T0.AddMinutes(-3), 70, 55, 99000);
        CollectorRan(ran, T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);
        Assert.All(await _store.ReadEvidenceAsync(opened.RequestId, Ct), r => Assert.Equal("pending", r.State));

        _now = T0.AddMinutes(30);
        await Capture().CaptureOnceAsync(Ct);
        var evidence = await _store.ReadEvidenceAsync(opened.RequestId, Ct);
        Assert.Equal(2, evidence.Count);
        Assert.All(evidence, r => Assert.Equal("ready", r.State));
        var sections = evidence.ToDictionary(r => r.Section, r => JsonNode.Parse(r.ContentJson!)!);
        Assert.Equal(70, OnlyRow(sections["blocking_chains"])["blocked_spid"]!.GetValue<int>());
        Assert.Equal(55, OnlyRow(sections["head_blocker"])["spid"]!.GetValue<int>());
        Assert.All(sections.Values, section =>
            Assert.Equal(notRun, Assert.Single(section["collectors_not_run"]!.AsArray())!.GetValue<string>()));
    }

    [Fact]
    public async Task DeadlockSection_CountsTheDeadlocksItsRowLimitLeavesOut()
    {
        for (var i = 1; i <= 12; i++)
            DeadlockRow(T0.AddMinutes(-i));
        var section = (await CapturedSectionsAsync("Deadlocks Detected"))["deadlocks"];

        Assert.Equal(10, section["rows"]!.AsArray().Count);
        Assert.Equal(2, section["rows_dropped"]?.GetValue<int>());
    }

    [Fact]
    public async Task BlockingSections_CountThePairsAndHeadsTheirRowLimitLeavesOut()
    {
        for (var i = 1; i <= 12; i++)
            BlockedReportRow(T0.AddMinutes(-i), T0.AddMinutes(-i), 100 + i, 200 + i);
        var sections = await CapturedSectionsAsync("Blocking Detected");

        Assert.Equal(2, sections.Count);
        Assert.All(sections.Values, section =>
        {
            Assert.Equal(10, section["rows"]!.AsArray().Count);
            Assert.Equal(2, section["rows_dropped"]?.GetValue<int>());
        });
    }

    /// <summary>A parallel query's thread waiting on its own session (blocked spid = blocking spid) is not blocking
    /// (BlockingWaits.NotSelfWaitSql): a newer self-wait report for the blocked session must not make it its own head.</summary>
    [Fact]
    public async Task BlockingSections_LeaveAParallelSelfWaitOut_SoTheRealHeadStaysTheHead()
    {
        var opened = await Open("Blocking Detected", "blocking");
        BlockedReportRow(T0.AddSeconds(-20), T0);
        BlockedReportRow(T0.AddSeconds(-5), T0, blockedSpid: 60, blockingSpid: 60);
        BlockingCollectorsRan();
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var sections = (await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ToDictionary(r => r.Section);
        var chain = Assert.Single(JsonNode.Parse(sections["blocking_chains"].ContentJson!)!["rows"]!.AsArray())!;
        Assert.Equal(60, chain["blocked_spid"]!.GetValue<int>());
        Assert.Equal(55, chain["blocking_spid"]!.GetValue<int>());
        Assert.Equal(55, chain["head_blocker_spid"]!.GetValue<int>());
        var head = Assert.Single(JsonNode.Parse(sections["head_blocker"].ContentJson!)!["rows"]!.AsArray())!;
        Assert.Equal(55, head["spid"]!.GetValue<int>());
    }

    /// <summary>#13667: session 60 waits for 50 in both databases, session 50 waits for 70 in d2 only. On Azure SQL Database the head in d1
    /// is 50 and in d2 70. On every other engine a chain can cross databases, so 70 is the one head.</summary>
    [Theory]
    [InlineData(5, "d1|60|50|50,d2|50|70|70,d2|60|50|70", "50|d1|1,70|d2|2")]
    [InlineData(3, "d2|50|70|70,d2|60|50|70", "70|d2|3")]
    public async Task BlockingChains_AreOfTheirOwnDatabase_OnlyOnAzureSqlDatabase(int edition, string expectedChains, string expectedHeads)
    {
        if (edition == 5)
        {
            AzureServer();
        }

        var opened = await Open("Blocking Detected", "blocking");
        BlockedReportRow(T0.AddSeconds(-30), T0, blockedSpid: 60, blockingSpid: 50, database: "d1");
        BlockedReportRow(T0.AddSeconds(-20), T0, blockedSpid: 60, blockingSpid: 50, database: "d2");
        BlockedReportRow(T0.AddSeconds(-10), T0, blockedSpid: 50, blockingSpid: 70, database: "d2");
        BlockingCollectorsRan();
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var sections = (await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ToDictionary(r => r.Section);
        var chains = JsonNode.Parse(sections["blocking_chains"].ContentJson!)!["rows"]!.AsArray().Select(c => $"{c!["database_name"]}|{c!["blocked_spid"]}|{c!["blocking_spid"]}|{c!["head_blocker_spid"]}");
        Assert.Equal(expectedChains, string.Join(',', chains.Order(StringComparer.Ordinal)));
        var heads = JsonNode.Parse(sections["head_blocker"].ContentJson!)!["rows"]!.AsArray().Select(h => $"{h!["spid"]}|{h!["database_name"]}|{h!["reports_in_chain"]}");
        Assert.Equal(expectedHeads, string.Join(',', heads.Order(StringComparer.Ordinal)));
    }

    [Fact]
    public async Task DeadlockSection_ListsADeadlockStoredInTwoBatchesOnce()
    {
        var opened = await Open("Deadlocks Detected", "blocking");
        var eventAt = T0.AddSeconds(-30);
        DeadlockRow(eventAt);
        /* The same event again, collected by a later batch. */
        Exec($"INSERT INTO deadlocks SELECT {++_deadlockId} AS deadlock_id, TIMESTAMP '{Ts(T0.AddMinutes(1))}' AS collection_time, * EXCLUDE (deadlock_id, collection_time) FROM deadlocks WHERE deadlock_id = 1");
        Assert.Equal("2", Scalar("SELECT count(*) FROM deadlocks"));
        CollectorRan("deadlocks", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        Assert.Single(JsonNode.Parse(ready.ContentJson!)!["rows"]!.AsArray());
    }

    [Fact]
    public async Task BlockingSections_CountAReportStoredInTwoBatchesOnce()
    {
        var opened = await Open("Blocking Detected", "blocking");
        var eventAt = T0.AddSeconds(-20);
        BlockedReportRow(eventAt, T0);
        BlockedReportRow(eventAt, T0.AddMinutes(1));
        BlockingCollectorsRan();
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var sections = (await _store.ReadEvidenceAsync(opened.RequestId, Ct)).ToDictionary(r => r.Section);
        var head = JsonNode.Parse(sections["head_blocker"].ContentJson!)!["rows"]!.AsArray();
        Assert.Equal(1, Assert.Single(head)!["reports_in_chain"]!.GetValue<int>());
    }

    private async Task<Dictionary<string, JsonNode>> HighCpuSections(Action seed)
    {
        var opened = await Open("High CPU", "resources");
        seed();
        foreach (var collector in new[] { "query_stats", "query_snapshots", "query_store_health", "running_jobs", "wait_stats" })
            CollectorRan(collector, T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);
        var sections = await _store.ReadEvidenceAsync(opened.RequestId, Ct);
        Assert.All(sections, s => Assert.Equal("ready", s.State));
        return sections.ToDictionary(s => s.Section, s => JsonNode.Parse(s.ContentJson!)!);
    }

    private static JsonObject OnlyRow(JsonNode section) => Assert.Single(section["rows"]!.AsArray())!.AsObject();

    /* #7573: the monitor's own sessions are stored again and are heavier here than the application's. The old read had no program
       predicate, so the monitor's host was a row of its own and counted its CPU. */
    [Fact]
    public async Task ActiveRequests_LeaveTheMonitorsOwnSessionsOut()
    {
        var at = T0.AddMinutes(-5);
        var sections = await HighCpuSections(() =>
        {
            Exec($@"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, total_elapsed_time_ms, login_name, host_name, program_name)
VALUES (2, '{Ts(at)}', {Server}, 'srv', 61, 'AppDb', 'SELECT 1', 'running', 0, 100, 5000, 'app_login', 'web01', 'AppSvc'),
       (3, '{Ts(at)}', {Server}, 'srv', 62, 'AppDb', 'SELECT 1', 'running', 0, 9000, 5000, 'sa', 'MONHOST', 'PerformanceMonitorLite'),
       (4, '{Ts(at)}', {Server}, 'srv', 63, 'AppDb', 'SELECT 1', 'running', 0, 8000, 5000, 'sa', 'MONHOST2', 'PerformanceMonitorDarling')");
        });

        var active = OnlyRow(sections["active_requests"]);
        Assert.Equal("web01", active["host_name"]!.GetValue<string>());
        Assert.Equal(100L, active["total_cpu_ms"]!.GetValue<long>());
    }

    private void AzureServer() => Exec($@"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES (1, '{Ts(T0.AddMinutes(-30))}', {Server}, 'srv', 'SQL Azure', '12.0.2000.8', 'RTM', 5, 0)");

    /// <summary>#13661: one session id in two databases of an Azure SQL Database server is two sessions with a request each.</summary>
    [Fact]
    public async Task ActiveRequests_OneSessionIdInTwoAzureDatabases_IsTwoRequests()
    {
        var at = T0.AddMinutes(-5);
        var sections = await HighCpuSections(() =>
        {
            AzureServer();
            Exec($@"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, total_elapsed_time_ms, login_name, host_name, program_name)
VALUES (2, '{Ts(at)}', {Server}, 'srv', 61, 'DbOne', 'SELECT 1', 'running', 0, 4000, 5000, 'app_login', 'web01', 'AppSvc'),
       (3, '{Ts(at)}', {Server}, 'srv', 61, 'DbTwo', 'SELECT 1', 'running', 0, 4000, 5000, 'app_login', 'web01', 'AppSvc')");
        });

        var active = OnlyRow(sections["active_requests"]);
        Assert.Equal((2L, 2L, 8000L), (active["requests"]!.GetValue<long>(), active["sessions"]!.GetValue<long>(), active["total_cpu_ms"]!.GetValue<long>()));
    }

    /// <summary>#13661: one session id in two databases of an Azure SQL Database server is two of the tempdb users listed.</summary>
    [Fact]
    public async Task ATempDbRequest_OneSessionIdInTwoAzureDatabases_ListsBoth()
    {
        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        var at = Ts(T0.AddMinutes(-2));
        AzureServer();
        Exec($@"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, request_id, database_name, login_name, program_name, status, total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb, query_text)
VALUES (4, '{at}', {Server}, 'srv', 72, 0, 'DbOne', 'etl', 'BulkLoader', 'running', 12000, 1800, 1800, 'SELECT 1'),
       (5, '{at}', {Server}, 'srv', 72, 0, 'DbTwo', 'etl', 'BulkLoader', 'running', 12000, 900, 900, 'SELECT 1')");
        CollectorRan("tempdb_stats", T0.AddMinutes(2));
        CollectorRan("query_snapshots", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb");
        var row = OnlyRow(JsonNode.Parse(section.ContentJson!)!);
        Assert.Equal(new[] { "DbOne", "DbTwo" }, row["active_queries"]!.AsArray().Select(q => q!["database_name"]!.GetValue<string>()));
    }

    [Fact]
    public async Task HighCpuSections_EachFreezeTheRowCollectedInTheWindow()
    {
        var at = T0.AddMinutes(-5);
        var sections = await HighCpuSections(() =>
        {
            Exec($@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes)
VALUES (1, '{Ts(at)}', {Server}, 'srv', 'AppDb', '0xQH1', '0xPH1', 10, 5000000, 6000000, 123, 1)");
            Exec($@"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, total_elapsed_time_ms, login_name, host_name, program_name)
VALUES (2, '{Ts(at)}', {Server}, 'srv', 61, 'AppDb', 'SELECT 1', 'running', 0, 4000, 5000, 'app_login', 'web01', 'AppSvc')");
            Exec($@"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES (3, '{Ts(at)}', {Server}, 'srv', 'SOS_SCHEDULER_YIELD', 10, 1000, 100, 5, 500, 50)");
            Exec($@"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average)
VALUES ('{Ts(at)}', {Server}, 'srv', 'Nightly ETL', 'job-1', true, '{Ts(at.AddMinutes(-60))}', 3600, 900, 1200, 42, true, 400.0)");
            Exec($@"INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days, max_plans_per_query, interval_length_minutes)
VALUES (4, '{Ts(at)}', {Server}, 'srv', 'AppDb', 'READ_ONLY', 'READ_WRITE', 8, 0, 1000, 'AUTO', 30, 200, 60)");
        });

        Assert.Equal(new[] { "active_requests", "jobs", "query_store", "top_statements", "waits" }, sections.Keys.OrderBy(k => k).ToArray());

        var top = OnlyRow(sections["top_statements"]);
        Assert.Equal("0xQH1", top["query_hash"]!.GetValue<string>());
        Assert.Equal(5000000L, top["total_cpu_us"]!.GetValue<long>());
        Assert.Equal(10L, top["executions"]!.GetValue<long>());

        var active = OnlyRow(sections["active_requests"]);
        Assert.Equal("app_login", active["login_name"]!.GetValue<string>());
        Assert.Equal("web01", active["host_name"]!.GetValue<string>());
        Assert.Equal(4000L, active["total_cpu_ms"]!.GetValue<long>());

        var wait = OnlyRow(sections["waits"]);
        Assert.Equal("SOS_SCHEDULER_YIELD", wait["wait_type"]!.GetValue<string>());
        Assert.Equal(500L, wait["total_wait_time_ms"]!.GetValue<long>());

        var job = OnlyRow(sections["jobs"]);
        Assert.Equal("Nightly ETL", job["job_name"]!.GetValue<string>());
        Assert.True(job["is_running_long"]!.GetValue<bool>());

        var queryStore = OnlyRow(sections["query_store"]);
        Assert.Equal("AppDb", queryStore["database_name"]!.GetValue<string>());
        Assert.Equal("READ_ONLY", queryStore["actual_state"]!.GetValue<string>());
        Assert.Equal(5000000L, queryStore["window_cpu_us"]!.GetValue<long>());
    }

    private int _attentionId;

    private void AttentionRow(DateTime at, string kind, int count, string? app, string? host, string? fingerprint, string? text) =>
        Exec($@"INSERT INTO attention_events (attention_event_id, collection_time, server_id, server_name, event_kind, attention_count, database_name, client_app_name, client_hostname, statement_fingerprint, statement_text)
VALUES ({++_attentionId}, '{Ts(at)}', {Server}, 'srv', '{kind}', {count}, {(app is null ? "NULL" : "'AppDb'")}, {(app is null ? "NULL" : $"'{app}'")}, {(host is null ? "NULL" : $"'{host}'")}, {(fingerprint is null ? "NULL" : $"'{fingerprint}'")}, {(text is null ? "NULL" : $"'{text}'")})");

    /// <summary>#6579: a Client Timeouts request freezes the exact count and the top apps, hosts and statements of the window, the statement
    /// text under a statement-class field (so metadataOnly masks it), cut at a text-element boundary; a row outside the window does not count.</summary>
    [Fact]
    public async Task ClientTimeoutsSection_FreezesTheCountTopAppsHostsAndStatements_TheTextIsMaskedAtMetadataOnly_AndTheCutKeepsSurrogatePairsWhole()
    {
        var opened = await Open("Client Timeouts", "query_performance");
        var longText = new string('a', LiteInvestigationEvidenceCapture.ClientTimeoutStatementMaxChars - 1) + "😀 tail";
        AttentionRow(T0.AddMinutes(-2), "count", 4, null, null, null, null);
        AttentionRow(T0.AddMinutes(-2), "sample", 0, "SSMS", "WS-ERIK", "fp-a", "SELECT ''CANARYTEXT'' FROM t");
        AttentionRow(T0.AddMinutes(-2), "sample", 0, "SSMS", "WS-ERIK", "fp-a", "SELECT ''CANARYTEXT'' FROM t");
        AttentionRow(T0.AddMinutes(-2), "sample", 0, "SSMS", "WS-ERIK", "fp-a", "SELECT ''CANARYTEXT'' FROM t");
        AttentionRow(T0.AddMinutes(-2), "sample", 0, "web", "APP01", "fp-b", longText);
        AttentionRow(T0.AddHours(-3), "sample", 0, "old-app", "OLD01", "fp-old", "SELECT 3");
        CollectorRan("attention", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct), r => r.Section == "client_timeouts");
        Assert.Equal("ready", section.State);
        var row = OnlyRow(JsonNode.Parse(section.ContentJson!)!);
        Assert.Equal(4L, row["count"]!.GetValue<long>());
        var hosts = row["top_hosts"]!.AsArray();
        Assert.Equal(new[] { "WS-ERIK", "APP01" }, hosts.Select(h => h!["client_hostname"]!.GetValue<string>()).ToArray());
        Assert.Equal(3L, hosts[0]!["sampled_events"]!.GetValue<long>());
        Assert.Equal(new[] { "SSMS", "web" }, row["top_client_apps"]!.AsArray().Select(a => a!["client_app_name"]!.GetValue<string>()).ToArray());
        var statements = row["top_statements"]!.AsArray();
        Assert.Equal(new[] { "fp-a", "fp-b" }, statements.Select(st => st!["statement_fingerprint"]!.GetValue<string>()).ToArray());

        /* Every field that carries the statement text is masked at metadataOnly. */
        var first = statements[0]!.AsObject();
        var carriers = first.Where(p => p.Value is JsonValue v && v.TryGetValue<string>(out var t) && t.Contains("CANARYTEXT", StringComparison.Ordinal)).ToList();
        Assert.NotEmpty(carriers);
        foreach (var carrier in carriers)
        {
            var text = carrier.Value!.GetValue<string>();
            Assert.DoesNotContain("CANARYTEXT", McpDataDetailMasker.MaskField(carrier.Key, text, McpDataDetail.MetadataOnly), StringComparison.Ordinal);
            Assert.Equal(text, McpDataDetailMasker.MaskField(carrier.Key, text, McpDataDetail.Full));
        }

        var cut = statements[1]!["sql_text"]!.GetValue<string>();
        Assert.False(char.IsHighSurrogate(cut[^1]), "the cut left a lone high surrogate");
        Assert.True(cut.Length <= LiteInvestigationEvidenceCapture.ClientTimeoutStatementMaxChars);
    }

    /// <summary>#6579: no timeouts in the window freezes a ready section with no rows (a true negative).</summary>
    [Fact]
    public async Task ClientTimeoutsSection_WithNoTimeoutsInTheWindow_FreezesEmpty()
    {
        var opened = await Open("Client Timeouts", "query_performance");
        CollectorRan("attention", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct), r => r.Section == "client_timeouts");
        Assert.Equal("ready", section.State);
        Assert.Empty(JsonNode.Parse(section.ContentJson!)!["rows"]!.AsArray());
    }

    [Fact]
    public async Task RegressionTargetsSection_FreezesTheRegressedQueryWithItsGoodAndBadPlan()
    {
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        var seen = T0.AddMinutes(-5);
        void Plan(int id, int plan, long avgCpu, long executions) =>
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id)
VALUES ({id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', 7, {plan}, 'Regular', '{Ts(seen.AddHours(-1))}', '{Ts(seen.AddMinutes(plan))}', {executions}, {avgCpu}, {avgCpu}, '0xHASH{plan}', {plan})");
        Plan(1, 1, 100, 50);
        Plan(2, 2, 1000, 40);
        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        Assert.Equal(("regression_targets", "ready"), (ready.Section, ready.State));
        var target = OnlyRow(JsonNode.Parse(ready.ContentJson!)!);
        Assert.Equal(7L, target["query_id"]!.GetValue<long>());
        Assert.Equal(1L, target["good_plan_id"]!.GetValue<long>());
        Assert.Equal(2L, target["bad_plan_id"]!.GetValue<long>());
        Assert.Equal(10.0, target["regression_factor"]!.GetValue<double>(), 3);
    }

    /// <summary>
    /// #10262: Query Store renumbers its ids after a clear, so one query_id can hold two statements, one per generation. Query 7's older statement
    /// (0xQOLD) ran plan 1 at 100 us a call and its newer statement (0xQNEW) runs plan 2 at 1,000 us a call, each with one plan hash. They are
    /// two queries, so there is no target. With <paramref name="oneStatement"/> both plans are the one statement's, a cheap and a dear plan,
    /// and the target is still there.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RegressionTargetsSection_PairsTwoPlansOfOneStatementOnly_NotTheTwoStatementsOfARenumberedQueryId(bool oneStatement)
    {
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        var seen = T0.AddMinutes(-5);
        void Plan(int id, int plan, long avgCpu, long executions, string queryHash) =>
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id, query_hash)
VALUES ({id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', 7, {plan}, 'Regular', '{Ts(seen.AddHours(-1))}', '{Ts(seen.AddMinutes(plan))}', {executions}, {avgCpu}, {avgCpu}, '0xHASH{plan}', {plan}, '{queryHash}')");
        Plan(1, 1, 100, 50, "0xQOLD");
        Plan(2, 2, 1000, 40, oneStatement ? "0xQOLD" : "0xQNEW");
        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        Assert.Equal(("regression_targets", "ready"), (ready.Section, ready.State));
        var rows = JsonNode.Parse(ready.ContentJson!)!["rows"]!.AsArray();
        if (!oneStatement)
        {
            Assert.Empty(rows);
            return;
        }
        var target = Assert.Single(rows)!;
        Assert.Equal(7L, target["query_id"]!.GetValue<long>());
        Assert.Equal(1L, target["good_plan_id"]!.GetValue<long>());
        Assert.Equal(2L, target["bad_plan_id"]!.GetValue<long>());
        Assert.Equal(10.0, target["regression_factor"]!.GetValue<double>(), 3);
    }

    /// <summary>
    /// #10200: a plan_id whose rows carry two hashes (Query Store renumbers its ids) is shown with the hash of its newest row. Eight queries
    /// each carry one such plan, so a pick that lands on the newest hash by chance does so for all eight with probability 1 in 256. With
    /// <paramref name="nullTimeRow"/>, a fourth row of each query's plan 2 has no last_execution_time and carries a third hash: it never
    /// names the plan's hash, and the read's window filter leaves it out.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RegressionTargetsSection_ShowsThePlanIdsNewestHash_WhenItsRowsCarryTwoHashes(bool nullTimeRow)
    {
        const int queries = 8;
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        var seen = T0.AddMinutes(-5);
        var id = 0;
        void Plan(int query, int plan, int interval, long avgCpu, long executions, string hash, int? lastMinutes) =>
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id)
VALUES ({++id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', {query}, {plan}, 'Regular', '{Ts(seen.AddHours(-1))}', {(lastMinutes is null ? "NULL" : "'" + Ts(seen.AddMinutes(lastMinutes.Value)) + "'")}, {executions}, {avgCpu}, {avgCpu}, '{hash}', {interval})");
        for (var q = 0; q < queries; q++)
        {
            var query = 7 + q;
            var good = 10 * q + 1;
            var bad = 10 * q + 2;
            /* The older hash of the bad plan is written first, so a pick that takes the first row it meets takes it. */
            Plan(query, bad, 90, 1000, 40, $"0xOLDHASH2_{q}", -30);
            Plan(query, good, 1, 100, 50, $"0xHASH1_{q}", 1);
            Plan(query, bad, 2, 1000, 40, $"0xHASH2_{q}", 2);
            if (nullTimeRow)
                Plan(query, bad, 91, 1000, 40, $"0xNULLTIME2_{q}", null);
        }
        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        var targets = JsonNode.Parse(ready.ContentJson!)!["rows"]!.AsArray().Select(r => r!.AsObject()).ToDictionary(r => r["query_id"]!.GetValue<long>());
        Assert.Equal(queries, targets.Count);
        for (var q = 0; q < queries; q++)
        {
            var target = targets[7 + q];
            Assert.Equal(10L * q + 1, target["good_plan_id"]!.GetValue<long>());
            Assert.Equal($"0xHASH1_{q}", target["good_plan_hash"]!.GetValue<string>());
            Assert.Equal(10L * q + 2, target["bad_plan_id"]!.GetValue<long>());
            Assert.Equal($"0xHASH2_{q}", target["bad_plan_hash"]!.GetValue<string>());
        }
    }

    /// <summary>
    /// #10260: a plan_id whose rows carry two hashes is two plans, and the target names them as the two sides. Plan 1 ran 100 us a call under
    /// 0xGOOD1 and, in a newer interval, 1,000 us a call under 0xBAD1: the target is plan 1 against plan 1 by hash, a factor of 10, and each side
    /// reads the compiled values of its own stored plan.
    /// </summary>
    [Fact]
    public async Task RegressionTargetsSection_NamesAPlanIdsTwoHashesAsTheTwoSides_EachReadFromItsOwnPlan()
    {
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        var seen = T0.AddMinutes(-5);
        static string PlanXml(string compiled) =>
            "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements>" +
            "<StmtSimple StatementText=\"SELECT 1\" StatementType=\"SELECT\"><QueryPlan><ParameterList>" +
            "<ColumnReference Column=\"@p\" ParameterDataType=\"int\" ParameterCompiledValue=\"(" + compiled + ")\" />" +
            "</ParameterList></QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";
        void Plan(int id, int interval, long avgCpu, long executions, string hash, int lastMinutes, string compiled) =>
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id, query_plan_text)
VALUES ({id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', 7, 1, 'Regular', '{Ts(seen.AddHours(-1))}', '{Ts(seen.AddMinutes(lastMinutes))}', {executions}, {avgCpu}, {avgCpu}, '{hash}', {interval}, '{PlanXml(compiled)}')");
        Plan(1, 1, 100, 50, "0xGOOD1", 1, "71");
        Plan(2, 2, 1000, 40, "0xBAD1", 2, "19");
        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        var target = OnlyRow(JsonNode.Parse(ready.ContentJson!)!);
        Assert.Equal(7L, target["query_id"]!.GetValue<long>());
        Assert.Equal(1L, target["good_plan_id"]!.GetValue<long>());
        Assert.Equal("0xGOOD1", target["good_plan_hash"]!.GetValue<string>());
        Assert.Equal(1L, target["bad_plan_id"]!.GetValue<long>());
        Assert.Equal("0xBAD1", target["bad_plan_hash"]!.GetValue<string>());
        Assert.Equal(10.0, target["regression_factor"]!.GetValue<double>(), 3);
        Assert.Equal(100.0, target["good_cpu_per_exec_us"]!.GetValue<double>(), 3);
        Assert.Equal(1000.0, target["bad_cpu_per_exec_us"]!.GetValue<double>(), 3);
        Assert.Contains("71", Assert.Single(target["good_compiled"]!.AsArray())!["compiled_value"]!.GetValue<string>());
        Assert.Contains("19", Assert.Single(target["bad_compiled"]!.AsArray())!["compiled_value"]!.GetValue<string>());
    }

    /// <summary>
    /// #10260: the rows both products' evidence reads are run over (<see cref="EvidenceTargetsFixture"/>: the shapes of the equivalence queries 12, 13 and 20, a group with no hash,
    /// one hash under two plan_ids, groups of one execution, and a hash under an id another hash holds). Darling's test reads the same rows and asserts the same targets, so the
    /// two reads give one candidate set.
    /// </summary>
    [Fact]
    public async Task RegressionTargetsSection_OnTheFixtureDarlingsReadAlsoRuns_NamesTheSameCandidates()
    {
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        var seen = T0.AddMinutes(-5);
        var id = 0;
        foreach (var r in EvidenceTargetsFixture.Rows)
        {
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id)
VALUES ({++id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', {r.Query}, {r.Plan}, 'Regular', '{Ts(seen.AddHours(-1))}', '{Ts(seen.AddMinutes(r.Rank))}', {r.Executions}, {r.CpuUs}, {r.CpuUs}, {(r.Hash is null ? "NULL" : "'" + r.Hash + "'")}, {r.Interval})");
        }

        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        var targets = JsonNode.Parse(ready.ContentJson!)!["rows"]!.AsArray().Select(r => r!.AsObject())
            .Select(t => string.Join("|",
                t["query_id"]!.GetValue<long>().ToString(CultureInfo.InvariantCulture),
                t["good_plan_id"]!.GetValue<long>().ToString(CultureInfo.InvariantCulture),
                t["good_plan_hash"]!.GetValue<string>(),
                t["bad_plan_id"]!.GetValue<long>().ToString(CultureInfo.InvariantCulture),
                t["bad_plan_hash"]!.GetValue<string>()))
            .OrderBy(t => t, StringComparer.Ordinal)
            .ToList();
        Assert.Equal(EvidenceTargetsFixture.Expected, targets);
    }

    [Fact]
    public async Task RegressionTargetsSection_LeavesOutSqlServerOwnHousekeepingStatements_SoTheApplicationQueryLeads()
    {
        // #6548: the change tracking cleanup regressed 100 times over, the application query 10 times over.
        var opened = await Open("Query Slow", InvestigationFamily.QueryPerformance);
        var seen = T0.AddMinutes(-5);
        void Plan(int id, int queryId, int plan, long avgCpu, long executions, string text) =>
            Exec($@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, runtime_stats_interval_id, query_text)
VALUES ({id}, '{Ts(seen)}', {Server}, 'srv', 'AppDb', {queryId}, {plan}, 'Regular', '{Ts(seen.AddHours(-1))}', '{Ts(seen.AddMinutes(plan))}', {executions}, {avgCpu}, {avgCpu}, '0xHASH{plan}', {plan}, '{text}')");
        Plan(1, 7, 1, 100, 50, "SELECT * FROM dbo.Orders");
        Plan(2, 7, 2, 1000, 40, "SELECT * FROM dbo.Orders");
        const string cleanup = "delete top(@batch_size) from sys.[change_tracking_1228027148] where sys_change_xdes_id < @cutoff";
        Plan(3, 8, 3, 100, 50, cleanup);
        Plan(4, 8, 4, 10000, 40, cleanup);
        CollectorRan("query_store", T0.AddMinutes(2));
        _now = T0.AddMinutes(3);
        await Capture().CaptureOnceAsync(Ct);

        var ready = Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct));
        var target = OnlyRow(JsonNode.Parse(ready.ContentJson!)!);
        Assert.Equal(7L, target["query_id"]!.GetValue<long>());
    }

    [Theory]
    [InlineData("delete top(@batch_size) from sys.change_tracking_1234567 where x < @y", true)]
    [InlineData("(@csn bigint,@batch_size int)delete top(@batch_size) from sys.[change_tracking_1228027148] where sys_change_xdes_id < @csn", true)]
    [InlineData("DELETE TOP (@batch_size)\r\n FROM SYS.[CHANGE_TRACKING_1228027148]", true)]
    [InlineData("DELETE TOP (@batch_size)\r\n FROM sys.change_tracking_99", true)]
    [InlineData("EXEC sys.sp_flush_commit_table_on_demand 1000", true)]
    [InlineData("EXEC sys.sp_cdc_cleanup_change_table @capture_instance = N'dbo_Orders'", true)]
    [InlineData("SELECT * FROM sys.[change_tracking_tables]", false)]
    [InlineData("SELECT * FROM sys.change_tracking_tables", false)]
    [InlineData("SELECT * FROM dbo.Orders", false)]
    [InlineData(null, false)]
    public void InternalStatements_RecognizesTheEnginesOwnCleanup_AndNothingElse(string? text, bool expected) =>
        Assert.Equal(expected, PerformanceMonitor.Common.InternalStatements.IsInternal(text));

    [Fact]
    public async Task SectionWithNoCollectorRun_BecomesNotCollected_AfterItsGrace()
    {
        var opened = await Open("Deadlocks Detected", "blocking");
        _now = T0.AddMinutes(21);
        await Capture().CaptureOnceAsync(Ct);
        Assert.Equal("not_collected", Assert.Single(await _store.ReadEvidenceAsync(opened.RequestId, Ct)).State);
        Assert.Equal("not_collected", Scalar($"SELECT evidence_state FROM investigation_requests WHERE request_id = '{opened.RequestId}'"));
    }

    [Fact]
    public async Task SchemaStep_AppliesToAnExistingV71Database_AndASecondRunChangesNothing()
    {
        Assert.Equal("0", Scalar("SELECT count(*) FROM investigation_evidence"));
        Assert.Equal("1", Scalar("SELECT count(*) FROM information_schema.columns WHERE table_name = 'investigation_requests' AND column_name = 'evidence_state'"));

        /* Roll the file back to what a v71 database holds: no evidence table, no evidence_state column. */
        var path = Path.Combine(_tempDir, "old.duckdb");
        using (var old = new DuckDbInitializer(path))
        {
            await old.InitializeAsync();
            Exec2(old, "DROP TABLE investigation_evidence");
            Exec2(old, "ALTER TABLE investigation_requests DROP COLUMN evidence_state");
            Exec2(old, "UPDATE schema_version SET version = 71");
        }

        string Shape(DuckDbInitializer db) =>
            Scalar2(db, "SELECT string_agg(table_name || '.' || column_name, ',' ORDER BY table_name, column_name) FROM information_schema.columns WHERE table_name IN ('investigation_evidence', 'investigation_requests')")!;

        using var upgraded = new DuckDbInitializer(path);
        await upgraded.InitializeAsync();
        var first = Shape(upgraded);
        Assert.Contains("investigation_evidence.section", first);
        Assert.Contains("investigation_requests.evidence_state", first);
        Assert.Equal(DuckDbInitializer.CurrentSchemaVersion.ToString(CultureInfo.InvariantCulture), Scalar2(upgraded, "SELECT max(version) FROM schema_version"));

        using var again = new DuckDbInitializer(path);
        await again.InitializeAsync();
        Assert.Equal(first, Shape(again));
        Assert.Equal(DuckDbInitializer.CurrentSchemaVersion.ToString(CultureInfo.InvariantCulture), Scalar2(again, "SELECT max(version) FROM schema_version"));
    }

    private static void Exec2(DuckDbInitializer db, string sql)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    /// <summary>
    /// #8090 item 5, Lite twin of Darling's <c>ReportXml_WithLessThanAnElementsRoomLeft_IsCutToNothing_NotAFragment</c>: when the cap
    /// leaves a report fewer characters than an opening element takes, the report is cut to nothing and flagged, not to a fragment like
    /// <c>&lt;</c> that nothing parses. The room left is measured first: the longest prefix one report can keep beside a flagged empty
    /// second row, less ten characters, fits whole and leaves the second row a few dozen bytes.
    /// </summary>
    [Fact]
    public void ReportXml_WithLessThanAnElementsRoomLeft_IsCutToNothing_NotAFragment()
    {
        var huge = "<r>" + string.Concat(Enumerable.Repeat("<n>x</n>", 5_000)) + "</r>";
        static List<JsonObject> Rows() => new() { new JsonObject { ["blocked_spid"] = 60, ["report_xml"] = null }, new JsonObject { ["blocked_spid"] = 61, ["report_xml"] = null } };
        var from = T0 - LiteInvestigationEvidenceCapture.BreachLeadIn;
        var to = T0 + LiteInvestigationEvidenceCapture.BreachTail;

        var probe = JsonNode.Parse(EvidenceSectionFit.FitReportXml(from, to, Rows(), new[] { huge, huge }))!["rows"]!.AsArray();
        var longest = probe[0]!["report_xml"]!.GetValue<string>().Length;
        Assert.InRange(longest, 1_000, huge.Length - 1);
        var first = huge[..(longest - 10)];

        var kept = JsonNode.Parse(EvidenceSectionFit.FitReportXml(from, to, Rows(), new[] { first, huge }))!["rows"]!.AsArray();
        Assert.Equal(2, kept.Count);
        Assert.Equal(first, kept[0]!["report_xml"]!.GetValue<string>());
        Assert.Null(kept[0]!["report_xml_truncated"]);
        Assert.True(kept[1]!["report_xml_truncated"]!.GetValue<bool>());
        Assert.Equal("", kept[1]!["report_xml"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("tempdb Space")]
    [InlineData("tempdb Log Space")]
    [InlineData("tempdb Growth Fit")]
    public async Task ATempDbAlertRequest_FreezesTimelineLogHoldersAndActiveQueries_ForAllThreeMetrics(string metric)
    {
        var (requestId, _) = await Open(metric, InvestigationFamily.Resources);
        var at1 = T0.AddMinutes(-3).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var at2 = T0.AddMinutes(-2).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var beginAt = T0.AddMinutes(-10).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var ranAt = (T0 + LiteInvestigationEvidenceCapture.BreachTail + TimeSpan.FromSeconds(5)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        Exec($@"INSERT INTO tempdb_stats
                    (collection_id, collection_time, server_id, server_name,
                     user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                     total_reserved_mb, unallocated_mb, max_size_mb,
                     log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
                     holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
                VALUES
                    (9001, TIMESTAMP '{at1}', {Server}, 'srv', 2048, 1024, 1024, 4096, 1024, 8192,
                     1024, 870, 85.0, 'ACTIVE_TRANSACTION', 'ACTIVE_TRANSACTION', 72, 'etl_writer', 'BulkLoader', TIMESTAMP '{beginAt}', 650000000),
                    (9002, TIMESTAMP '{at2}', {Server}, 'srv', 256, 128, 128, 512, 4096, 8192,
                     128, 96, 75.0, 'NOTHING', 'NOTHING', NULL, NULL, NULL, NULL, NULL)");
        Exec($@"INSERT INTO query_snapshots
                    (collection_id, collection_time, server_id, server_name, session_id, request_id,
                     database_name, login_name, host_name, program_name, status, wait_type,
                     total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                     tran_start_time, open_transaction_count, query_text)
                VALUES
                    (9003, TIMESTAMP '{at2}', {Server}, 'srv', 72, 0, 'SalesDb', 'etl_writer', 'etl-batch-host', 'BulkLoader',
                     'running', 'WRITELOG', 12000, 1800.0, 1800.0, 620.0, TIMESTAMP '{beginAt}', 1, 'INSERT INTO #stage SELECT 1'),
                    (9005, TIMESTAMP '{at2}', {Server}, 'srv', 88, 0, 'SalesDb', 'app_writer', 'app-worker', 'OrderService',
                     'running', 'WRITELOG', 9000, 0.0, 0.0, 5000.0, TIMESTAMP '{beginAt}', 1, 'UPDATE dbo.Orders SET Status = 1')");
        Exec($@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
                VALUES (9004, {Server}, 'srv', 'tempdb_stats', TIMESTAMP '{ranAt}', 5, 'SUCCESS'),
                       (9004 + 1, {Server}, 'srv', 'query_snapshots', TIMESTAMP '{ranAt}', 5, 'SUCCESS')");

        await Capture().CaptureOnceAsync(Ct);

        var evidence = await _store.ReadEvidenceAsync(requestId, Ct);
        var tempdbSection = Assert.Single(evidence, e => e.Section == "tempdb");
        Assert.Equal("ready", tempdbSection.State);
        Assert.True(EvidenceSectionFit.StoredBytes(tempdbSection.ContentJson!) <= EvidenceSectionFit.MaxSectionBytes);

        var row = Assert.Single(JsonNode.Parse(tempdbSection.ContentJson!)!["rows"]!.AsArray())!.AsObject();
        Assert.Equal(2, row["timeline"]!.AsArray().Count);
        var holder = Assert.Single(row["log_holders"]!.AsArray())!.AsObject();
        Assert.Equal(72, holder["session_id"]!.GetValue<long>());
        Assert.Equal("etl_writer", holder["login_name"]!.GetValue<string>());
        var active = Assert.Single(row["active_queries"]!.AsArray())!.AsObject();
        Assert.Equal(72, active["session_id"]!.GetValue<long>());
        Assert.Equal("INSERT INTO #stage SELECT 1", active["sql_text"]!.GetValue<string>());
        Assert.Null(active["tran_start_time"]);
        var tranStart = active["tran_start_time_server_local"]!.GetValue<string>();
        Assert.DoesNotContain("Z", tranStart, StringComparison.Ordinal);
    }

    private static DateTime TempDbFrom => T0 - LiteInvestigationEvidenceCapture.BreachLeadIn;

    private static DateTime TempDbTo => T0 + LiteInvestigationEvidenceCapture.BreachTail;

    private static List<JsonObject> TempDbTimelineRows(int count, int padding) => Enumerable.Range(0, count).Select(i => new JsonObject
    {
        ["collection_time"] = T0.AddMinutes(-i).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
        ["total_reserved_mb"] = 1024 + i,
        ["log_used_percent"] = 85.0,
        ["log_reuse_wait_desc"] = new string('t', padding),
    }).ToList();

    private static List<JsonObject> TempDbHolderRows() =>
        new() { new JsonObject { ["session_id"] = 72, ["login_name"] = "etl_writer", ["samples"] = 4 } };

    private static List<JsonObject> TempDbQueryRows(int count, int textChars) => Enumerable.Range(0, count).Select(i => new JsonObject
    {
        ["session_id"] = 100 + i,
        ["sql_text"] = new string('x', textChars),
    }).ToList();

    /// <summary>#10367: the section as the store holds it, the row run through the same <c>Fit</c> a capture ends in, parsed. An
    /// assert on the row <c>FitTempDbRow</c> returns would pass whether the row survived the fit or was dropped whole.</summary>
    private static JsonObject StoredTempDbRow(JsonObject fitted)
    {
        var stored = EvidenceSectionFit.Fit(TempDbFrom, TempDbTo, new List<JsonObject> { fitted });
        Assert.True(EvidenceSectionFit.StoredBytes(stored) <= EvidenceSectionFit.MaxSectionBytes);
        var content = JsonNode.Parse(stored)!.AsObject();
        Assert.Null(content["rows_dropped"]);
        Assert.Null(content["status"]);
        return Assert.Single(content["rows"]!.AsArray())!.AsObject();
    }

    /// <summary>#10367: only <c>active_queries</c> has to shrink. The queries come off the tail and say how many went, the
    /// timeline and the log holders stay whole, and the count's own bytes count against the cap: the sweep walks the query size
    /// through one whole trim step, so the cut lands on both sides of the point where the count field tips the row over.</summary>
    [Fact]
    public void TempDbEvidence_WhenOnlyActiveQueriesMustShrink_KeepsTheRowAndCountsTheCut()
    {
        var timeline = TempDbTimelineRows(20, 0);
        var holders = TempDbHolderRows();
        for (var textChars = 3600; textChars < 4000; textChars++)
        {
            var fitted = EvidenceSectionFit.FitTempDbRow(
                TempDbFrom, TempDbTo, timeline, holders, TempDbQueryRows(10, textChars));
            var row = StoredTempDbRow(fitted);

            var kept = row["active_queries"]!.AsArray().Count;
            Assert.InRange(kept, 1, 9);
            Assert.Equal(10 - kept, row["active_queries_dropped"]!.GetValue<int>());
            Assert.Null(row["timeline_dropped"]);
            Assert.Equal(20, row["timeline"]!.AsArray().Count);
            Assert.Equal(holders[0].ToJsonString(), Assert.Single(row["log_holders"]!.AsArray())!.ToJsonString());
        }
    }

    /// <summary>#10367: timeline rows so large that dropping every active query still leaves the row over the cap. The timeline
    /// comes off its tail too, keeps at least one point, and both cuts are counted.</summary>
    [Fact]
    public void TempDbEvidence_WhenTheTimelineMustShrinkToo_KeepsTheRowAndCountsBothCuts()
    {
        var holders = TempDbHolderRows();
        var fitted = EvidenceSectionFit.FitTempDbRow(
            TempDbFrom, TempDbTo, TempDbTimelineRows(20, 2000), holders, TempDbQueryRows(10, 500));
        var row = StoredTempDbRow(fitted);

        Assert.Empty(row["active_queries"]!.AsArray());
        Assert.Equal(10, row["active_queries_dropped"]!.GetValue<int>());
        var kept = row["timeline"]!.AsArray().Count;
        Assert.InRange(kept, 1, 19);
        Assert.Equal(20 - kept, row["timeline_dropped"]!.GetValue<int>());
        Assert.Equal(holders[0].ToJsonString(), Assert.Single(row["log_holders"]!.AsArray())!.ToJsonString());
    }

    /// <summary>#10367: a row that fits and is cut nowhere carries no drop counts.</summary>
    [Fact]
    public void TempDbEvidence_WhenItFits_CarriesNoDropCounts()
    {
        var fitted = EvidenceSectionFit.FitTempDbRow(
            TempDbFrom, TempDbTo, TempDbTimelineRows(20, 0), TempDbHolderRows(), TempDbQueryRows(10, 500));
        var row = StoredTempDbRow(fitted);

        Assert.Null(row["active_queries_dropped"]);
        Assert.Null(row["timeline_dropped"]);
        Assert.Equal(10, row["active_queries"]!.AsArray().Count);
        Assert.Equal(20, row["timeline"]!.AsArray().Count);
    }

    /// <summary>#10519: a tempdb section frozen with <c>query_snapshots</c> not run gets <c>collectors_not_run</c> from
    /// <c>Fit</c>, and those bytes count against the cap. <c>FitTempDbRow</c> is told the same list, so a row it fits within the
    /// key's own bytes of the cap loses an entry instead of being dropped whole by <c>Fit</c>. The sweep walks the query size
    /// through one whole trim step, and asserts it reaches rows that fit only without the key.</summary>
    [Fact]
    public void TempDbEvidence_WhenCollectorsNotRunIsAdded_KeepsTheRowOneEntryShorterInsteadOfDroppingIt()
    {
        var notRun = new List<string> { "query_snapshots" };
        var timeline = TempDbTimelineRows(20, 0);
        var holders = TempDbHolderRows();
        var keyBytes = EvidenceSectionFit.StoredBytes(EvidenceSectionFit.Fit(TempDbFrom, TempDbTo, new List<JsonObject>(), null, notRun))
            - EvidenceSectionFit.StoredBytes(EvidenceSectionFit.Fit(TempDbFrom, TempDbTo, new List<JsonObject>()));
        var nearCap = 0;
        for (var textChars = 3600; textChars < 4000; textChars++)
        {
            var queries = TempDbQueryRows(10, textChars);
            var withoutKey = EvidenceSectionFit.FitTempDbRow(TempDbFrom, TempDbTo, timeline, holders, queries);
            var withoutKeyBytes = EvidenceSectionFit.StoredBytes(
                EvidenceSectionFit.Fit(TempDbFrom, TempDbTo, new List<JsonObject> { withoutKey }));
            if (withoutKeyBytes > EvidenceSectionFit.MaxSectionBytes - keyBytes)
                nearCap++;

            var fitted = EvidenceSectionFit.FitTempDbRow(TempDbFrom, TempDbTo, timeline, holders, queries, notRun);
            var stored = EvidenceSectionFit.Fit(TempDbFrom, TempDbTo, new List<JsonObject> { fitted }, null, notRun);
            Assert.True(EvidenceSectionFit.StoredBytes(stored) <= EvidenceSectionFit.MaxSectionBytes);
            var content = JsonNode.Parse(stored)!.AsObject();
            Assert.Single(content["rows"]!.AsArray());
            Assert.Null(content["rows_dropped"]);
            Assert.Equal("query_snapshots", Assert.Single(content["collectors_not_run"]!.AsArray())!.GetValue<string>());
        }

        Assert.True(nearCap > 0, "the sweep never reached a row that fits only without collectors_not_run");
    }

    private void PlantTempDbFixture(string ranCollector, int logId)
    {
        var at = T0.AddMinutes(-2).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var ranAt = (T0 + LiteInvestigationEvidenceCapture.BreachTail + TimeSpan.FromSeconds(5)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        Exec($@"INSERT INTO tempdb_stats
                    (collection_id, collection_time, server_id, server_name,
                     user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                     total_reserved_mb, unallocated_mb, max_size_mb,
                     log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
                     holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
                VALUES
                    ({logId}, TIMESTAMP '{at}', {Server}, 'srv', 256, 128, 128, 512, 4096, 8192,
                     128, 96, 75.0, 'NOTHING', 'NOTHING', NULL, NULL, NULL, NULL, NULL)");
        Exec($@"INSERT INTO query_snapshots
                    (collection_id, collection_time, server_id, server_name, session_id, request_id,
                     database_name, login_name, host_name, program_name, status, wait_type,
                     total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                     tran_start_time, open_transaction_count, query_text)
                VALUES
                    ({logId + 1}, TIMESTAMP '{at}', {Server}, 'srv', 72, 0, 'SalesDb', 'etl_writer', 'etl-batch-host', 'BulkLoader',
                     'running', 'WRITELOG', 12000, 1800.0, 1800.0, 620.0, TIMESTAMP '{at}', 1, 'INSERT INTO #stage SELECT 1')");
        Exec($@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
                VALUES ({logId + 2}, {Server}, 'srv', '{ranCollector}', TIMESTAMP '{ranAt}', 5, 'SUCCESS')");
    }

    /// <summary>#10519: the tempdb section reads two collectors' tables, so a <c>tempdb_stats</c> run past the window end does not
    /// freeze it while <c>query_snapshots</c> has not run past it.</summary>
    [Fact]
    public async Task ATempDbSection_StaysPending_UntilQuerySnapshotsHasAlsoRunPastTheWindowEnd()
    {
        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        PlantTempDbFixture("tempdb_stats", 9700);
        await Capture().CaptureOnceAsync(Ct);
        Assert.Equal("pending", Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb").State);

        var ranAt = (T0 + LiteInvestigationEvidenceCapture.BreachTail + TimeSpan.FromSeconds(5)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        Exec($@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
                VALUES (9710, {Server}, 'srv', 'query_snapshots', TIMESTAMP '{ranAt}', 5, 'SUCCESS')");
        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb");
        Assert.Equal("ready", section.State);
        var row = Assert.Single(JsonNode.Parse(section.ContentJson!)!["rows"]!.AsArray())!.AsObject();
        Assert.Single(row["active_queries"]!.AsArray());
        Assert.Null(JsonNode.Parse(section.ContentJson!)!["collectors_not_run"]);
    }

    /// <summary>#10519: a <c>query_snapshots</c> that never runs does not leave the tempdb section pending for good, or turn it
    /// <c>not_collected</c> while <c>tempdb_stats</c> has data: once the grace is over it freezes with what ran.</summary>
    [Fact]
    public async Task ATempDbSection_WithQuerySnapshotsNeverRunning_FreezesWithWhatRan_OnceItsGraceIsOver()
    {
        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        PlantTempDbFixture("tempdb_stats", 9800);
        await Capture().CaptureOnceAsync(Ct);
        Assert.Equal("pending", Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb").State);

        _now = T0.AddMinutes(21);
        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb");
        Assert.Equal("ready", section.State);
        var row = Assert.Single(JsonNode.Parse(section.ContentJson!)!["rows"]!.AsArray())!.AsObject();
        Assert.Single(row["timeline"]!.AsArray());
        /* The active_queries for a collector that never ran are not a true "nothing found": the section says so. */
        var notRun = JsonNode.Parse(section.ContentJson!)!["collectors_not_run"]!.AsArray();
        Assert.Equal("query_snapshots", Assert.Single(notRun)!.GetValue<string>());
    }

    /// <summary>#10519: <c>query_snapshots</c> ran past the window end but <c>tempdb_stats</c> never did. The section's own collector
    /// is the missing one, so frozen it would read as an all-clear (#3553): after the grace it is <c>not_collected</c>.</summary>
    [Fact]
    public async Task ATempDbSection_WithOnlyQuerySnapshotsRun_IsNotCollected_OnceItsGraceIsOver()
    {
        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        PlantTempDbFixture("query_snapshots", 9900);
        await Capture().CaptureOnceAsync(Ct);
        Assert.Equal("pending", Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb").State);

        _now = T0.AddMinutes(21);
        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb");
        Assert.Equal("not_collected", section.State);
        Assert.Null(section.ContentJson);
    }

    /// <summary>#10519: the grace of a section on two collectors follows the slower one. <c>query_snapshots</c> every 30 minutes gives
    /// the tempdb section sixty, so with <c>query_snapshots</c> not yet run it is still pending after the base grace.</summary>
    [Fact]
    public async Task ATempDbSection_WaitsForTheSlowerCollectorsGrace()
    {
        Func<string, int, int> interval = (collector, _) => collector == "query_snapshots" ? 30 : 5;
        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        PlantTempDbFixture("tempdb_stats", 9950);
        Assert.Equal(TimeSpan.FromMinutes(60), Capture(intervalMinutes: interval).GraceFor("tempdb", Server));

        _now = T0.AddMinutes(21);
        await Capture(intervalMinutes: interval).CaptureOnceAsync(Ct);
        Assert.Equal("pending", Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb").State);

        _now = T0.AddMinutes(61);
        await Capture(intervalMinutes: interval).CaptureOnceAsync(Ct);
        Assert.Equal("ready", Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb").State);
    }

    /// <summary>#10367: ten active queries whose host names the statement filter replaces (a long value that names a password)
    /// are over the cap as read and well under it once scrubbed. The capture scrubs before it fits, so every query stays and
    /// nothing is cut. Fitting the unscrubbed row first would drop queries the stored section could have held.</summary>
    [Fact]
    public async Task ATempDbRequest_WithQueriesThatOnlyFitOnceScrubbed_KeepsAllOfThem()
    {
        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        var at = T0.AddMinutes(-2).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var ranAt = (T0 + LiteInvestigationEvidenceCapture.BreachTail + TimeSpan.FromSeconds(5)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var host = ("password = 'hunter2' " + new string('h', 4500)).Replace("'", "''", StringComparison.Ordinal);

        for (var i = 0; i < 10; i++)
        {
            Exec($@"INSERT INTO query_snapshots
                        (collection_id, collection_time, server_id, server_name, session_id, request_id,
                         database_name, login_name, host_name, program_name, status, wait_type,
                         total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                         tran_start_time, open_transaction_count, query_text)
                    VALUES
                        ({9100 + i}, TIMESTAMP '{at}', {Server}, 'srv', {100 + i}, 0, 'SalesDb', 'etl_writer', '{host}', 'BulkLoader',
                         'running', 'WRITELOG', 12000, {1800 - i}, {1800 - i}, 620.0, TIMESTAMP '{at}', 1, 'INSERT INTO #stage SELECT 1')");
        }

        Exec($@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
                VALUES (9200, {Server}, 'srv', 'tempdb_stats', TIMESTAMP '{ranAt}', 5, 'SUCCESS'),
                       (9200 + 1, {Server}, 'srv', 'query_snapshots', TIMESTAMP '{ranAt}', 5, 'SUCCESS')");

        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb");
        Assert.Equal("ready", section.State);
        Assert.True(EvidenceSectionFit.StoredBytes(section.ContentJson!) <= EvidenceSectionFit.MaxSectionBytes);
        var content = JsonNode.Parse(section.ContentJson!)!.AsObject();
        Assert.Null(content["rows_dropped"]);
        var row = Assert.Single(content["rows"]!.AsArray())!.AsObject();
        Assert.Null(row["active_queries_dropped"]);
        Assert.Null(row["timeline_dropped"]);
        var active = row["active_queries"]!.AsArray();
        Assert.Equal(10, active.Count);
        Assert.All(active, q => Assert.Equal(SensitiveStatements.PlaceholderText, q!["host_name"]!.GetValue<string>()));
    }

    /// <summary>#10367, twin of Darling's: six characters, so the statement filter judges it (it skips values under five), and it
    /// names a password setting, so the filter replaces it whole with the 34 character placeholder: 28 bytes of growth a value.</summary>
    private const string GrowsToPlaceholder = "pwd=xy";

    private static JsonObject MimicTimelineRow(string text) => new()
    {
        ["collection_time"] = "2026-10-14T11:58:00Z",
        ["user_object_reserved_mb"] = 2048.0,
        ["internal_object_reserved_mb"] = 1228.8,
        ["version_store_reserved_mb"] = 819.2,
        ["total_reserved_mb"] = 4096.0,
        ["unallocated_mb"] = 1024.0,
        ["max_size_mb"] = 8192.0,
        ["log_total_mb"] = 1024.0,
        ["log_used_mb"] = 870.0,
        ["log_used_percent"] = 85.0,
        ["log_reuse_wait_desc"] = text,
        ["log_truncation_holdup_reason"] = text,
    };

    private static JsonObject MimicHolderRow(string login, string program) => new()
    {
        ["session_id"] = 72,
        ["login_name"] = login,
        ["program_name"] = program,
        ["begin_time"] = "2026-10-14T11:50:00Z",
        ["first_seen"] = "2026-10-14T11:58:00Z",
        ["last_seen"] = "2026-10-14T11:58:00Z",
        ["samples"] = 1,
        ["max_log_bytes_used"] = 650000000,
        ["max_log_bytes_reserved"] = null,
        ["peak_log_used_percent"] = 85.0,
    };

    private static JsonObject MimicQueryRow(int i) => new()
    {
        ["collection_time"] = "2026-10-14T11:58:00Z",
        ["session_id"] = 100 + i,
        ["database_name"] = "SalesDb",
        ["login_name"] = "etl",
        ["host_name"] = "h",
        ["program_name"] = "p",
        ["status"] = "running",
        ["wait_type"] = "WRITELOG",
        ["elapsed_ms"] = 12000,
        ["tempdb_current_mb"] = 1800.0 - i,
        ["tempdb_allocations_mb"] = 1800.0 - i,
        ["tran_log_used_mb"] = 620.0,
        ["tran_start_time_server_local"] = "2026-10-14T11:50:00",
        ["open_transaction_count"] = 1,
        ["sql_text"] = "x",
    };

    /// <summary>The stored bytes of one <c>tempdb</c> row in its section envelope, the same measure the fit takes.</summary>
    private static int TempDbRowBytes(List<JsonObject> timeline, List<JsonObject> holders, List<JsonObject> queries)
    {
        var row = new JsonObject
        {
            ["timeline"] = new JsonArray(timeline.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["log_holders"] = new JsonArray(holders.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["active_queries"] = new JsonArray(queries.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
        };
        return EvidenceSectionFit.StoredBytes(new JsonObject
        {
            ["window_start"] = TempDbFrom.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            ["window_end"] = TempDbTo.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            ["rows"] = new JsonArray(row),
        }.ToJsonString());
    }

    /// <summary>
    /// #10367, Lite twin of Darling's <c>ATempDbRequest_WhenTheScrubGrowsTheRow_CutsToTheScrubbedSizeAndKeepsTheSection</c>: the
    /// scrub-before-fit lines of the <c>tempdb</c> read, one family at a time. The capture scrubs a section's rows again before its
    /// final fit, so the stored placeholders look the same whether or not the read scrubbed first, and only the SIZE the fit
    /// measured tells the two apart. One family (the timeline, or the log holders) holds short values the filter grows to the
    /// placeholder, an unscrubbed holder login pads the row, and the padding puts the raw row <paramref name="rawOverCap"/> bytes
    /// over the section cap (a row over it, and one under it by less than the growth: 500 against the timeline's 1120, 100 against
    /// the holders' 532). The row is then over the cap once scrubbed, and ten small queries sit in front of the cut.
    /// <para>Scrubbed before the fit, the fit sees the grown row and cuts queries until it fits, so the section is stored with its
    /// row and says how many queries went. A fit that measured the raw row (the scrub deleted from the read, or moved after the fit)
    /// cuts to a row at or under the cap, the scrub then grows it over, a query row is smaller than the growth, so the final fit
    /// drops the row whole: <c>rows_dropped</c> 1 and no row, and this test fails. Deleting the timeline scrub fails the timeline
    /// cases, and deleting the holders scrub fails the holders cases.</para>
    /// <para>The row sizes come from measuring a copy of the rows with the product's own measure, so the padding does not rest on a
    /// hand count.</para>
    /// </summary>
    [Theory]
    [InlineData("timeline", 1500)]
    [InlineData("timeline", -500)]
    [InlineData("holders", 2500)]
    [InlineData("holders", -100)]
    public async Task ATempDbRequest_WhenTheScrubGrowsTheRow_CutsToTheScrubbedSizeAndKeepsTheSection(string grows, int rawOverCap)
    {
        var growsTimeline = grows == "timeline";
        var timelineCount = growsTimeline ? 20 : 10;
        var timelineText = growsTimeline ? GrowsToPlaceholder : "NOTHING";
        var timeline = Enumerable.Range(0, timelineCount).Select(_ => MimicTimelineRow(timelineText)).ToList();
        var queries = Enumerable.Range(0, 10).Select(MimicQueryRow).ToList();
        List<JsonObject> HoldersWith(string firstLogin) => growsTimeline
            ? new List<JsonObject> { MimicHolderRow(firstLogin, "BulkLoader") }
            : Enumerable.Range(0, 10).Select(i => MimicHolderRow(i == 0 ? firstLogin : GrowsToPlaceholder, GrowsToPlaceholder)).ToList();

        var baseline = TempDbRowBytes(timeline, HoldersWith(""), queries);
        var paddingChars = EvidenceSectionFit.MaxSectionBytes + rawOverCap - baseline;
        Assert.True(paddingChars > 0, "the padding must be a positive length");
        var paddedLogin = new string('a', paddingChars);

        var (requestId, _) = await Open("tempdb Space", InvestigationFamily.Resources);
        var beginAt = T0.AddMinutes(-10).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var snapshotAt = T0.AddMinutes(-2).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var ranAt = (T0 + LiteInvestigationEvidenceCapture.BreachTail + TimeSpan.FromSeconds(5)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        for (var i = 0; i < timelineCount; i++)
        {
            var at = T0.AddSeconds(-30 * (i + 1)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            var holds = !growsTimeline || i == 0;
            var holder = holds
                ? $"{200 + i}, '{(i == 0 ? paddedLogin : GrowsToPlaceholder)}', '{(growsTimeline ? "BulkLoader" : GrowsToPlaceholder)}', TIMESTAMP '{beginAt}', {650_000_000 - i}"
                : "NULL, NULL, NULL, NULL, NULL";
            Exec($@"INSERT INTO tempdb_stats
                        (collection_id, collection_time, server_id, server_name,
                         user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                         total_reserved_mb, unallocated_mb, max_size_mb,
                         log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
                         holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
                    VALUES
                        ({9300 + i}, TIMESTAMP '{at}', {Server}, 'srv', 2048, 1228.8, 819.2, 4096, 1024, 8192,
                         1024, 870, 85.0, '{timelineText}', '{timelineText}', {holder})");
        }

        for (var i = 0; i < 10; i++)
        {
            Exec($@"INSERT INTO query_snapshots
                        (collection_id, collection_time, server_id, server_name, session_id, request_id,
                         database_name, login_name, host_name, program_name, status, wait_type,
                         total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                         tran_start_time, open_transaction_count, query_text)
                    VALUES
                        ({9400 + i}, TIMESTAMP '{snapshotAt}', {Server}, 'srv', {100 + i}, 0, 'SalesDb', 'etl', 'h', 'p',
                         'running', 'WRITELOG', 12000, {1800 - i}, {1800 - i}, 620.0, TIMESTAMP '{beginAt}', 1, 'x')");
        }

        Exec($@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
                VALUES (9500, {Server}, 'srv', 'tempdb_stats', TIMESTAMP '{ranAt}', 5, 'SUCCESS'),
                       (9500 + 1, {Server}, 'srv', 'query_snapshots', TIMESTAMP '{ranAt}', 5, 'SUCCESS')");

        await Capture().CaptureOnceAsync(Ct);

        var section = Assert.Single(await _store.ReadEvidenceAsync(requestId, Ct), e => e.Section == "tempdb");
        Assert.Equal("ready", section.State);
        Assert.True(EvidenceSectionFit.StoredBytes(section.ContentJson!) <= EvidenceSectionFit.MaxSectionBytes);
        var content = JsonNode.Parse(section.ContentJson!)!.AsObject();
        Assert.Null(content["rows_dropped"]);
        var row = Assert.Single(content["rows"]!.AsArray())!.AsObject();
        /* The scrubbed row was over the cap, so the fit cut queries to make it fit and said so. */
        Assert.NotNull(row["active_queries_dropped"]);
        if (growsTimeline)
        {
            Assert.All(row["timeline"]!.AsArray(), t =>
            {
                Assert.Equal(SensitiveStatements.PlaceholderText, t!["log_reuse_wait_desc"]!.GetValue<string>());
                Assert.Equal(SensitiveStatements.PlaceholderText, t["log_truncation_holdup_reason"]!.GetValue<string>());
            });
            Assert.Equal(paddingChars, Assert.Single(row["log_holders"]!.AsArray())!["login_name"]!.GetValue<string>().Length);
        }
        else
        {
            var holders = row["log_holders"]!.AsArray();
            Assert.Equal(10, holders.Count);
            Assert.All(holders, h => Assert.Equal(SensitiveStatements.PlaceholderText, h!["program_name"]!.GetValue<string>()));
        }
    }

    private static string? Scalar2(DuckDbInitializer db, string sql)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = command.ExecuteScalar();
        return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
    }
}
