using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The 512 MB archive-and-reset exports every archivable table to Parquet and recreates the live
/// database. These pins run the REAL <see cref="ArchiveService.ArchiveAllAndResetAsync"/> on a seeded
/// DuckDB file and then read what the collectors read next cycle: the watermark reads must still see
/// the pre-reset maximum (so already-collected events are not stored again), the "has collected before"
/// read must still see the old SUCCESS rows, and the alert and collector state tables must survive.
/// </summary>
/* ArchiveAllAndResetAsync touches CollectionResetGate and ArchiveService's static archive lock, both
   process-wide, so this class joins the serialized collection the other reset tests use. */
[Collection("CollectionResetGate")]
public sealed class ArchiveResetRestoresStateTests : IDisposable
{
    private static readonly DateTime T1 = new(2026, 5, 1, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime T2 = new(2026, 5, 1, 10, 5, 0, DateTimeKind.Unspecified);
    private static readonly DateTime T3 = new(2026, 5, 1, 10, 10, 0, DateTimeKind.Unspecified);
    private static readonly DateTime T4 = new(2026, 5, 1, 10, 7, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public ArchiveResetRestoresStateTests()
    {
        CollectionResetGate.ResetForTests();
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(_dbPath);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        ArchiveService.AfterPreservedTableRestoredForTests = null;
        ArchiveService.BetweenPreserveCopyAndResetForTests = null;
        ArchiveService.BeforeDatabaseFileResetForTests = null;
        ArchiveService.BeforePreservedTableRestoreForTests = null;
        DuckDbInitializer.AfterDatabaseFilesDeletedForTests = null;
        CollectionResetGate.ResetForTests();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    /// <summary>Exposes the runner's protected reads; only the initializer is exercised.</summary>
    private sealed class Reads(DuckDbInitializer duckDb)
        : RemoteCollectorService(duckDb, serverManager: null!, scheduleManager: null!)
    {
        public Task<DateTime?> TimeAsync(int serverId, string table, string column) =>
            GetLastCollectedTimeAsync(serverId, table, column, CancellationToken.None);

        public Task<(DateTime? Value, bool FromUtcColumn)> FrameAsync(int serverId, string table, string column, string utcColumn) =>
            GetLastCollectedTimeWithFrameAsync(serverId, table, column, utcColumn, CancellationToken.None);

        public Task<DateTime?> DatabaseTimeAsync(int serverId, string table, string column, string databaseName, DateTime? since = null) =>
            GetLastCollectedTimeForDatabaseAsync(serverId, table, column, "database_name", databaseName, CancellationToken.None, since);

        public Task<long?> InstanceIdAsync(int serverId, string table, string column) =>
            GetLastCollectedInstanceIdAsync(serverId, table, column, CancellationToken.None);

        public Task<bool> PriorSuccessAsync(int serverId, string collector) =>
            HasPriorCollectorSuccessAsync(serverId, collector, CancellationToken.None);
    }

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private async Task SeedAsync(params string[] statements)
    {
        await _duckDb.InitializeFromTemplateAsync();
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    private Task ResetAsync() => new ArchiveService(_duckDb, _archiveDir, NullLogger<ArchiveService>.Instance).ArchiveAllAndResetAsync();

    private async Task<long> CountAsync(string sql)
    {
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    private static string Deadlock(long id, int server, DateTime t) =>
        $"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time) VALUES ({id}, {Ts(T3)}, {server}, 'S{server}', {Ts(t)})";

    private static string Bpr(long id, int server, DateTime t) =>
        $"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time) VALUES ({id}, {Ts(T3)}, {server}, 'S{server}', {Ts(t)})";

    [Fact]
    public async Task DeadlockWatermark_AfterRealReset_IsThePreResetMaxPerServer()
    {
        await SeedAsync(
            Deadlock(1, 1, T1), Deadlock(2, 1, T2), Deadlock(3, 1, T3), Deadlock(4, 2, T4));
        await ResetAsync();

        var reads = new Reads(_duckDb);
        Assert.Equal(T3, await reads.TimeAsync(1, "deadlocks", "deadlock_time"));
        Assert.Equal(T4, await reads.TimeAsync(2, "deadlocks", "deadlock_time"));
    }

    [Fact]
    public async Task BlockedProcessReportWatermark_AfterRealReset_IsThePreResetMaxPerServer()
    {
        await SeedAsync(
            Bpr(1, 1, T1), Bpr(2, 1, T2), Bpr(3, 1, T3), Bpr(4, 1, T2), Bpr(5, 2, T4));
        await ResetAsync();

        var reads = new Reads(_duckDb);
        Assert.Equal(T3, await reads.TimeAsync(1, "blocked_process_reports", "event_time"));
        Assert.Equal(T4, await reads.TimeAsync(2, "blocked_process_reports", "event_time"));
    }

    [Theory]
    [InlineData("long_query_completions", "event_time")]
    [InlineData("system_health_events", "event_time")]
    [InlineData("default_trace_events", "event_time")]
    public async Task EventTimeWatermark_AfterRealReset_IsThePreResetMax(string table, string column)
    {
        var idColumn = table switch
        {
            "long_query_completions" => "long_query_completion_id",
            "system_health_events" => "system_health_event_id",
            _ => "default_trace_event_id",
        };
        await SeedAsync(
            $"INSERT INTO {table} ({idColumn}, collection_time, server_id, server_name, {column}) VALUES (1, {Ts(T3)}, 1, 'S1', {Ts(T1)})",
            $"INSERT INTO {table} ({idColumn}, collection_time, server_id, server_name, {column}) VALUES (2, {Ts(T3)}, 1, 'S1', {Ts(T3)})");
        await ResetAsync();

        Assert.Equal(T3, await new Reads(_duckDb).TimeAsync(1, table, column));
    }

    [Fact]
    public async Task MemoryPressureWatermark_AfterRealReset_IsThePreResetMax()
    {
        await SeedAsync(
            $"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system) VALUES (1, {Ts(T3)}, 1, 'S1', {Ts(T1)}, 'RESOURCE_MEMPHYSICAL_LOW', 1, 1)",
            $"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system) VALUES (2, {Ts(T3)}, 1, 'S1', {Ts(T3)}, 'RESOURCE_MEMPHYSICAL_LOW', 1, 1)");
        await ResetAsync();

        Assert.Equal(T3, await new Reads(_duckDb).TimeAsync(1, "memory_pressure_events", "sample_time"));
    }

    [Fact]
    public async Task CpuWatermarkFrame_AfterRealReset_IsThePreResetUtcMax()
    {
        var utc1 = T1.AddHours(7);
        var utc3 = T3.AddHours(7);
        await SeedAsync(
            $"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc) VALUES (1, {Ts(T3)}, 1, 'S1', {Ts(T1)}, {Ts(utc1)})",
            $"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc) VALUES (2, {Ts(T3)}, 1, 'S1', {Ts(T3)}, {Ts(utc3)})");
        await ResetAsync();

        var (value, fromUtc) = await new Reads(_duckDb).FrameAsync(1, "cpu_utilization_stats", "sample_time", "sample_time_utc");
        Assert.Equal(utc3, value);
        Assert.True(fromUtc);
    }

    [Fact]
    public async Task QueryStoreWatermark_AfterRealReset_IsThePreResetMaxPerDatabase_WithAndWithoutFloor()
    {
        await SeedAsync(
            $"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, last_execution_time) VALUES (1, {Ts(T2)}, 1, 'S1', 'DbA', {Ts(T1)})",
            $"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, last_execution_time) VALUES (2, {Ts(T3)}, 1, 'S1', 'DbA', {Ts(T3)})",
            $"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, last_execution_time) VALUES (3, {Ts(T3)}, 1, 'S1', 'DbB', {Ts(T2)})");
        await ResetAsync();

        var reads = new Reads(_duckDb);
        Assert.Equal(T3, await reads.DatabaseTimeAsync(1, "query_store_stats", "last_execution_time", "DbA"));
        Assert.Equal(T2, await reads.DatabaseTimeAsync(1, "query_store_stats", "last_execution_time", "DbB"));
        /* A floor older than the newest rows' collection_time still sees them. */
        Assert.Equal(T3, await reads.DatabaseTimeAsync(1, "query_store_stats", "last_execution_time", "DbA", since: T1));
    }

    [Fact]
    public async Task JobHistoryInstanceId_AfterRealReset_IsTheNewestBatchMax()
    {
        const string cols = "(job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, step_id, run_status, run_duration_seconds, retries_attempted, run_datetime)";
        await SeedAsync(
            /* The older batch holds the higher id; the newest batch's own max (7) is the watermark. */
            $"INSERT INTO job_history {cols} VALUES (1, {Ts(T1)}, 1, 'S1', 900, 'J', 'Job', true, 0, 1, 1, 0, {Ts(T1)})",
            $"INSERT INTO job_history {cols} VALUES (2, {Ts(T3)}, 1, 'S1', 5, 'J', 'Job', true, 0, 1, 1, 0, {Ts(T2)})",
            $"INSERT INTO job_history {cols} VALUES (3, {Ts(T3)}, 1, 'S1', 7, 'J', 'Job', true, 0, 1, 1, 0, {Ts(T3)})");
        await ResetAsync();

        Assert.Equal(7L, await new Reads(_duckDb).InstanceIdAsync(1, "job_history", "instance_id"));
    }

    [Fact]
    public async Task HasPriorCollectorSuccess_AfterRealReset_StillSeesTheOldSuccessRow()
    {
        await SeedAsync(
            $"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES (1, 1, 'S1', 'default_trace_events', {Ts(T1)}, 'SUCCESS')",
            $"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES (2, 1, 'S1', 'job_history', {Ts(T1)}, 'ERROR')");
        await ResetAsync();

        var reads = new Reads(_duckDb);
        Assert.True(await reads.PriorSuccessAsync(1, "default_trace_events"));
        Assert.False(await reads.PriorSuccessAsync(1, "job_history"));
        Assert.False(await reads.PriorSuccessAsync(2, "default_trace_events"));
    }

    [Fact]
    public async Task AlertAndCollectorState_SurvivesRealReset_Unchanged()
    {
        await SeedAsync(
            $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Deadlocks', 3, NULL, {Ts(T3)})",
            $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Failed Job', 0, {Ts(T2)}, {Ts(T3)})",
            $"INSERT INTO config_incident_occurrences (server_id, metric_name, dedup_key, total_occurrences, observed_window_count, incident_started_at, last_observed_at) VALUES (1, 'Blocking', 'k1', 9, 2, {Ts(T1)}, {Ts(T3)})",
            $"INSERT INTO config_alert_persistence_state (server_id, metric_name, consecutive_breaches, consecutive_clears, firing, last_observed_sample_at, updated_at) VALUES (1, 'High CPU', 4, 0, true, {Ts(T2)}, {Ts(T3)})",
            $"INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at) VALUES (1, 'DbA', 'ONLINE', true, {Ts(T3)})",
            $"INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, 'default_trace_events', 'last_file', 'log_42.trc', {Ts(T3)})");
        await ResetAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_edge_trigger_watermarks WHERE server_id = 1 AND metric_name = 'Deadlocks' AND watermark = 3 AND watermark_time IS NULL"));
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM config_edge_trigger_watermarks WHERE server_id = 1 AND metric_name = 'Failed Job' AND watermark_time = {Ts(T2)}"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_incident_occurrences WHERE server_id = 1 AND metric_name = 'Blocking' AND dedup_key = 'k1' AND total_occurrences = 9 AND observed_window_count = 2"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_alert_persistence_state WHERE server_id = 1 AND metric_name = 'High CPU' AND consecutive_breaches = 4 AND firing"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_database_state_expected WHERE server_id = 1 AND database_name = 'DbA' AND expected_state = 'ONLINE' AND is_user_override"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM collector_state WHERE server_id = 1 AND collector_name = 'default_trace_events' AND state_key = 'last_file' AND state_value = 'log_42.trc'"));
    }

    private const string Request = "11111111-2222-3333-4444-555555555555";

    /// <summary>One row in each of the six investigation tables (#5820), keyed to one reported request.</summary>
    private static readonly string[] InvestigationSeed =
    [
        $"INSERT INTO investigation_requests (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, state, opened_at, expires_at, claim_id, claim_count, reported_at) VALUES ('{Request}', 1, 7, 'srv-7', 'blocking', 'Blocking', {Ts(T1)}, {Ts(T1)}, {Ts(T2)}, 'reported', {Ts(T1)}, {Ts(T3)}, '{Request}', 1, {Ts(T2)})",
        $"INSERT INTO investigation_request_alerts (request_alert_id, request_id, alert_time, server_id, metric_name, dedup_key) VALUES (1, '{Request}', {Ts(T1)}, 7, 'Blocking', '7:Blocking')",
        $"INSERT INTO investigation_reports (report_id, request_id, report_format, agent_id, claim_id, submitted_at, verdict, root_cause, root_cause_found, evidence, server_id) VALUES (1, '{Request}', 1, 'agent-a', '{Request}', {Ts(T2)}, 'real', 'a long blocking chain', true, '[]', 7)",
        $"INSERT INTO investigation_report_corrections (correction_id, report_id, corrected_at, agent_id, text) VALUES (1, 1, {Ts(T2)}, 'agent-a', 'the chain was the nightly job')",
        $"INSERT INTO investigation_journal (journal_id, event_time, request_id, server_id, event, actor, once_key) VALUES (1, {Ts(T1)}, '{Request}', 7, 'claimed', 'agent:agent-a', 'claimed:{Request}')",
        $"INSERT INTO investigation_notes (note_id, server_id, note_text, author, source_request_id, state, created_at, expires_at, decided_at, decided_by) VALUES (1, 7, 'the nightly ETL holds this lock', 'agent:agent-a', '{Request}', 'approved', {Ts(T2)}, {Ts(T3)}, {Ts(T3)}, 'person:admin')",
        $"INSERT INTO agent_environment_profiles (profile_id, scope_server_id, profile_text, modified_at) VALUES (1, 7, 'a reporting server', {Ts(T3)})",
        $"INSERT INTO investigation_evidence (evidence_id, request_id, section, state, content, captured_at, created_at) VALUES (1, '{Request}', 'blocking_chains', 'ready', '{{}}', {Ts(T2)}, {Ts(T1)})",
        $"UPDATE investigation_requests SET evidence_state = 'ready' WHERE request_id = '{Request}'",
        "INSERT INTO agent_identities (identity_id, principal_name, sid, kind, marked_by, marked_at) VALUES (1, 'agent', unhex('01AB'), 'login', 'dba', " + Ts(T1) + ")",
        $"INSERT INTO agent_permission_changes VALUES (1, 7, 'srv', 1, 'agent', 'login', 'appeared', 'server_role', '', '', '', '', '', 'sysadmin', '', NULL, {Ts(T1)}, {Ts(T2)})",
        $"INSERT INTO agent_alert_marks VALUES (7, 'admin:1', {Ts(T2)})"
    ];

    /// <summary>#5820: the six investigation tables (and the report corrections table, #10245) survive a size-triggered reset the way the route table does, through
    /// <see cref="ArchiveService.PreservedConfigTables"/>: a reported request with its alert row, report and journal, an
    /// approved note and an environment profile all come back, and the store reads the report through them.</summary>
    [Fact]
    public async Task InvestigationTables_SurviveRealReset_WithTheReportAndTheApprovedNote()
    {
        await SeedAsync(InvestigationSeed);
        await ResetAsync();

        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_requests WHERE request_id = '{Request}' AND state = 'reported'"));
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_request_alerts WHERE request_id = '{Request}'"));
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_reports WHERE request_id = '{Request}' AND verdict = 'real'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM investigation_report_corrections WHERE report_id = 1 AND text = 'the chain was the nightly job'"));
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_journal WHERE once_key = 'claimed:{Request}'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM investigation_notes WHERE state = 'approved' AND decided_by = 'person:admin'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM agent_environment_profiles WHERE scope_server_id = 7"));
        await AssertEvidenceKeptAsync();
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM agent_identities WHERE identity_id = 1 AND hex(sid) = '01AB'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM agent_permission_changes WHERE object_name = 'sysadmin' AND announced_at IS NOT NULL"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM agent_alert_marks WHERE mark_key = 'admin:1'"));

        var read = await new DuckDbInvestigationStore(_duckDb).ReadReportsAsync(
            Guid.Parse(Request), null, DateTime.MinValue, 10, 10, TestContext.Current.CancellationToken);
        Assert.Equal("a long blocking chain", Assert.Single(read.Reports).RootCause);
    }

    private async Task AssertEvidenceKeptAsync()
    {
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_requests WHERE request_id = '{Request}' AND evidence_state = 'ready'"));
        var row = Assert.Single(await new DuckDbInvestigationStore(_duckDb).ReadEvidenceAsync(Guid.Parse(Request), TestContext.Current.CancellationToken));
        Assert.Equal(new LiteEvidenceRow("blocking_chains", "ready", "{}", DateTime.SpecifyKind(T2, DateTimeKind.Utc)), row);
    }

    [Fact]
    public async Task FailedEvidenceRestore_RefusesACapture_ThenRestartRestoresTheSavedSection()
    {
        await SeedAsync(InvestigationSeed);
        await ResetWithFailedRestoreAsync("investigation_evidence");
        var ct = TestContext.Current.CancellationToken;
        var store = new DuckDbInvestigationStore(_duckDb);
        await Assert.ThrowsAsync<PendingRestoreException>(() =>
            store.RecordEvidenceAsync(Guid.Parse(Request), 7, [new LiteEvidenceWrite("deadlocks", "pending", null)], null, true, ct));
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM investigation_evidence"));

        await _duckDb.InitializeAsync();
        await AssertEvidenceKeptAsync();

        /* A section added after the restore takes the next id, and a pending one still settles. */
        await store.RecordEvidenceAsync(Guid.Parse(Request), 7, [new LiteEvidenceWrite("deadlocks", "pending", null)], null, true, ct);
        await store.RecordEvidenceAsync(Guid.Parse(Request), 7, [new LiteEvidenceWrite("deadlocks", "ready", "{}")], null, true, ct);
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM investigation_evidence WHERE evidence_id = 2 AND section = 'deadlocks' AND state = 'ready'"));
    }

    /// <summary>A request with two evidence sections of <paramref name="sectionBytes"/> bytes each, in two-byte characters.</summary>
    private static string[] EvidenceSeed(int number, string state, int openedHoursAgo, int sectionBytes)
    {
        var id = $"{number:D8}-0000-0000-0000-000000000000";
        var opened = Ts(DateTime.UtcNow.AddHours(-openedHoursAgo));
        string Section(int n) =>
            "INSERT INTO investigation_evidence (evidence_id, request_id, section, state, content, captured_at, created_at) "
            + $"VALUES ({number * 2 + n}, '{id}', 's{n}', 'ready', repeat('é', {sectionBytes / 2}), {opened}, {opened})";
        return
        [
            "INSERT INTO investigation_requests (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, state, opened_at, expires_at, evidence_state) "
            + $"VALUES ('{id}', 1, 7, 'srv-7', 'blocking', 'Blocking', {opened}, {opened}, {opened}, '{state}', {opened}, {opened}, 'ready')",
            Section(0), Section(1)
        ];
    }

    /// <summary>A 1 MB reset point keeps at most 262,144 bytes of evidence.</summary>
    private Task ResetAtOneMegabyteAsync() =>
        new ArchiveService(_duckDb, _archiveDir, NullLogger<ArchiveService>.Instance) { HotStoreReset = new HotStoreResetLimit(1, HotStoreResetSetting.SourceSetting) }
            .ArchiveAllAndResetAsync();

    private async Task<IReadOnlyList<LiteEvidenceCandidate>> EvidenceCandidatesAsync() =>
        await new DuckDbInvestigationStore(_duckDb).ListEvidenceCandidatesAsync(DateTime.UtcNow.AddHours(-24), 100,
            new Dictionary<string, IReadOnlyList<string>> { ["family:blocking"] = ["s0", "s1"] }, TestContext.Current.CancellationToken);

    [Fact]
    public async Task EvidenceAboveTheCap_KeepsOpenThenNewestWholeRequests_AndADroppedOneDoesNotSayReady()
    {
        await SeedAsync(
        [
            .. EvidenceSeed(1, "claimed", 5, 50_000),
            .. EvidenceSeed(2, "reported", 1, 50_000),
            .. EvidenceSeed(3, "reported", 2, 50_000),
            .. EvidenceSeed(4, "closed", 3, 100)
        ]);
        await ResetAtOneMegabyteAsync();

        Assert.Equal(4, await CountAsync("SELECT COUNT(*) FROM investigation_evidence"));
        Assert.Equal(4, await CountAsync("SELECT COUNT(*) FROM investigation_evidence WHERE substr(request_id::VARCHAR, 8, 1) IN ('1', '2')"));
        Assert.Equal(200_000, await CountAsync("SELECT SUM(strlen(content))::BIGINT FROM investigation_evidence"));
        Assert.Equal(2, await CountAsync("SELECT COUNT(*) FROM investigation_requests WHERE evidence_state = 'ready' AND substr(request_id::VARCHAR, 8, 1) IN ('1', '2')"));
        Assert.Equal(2, await CountAsync("SELECT COUNT(*) FROM investigation_requests WHERE evidence_state IS NULL AND substr(request_id::VARCHAR, 8, 1) IN ('3', '4')"));
        Assert.Empty(await EvidenceCandidatesAsync());
    }

    [Fact]
    public async Task OpenRequestWhoseEvidenceIsAboveTheCap_IsCapturedAgain()
    {
        await SeedAsync(EvidenceSeed(1, "open", 1, 150_000));
        await ResetAtOneMegabyteAsync();

        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM investigation_evidence"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM investigation_requests WHERE evidence_state IS NULL"));
        Assert.Single(await EvidenceCandidatesAsync());
    }

    [Fact]
    public async Task FiveHundredClosedRequestsWithoutEvidence_DoNotHideANewerOpenOne()
    {
        var old = Ts(DateTime.UtcNow.AddHours(-3));
        await SeedAsync(
        [
            "INSERT INTO investigation_requests (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, state, opened_at, expires_at) "
            + $"SELECT uuid(), 1, 7, 'srv-7', 'blocking', 'Blocking', {old}, {old}, {old}, 'reported', {old}, {old} FROM range(500)",
            EvidenceSeed(1, "open", 1, 100)[0]
        ]);

        Assert.Equal(Guid.Parse("00000001-0000-0000-0000-000000000000"), Assert.Single(await EvidenceCandidatesAsync()).RequestId);
    }

    [Fact]
    public async Task EdgeTriggerWatermarkLoads_AfterRealReset_ReturnTheSeededRows()
    {
        await SeedAsync(
            $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Deadlocks', 3, NULL, {Ts(T3)})",
            $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Failed Agent Job', 0, {Ts(T2)}, {Ts(T3)})");
        await ResetAsync();

        var store = new DuckDbAlertHistoryStore(_duckDb);
        var counts = await store.LoadEdgeTriggerWatermarksAsync();
        var failedJobs = await store.LoadFailedJobWatermarksAsync();

        Assert.Contains(counts, c => c.ServerId == 1 && c.MetricName == "Deadlocks" && c.Watermark == 3);
        Assert.Contains(failedJobs, f => f.ServerId == 1 && f.Watermark.FailureEnd == T2);
    }

    // ---- The slow MCP call rows (#14677) ---------------------------------------------------------

    private static McpSlowCall SlowCall(string tool, DateTime callTimeUtc) =>
        new(callTimeUtc, tool, "ok", 2_500, 10, null, null, null, 900, 24, null, null, null, "S1", 3);

    /// <summary>The tools of the rows <c>get_slow_mcp_calls</c> lists, newest first.</summary>
    private static async Task<List<string?>> ListedSlowCallsAsync(LocalDataService data)
    {
        using var reply = JsonDocument.Parse(await McpSlowCallTools.GetSlowReads(data, new McpCallTimingRecorder(data)));
        return reply.RootElement.GetProperty("slow_calls").EnumerateArray().Select(r => r.GetProperty("tool").GetString()).ToList();
    }

    [Fact]
    public async Task SlowMcpCalls_SurviveRealReset_AndTheToolListsThemBesideALaterCall()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var data = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        await data.RecordMcpSlowCallAsync(SlowCall("before_older", now.AddHours(-3)));
        await data.RecordMcpSlowCallAsync(SlowCall("before_newer", now.AddHours(-2)));

        await ResetAsync();
        Assert.Equal(["before_newer", "before_older"], await ListedSlowCallsAsync(data));

        await data.RecordMcpSlowCallAsync(SlowCall("after", now.AddHours(-1)));
        Assert.Equal(["after", "before_newer", "before_older"], await ListedSlowCallsAsync(data));
    }

    [Fact]
    public async Task SlowMcpCall_WrittenWhileTheRestoreIsPending_IsKept_AndTheNextStartAddsTheSavedRowOnce()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var data = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        await data.RecordMcpSlowCallAsync(SlowCall("before", now.AddHours(-2)));
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == "mcp_slow_calls") throw new InvalidOperationException("restore failed");
        };
        await ResetAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = null;
        Assert.True(File.Exists(Path.Combine(_archiveDir, RestoreMarkerName)), "the failed restore left the marker");

        await data.RecordMcpSlowCallAsync(SlowCall("pending", now.AddHours(-1)));
        Assert.Equal(["pending"], await ListedSlowCallsAsync(data));

        await _duckDb.InitializeAsync();
        Assert.Equal(["pending", "before"], await ListedSlowCallsAsync(data));
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    // ---- The analysis findings (#14684) ------------------------------------------------------------

    private static AnalysisFinding Finding(ServerConnection server, string hash, DateTime at, bool drillDown = false) => new()
    {
        FindingId = CollectionIdGenerator.Next(),
        AnalysisTime = at,
        ServerId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)),
        ServerName = server.ServerName,
        Severity = 0.9,
        Confidence = 0.8,
        Category = "waits",
        StoryPath = hash,
        StoryPathHash = hash,
        StoryText = "story",
        RootFactKey = "FACT",
        FactCount = 1,
        IncidentId = "incident-" + hash,
        Remediation = new RemediationAction("DB_CONFIG", "set", []),
        DrillDown = drillDown ? new() { ["top_queries"] = new[] { new { query = "SELECT 1" } } } : null
    };

    private ServerManager ManagerWith(ServerConnection server)
    {
        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);
        var manager = new ServerManager(configDir);
        manager.AddServer(server);
        return manager;
    }

    private async Task<JsonElement> FindingsAnswerAsync(ServerManager manager, int hoursBack = 24, string? storyPathHash = null, DateTime? asOf = null)
    {
        using var reply = JsonDocument.Parse(await McpAnalysisTools.GetAnalysisFindings(
            new AnalysisService(_duckDb), manager, hours_back: hoursBack, include_drilldown: true, story_path_hash: storyPathHash,
            as_of: asOf?.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture)));
        return reply.RootElement.Clone();
    }

    private static List<string?> Hashes(JsonElement answer) =>
        answer.GetProperty("findings").EnumerateArray().Select(f => f.GetProperty("story_path_hash").GetString()).Order().ToList();

    [Fact]
    public async Task Findings_SurviveRealReset_AndTheToolListsThemBesideALaterOne_SayingWhichLostTheirDrillDown()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { ServerName = "S1", DisplayName = "S1" };
        var manager = ManagerWith(server);
        var store = new FindingStore(_duckDb);
        var now = DateTime.UtcNow;
        await store.InsertFindingsAsync(
            [
                Finding(server, "evidence", now.AddHours(-3), drillDown: true),
                Finding(server, "plain", now.AddHours(-2)),
                Finding(server, "expired", now.AddDays(-AnalysisRetentionDefaults.FindingsRetentionDays - 1))
            ], new AnalysisContext());

        /* The second reset keeps the note the first one left. */
        await ResetAsync();
        await ResetAsync();
        await store.InsertFindingsAsync([Finding(server, "after", now.AddHours(-1), drillDown: true)], new AnalysisContext());

        var answer = await FindingsAnswerAsync(manager);
        Assert.Equal(["after", "evidence", "plain"], Hashes(answer));
        var byHash = answer.GetProperty("findings").EnumerateArray().ToDictionary(f => f.GetProperty("story_path_hash").GetString()!);
        Assert.Equal("incident-evidence", byHash["evidence"].GetProperty("incident_id").GetString());
        var kept = Assert.Single(byHash["evidence"].GetProperty("drill_down").EnumerateObject());
        Assert.Equal(DrillDownSerializer.TruncationNoteKey, kept.Name);
        Assert.Equal(JsonValueKind.Null, byHash["plain"].GetProperty("drill_down").ValueKind);
        Assert.True(byHash["after"].GetProperty("drill_down").TryGetProperty("top_queries", out _));
        Assert.Equal(4, await CountAsync("SELECT COUNT(*) FROM analysis_findings WHERE remediation_action_json IS NOT NULL"));

        await new AnalysisService(_duckDb).CleanupAsync();
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM analysis_findings WHERE story_path_hash = 'expired'"));
        Assert.Equal(3, await CountAsync("SELECT COUNT(*) FROM analysis_findings"));
    }

    [Fact]
    public async Task FindingsAboveTheLimit_KeepTheNewest_AndTheRestoredStoreIsUnderItsResetPoint()
    {
        const int seeded = 30_000;
        var limit = new HotStoreResetLimit(16, HotStoreResetSetting.SourceSetting);

        /* The text does not compress, so all the rows together are over the reset point, and an empty store takes several MB of it.
           The newest row has the lowest id. */
        await SeedAsync(
            "INSERT INTO analysis_findings (finding_id, analysis_time, server_id, server_name, severity, confidence, category, story_path, story_path_hash, story_text, root_fact_key, fact_count, drill_down_json) "
            + $"SELECT i, {Ts(DateTime.UtcNow)} - to_minutes(i), 7, 'srv-7', 0.9, 0.8, 'waits', 'path', md5(i::VARCHAR), "
            + "array_to_string(list_transform(range(20), x -> to_base64(unhex(md5(i::VARCHAR || '-' || x::VARCHAR)))), ''), 'FACT', 1, "
            + $"CASE WHEN i % 2 = 0 THEN '{{}}' END FROM range({seeded}) AS t(i) ORDER BY i DESC");
        var log = new CapturingLogger<ArchiveService>();
        await new ArchiveService(_duckDb, _archiveDir, log) { HotStoreReset = limit }.ArchiveAllAndResetAsync();
        await ExecAsync("CHECKPOINT");

        var used = _duckDb.GetUsedDataSizeMb();
        Assert.NotNull(used);
        Assert.False(limit.IsReached(used, fileMb: 0), $"The restored store holds {used} MB.");

        var kept = await CountAsync("SELECT COUNT(*) FROM analysis_findings");
        Assert.InRange(kept, 1, seeded - 1);
        Assert.Equal(kept - 1, await CountAsync("SELECT MAX(finding_id) FROM analysis_findings"));
        Assert.Contains(log.Entries, e => e.Level == LogLevel.Information && e.Message.Contains($"{seeded - kept} oldest analysis findings", StringComparison.Ordinal));
    }

    [Fact]
    public async Task FindingsLeftOutByAReset_MakeAReadOfTheirTimeUnavailableOrNoted_AlsoAfterASecondReset()
    {
        const string resetText = "kept only the newest findings";
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { ServerName = "S1", DisplayName = "S1" };
        var other = new ServerConnection { ServerName = "S2", DisplayName = "S2" };
        var manager = ManagerWith(server);
        var store = new FindingStore(_duckDb);
        var now = DateTime.UtcNow;
        var kept = Finding(server, "kept", now.AddHours(-2));
        kept.StoryText = new string('k', 200_000);
        var dropped = Finding(server, "dropped", now.AddHours(-10));
        dropped.StoryText = new string('d', 100_000);
        await store.InsertFindingsAsync(
            [Finding(other, "other", now.AddHours(-1)), kept, dropped, Finding(server, "older", now.AddHours(-20))], new AnalysisContext());
        await ResetAtOneMegabyteAsync();
        Assert.Equal(2, await CountAsync("SELECT COUNT(*) FROM analysis_findings"));

        /* The collector ran through every window read here, so only the reset can make an answer unavailable. */
        await ExecAsync(
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
            + $"SELECT i, {kept.ServerId}, 'S1', 'wait_stats', {Ts(DateTime.UtcNow)} - to_minutes(i * 5), 5, 'SUCCESS', 1 FROM range(300) AS t(i)");

        var filtered = await FindingsAnswerAsync(manager, storyPathHash: "dropped");
        Assert.Equal("unavailable", filtered.GetProperty("status").GetString());
        Assert.Contains(resetText, filtered.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Contains("not an all-clear", filtered.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal("FACT", Assert.Single(filtered.GetProperty("hints").GetProperty("root_fact_keys").EnumerateArray()).GetString());

        var before = await FindingsAnswerAsync(manager, hoursBack: 4, asOf: now.AddHours(-11));
        Assert.Equal("unavailable", before.GetProperty("status").GetString());
        Assert.Contains(resetText, before.GetProperty("message").GetString(), StringComparison.Ordinal);

        Assert.Contains(resetText, (await FindingsAnswerAsync(manager)).GetProperty("reset_note").GetString(), StringComparison.Ordinal);

        var after = await FindingsAnswerAsync(manager, hoursBack: 4, storyPathHash: "dropped");
        Assert.Equal("empty", after.GetProperty("status").GetString());
        Assert.DoesNotContain(resetText, after.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, (await FindingsAnswerAsync(manager, hoursBack: 4)).GetProperty("reset_note").ValueKind);

        Assert.Contains(resetText, await RecommendationsTab.LeftOutNoteAsync(store, kept.ServerId, 24, null, ServerClock.Utc), StringComparison.Ordinal);
        Assert.Null(await RecommendationsTab.LeftOutNoteAsync(store, kept.ServerId, 24, now.AddHours(-1), ServerClock.Utc));

        /* The second reset leaves out a newer finding, so the later time replaces the first. */
        var newest = Finding(server, "newest", now.AddMinutes(-30));
        newest.StoryText = new string('n', 200_000);
        await store.InsertFindingsAsync([newest], new AnalysisContext());
        await ResetAtOneMegabyteAsync();
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM analysis_findings WHERE story_path_hash = 'kept'"));
        var later = await FindingsAnswerAsync(manager, hoursBack: 4, storyPathHash: "kept");
        Assert.Equal("unavailable", later.GetProperty("status").GetString());
        Assert.Contains(resetText, later.GetProperty("message").GetString(), StringComparison.Ordinal);

        /* The third leaves nothing out and keeps that time. The other server lost nothing in any of them. */
        await ResetAtOneMegabyteAsync();
        Assert.Equal("unavailable", (await FindingsAnswerAsync(manager, hoursBack: 4, storyPathHash: "kept")).GetProperty("status").GetString());
        Assert.Contains(resetText, (await FindingsAnswerAsync(manager)).GetProperty("reset_note").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM collector_state"));
    }

    [Fact]
    public async Task Finding_WrittenWhileTheRestoreIsPending_IsKept_AndTheNextStartAddsTheSavedOneOnce()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { ServerName = "S1", DisplayName = "S1" };
        var manager = ManagerWith(server);
        var store = new FindingStore(_duckDb);
        var now = DateTime.UtcNow;
        await store.InsertFindingsAsync([Finding(server, "before", now.AddHours(-2))], new AnalysisContext());
        await ResetWithFailedRestoreAsync("analysis_findings");

        var findingServerId = Finding(server, "before", now).ServerId;
        Assert.Equal(FindingStore.RestorePendingText, await RecommendationsTab.LeftOutNoteAsync(store, findingServerId, 24, null, ServerClock.Utc));

        var missing = await FindingsAnswerAsync(manager);
        Assert.Equal("unavailable", missing.GetProperty("status").GetString());
        Assert.Contains("not an all-clear", missing.GetProperty("message").GetString(), StringComparison.Ordinal);

        await store.InsertFindingsAsync([Finding(server, "pending", now.AddHours(-1))], new AnalysisContext());
        Assert.Equal(["pending"], Hashes(await FindingsAnswerAsync(manager)));

        /* The collector ran through the whole window, so only the pending restore can make the filtered answer unavailable. */
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await ExecAsync(
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
            + $"SELECT i, {serverId}, 'S1', 'wait_stats', {Ts(DateTime.UtcNow)} - to_minutes(i * 5), 5, 'SUCCESS', 1 FROM range(300) AS t(i)");
        var filtered = await FindingsAnswerAsync(manager, storyPathHash: "before");
        Assert.Equal("unavailable", filtered.GetProperty("status").GetString());
        Assert.Contains("not an all-clear", filtered.GetProperty("message").GetString(), StringComparison.Ordinal);

        await _duckDb.InitializeAsync();
        Assert.Equal(["before", "pending"], Hashes(await FindingsAnswerAsync(manager)));
        Assert.Null(await RecommendationsTab.LeftOutNoteAsync(store, findingServerId, 24, null, ServerClock.Utc));
        Assert.Equal(2, await CountAsync("SELECT COUNT(*) FROM analysis_findings"));
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    // ---- A crash in the reset's restore window is recovered at the next start --------------------

    private const string RestoreMarkerName = PreservedTableRestore.RestoreMarkerFileName;

    private static readonly string[] PreservedTables =
    [
        "config_mute_rules", "dismissed_archive_alerts", "config_edge_trigger_watermarks",
        "config_incident_occurrences", "config_alert_persistence_state", "config_database_state_expected",
        "collector_state", "analysis_muted", "server_tags", "server_tag_map", "notification_routes", "notification_route_key_leftovers",
        "investigation_requests", "investigation_request_alerts", "investigation_reports", "investigation_journal",
        "investigation_notes", "investigation_evidence", "agent_environment_profiles",
        "agent_identities", "agent_permission_changes", "agent_alert_marks", "mcp_slow_calls", "analysis_findings"
    ];

    /// <summary>Rows seeded per preserved table; two in the two tables the pins also count by value.</summary>
    private static readonly Dictionary<string, long> SeededCounts = new()
    {
        ["config_mute_rules"] = 2,
        ["dismissed_archive_alerts"] = 2,
        ["config_edge_trigger_watermarks"] = 2,
        ["config_incident_occurrences"] = 1,
        ["config_alert_persistence_state"] = 1,
        ["config_database_state_expected"] = 1,
        ["collector_state"] = 1,
        ["analysis_muted"] = 1,
        ["server_tags"] = 1,
        ["server_tag_map"] = 1,
        ["notification_routes"] = 1,
        ["notification_route_key_leftovers"] = 1,
        ["investigation_requests"] = 1,
        ["investigation_request_alerts"] = 1,
        ["investigation_reports"] = 1,
        ["investigation_journal"] = 1,
        ["investigation_notes"] = 1,
        ["investigation_evidence"] = 1,
        ["agent_environment_profiles"] = 1,
        ["agent_identities"] = 1,
        ["agent_permission_changes"] = 1,
        ["agent_alert_marks"] = 1,
        ["mcp_slow_calls"] = 2,
        ["analysis_findings"] = 1
    };

    private Task SeedAllPreservedTablesAsync() => SeedAsync(
    [
        $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, reason, metric_name) VALUES ('m1', true, {Ts(T1)}, 'first', 'High CPU')",
        $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, reason, server_name) VALUES ('m2', false, {Ts(T2)}, 'second', 'S9')",
        $"INSERT INTO dismissed_archive_alerts (alert_time, server_id, metric_name, dismissed_at) VALUES ({Ts(T1)}, 1, 'Deadlocks', {Ts(T3)})",
        $"INSERT INTO dismissed_archive_alerts (alert_time, server_id, metric_name, dismissed_at) VALUES ({Ts(T2)}, 2, 'Blocking', {Ts(T3)})",
        $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Deadlocks', 3, NULL, {Ts(T3)})",
        $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Failed Agent Job', 0, {Ts(T2)}, {Ts(T3)})",
        $"INSERT INTO config_incident_occurrences (server_id, metric_name, dedup_key, total_occurrences, observed_window_count, incident_started_at, last_observed_at) VALUES (1, 'Blocking', 'k1', 9, 2, {Ts(T1)}, {Ts(T3)})",
        $"INSERT INTO config_alert_persistence_state (server_id, metric_name, consecutive_breaches, consecutive_clears, firing, last_observed_sample_at, updated_at) VALUES (1, 'High CPU', 4, 0, true, {Ts(T2)}, {Ts(T3)})",
        $"INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at) VALUES (1, 'DbA', 'ONLINE', true, {Ts(T3)})",
        $"INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, 'default_trace_events', 'last_file', 'log_42.trc', {Ts(T3)})",
        "INSERT INTO analysis_muted (mute_id, server_id, database_name, story_path_hash, story_path, reason) VALUES (41, 1, 'DbA', 'hash41', 'a>b>c', 'noise')",
        "INSERT INTO server_tags (id, name, parent_id, sort_order, colour) VALUES (7, 'Prod', NULL, 3, '#ff0000')",
        "INSERT INTO server_tag_map (server_id, tag_id) VALUES (1, 7)",
        "INSERT INTO notification_routes (route_id, metric_match, scope_tag_id, teams_set, smtp_recipients, enabled) VALUES (3, '*', 7, true, 'ops@example.test', true)",
        "INSERT INTO notification_route_key_leftovers (key_name, route_id) VALUES ('NotificationRoute_3_Teams_g1', 3)",
        $"INSERT INTO mcp_slow_calls (call_time, tool, outcome, total_ms, response_bytes) VALUES ({Ts(T1)}, 'get_wait_stats', 'ok', 2500, 900)",
        $"INSERT INTO mcp_slow_calls (call_time, tool, outcome, total_ms, response_bytes) VALUES ({Ts(T1)}, 'get_cpu_utilization', 'ok', 2500, 900)",
        $"INSERT INTO analysis_findings (finding_id, analysis_time, server_id, server_name, severity, confidence, category, story_path, story_path_hash, story_text, root_fact_key, fact_count) VALUES (51, {Ts(T1)}, 1, 'S1', 0.9, 0.8, 'waits', 'a>b', 'hash51', 'story', 'FACT', 1)",
        .. InvestigationSeed
    ]);

    private async Task AssertAllPreservedRowsBackAsync()
    {
        foreach (var table in PreservedTables)
        {
            Assert.Equal(SeededCounts[table], await CountAsync($"SELECT COUNT(*) FROM {table}"));
        }

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_mute_rules WHERE id = 'm1' AND enabled AND reason = 'first' AND metric_name = 'High CPU'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_mute_rules WHERE id = 'm2' AND NOT enabled AND server_name = 'S9'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM dismissed_archive_alerts WHERE server_id = 2 AND metric_name = 'Blocking'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_edge_trigger_watermarks WHERE server_id = 1 AND metric_name = 'Deadlocks' AND watermark = 3"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_incident_occurrences WHERE dedup_key = 'k1' AND total_occurrences = 9"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_alert_persistence_state WHERE metric_name = 'High CPU' AND consecutive_breaches = 4 AND firing"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_database_state_expected WHERE database_name = 'DbA' AND expected_state = 'ONLINE' AND is_user_override"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM collector_state WHERE state_key = 'last_file' AND state_value = 'log_42.trc'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM analysis_muted WHERE mute_id = 41 AND story_path_hash = 'hash41' AND reason = 'noise'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tags WHERE id = 7 AND name = 'Prod' AND sort_order = 3 AND colour = '#ff0000'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tag_map WHERE server_id = 1 AND tag_id = 7"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM notification_routes WHERE route_id = 3 AND metric_match = '*' AND scope_tag_id = 7 AND teams_set AND smtp_recipients = 'ops@example.test'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM notification_route_key_leftovers WHERE key_name = 'NotificationRoute_3_Teams_g1' AND route_id = 3"));
    }

    private void AssertNoRestoreMarkerOrPreserveDirectory()
    {
        Assert.False(File.Exists(Path.Combine(_archiveDir, RestoreMarkerName)), "the restore marker must be gone");
        Assert.Empty(Directory.GetDirectories(_archiveDir, "pm_preserve_*"));
    }

    /// <summary>Runs the real reset with a seam that stands in for a process kill, then starts up again.</summary>
    private async Task ResetKilledAsync(Action<ArchiveService> arm)
    {
        var service = new ArchiveService(_duckDb, _archiveDir, NullLogger<ArchiveService>.Instance);
        arm(service);
        try
        {
            await service.ArchiveAllAndResetAsync();
        }
        catch (ArchiveService.SimulatedKillException)
        {
            /* A real kill ends the process here; the reset may let the exception out or log it. */
        }
    }

    [Fact]
    public async Task KillAfterTheReset_IsRecoveredAtTheNextInitializeAsync()
    {
        await SeedAllPreservedTablesAsync();

        await ResetKilledAsync(s => s.AfterDatabaseResetForTests = () => throw new ArchiveService.SimulatedKillException());
        await _duckDb.InitializeAsync();

        await AssertAllPreservedRowsBackAsync();
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    [Theory]
    [InlineData("config_mute_rules")]
    [InlineData("dismissed_archive_alerts")]
    [InlineData("analysis_findings")]
    public async Task KillMidRestoreLoop_IsFinishedWithoutDuplicates(string killAfterTable)
    {
        await SeedAllPreservedTablesAsync();

        ArchiveService.AfterPreservedTableRestoredForTests = t =>
        {
            if (t == killAfterTable)
            {
                throw new ArchiveService.SimulatedKillException();
            }
        };
        await ResetKilledAsync(_ => { });
        ArchiveService.AfterPreservedTableRestoredForTests = null;
        await _duckDb.InitializeAsync();

        await AssertAllPreservedRowsBackAsync();
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    [Fact]
    public async Task NormalReset_HoldsTheMarkerAndDirectoryInTheArchiveFolderOnlyDuringTheRestore()
    {
        await SeedAllPreservedTablesAsync();

        bool? markerDuring = null;
        int? directoriesDuring = null;
        await ResetKilledAsync(s => s.AfterDatabaseResetForTests = () =>
        {
            markerDuring = File.Exists(Path.Combine(_archiveDir, RestoreMarkerName));
            directoriesDuring = Directory.GetDirectories(_archiveDir, "pm_preserve_*").Length;
        });

        Assert.True(markerDuring, "the restore marker must exist while the tables are empty");
        Assert.Equal(1, directoriesDuring);
        AssertNoRestoreMarkerOrPreserveDirectory();
        await AssertAllPreservedRowsBackAsync();
    }

    [Fact]
    public async Task ResetThatThrowsBeforeTheDatabaseIsReset_LeavesNoMarkerAndNoDirectory()
    {
        await SeedAllPreservedTablesAsync();

        await ResetKilledAsync(s => s.BeforeDatabaseResetForTests = () => throw new InvalidOperationException("before the reset"));

        AssertNoRestoreMarkerOrPreserveDirectory();
        await AssertAllPreservedRowsBackAsync();
    }

    [Fact]
    public async Task AlertWatermarkLoads_AfterAKillAndTheNextInitializeAsync_ReturnTheSeededRows()
    {
        await SeedAllPreservedTablesAsync();
        await ResetKilledAsync(s => s.AfterDatabaseResetForTests = () => throw new ArchiveService.SimulatedKillException());
        await _duckDb.InitializeAsync();

        var store = new DuckDbAlertHistoryStore(_duckDb);
        var counts = await store.LoadEdgeTriggerWatermarksAsync();
        var failedJobs = await store.LoadFailedJobWatermarksAsync();

        Assert.Contains(counts, c => c.ServerId == 1 && c.MetricName == "Deadlocks" && c.Watermark == 3);
        Assert.Contains(failedJobs, f => f.ServerId == 1 && f.Watermark.FailureEnd == T2);
    }

    [Fact]
    public async Task BothMarkersOnDisk_MeansTheResetNeverStarted_TheRestoreIsDiscardedAndTheExportMarkerStays()
    {
        await _duckDb.InitializeAsync();

        const string preserveName = "pm_preserve_x";
        var preserveDir = Path.Combine(_archiveDir, preserveName);
        Directory.CreateDirectory(preserveDir);
        var parquet = Path.Combine(preserveDir, "config_mute_rules.parquet");
        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"COPY (SELECT 'm1' AS id, true AS enabled, {Ts(T1)} AS created_at_utc, 'stale' AS reason) TO '{DuckDbInitializer.EscapeSqlPath(parquet)}' (FORMAT PARQUET)";
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
        Assert.True(File.Exists(parquet));

        var exportMarker = Path.Combine(_archiveDir, PreservedTableRestore.ResetExportMarkerFileName);
        File.WriteAllText(exportMarker, "20260501_1000_deadlocks.parquet" + Environment.NewLine);
        var restoreMarker = Path.Combine(_archiveDir, RestoreMarkerName);
        File.WriteAllText(restoreMarker, preserveName + Environment.NewLine + "config_mute_rules" + Environment.NewLine);

        await _duckDb.InitializeAsync();

        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM config_mute_rules"));
        Assert.False(File.Exists(restoreMarker), "the restore marker is discarded");
        Assert.False(Directory.Exists(preserveDir), "the preserve directory is discarded");
        Assert.True(File.Exists(exportMarker), "the export marker is left for the first archival run");
    }

    private async Task WriteRestoreMarkerWithParquetCopiesAsync(string preserveName)
    {
        var preserveDir = Path.Combine(_archiveDir, preserveName);
        Directory.CreateDirectory(preserveDir);
        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var table in PreservedTables)
            {
                var parquet = Path.Combine(preserveDir, table + ".parquet");
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $"COPY (SELECT * FROM {table}) TO '{DuckDbInitializer.EscapeSqlPath(parquet)}' (FORMAT PARQUET)";
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        File.WriteAllLines(Path.Combine(_archiveDir, RestoreMarkerName), [preserveName, .. PreservedTables]);
    }

    [Fact]
    public async Task UpgradeToV101_DropsTheOldUsageSums_AndKeepsAPreservedTable()
    {
        await SeedAsync(
            "INSERT INTO server_tags (id, name, parent_id, sort_order, colour) VALUES (7, 'Prod', NULL, 3, '#ff0000')",
            "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, 'object_usage_day_sums', 'asked', 'x', now()::TIMESTAMP), (1, 'default_trace_events', 'last_file', 'log_42.trc', now()::TIMESTAMP)",
            "CREATE TABLE object_usage_day_catalog AS SELECT 1 AS server_id, DATE '2026-05-01' AS day",
            "CREATE TABLE object_usage_day_statements AS SELECT 1 AS server_id, DATE '2026-05-01' AS day",
            "CREATE TABLE object_usage_day_modules AS SELECT 1 AS server_id, DATE '2026-05-01' AS day",
            "CREATE TABLE object_usage_day_texts AS SELECT 1 AS server_id, DATE '2026-05-01' AS day",
            "CREATE TABLE object_usage_text_dim AS SELECT 7 AS text_hash, 'SELECT 1' AS query_text",
            "DELETE FROM schema_version",
            "INSERT INTO schema_version (version) VALUES (100)");

        await _duckDb.InitializeAsync();

        Assert.Equal(101, await CountAsync("SELECT MAX(version) FROM schema_version"));
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM duckdb_tables() WHERE table_name LIKE 'object_usage_day_%' OR table_name = 'object_usage_text_dim'"));
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM collector_state WHERE collector_name = 'object_usage_day_sums'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM collector_state WHERE collector_name = 'default_trace_events'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tags"));
    }

    [Fact]
    public async Task RestoreMarkerThatListsADroppedTable_RestoresTheOthersAndCleansUp()
    {
        await SeedAsync("INSERT INTO server_tags (id, name, parent_id, sort_order, colour) VALUES (7, 'Prod', NULL, 3, '#ff0000')");
        const string preserveName = "pm_preserve_old";
        var preserveDir = Path.Combine(_archiveDir, preserveName);
        Directory.CreateDirectory(preserveDir);
        string Copy(string table) => DuckDbInitializer.EscapeSqlPath(Path.Combine(preserveDir, table + ".parquet"));
        await ExecAsync(
            $"COPY (SELECT 1 AS server_id, DATE '2026-05-01' AS day) TO '{Copy("object_usage_day_catalog")}' (FORMAT PARQUET)",
            $"COPY (SELECT * FROM server_tags) TO '{Copy("server_tags")}' (FORMAT PARQUET)",
            "DELETE FROM server_tags");
        File.WriteAllLines(Path.Combine(_archiveDir, RestoreMarkerName), [preserveName, "object_usage_day_catalog", "server_tags"]);

        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tags"));
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    [Fact]
    public async Task WritesBetweenTheResetsTwoLocks_SurviveTheReset()
    {
        await SeedAsync(
            $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, reason) VALUES ('M1', true, {Ts(T1)}, 'doomed')",
            $"INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at) VALUES (1, 'Deadlocks', 5, NULL, {Ts(T3)})");

        ArchiveService.BetweenPreserveCopyAndResetForTests = async () =>
        {
            using var writeLock = _duckDb.AcquireWriteLock();
            using var connection = new DuckDBConnection($"Data Source={_dbPath}");
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var sql in new[]
            {
                "DELETE FROM config_mute_rules WHERE id = 'M1'",
                "UPDATE config_edge_trigger_watermarks SET watermark = 9 WHERE server_id = 1 AND metric_name = 'Deadlocks'"
            })
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        };

        await ResetAsync();

        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM config_mute_rules WHERE id = 'M1'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_edge_trigger_watermarks WHERE metric_name = 'Deadlocks' AND watermark = 9"));
    }

    [Fact]
    public async Task OrphanPreserveDirectoryWithNoRestoreMarker_IsSweptAtInitialize()
    {
        await _duckDb.InitializeAsync();
        var orphan = Path.Combine(_archiveDir, "pm_preserve_orphan");
        Directory.CreateDirectory(orphan);
        File.WriteAllText(Path.Combine(orphan, "config_mute_rules.parquet"), "not read");

        await _duckDb.InitializeAsync();

        Assert.False(Directory.Exists(orphan), "a preserve directory no marker names is removed");
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM config_mute_rules"));
    }

    /// <summary>
    /// A hand-written marker has no identity line, so it is the legacy format, which restores and keeps the
    /// files whatever the database holds. One Theory covers both seeding modes: a database that was never
    /// reset (the legacy form of the crash after the export marker was deleted and before the database
    /// was), and a database a real reset just restored whose process died before deleting the marker (C5).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RestoreMarkerWithTheDatabaseAlreadyFull_InsertsNothingAndCleansUp(bool afterRealReset)
    {
        await SeedAllPreservedTablesAsync();
        if (afterRealReset)
        {
            var last = ArchiveService.PreservedConfigTables[^1];
            await ResetKilledAsync(s => ArchiveService.AfterPreservedTableRestoredForTests =
                table => { if (table == last) throw new ArchiveService.SimulatedKillException(); });
            ArchiveService.AfterPreservedTableRestoredForTests = null;
            Assert.True(File.Exists(Path.Combine(_archiveDir, RestoreMarkerName)), "the kill left the restore marker");
        }
        else
        {
            await WriteRestoreMarkerWithParquetCopiesAsync("pm_preserve_x");
        }

        await _duckDb.InitializeAsync();

        await AssertAllPreservedRowsBackAsync();
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    // ---- The reset's C2 point, the store identity, an unreadable or pending marker, and tags ------

    private const string PendingMarkerName = PreservedTableRestore.RestoreMarkerFileName;

    private async Task ExecAsync(params string[] statements)
    {
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    private async Task<string> ScalarTextAsync(string sql)
    {
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToString(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken)) ?? "";
    }

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => Entries.Add((logLevel, formatter(state, exception)));
    }

    [Fact]
    public async Task KillBetweenExportMarkerDeleteAndDatabaseReset_DoesNotDoubleCount()
    {
        await SeedAllPreservedTablesAsync();
        await ExecAsync(Deadlock(1, 1, T1), Deadlock(2, 1, T2), Deadlock(3, 1, T3), Deadlock(4, 2, T4));

        await ResetKilledAsync(s => ArchiveService.BeforeDatabaseFileResetForTests = () => throw new ArchiveService.SimulatedKillException());
        ArchiveService.BeforeDatabaseFileResetForTests = null;
        await _duckDb.InitializeAsync();

        Assert.Equal(4, await CountAsync("SELECT COUNT(*) FROM v_deadlocks"));
        Assert.Equal(4, await CountAsync("SELECT COUNT(*) FROM deadlocks"));
        Assert.Empty(Directory.GetFiles(_archiveDir, "*deadlocks*.parquet"));
        await AssertAllPreservedRowsBackAsync();
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    /* Guards the other branch of the same decision: with the database files already deleted, the exported files are
       the only copy, so they stay and the next start restores from them. Passes on the base too. */
    [Fact]
    public async Task KillAfterDatabaseFilesDeleted_RestoresAndKeepsTheFiles()
    {
        await SeedAllPreservedTablesAsync();
        await ExecAsync(Deadlock(1, 1, T1), Deadlock(2, 1, T2), Deadlock(3, 1, T3), Deadlock(4, 2, T4));

        DuckDbInitializer.AfterDatabaseFilesDeletedForTests = () => throw new ArchiveService.SimulatedKillException();
        await ResetKilledAsync(_ => { });
        DuckDbInitializer.AfterDatabaseFilesDeletedForTests = null;
        await _duckDb.InitializeAsync();

        Assert.Equal(4, await CountAsync("SELECT COUNT(*) FROM v_deadlocks"));
        Assert.NotEmpty(Directory.GetFiles(_archiveDir, "*deadlocks*.parquet"));
        await AssertAllPreservedRowsBackAsync();
        AssertNoRestoreMarkerOrPreserveDirectory();
    }

    /* Fails on the base because store_identity does not exist yet (the read throws). */
    [Fact]
    public async Task StoreIdentity_ChangesAcrossAReset()
    {
        await _duckDb.InitializeAsync();
        var before = await ScalarTextAsync("SELECT id FROM store_identity");

        await ResetAsync();
        var after = await ScalarTextAsync("SELECT id FROM store_identity");

        Assert.False(string.IsNullOrEmpty(before));
        Assert.False(string.IsNullOrEmpty(after));
        Assert.NotEqual(before, after);
    }

    private string WriteStrandedPreserveDirectory(string preserveName)
    {
        var dir = Path.Combine(_archiveDir, preserveName);
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, "config_mute_rules.parquet"), "the only copy");
        return dir;
    }

    [Theory]
    [InlineData("", "is unreadable")]
    [InlineData("../evil", "which is not a preserve directory")]
    public async Task UnreadableRestoreMarker_KeepsTheCopy_AndLogsAnError(string markerContent, string expectedMessage)
    {
        var dir = WriteStrandedPreserveDirectory("pm_preserve_x");
        var marker = Path.Combine(_archiveDir, PendingMarkerName);
        File.WriteAllText(marker, markerContent);
        var log = new CapturingLogger<DuckDbInitializer>();

        using (var initializer = new DuckDbInitializer(_dbPath, log))
        {
            await initializer.InitializeAsync();
        }

        Assert.True(Directory.Exists(dir), "an unreadable marker must not make startup delete the preserved copy");
        Assert.True(File.Exists(Path.Combine(dir, "config_mute_rules.parquet")));
        Assert.True(File.Exists(marker), "the marker stays so the problem is not silent");
        Assert.Contains(log.Entries, e => e.Level >= LogLevel.Error && e.Message.Contains(expectedMessage, StringComparison.Ordinal));
    }

    [Fact]
    public async Task PendingRestoreMarker_DefersTheNextReset_AndTheCopySurvives()
    {
        await SeedAllPreservedTablesAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == "config_mute_rules") throw new InvalidOperationException("restore failed");
        };
        await ResetAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = null;

        var marker = Path.Combine(_archiveDir, PendingMarkerName);
        Assert.True(File.Exists(marker), "the failed restore left the marker");
        var markerText = File.ReadAllText(marker);
        var directories = Directory.GetDirectories(_archiveDir, "pm_preserve_*");
        Assert.Single(directories);

        /* Written after the first reset, so a second reset that runs would export and clear it. */
        await ExecAsync(Deadlock(9, 1, T1));
        await ResetAsync();

        Assert.True(File.Exists(marker), "the pending marker is still there");
        Assert.Equal(markerText, File.ReadAllText(marker));
        Assert.Equal(directories, Directory.GetDirectories(_archiveDir, "pm_preserve_*"));
        Assert.True(File.Exists(Path.Combine(directories[0], "config_mute_rules.parquet")), "the preserved copy survives");
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM deadlocks WHERE deadlock_id = 9"));
    }

    [Fact]
    public async Task RestoreMarkerListingAMissingParquet_IsAFailure_AndKeepsTheMarker()
    {
        await _duckDb.InitializeAsync();
        var dir = Path.Combine(_archiveDir, "pm_preserve_x");
        Directory.CreateDirectory(dir);
        var marker = Path.Combine(_archiveDir, PendingMarkerName);
        File.WriteAllLines(marker, ["pm_preserve_x", "config_mute_rules"]);

        await _duckDb.InitializeAsync();

        Assert.True(File.Exists(marker), "a listed table with no parquet is a failed restore, so the marker stays");
        Assert.True(Directory.Exists(dir), "and so does the directory");
    }

    [Fact]
    public async Task FailedTagRestore_RefusesTagWrites_ThenRestartRestoresTheRightMeaning()
    {
        await SeedAsync(
            "INSERT INTO server_tags (id, name, parent_id, sort_order, colour) VALUES (1, 'Prod', NULL, 3, '#ff0000')",
            "INSERT INTO server_tag_map (server_id, tag_id) VALUES (1, 1)");
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == "server_tags") throw new InvalidOperationException("restore failed");
        };
        await ResetAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = null;
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM server_tags"));

        var data = new LocalDataService(_duckDb);
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.CreateServerTagAsync("Mine", null));
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.RenameServerTagAsync(1, "Mine"));
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.AssignServerTagAsync([2], 1));
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.UnassignServerTagAsync([1], 1));
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.ClearServerTagsForServerAsync(1));

        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tags WHERE id = 1 AND name = 'Prod'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tag_map WHERE server_id = 1 AND tag_id = 1"));

        var id = await data.CreateServerTagAsync("Mine", null);
        Assert.NotEqual(1, id);
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM server_tags WHERE id = {id} AND name = 'Mine'"));
        Assert.Equal(0, await CountAsync($"SELECT COUNT(*) FROM server_tag_map WHERE tag_id = {id}"));
    }

    [Fact]
    public async Task FailedTagMapRestore_RefusesTagDelete()
    {
        await SeedAsync(
            "INSERT INTO server_tags (id, name, parent_id, sort_order, colour) VALUES (1, 'Prod', NULL, 3, '#ff0000')",
            "INSERT INTO server_tag_map (server_id, tag_id) VALUES (1, 1)");
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == "server_tag_map") throw new InvalidOperationException("restore failed");
        };
        await ResetAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = null;

        var data = new LocalDataService(_duckDb);
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.DeleteServerTagAsync(1));

        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tags WHERE id = 1 AND name = 'Prod'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM server_tag_map WHERE server_id = 1 AND tag_id = 1"));
    }

    [Fact]
    public async Task FailedMuteRuleRestore_RefusesMuteRuleDelete_ThenRestartKeepsTheRule()
    {
        await SeedAsync(
            $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, reason, metric_name) VALUES ('m1', true, {Ts(T1)}, 'first', 'High CPU')");
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == "config_mute_rules") throw new InvalidOperationException("restore failed");
        };
        await ResetAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = null;
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM config_mute_rules"));

        var markerPath = Path.Combine(_archiveDir, PendingMarkerName);
        var ex = await Assert.ThrowsAsync<PendingRestoreException>(() => new DuckDbMuteRuleStore(_duckDb).DeleteAsync("m1"));
        Assert.Contains(markerPath, ex.Message);

        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_mute_rules WHERE id = 'm1' AND enabled AND reason = 'first'"));
    }

    /* Another table's failed restore keeps the marker, and the marker lists every preserved table. So analysis_muted is back in
       the live store, and a delete there is undone by the next start. */
    [Fact]
    public async Task PendingRestore_RefusesTheUnmuteToolLikeTheMuteTool_ThenRestartLetsItThrough()
    {
        await SeedAsync(
            $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, reason, metric_name) VALUES ('m1', true, {Ts(T1)}, 'first', 'High CPU')",
            "INSERT INTO analysis_muted (mute_id, story_path_hash, story_path, reason) VALUES (41, 'hash41', 'a>b>c', 'noise')");
        await ResetWithFailedRestoreAsync("config_mute_rules");
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM analysis_muted WHERE story_path_hash = 'hash41'"));

        var service = new AnalysisService(_duckDb);
        var servers = new ServerManager(Directory.CreateDirectory(Path.Combine(_tempDir, "config")).FullName);
        using var unmute = JsonDocument.Parse(await McpAnalysisTools.UnmuteAnalysisFinding(service, servers, "hash41"));
        using var mute = JsonDocument.Parse(await McpAnalysisTools.MuteAnalysisFinding(service, servers, "hash42"));

        Assert.Equal("unavailable", unmute.RootElement.GetProperty("status").GetString());
        Assert.Equal("unavailable", mute.RootElement.GetProperty("status").GetString());
        var why = unmute.RootElement.GetProperty("message").GetString();
        Assert.Contains(Path.Combine(_archiveDir, PendingMarkerName), why);
        Assert.Equal(mute.RootElement.GetProperty("message").GetString(), why);
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM analysis_muted WHERE story_path_hash = 'hash41'"));

        await _duckDb.InitializeAsync();
        using var later = JsonDocument.Parse(await McpAnalysisTools.UnmuteAnalysisFinding(service, servers, "hash41"));
        Assert.Equal("unmuted", later.RootElement.GetProperty("status").GetString());

        await _duckDb.InitializeAsync();
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM analysis_muted"));
    }

    [Fact]
    public async Task FailedNoteRestore_RefusesANoteDecision_ThenRestartKeepsTheNotePending()
    {
        await SeedAsync(
            $"INSERT INTO investigation_notes (note_id, note_text, author, state, created_at, expires_at) VALUES (1, 'n', 'agent:a', 'pending', {Ts(T1)}, {Ts(T1.AddYears(100))})");
        await ResetWithFailedRestoreAsync("investigation_notes");

        var store = new DuckDbInvestigationStore(_duckDb);
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.ApproveNoteAsync(1, "person:tester", TestContext.Current.CancellationToken));
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.RejectNoteAsync(1, "person:tester", TestContext.Current.CancellationToken));

        await _duckDb.InitializeAsync();
        Assert.True(await store.ApproveNoteAsync(1, "person:tester", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task FailedExpectedStateRestore_KeepsASavedOverrideOverTheSweepsSeed_AndRefusesAReset()
    {
        await SeedAsync(
            $"INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at) VALUES (1, 'Parked', 'IGNORE', true, {Ts(T1)})",
            $"INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at) VALUES (1, 'Auto', 'OFFLINE', false, {Ts(T1)})",
            $"INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at) VALUES (1, 'Chosen', 'OFFLINE', true, {Ts(T1)})");
        await ResetWithFailedRestoreAsync("config_database_state_expected");

        var snapshot = Ts(DateTime.UtcNow);
        string State(int id, string name) =>
            "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) "
            + $"VALUES ({id}, {snapshot}, 1, 'srv', '{name}', {id}, 'ONLINE', false)";
        await ExecAsync(State(1, "Parked"), State(2, "Auto"), State(3, "Chosen"));
        var data = new LocalDataService(_duckDb);
        await data.GetDatabaseStateDeviationsAsync(1);
        Assert.Equal(3, await CountAsync("SELECT COUNT(*) FROM config_database_state_expected WHERE NOT is_user_override AND expected_state = 'ONLINE'"));
        await data.SetDatabaseStateExpectedAsync(1, "Chosen", "STANDBY");
        await Assert.ThrowsAsync<PendingRestoreException>(() => data.ResetDatabaseStateExpectedToCurrentAsync(1, "Parked"));

        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_database_state_expected WHERE database_name = 'Parked' AND is_user_override AND expected_state = 'IGNORE'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_database_state_expected WHERE database_name = 'Auto' AND NOT is_user_override AND expected_state = 'ONLINE'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM config_database_state_expected WHERE database_name = 'Chosen' AND is_user_override AND expected_state = 'STANDBY'"));
    }

    private const string ClaimedRequest = "aaaaaaaa-2222-3333-4444-555555555555";

    private static readonly string ClaimedRequestSeed =
        "INSERT INTO investigation_requests (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, state, opened_at, expires_at, claimed_by, claim_id, claimed_at, lease_until, claim_count) "
        + $"VALUES ('{ClaimedRequest}', 1, 7, 'srv-7', 'blocking', 'Blocking', {Ts(DateTime.UtcNow)}, {Ts(DateTime.UtcNow)}, {Ts(DateTime.UtcNow)}, 'claimed', {Ts(DateTime.UtcNow)}, {Ts(DateTime.UtcNow.AddHours(4))}, 'agent-a', '{ClaimedRequest}', {Ts(DateTime.UtcNow)}, {Ts(DateTime.UtcNow.AddHours(1))}, 1)";

    [Theory]
    [InlineData("investigation_reports", null)]
    [InlineData("investigation_notes", "new")]
    public async Task FailedInvestigationRestore_RefusesASubmit_ThenRestartRestoresTheSavedRows(string failed, string? note)
    {
        await SeedAsync([.. InvestigationSeed, ClaimedRequestSeed]);
        await ResetWithFailedRestoreAsync(failed);
        Assert.Equal(0, await CountAsync($"SELECT COUNT(*) FROM {failed}"));

        var store = new DuckDbInvestigationStore(_duckDb);
        async Task<JsonElement> SubmitAsync()
        {
            using var answer = JsonDocument.Parse(await McpInvestigationTools.SubmitAsync(store, ClaimedRequest, ClaimedRequest, 1, "real", "a new chain",
                "[{\"tool\":\"get_blocking\",\"arguments\":{},\"key_numbers\":\"412 s\",\"basis\":\"verified\"}]", "summary", note, null,
                TestContext.Current.CancellationToken));
            return answer.RootElement.Clone();
        }

        var first = await SubmitAsync();
        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_reports WHERE report_id = 1 AND request_id = '{Request}'"));
        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM investigation_notes WHERE note_id = 1 AND note_text = 'the nightly ETL holds this lock'"));
        Assert.Equal("unavailable", first.GetProperty("status").GetString());
        var message = first.GetProperty("message").GetString();
        Assert.Contains(Path.Combine(_archiveDir, PendingMarkerName), message);
        Assert.Contains("The report was not stored. Keep it and submit it again after Lite restarts.", message);

        Assert.Equal("reported", (await SubmitAsync()).GetProperty("status").GetString());
        Assert.Equal(2, await CountAsync("SELECT COUNT(*) FROM investigation_reports"));
    }

    [Fact]
    public async Task FailedCorrectionRestore_RefusesACorrection_ThenRestartRestoresTheSavedOne()
    {
        await SeedAsync(InvestigationSeed);
        await ResetWithFailedRestoreAsync("investigation_report_corrections");

        var store = new DuckDbInvestigationStore(_duckDb);
        async Task<string?> CorrectAsync()
        {
            using var answer = JsonDocument.Parse(await McpInvestigationTools.CorrectReportAsync(store, Request, Request, "a second look", TestContext.Current.CancellationToken));
            return answer.RootElement.GetProperty("status").GetString();
        }

        var first = await CorrectAsync();
        await _duckDb.InitializeAsync();

        Assert.Equal(1, await CountAsync("SELECT COUNT(*) FROM investigation_report_corrections WHERE correction_id = 1 AND text = 'the chain was the nightly job'"));
        Assert.Equal("unavailable", first);
        Assert.Equal("corrected", await CorrectAsync());
        Assert.Equal(2, await CountAsync("SELECT COUNT(*) FROM investigation_report_corrections"));
    }

    [Fact]
    public async Task FailedJournalRestore_RefusesEveryJournaledWrite_ThenRestartRestoresTheSavedJournal()
    {
        await SeedAsync([.. InvestigationSeed, ClaimedRequestSeed]);
        await ResetWithFailedRestoreAsync("investigation_journal");

        var ct = TestContext.Current.CancellationToken;
        var store = new DuckDbInvestigationStore(_duckDb);
        var id = Guid.Parse(ClaimedRequest);
        var alert = new InvestigationAlert(1, 7, "srv-7", "jobs", "Failed Job", DateTime.UtcNow, ["7:Job"], null, 20, 100, LeaseMinutes: 15, ExpiryMinutes: 240);
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.OpenOrJoinAsync(alert, ct));
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.ClaimAsync(id, "agent-b", ct));
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.RecordRecurringSkipAsync(alert, ct));
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.RecordRefusalAsync(id, "agent-b", "claim", "unsupported_format", null, ct));
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.SweepAsync(ct));
        await Assert.ThrowsAsync<PendingRestoreException>(() => store.RecordEvidenceAsync(id, 7, [new LiteEvidenceWrite("blocking", "ready", "{}")], null, true, ct));
        using (var claim = JsonDocument.Parse(await McpInvestigationTools.ClaimInvestigationRequest(store, null!, ClaimedRequest, "agent-b", cancellationToken: ct)))
            Assert.Equal("unavailable", claim.RootElement.GetProperty("status").GetString());
        Assert.Equal(0, await CountAsync("SELECT COUNT(*) FROM investigation_journal"));

        await _duckDb.InitializeAsync();
        Assert.Equal(1, await CountAsync($"SELECT COUNT(*) FROM investigation_journal WHERE journal_id = 1 AND once_key = 'claimed:{Request}'"));
        Assert.Equal(InvestigationOpenOutcome.Opened, (await store.OpenOrJoinAsync(alert, ct)).Outcome);
    }

    private async Task ResetWithFailedRestoreAsync(string table)
    {
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == table) throw new InvalidOperationException("restore failed");
        };
        await ResetAsync();
        ArchiveService.BeforePreservedTableRestoreForTests = null;
    }
}
