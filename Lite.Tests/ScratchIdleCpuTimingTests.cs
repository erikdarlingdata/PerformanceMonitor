using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/* Scratch timing for #10946, deleted before the gate run. Output goes to a file the run command prints. */
[Collection("CollectionResetGate")]
public sealed class ScratchIdleCpuTimingTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteIdle_" + Guid.NewGuid().ToString("N")[..8]);

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, recursive: true); } catch { }
    }

    [Fact]
    public async Task Timings()
    {
        var ct = TestContext.Current.CancellationToken;
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        var dbPath = Path.Combine(_tempDir, "test.duckdb");
        using var initializer = new DuckDbInitializer(dbPath);
        await initializer.InitializeFromTemplateAsync();
        const int server = 1;
        const int archivedDays = 14, hotHours = 48;
        var total = archivedDays + hotHours / 24;
        var now = DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss");
        using (var c = new DuckDBConnection($"Data Source={dbPath}"))
        {
            await c.OpenAsync(ct);
            using var cmd = c.CreateCommand();
            cmd.CommandText = $@"
CREATE TEMP TABLE m AS SELECT s, TIMESTAMP '{now}' - (s * INTERVAL 1 MINUTE) AS t FROM range({total * 1440}) a(s);
INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT s, t, {server}, 'SRV', t, 20 + s % 30, 2 FROM m;
INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
SELECT s, t, {server}, 'SRV', 65536, 10000, 50000, 40000, 30000 FROM m;
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
SELECT s * 20 + c, {server}, 'SRV', 'collector_' || c, t, 'SUCCESS' FROM (SELECT * FROM m WHERE s % 5 = 0), range(20) b(c);
INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, database_name, wait_time_ms, blocked_spid, blocking_spid, blocked_process_report_xml)
SELECT s, t, t, {server}, 'SRV', 'Db', 1000, 100 + s % 500, 50, '<blocked-process-report>' || repeat('<process id=""p"" x=""y""/>', 500) || s::VARCHAR || '</blocked-process-report>' FROM m WHERE s % 10 = 0;
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml)
SELECT s, t, {server}, 'SRV', t, '<deadlock>' || repeat('<process id=""p"" x=""y""/>', 800) || s::VARCHAR || '</deadlock>' FROM m WHERE s % 30 = 0;
INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, total_elapsed_time_ms, program_name)
SELECT s * 30 + q, t, {server}, 'SRV', 60 + q, 'Db', 'SELECT ' || repeat('x', 300), 'running', 0, 100, 300, 'App' FROM m, range(30) b(q);";
            await cmd.ExecuteNonQueryAsync(ct);
        }

        var archive = new ArchiveService(initializer, Path.Combine(_tempDir, "archive"));
        archive.TimestampForTests = DateTime.UtcNow.AddMinutes(1).ToString("yyyyMMdd_HHmm");
        await archive.ArchiveOldDataAsync(hotDataHours: hotHours);
        await initializer.CreateArchiveViewsAsync();

        var report = new StringBuilder();
        var data = new LocalDataService(initializer);
        async Task Time(string label, Func<Task> run)
        {
            var ms = new List<string>();
            for (var i = 0; i < 3; i++)
            {
                var sw = Stopwatch.StartNew();
                await run();
                ms.Add(sw.Elapsed.TotalMilliseconds.ToString("F1"));
            }
            report.AppendLine($"TIMING {label,-44} {string.Join(" ", ms)} ms");
        }

        await Time("GetServerSummaryAsync (whole card)", () => data.GetServerSummaryAsync(server, "SRV", null));

        var h1 = DateTime.UtcNow.AddHours(-1);
        async Task Raw(string label, string sql, params object[] ps)
        {
            await Time(label, async () =>
            {
                using var readLock = initializer.AcquireReadLock();
                using var c = initializer.CreateConnection();
                await c.OpenAsync(ct);
                using var cmd = c.CreateCommand();
                cmd.CommandText = sql;
                foreach (var p in ps) cmd.Parameters.Add(new DuckDBParameter { Value = p });
                await cmd.ExecuteScalarAsync(ct);
            });
        }

        string Dl(string rel) => $@"SELECT COUNT(DISTINCT (server_id, deadlock_time, hash(deadlock_graph_xml),
 CASE WHEN deadlock_graph_xml IS NULL OR deadlock_graph_xml='' OR deadlock_time IS NULL THEN deadlock_id END,
 CASE WHEN deadlock_graph_xml IS NULL OR deadlock_graph_xml='' OR deadlock_time IS NULL THEN collection_time END)) FROM {rel} AS dl WHERE server_id=$1 AND deadlock_time >= $2";
        await Raw("deadlock count over v_deadlocks", Dl("v_deadlocks"), server, h1);
        await Raw("deadlock count over hot table", Dl("deadlocks"), server, h1);

        string Bpr(string rel) => $@"SELECT COUNT(*) FROM (SELECT v.* FROM {rel} AS v JOIN (SELECT k0,k1,k2, MIN(ct) AS first_ct FROM
 (SELECT server_id AS k0, event_time AS k1, hash(blocked_process_report_xml) AS k2, collection_time AS ct FROM {rel} WHERE (server_id = $1 AND event_time >= $2)) GROUP BY k0,k1,k2) AS g
 ON v.server_id IS NOT DISTINCT FROM g.k0 AND v.event_time IS NOT DISTINCT FROM g.k1 AND hash(v.blocked_process_report_xml) IS NOT DISTINCT FROM g.k2
 AND v.collection_time = g.first_ct WHERE (v.server_id = $1 AND v.event_time >= $2))";
        await Raw("blocking BPR read over v_ view", Bpr("v_blocked_process_reports"), server, h1);
        await Raw("blocking BPR read over hot table", Bpr("blocked_process_reports"), server, h1);

        var floor = DateTime.UtcNow.AddMinutes(-90);
        var reader = new PileupSnapshotReader(initializer);
        await Time("pileup ReadWindowAsync (product, 90 min)", () => reader.ReadWindowAsync(server, floor, ct));
        string Ps(string rel) => $@"SELECT collection_time, session_id, query_hash, left(query_text,1500), database_name, status FROM {rel}
WHERE server_id=$1 AND collection_time >= $2 AND session_id > 50 AND COALESCE(is_cdc_capture, FALSE)=FALSE ORDER BY collection_time DESC LIMIT 5001";
        await Raw("pileup window over v_query_snapshots", Ps("v_query_snapshots"), server, floor);
        await Raw("pileup window over hot table", Ps("query_snapshots"), server, floor);

        File.WriteAllText("idle10946.txt", report.ToString());
    }
}
