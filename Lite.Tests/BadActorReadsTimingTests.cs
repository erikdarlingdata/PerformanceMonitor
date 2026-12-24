using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: times the shapes of the two per-bad-actor reads of the drill-down (the detail read and the plan handle lookup) over a seeded
/// store: PM_BA_DAYS (ten) daily archive files, then a hot table, many hashes. Every shape must answer each finding exactly what the per-hash reads do.
/// It asserts no time, and runs only when PM_TIMING_HARNESS=1.
/// </summary>
[Collection("timing")]
public sealed class BadActorReadsTimingTests : IDisposable
{
    private const int ServerId = -112_463;
    private const string ServerName = "bad-actor-timing";

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public BadActorReadsTimingTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static int Env(string name, int fallback) => int.TryParse(Environment.GetEnvironmentVariable(name), out var v) ? v : fallback;

    private static readonly DateTime End = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified);

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>Ten days of 15 minute collections, rowsPerCollection hashes each. Hash q runs in Db(q%5), and every 50th from 7 also in the next database.
    /// Hashes with q%101 = 5 have no handle inside the last 7 days but an older one. Every day but the last is a daily archive file, the last is hot.</summary>
    private async Task SeedAsync(int rowsPerCollection)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var days = Env("PM_BA_DAYS", 10);
        var start = End.Date.AddDays(-(days - 1));
        var t0 = start.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var windowStart = End.AddHours(-168).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var endText = End.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var collections = days * 96;
        await ExecAsync($@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
    statement_start_offset, statement_end_offset, creation_time, max_dop, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
    delta_spills, query_text)
SELECT -2000000000 - (c * 100000 + q * 2 + k), t + to_seconds(k), {ServerId}, '{ServerName}', 'Db' || ((q + k) % 5), 'h' || q, 'p' || q || '_' || (c / 40),
       CASE WHEN q % 101 = 5 AND t >= TIMESTAMP '{windowStart}' THEN NULL ELSE '0xH' || q || '_' || (c / 7) END, 10 + q % 7, 200 + q % 9, t - to_days(30), 1 + (c % 3),
       10 + (q % 5), (1000 + ((c * 31 + q * 17) % 90000)) * (1 + k), 2000 + ((c * 7 + q) % 5000), 100 + ((c + q) % 10000), 0,
       'SELECT * FROM dbo.Table' || q || ' WHERE Id = @p AND Name LIKE ''%x%'' /* ' || repeat('padding text ', 12) || ' */'
FROM (SELECT c, q, k, TIMESTAMP '{t0}' + to_minutes(c * 15) AS t
      FROM range(0, {collections}) AS cc(c) CROSS JOIN range(0, {rowsPerCollection}) AS qq(q) CROSS JOIN range(0, 2) AS kk(k)
      WHERE (k = 0 OR q % 50 = 7)) AS s
WHERE t <= TIMESTAMP '{endText}'");

        /* The daily files, named for their UTC day as the archive pass names them, then the rows leave the hot table. */
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            for (var d = 0; d < days - 1; d++)
            {
                var day = start.AddDays(d);
                var path = Path.Combine(_archiveDir, day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_stats.parquet").Replace("\\", "/");
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $"COPY (SELECT * FROM query_stats WHERE collection_time >= TIMESTAMP '{day:yyyy-MM-dd}' AND collection_time < TIMESTAMP '{day.AddDays(1):yyyy-MM-dd}') TO '{path}' ({ParquetCompaction.ArchiveCopyOptions})";
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        await ExecAsync($"DELETE FROM query_stats WHERE collection_time < TIMESTAMP '{End.Date:yyyy-MM-dd}'");
        await _duckDb.CreateArchiveViewsAsync();
    }

    private sealed record Finding(string Hash, string Database);

    private string ArchiveOnly() => "(SELECT * FROM read_parquet(" + DuckDbInitializer.ParquetSourceSql(_duckDb.ArchiveParquetGlobs("query_stats")) + ", union_by_name=true))";

    private string CutSource(DateTime windowStart)
    {
        var files = _duckDb.ArchiveFilesFrom("query_stats", windowStart);
        var hot = LiteTextDimensions.HotSource("query_stats");
        return files.Count == 0
            ? hot
            : $"(SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList())}, union_by_name=true))";
    }

    private static DuckDBParameter P(object v) => new() { Value = v };

    private async Task<T> WithConnectionAsync<T>(Func<DuckDBConnection, Task<T>> run)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return await run(connection);
    }

    /* ---- The reads, each over a source name (the view, the hot table, the archive alone, or the cut source). ---- */

    private async Task<string> OneDetailAsync(DuckDBConnection c, string source, Finding f, DateTime start)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = DrillDownSql.BadActorDetail.Replace("v_query_stats", source, StringComparison.Ordinal);
        cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(start)); cmd.Parameters.Add(P(End)); cmd.Parameters.Add(P(f.Hash)); cmd.Parameters.Add(P(f.Database));
        using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        if (!await r.ReadAsync(TestContext.Current.CancellationToken)) return "none";
        var row = BadActorBatchRows.DetailColumns(r);
        return Describe(row);
    }

    private static string Describe(object?[] row) => string.Join("|", row.Select(v => v switch
    {
        null => "~",
        double d => Math.Round(d, 6).ToString("R", CultureInfo.InvariantCulture),
        DateTime t => t.ToString("o", CultureInfo.InvariantCulture),
        _ => Convert.ToString(v, CultureInfo.InvariantCulture),
    }));

    private async Task<string> OneHandleAsync(DuckDBConnection c, string source, Finding f, DateTime start, bool windowed)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = $@"
SELECT plan_handle, statement_start_offset, statement_end_offset
FROM {source}
WHERE server_id = $1 AND query_hash = $2 AND ($3 = '' OR database_name = $3)
AND   plan_handle IS NOT NULL AND plan_handle != ''
{(windowed ? "AND   collection_time >= $4" : "")}
ORDER BY collection_time DESC, database_name NULLS FIRST, plan_handle, statement_start_offset NULLS LAST
LIMIT 1";
        cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(f.Hash)); cmd.Parameters.Add(P(f.Database));
        if (windowed) cmd.Parameters.Add(P(start));
        using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        if (!await r.ReadAsync(TestContext.Current.CancellationToken)) return "none";
        return $"{r.GetString(0)} {(r.IsDBNull(1) ? "~" : r.GetValue(1))} {(r.IsDBNull(2) ? "~" : r.GetValue(2))}";
    }

    private static string Describe(BatchHandle? h) => h is { } x ? $"{x.PlanHandle} {x.StartOffset?.ToString() ?? "~"} {x.EndOffset?.ToString() ?? "~"}" : "none";

    private static async Task ReadHandlesAsync(DuckDBConnection c, string sql, DateTime start, BadActorBatchRows into)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(start));
        using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await r.ReadAsync(TestContext.Current.CancellationToken)) into.Handles.Add(BadActorBatchRows.ReadHandle(r, 0));
    }

    private static async Task ReadDetailAsync(DuckDBConnection c, string sql, DateTime start, BadActorBatchRows into)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(start)); cmd.Parameters.Add(P(End));
        using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await r.ReadAsync(TestContext.Current.CancellationToken)) into.Detail.Add(BadActorBatchRows.DetailColumns(r));
    }

    private static async Task ReadFoldAsync(DuckDBConnection c, string sql, DateTime start, BadActorBatchRows into)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(start)); cmd.Parameters.Add(P(End));
        using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await r.ReadAsync(TestContext.Current.CancellationToken))
        {
            if (r.GetBoolean(18)) into.Detail.Add(BadActorBatchRows.DetailColumns(r));
            if (!r.IsDBNull(14))
                into.Handles.Add(new BatchHandle(r.IsDBNull(0) ? null : r.GetString(0), r.GetString(1), r.GetString(14),
                    r.IsDBNull(15) || r.IsDBNull(16) ? null : Convert.ToInt32(r.GetValue(15)), r.IsDBNull(15) || r.IsDBNull(16) ? null : Convert.ToInt32(r.GetValue(16)), r.GetDateTime(17)));
        }
    }

    /* ---- The shapes. Each returns what every finding would be told: its detail row and its handle. ---- */

    private delegate Task<List<string>> Shape(DuckDBConnection c, List<Finding> findings, DateTime start);

    private static List<string> Answers(List<Finding> findings, BadActorBatchRows rows) =>
        findings.Select(f => (rows.DetailFor(f.Hash, f.Database) is { } d ? Describe(d) : "none") + " || " + Describe(rows.HandleFor(f.Hash, f.Database))).ToList();

    private async Task<List<string>> PerHashAsync(DuckDBConnection c, List<Finding> findings, DateTime start)
    {
        var answers = new List<string>();
        foreach (var f in findings)
        {
            var d = await OneDetailAsync(c, "v_query_stats", f, start);
            var h = await OneHandleAsync(c, "v_query_stats", f, start, windowed: true);
            if (h == "none") h = await OneHandleAsync(c, "v_query_stats", f, start, windowed: false);
            answers.Add(d + " || " + h);
        }

        return answers;
    }

    private async Task<BadActorBatchRows> MissingHandlesAsync(DuckDBConnection c, string source, List<Finding> findings, BadActorBatchRows rows, DateTime start)
    {
        var missing = findings.Where(f => rows.HandleFor(f.Hash, f.Database) is null).Select(f => f.Hash).ToList();
        if (missing.Count > 0)
            await ReadHandlesAsync(c, BadActorBatchSql.Handles(BadActorBatchSql.HashList(missing), windowed: false).Replace(BadActorBatchSql.TableView, source, StringComparison.Ordinal), start, rows);
        return rows;
    }

    private Shape Batched(Func<DateTime, string> source) => async (c, findings, start) =>
    {
        var src = source(start);
        var hashes = BadActorBatchSql.HashList(findings.Select(f => f.Hash));
        var rows = new BadActorBatchRows();
        await ReadDetailAsync(c, BadActorBatchSql.Detail(hashes).Replace(BadActorBatchSql.TableView, src, StringComparison.Ordinal), start, rows);
        await ReadHandlesAsync(c, BadActorBatchSql.Handles(hashes, windowed: true).Replace(BadActorBatchSql.TableView, src, StringComparison.Ordinal), start, rows);
        await MissingHandlesAsync(c, src, findings, rows, start);
        return Answers(findings, rows);
    };

    private Shape Folded(Func<DateTime, string> source) => async (c, findings, start) =>
    {
        var src = source(start);
        var hashes = BadActorBatchSql.HashList(findings.Select(f => f.Hash));
        var rows = new BadActorBatchRows();
        await ReadFoldAsync(c, BadActorTwoPassTests.ReferenceStatement(hashes).Replace(BadActorBatchSql.TableView, src, StringComparison.Ordinal), start, rows);
        await MissingHandlesAsync(c, src, findings, rows, start);
        return Answers(findings, rows);
    };

    /// <summary>The batched detail read, and the handle read on the hot table first: a finding whose hot row is newer than anything the archive holds is answered there.</summary>
    private Shape HotFirstHandle() => async (c, findings, start) =>
    {
        var hashes = BadActorBatchSql.HashList(findings.Select(f => f.Hash));
        var rows = new BadActorBatchRows();
        await ReadDetailAsync(c, BadActorBatchSql.Detail(hashes), start, rows);
        var span = await _duckDb.GetArchiveSpanAsync("query_stats", "collection_time", TestContext.Current.CancellationToken);
        var hot = new BadActorBatchRows();
        await ReadHandlesAsync(c, BadActorBatchSql.Handles(hashes, windowed: true).Replace(BadActorBatchSql.TableView, LiteTextDimensions.HotSource("query_stats"), StringComparison.Ordinal), start, hot);
        var unproven = new List<Finding>();
        foreach (var f in findings)
        {
            var found = hot.HandleFor(f.Hash, f.Database);
            if (found is { } h && span is { } s && (s.Newest is not { } newest || h.CollectedAt > newest))
                rows.Handles.Add(h);
            else
                unproven.Add(f);
        }

        if (unproven.Count > 0)
            await ReadHandlesAsync(c, BadActorBatchSql.Handles(BadActorBatchSql.HashList(unproven.Select(f => f.Hash)), windowed: true), start, rows);
        await MissingHandlesAsync(c, BadActorBatchSql.TableView, findings, rows, start);
        return Answers(findings, rows);
    };

    private static double Median(List<double> xs) { var s = xs.OrderBy(x => x).ToList(); return s[s.Count / 2]; }

    [Fact]
    public async Task BadActorReads_ShapeTimings()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        await SeedAsync(Env("PM_BA_ROWS", 3000));
        var start = DateTime.SpecifyKind(End.AddHours(-168), DateTimeKind.Unspecified);
        var report = new StringBuilder();
        var hotRows = await WithConnectionAsync(async c => { using var cmd = c.CreateCommand(); cmd.CommandText = "SELECT COUNT(*) FROM query_stats"; return Convert.ToInt64(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken)); });
        var archRows = await WithConnectionAsync(async c => { using var cmd = c.CreateCommand(); cmd.CommandText = $"SELECT COUNT(*) FROM {ArchiveOnly()}"; return Convert.ToInt64(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken)); });
        var files = _duckDb.ArchiveParquetFiles("query_stats").Count;
        var cutFiles = _duckDb.ArchiveFilesFrom("query_stats", start).Count;
        report.AppendLine($"seeded: hot rows {hotRows}, archive rows {archRows}, archive files {files}, files kept by the cut {cutFiles}");

        var all = new[]
        {
            new Finding("h7", ""), new Finding("h57", "Db2"), new Finding("h106", "Db1"), new Finding("h1", "Db1"), new Finding("h2", ""),
            new Finding("h207", "Db2"), new Finding("h4", "Db4"), new Finding("h107", "Db3"),
        };
        var shapes = new (string Name, Shape Run)[]
        {
            ("1 per hash (today)", PerHashAsync),
            ("2 batched", Batched(_ => BadActorBatchSql.TableView)),
            ("3 folded handle", Folded(_ => BadActorBatchSql.TableView)),
            ("4 batched, hot first handle", HotFirstHandle()),
            ("2c batched, cut archive", Batched(CutSource)),
            ("3c folded, cut archive", Folded(CutSource)),
        };

        var runs = Env("PM_BA_RUNS", 7);
        foreach (var n in new[] { 3, 5, 8 })
        {
            var findings = all.Take(n).ToList();
            var times = shapes.ToDictionary(s => s.Name, _ => new List<double>());
            List<string>? expected = null;
            for (var run = 0; run < runs; run++)
            {
                foreach (var (name, shape) in shapes)
                {
                    var started = System.Diagnostics.Stopwatch.GetTimestamp();
                    var answers = await WithConnectionAsync(c => shape(c, findings, start));
                    times[name].Add(System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    expected ??= answers;
                    Assert.Equal(expected, answers);
                }
            }

            report.AppendLine($"-- {n} bad actors: first call, median, min-max ms (whole pass of reads, one connection)");
            foreach (var (name, _) in shapes)
            {
                var t = times[name];
                report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"   {name,-30} first {t[0],7:F0}  median {Median(t),7:F0}  range {t.Min():F0}-{t.Max():F0}"));
            }
        }

        /* Where the per-hash time goes: one hash's two reads over the view, the hot table alone, the archive alone and the cut archive. */
        var one = all[1];
        foreach (var (label, src) in new[] { ("view", "v_query_stats"), ("hot", LiteTextDimensions.HotSource("query_stats")), ("archive", ArchiveOnly()), ("cut", CutSource(start)) })
        {
            var detail = new List<double>();
            var handle = new List<double>();
            for (var run = 0; run < runs; run++)
            {
                var s1 = System.Diagnostics.Stopwatch.GetTimestamp();
                await WithConnectionAsync(c => OneDetailAsync(c, src, one, start));
                detail.Add(System.Diagnostics.Stopwatch.GetElapsedTime(s1).TotalMilliseconds);
                var s2 = System.Diagnostics.Stopwatch.GetTimestamp();
                await WithConnectionAsync(c => OneHandleAsync(c, src, one, start, windowed: true));
                handle.Add(System.Diagnostics.Stopwatch.GetElapsedTime(s2).TotalMilliseconds);
            }

            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"split {label,-8} one hash: detail median {Median(detail):F0} (range {detail.Min():F0}-{detail.Max():F0}), windowed handle median {Median(handle):F0} (range {handle.Min():F0}-{handle.Max():F0})"));
        }

        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
        Console.WriteLine(string.Join("\n", report.ToString().Split('\n').Select(l => "KEEP: " + l.TrimEnd())));
    }
    private static int ParquetFilesIn(string sql) => System.Text.RegularExpressions.Regex.Matches(sql, @"\.parquet'").Count;

    /// <summary>The handle lookup of one bad actor (#11246): the two reads it made before (the window over the view, then the whole history) against the tiered lookup, per call and three at once.</summary>
    [Fact]
    public async Task PlanHandleLookup_TierTimings()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        await SeedAsync(Env("PM_BA_ROWS", 3000));
        var start = DateTime.SpecifyKind(End.AddHours(-168), DateTimeKind.Unspecified);
        var report = new StringBuilder();
        var files = _duckDb.ArchiveParquetFiles("query_stats").Count;
        report.AppendLine($"lookup seeded: archive files {files}, window start {start:u}");
        var statements = new List<(string Key, string Sql)>();
        var collector = new DrillDownCollector(_duckDb, null) { StatementObserver = (k, sql) => { lock (statements) statements.Add((k, sql)); } };
        var context = new AnalysisContext { ServerId = ServerId, ServerName = ServerName, TimeRangeStart = start, TimeRangeEnd = End, FamilyParallelism = 4 };
        var runs = Env("PM_BA_RUNS", 7);

        async Task<string> Old(Finding f) => await WithConnectionAsync(async c =>
        {
            var h = await OneHandleAsync(c, "v_query_stats", f, start, windowed: true);
            return h == "none" ? await OneHandleAsync(c, "v_query_stats", f, start, windowed: false) : h;
        });
        async Task<string> New(Finding f)
        {
            var r = await collector.LookUpPlanHandleAsync(context, f.Hash, f.Database);
            return r.PlanHandle is null ? "none" : $"{r.PlanHandle} {(r.StartOffset?.ToString() ?? "~")} {(r.EndOffset?.ToString() ?? "~")}";
        }

        var hashes = new[] { new Finding("h7", ""), new Finding("h57", "Db2"), new Finding("h1", "Db1"), new Finding("h106", "Db1"), new Finding("h4", "Db4") };
        foreach (var f in hashes)
        {
            var oldT = new List<double>(); var newT = new List<double>();
            for (var run = 0; run < runs; run++)
            {
                var s1 = System.Diagnostics.Stopwatch.GetTimestamp();
                var o = await Old(f);
                oldT.Add(System.Diagnostics.Stopwatch.GetElapsedTime(s1).TotalMilliseconds);
                lock (statements) statements.Clear();
                var s2 = System.Diagnostics.Stopwatch.GetTimestamp();
                var n = await New(f);
                newT.Add(System.Diagnostics.Stopwatch.GetElapsedTime(s2).TotalMilliseconds);
                Assert.Equal(o, n);
            }

            string tiers;
            lock (statements) tiers = string.Join(", ", statements.Where(s => s.Key == "plan_handle_lookup").Select(s => ParquetFilesIn(s.Sql) + " files"));
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"lookup {f.Hash,-5} {f.Database,-4} old median {Median(oldT),6:F0} ({oldT.Min():F0}-{oldT.Max():F0})  new median {Median(newT),6:F0} ({newT.Min():F0}-{newT.Max():F0})  new tiers read [{tiers}] (old reads the view: all {files})"));
        }

        var three = hashes.Take(3).ToList();
        var oldP = new List<double>(); var newP = new List<double>();
        for (var run = 0; run < runs; run++)
        {
            var s1 = System.Diagnostics.Stopwatch.GetTimestamp();
            await Task.WhenAll(three.Select(f => Task.Run(() => Old(f))));
            oldP.Add(System.Diagnostics.Stopwatch.GetElapsedTime(s1).TotalMilliseconds);
            var s2 = System.Diagnostics.Stopwatch.GetTimestamp();
            await Task.WhenAll(three.Select(f => Task.Run(() => New(f))));
            newP.Add(System.Diagnostics.Stopwatch.GetElapsedTime(s2).TotalMilliseconds);
        }

        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"lookup 3 in parallel: old median {Median(oldP):F0} ({oldP.Min():F0}-{oldP.Max():F0})  new median {Median(newP):F0} ({newP.Min():F0}-{newP.Max():F0})"));
        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        Console.WriteLine(string.Join("\n", report.ToString().Split('\n').Select(l => "KEEP: " + l.TrimEnd())));
    }
}
