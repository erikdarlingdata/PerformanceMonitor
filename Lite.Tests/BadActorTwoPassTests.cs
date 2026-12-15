using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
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
/// #11246: the batched bad actor read is two passes (the figures and the times from the numeric columns, then the text and handle of the
/// rows at those times). On a store with archive files and hot rows it must return what the one statement it replaced returned, kept here
/// as the reference, across ties, NULL and empty handles, a row after the window end, a row at the window start, and hashes held by the
/// archive alone, the hot table alone and neither. The text of a hash that has several in the window, and a tie among them (#11735), have their own tests.
/// The timing pass runs only when PM_TIMING_HARNESS=1.
/// </summary>
[Collection("timing")]
public sealed class BadActorTwoPassTests : IDisposable
{
    private const int ServerId = -112_464;
    private const string ServerName = "bad-actor-two-pass";
    private static readonly DateTime End = new(2026, 8, 18, 14, 30, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private int _nextId = 1;

    public BadActorTwoPassTests()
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

    private static DuckDBParameter P(object? v) => new() { Value = v ?? DBNull.Value };

    private static string At(DateTime t) => t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedRowAsync(string hash, string? database, string? handle, int? start, int? end, DateTime at, string? text, long worker = 500_000)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, max_dop, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 4, 10, $12, 1000000, 1000, 0, $13)";
        foreach (var v in new object?[] { -_nextId++, at, ServerId, ServerName, database, hash, hash + database + "P", handle, start, end, at.AddDays(-1), worker, text })
            cmd.Parameters.Add(P(v));
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>Writes each day before the hot day to its daily archive file, as the archive pass names it, and takes those rows out of the hot table.</summary>
    private async Task ArchiveDaysBeforeAsync(DateTime hotDay, DateTime firstDay)
    {
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            for (var day = firstDay.Date; day < hotDay.Date; day = day.AddDays(1))
            {
                var path = Path.Combine(_archiveDir, day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_stats.parquet").Replace("\\", "/");
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $"COPY (SELECT * FROM query_stats WHERE collection_time >= TIMESTAMP '{day:yyyy-MM-dd}' AND collection_time < TIMESTAMP '{day.AddDays(1):yyyy-MM-dd}' ORDER BY collection_time) TO '{path}' ({ParquetCompaction.ArchiveCopyOptions})";
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        await ExecAsync($"DELETE FROM query_stats WHERE collection_time < TIMESTAMP '{hotDay:yyyy-MM-dd}'");
        await _duckDb.CreateArchiveViewsAsync();
    }

    private static AnalysisContext Context(DateTime start) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = start,
        TimeRangeEnd = End,
        FamilyParallelism = 4,
    };

    /// <summary>The statement the batched read was before #11246, as it stood: one scan of every column, the detail and each pair's newest handle row. The reference.</summary>
    internal static string ReferenceStatement(string hashList)
    {
        const string handleOk = "plan_handle IS NOT NULL AND plan_handle != ''";
        const string handleOrder = "collection_time DESC, plan_handle, statement_start_offset NULLS LAST";
        var detail = BadActorBatchSql.Detail(hashList);
        detail = detail.Replace("WITH windowed AS", "windowed AS", StringComparison.Ordinal);
        detail = detail.Replace("FROM " + BadActorBatchSql.TableView, "FROM base", StringComparison.Ordinal);
        detail = detail.Replace("ORDER BY total_cpu_us DESC NULLS LAST", "", StringComparison.Ordinal);
        var cut = detail.LastIndexOf("SELECT database_name, query_hash,", StringComparison.Ordinal);
        var windowed = detail[..cut].TrimEnd();
        var aggregate = detail[cut..];
        return $@"
WITH base AS MATERIALIZED
(
    SELECT server_id, database_name, query_hash, query_plan_hash, collection_time, creation_time, max_dop,
           delta_worker_time, delta_execution_count, delta_elapsed_time, delta_logical_reads, delta_spills,
           query_text, plan_handle, statement_start_offset, statement_end_offset
    FROM {BadActorBatchSql.TableView}
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   query_hash IN ({hashList})
),
{windowed},
detail AS
(
{aggregate}
),
handles AS
(
    SELECT database_name, query_hash, plan_handle, statement_start_offset, statement_end_offset, collection_time
    FROM base
    WHERE {handleOk}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY database_name, query_hash ORDER BY {handleOrder}) = 1
)
SELECT COALESCE(d.database_name, h.database_name) AS database_name, COALESCE(d.query_hash, h.query_hash) AS query_hash,
       d.query_text, d.exec_count, d.avg_cpu_ms, d.avg_elapsed_ms, d.avg_reads, d.total_cpu_us, d.total_reads, d.total_spills,
       d.max_dop, d.plan_count, d.max_dop_any_plan, d.max_dop_any_plan_last_seen,
       h.plan_handle, h.statement_start_offset, h.statement_end_offset, h.collection_time AS handle_time,
       d.query_hash IS NOT NULL AS has_detail
FROM detail AS d
FULL OUTER JOIN handles AS h
    ON  h.database_name IS NOT DISTINCT FROM d.database_name
    AND h.query_hash = d.query_hash";
    }

    private async Task<BadActorBatchRows> ReadReferenceAsync(List<(string Hash, string Database)> pairs, DateTime start)
    {
        var hashList = BadActorBatchSql.HashList(pairs.Select(p => p.Hash));
        var plan = await _duckDb.PlanArchiveReadAsync(TestContext.Current.CancellationToken, new ArchiveWindow("query_stats", "collection_time", start, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = plan.Apply(ReferenceStatement(hashList), start);
        cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(start)); cmd.Parameters.Add(P(End));
        var rows = new BadActorBatchRows();
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            if (reader.GetBoolean(18)) rows.Detail.Add(BadActorBatchRows.DetailColumns(reader));
            if (!reader.IsDBNull(14))
            {
                var hasOffsets = !reader.IsDBNull(15) && !reader.IsDBNull(16);
                rows.Handles.Add(new BatchHandle(reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetString(1), reader.GetString(14),
                    hasOffsets ? Convert.ToInt32(reader.GetValue(15)) : null, hasOffsets ? Convert.ToInt32(reader.GetValue(16)) : null, reader.GetDateTime(17)));
            }
        }

        return rows;
    }

    private static string Describe(object?[] row) => string.Join("|", row.Select(v => v switch
    {
        null => "~",
        double d => Math.Round(d, 6).ToString("R", CultureInfo.InvariantCulture),
        DateTime t => t.ToString("o", CultureInfo.InvariantCulture),
        _ => Convert.ToString(v, CultureInfo.InvariantCulture),
    }));

    private static List<string> DescribeAll(BadActorBatchRows rows) =>
        rows.Detail.Select(Describe).OrderBy(x => x, StringComparer.Ordinal)
            .Concat(rows.Handles.Select(h => $"handle {h.Database ?? "~"} {h.Hash} {h.PlanHandle} {h.StartOffset?.ToString(CultureInfo.InvariantCulture) ?? "~"} {h.EndOffset?.ToString(CultureInfo.InvariantCulture) ?? "~"} {h.CollectedAt:o}").OrderBy(x => x, StringComparer.Ordinal))
            .ToList();

    [Fact]
    public async Task TheTwoPassRead_ReturnsWhatTheSingleStatementReturned_AcrossTiesNullsAndTheArchive()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var start = End.AddHours(-30);                  /* 2026-08-17 08:30 */
        var d16 = new DateTime(2026, 8, 16);
        var d17 = new DateTime(2026, 8, 17);
        var d18 = new DateTime(2026, 8, 18);

        /* hA: in both. Its newest in-window rows (hot, 13:00) tie on the time, two plans in Db1 and one in Db2, and the smaller handle with the
           smaller offset (3, the NULL offset sorting last) is the pick. A later row after the window end (15:00) is the handle but not the detail. */
        await SeedRowAsync("hA", "Db1", "AH_OLD", 1, 2, d17.AddHours(12), "text of hA in Db1");
        await SeedRowAsync("hA", "Db1", "PZ", 1, 2, d18.AddHours(12), "text of hA in Db1");
        await SeedRowAsync("hA", "Db1", "PB", 5, 6, d18.AddHours(13), "text of hA in Db1");
        await SeedRowAsync("hA", "Db1", "PA", null, null, d18.AddHours(13), "text of hA in Db1");
        await SeedRowAsync("hA", "Db1", "PA", 3, 4, d18.AddHours(13), "text of hA in Db1");
        await SeedRowAsync("hA", "Db2", "QA", 7, 8, d18.AddHours(13), "text of hA in Db2", 900_000);
        await SeedRowAsync("hA", "Db1", "PLATE", 9, 10, d18.AddHours(15), "text of hA in Db1");
        /* hB: the archive alone. Its newest in-window row (18:00) has no handle, so its handle row is the older one (10:00). */
        await SeedRowAsync("hB", "Db1", "BH_1", 11, 12, d17.AddHours(10), "text of hB");
        await SeedRowAsync("hB", "Db1", null, null, null, d17.AddHours(18), "text of hB");
        /* hC: the hot table alone, an empty handle and a NULL one: no handle at all. */
        await SeedRowAsync("hC", "Db1", "", 1, 2, d18.AddHours(9), "text of hC");
        await SeedRowAsync("hC", "Db1", null, 1, 2, d18.AddHours(10), "text of hC");
        /* hD: only before the window, hG: only at the window start (the handle read keeps it, the detail does not), hN: a NULL database and NULL text. */
        await SeedRowAsync("hD", "Db1", "DH", 1, 2, d16.AddHours(10), "text of hD");
        await SeedRowAsync("hG", "Db1", "GH", 21, 22, start, "text of hG");
        await SeedRowAsync("hN", null, "NH", 31, 32, d18.AddHours(12), null);
        await ArchiveDaysBeforeAsync(d18, d16);

        var pairs = new List<(string Hash, string Database)>
        {
            ("hA", "Db1"), ("hB", "Db1"), ("hC", "Db1"), ("hD", "Db1"), ("hG", "Db1"), ("hN", ""), ("hZ", ""),
        };

        var expected = await ReadReferenceAsync(pairs, start);
        var actual = await new DrillDownCollector(_duckDb).ReadBadActorBatchAsync(Context(start), pairs);

        Assert.Equal(DescribeAll(expected), DescribeAll(actual));
        /* The reads answered something worth comparing: the tie, the older handle of hB, the handle after the window end, the window start. */
        Assert.Equal("PLATE", expected.HandleFor("hA", "Db1")!.Value.PlanHandle);
        Assert.Equal("BH_1", expected.HandleFor("hB", "Db1")!.Value.PlanHandle);
        Assert.Null(expected.HandleFor("hC", "Db1"));
        Assert.Equal("GH", expected.HandleFor("hG", "Db1")!.Value.PlanHandle);
        Assert.Null(expected.DetailFor("hG", "Db1"));
        Assert.Equal("text of hA in Db1", actual.DetailFor("hA", "Db1")![2]);
    }

    [Fact]
    public async Task TheTieOfTheNewestHandleRows_IsBrokenByTheSmallerHandleThenTheSmallerOffset_NullLast()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var start = End.AddHours(-4);
        var tie = End.AddMinutes(-40);
        await SeedRowAsync("hT", "Db1", "TP2", 3, 4, tie, "t");
        await SeedRowAsync("hT", "Db1", "TP1", null, null, tie, "t");
        await SeedRowAsync("hT", "Db1", "TP1", 8, 9, tie, "t");
        await SeedRowAsync("hT", "Db1", "TP1", 1, 2, tie, "t");

        var pairs = new List<(string Hash, string Database)> { ("hT", "Db1") };
        var expected = await ReadReferenceAsync(pairs, start);
        var actual = await new DrillDownCollector(_duckDb).ReadBadActorBatchAsync(Context(start), pairs);

        Assert.Equal(DescribeAll(expected), DescribeAll(actual));
        var pick = actual.HandleFor("hT", "Db1")!.Value;
        Assert.Equal(("TP1", 1, 2), (pick.PlanHandle, pick.StartOffset, pick.EndOffset));
    }

    [Fact]
    public async Task SeveralTextsInTheWindow_ShowTheTextOfTheNewestRows_OnTheBatchAndThePerFindingRead()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var start = End.AddHours(-4);
        /* One hash, three texts (literal variants). The older text, 'ZZZ', is the greatest of the window, which the text pick before #11735 took
           (and Darling's shared read took until then). The newest rows are at 14:00, where two plans tie with 'AAA' and 'BBB', so the text is the
           greater of those on the shared read and the batch alike. Every other column is unchanged. */
        await SeedRowAsync("hF", "Db1", "F1", 1, 2, End.AddHours(-3), "ZZZ older variant");
        await SeedRowAsync("hF", "Db1", "F2", 1, 2, End.AddMinutes(-30), "AAA newer variant");
        await SeedRowAsync("hF", "Db1", "F3", 1, 2, End.AddMinutes(-30), "BBB newest variant");

        var pairs = new List<(string Hash, string Database)> { ("hF", "Db1") };
        var expected = await ReadReferenceAsync(pairs, start);
        var actual = await new DrillDownCollector(_duckDb).ReadBadActorBatchAsync(Context(start), pairs);

        Assert.Equal("BBB newest variant", expected.DetailFor("hF", "Db1")![2]);
        Assert.Equal("BBB newest variant", actual.DetailFor("hF", "Db1")![2]);
        var withoutText = (object?[] row) => Describe(row.Select((v, i) => i == 2 ? null : v).ToArray());
        Assert.Equal(withoutText(expected.DetailFor("hF", "Db1")!), withoutText(actual.DetailFor("hF", "Db1")!));
        Assert.Equal(DescribeAll(expected).Where(x => x.StartsWith("handle", StringComparison.Ordinal)), DescribeAll(actual).Where(x => x.StartsWith("handle", StringComparison.Ordinal)));

        /* The per-finding read, which a finding falls back to when the batch read fails, says the same text. */
        async Task<string> EnrichedAsync(bool perHash)
        {
            var finding = new AnalysisFinding { RootFactKey = "BAD_ACTOR_hF", StoryPath = "BAD_ACTOR_hF", PathKeys = ["BAD_ACTOR_hF"], Severity = 1.0, DatabaseName = "Db1" };
            await new DrillDownCollector(_duckDb) { OneBadActorReadPerHashForTests = perHash }.EnrichFindingsAsync([finding], Context(start));
            return JsonSerializer.Serialize(finding.DrillDown!["bad_actor_query"]);
        }

        var batch = await EnrichedAsync(perHash: false);
        Assert.Equal(batch, await EnrichedAsync(perHash: true));
        Assert.Contains("BBB newest variant", batch, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ATieOfTextsAtTheNewestTime_GoesToTheGreatestCodePoint_OnTheBatchAndThePerFindingRead()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var start = End.AddHours(-4);
        /* #11735: at the newest time one plan carries a text ending in U+FFFD and another one ending in U+1F600, a surrogate pair in UTF-16. By code
           point the pair is greater (as DuckDB's byte compare and Darling's collation "C" have it), by UTF-16 code unit U+FFFD is greater, which is what
           string.CompareOrdinal gave the batch pick before. An older row carries a text that is greater than both. */
        const string Bmp = "tie \uFFFD";
        const string Supplementary = "tie \U0001F600";
        await SeedRowAsync("hU", "Db1", "U1", 1, 2, End.AddHours(-3), "zzz older");
        await SeedRowAsync("hU", "Db1", "U2", 1, 2, End.AddMinutes(-30), Bmp);
        await SeedRowAsync("hU", "Db1", "U3", 1, 2, End.AddMinutes(-30), Supplementary);

        var pairs = new List<(string Hash, string Database)> { ("hU", "Db1") };
        var actual = await new DrillDownCollector(_duckDb).ReadBadActorBatchAsync(Context(start), pairs);
        Assert.Equal(Supplementary, actual.DetailFor("hU", "Db1")![2]);

        var finding = new AnalysisFinding { RootFactKey = "BAD_ACTOR_hU", StoryPath = "BAD_ACTOR_hU", PathKeys = ["BAD_ACTOR_hU"], Severity = 1.0, DatabaseName = "Db1" };
        await new DrillDownCollector(_duckDb) { OneBadActorReadPerHashForTests = true }.EnrichFindingsAsync([finding], Context(start));
        Assert.Contains(JsonSerializer.Serialize(Supplementary), JsonSerializer.Serialize(finding.DrillDown!["bad_actor_query"]), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("a", "b", -1)]
    [InlineData("b", "a", 1)]
    [InlineData("same", "same", 0)]
    [InlineData("ab", "abc", -1)]
    [InlineData("\uFFFD", "\U0001F600", -1)]
    [InlineData("x\U0001F600", "x\uFFFD", 1)]
    [InlineData("\uE000", "\uD7FF", 1)]
    [InlineData("\U00010000", "\U0001F600", -1)]
    public void CompareCodePoints_OrdersByCodePoint_NotByUtf16CodeUnit(string a, string b, int sign)
    {
        Assert.Equal(sign, Math.Sign(BadActorBatchSql.CompareCodePoints(a, b)));
    }

    /* ---- Timing: PM_TIMING_HARNESS=1, a seeded week with daily archive files, the old statement against the two passes. A collection's hashes are in a scrambled order, as a plan cache lists them, so every row group holds a spread of hashes. ---- */

    private static int Env(string name, int fallback) => int.TryParse(Environment.GetEnvironmentVariable(name), out var v) ? v : fallback;

    private static double Median(List<double> xs) { var s = xs.OrderBy(x => x).ToList(); return s[s.Count / 2]; }

    [Fact]
    public async Task TwoPassRead_AgainstTheSingleStatement_Timing()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        await _duckDb.InitializeFromTemplateAsync();
        var days = Env("PM_BA_DAYS", 8);
        var perCollection = Env("PM_BA_ROWS", 3000);
        var hotDay = End.Date;
        var firstDay = hotDay.AddDays(-(days - 1));
        var start = End.AddHours(-168);

        await ExecAsync($@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
    statement_start_offset, statement_end_offset, creation_time, max_dop, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
    delta_spills, query_text)
SELECT -2000000000 - (c * 100000 + q * 2 + k), t + to_seconds(k), {ServerId}, '{ServerName}', 'Db' || ((q + k) % 5), 'h' || ((q * 7919) % {perCollection}), 'p' || q || '_' || (c / 40),
       CASE WHEN q % 101 = 5 AND t >= TIMESTAMP '{At(start)}' THEN NULL ELSE '0xH' || q || '_' || (c / 7) END, 10 + q % 7, 200 + q % 9, t - to_days(30), 1 + (c % 3),
       10 + (q % 5), (1000 + ((c * 31 + q * 17) % 90000)) * (1 + k), 2000 + ((c * 7 + q) % 5000), 100 + ((c + q) % 10000), 0,
       'SELECT * FROM dbo.Table' || q || ' WHERE Id = @p AND Name LIKE ''%x%'' /* ' || repeat('padding text ', {Env("PM_BA_TEXT_REPEAT", 12)}) || ' */'
FROM (SELECT c, q, k, TIMESTAMP '{At(firstDay)}' + to_minutes(c * 15) AS t
      FROM range(0, {days * 96}) AS cc(c) CROSS JOIN range(0, {perCollection}) AS qq(q) CROSS JOIN range(0, 2) AS kk(k)
      WHERE (k = 0 OR q % 50 = 7)) AS s
WHERE t <= TIMESTAMP '{At(End)}'");
        await ArchiveDaysBeforeAsync(hotDay, firstDay);

        var pairs = new List<(string Hash, string Database)>
        {
            ("h7", ""), ("h57", "Db2"), ("h106", "Db1"), ("h1", "Db1"), ("h2", ""), ("h207", "Db2"), ("h4", "Db4"), ("h107", "Db3"),
        };
        var report = new StringBuilder();
        var passTwo = new List<string>();
        var marks = new List<(string Key, long At)>();
        var collector = new DrillDownCollector(_duckDb)
        {
            StatementObserver = (key, sql) =>
            {
                marks.Add((key, System.Diagnostics.Stopwatch.GetTimestamp()));
                if (key == "bad_actor_text") passTwo.Add(sql);
            },
        };
        var runs = Env("PM_BA_RUNS", 7);
        var oldMs = new List<double>();
        var newMs = new List<double>();
        var stepMs = new Dictionary<string, List<double>>();
        for (var run = 0; run < runs; run++)
        {
            var t0 = System.Diagnostics.Stopwatch.GetTimestamp();
            var expected = await ReadReferenceAsync(pairs, start);
            oldMs.Add(System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
            t0 = System.Diagnostics.Stopwatch.GetTimestamp();
            marks.Clear();
            var actual = await collector.ReadBadActorBatchAsync(Context(start), pairs);
            var finished = System.Diagnostics.Stopwatch.GetTimestamp();
            newMs.Add(System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
            for (var i = 0; i < marks.Count; i++)
                stepMs.TryAdd(marks[i].Key, []);
            for (var i = 0; i < marks.Count; i++)
                stepMs[marks[i].Key].Add(System.Diagnostics.Stopwatch.GetElapsedTime(marks[i].At, i + 1 < marks.Count ? marks[i + 1].At : finished).TotalMilliseconds);
            Assert.Equal(DescribeAll(expected), DescribeAll(actual));
        }

        var passOneMs = new List<double>();
        for (var run = 0; run < runs; run++)
        {
            var plan = await _duckDb.PlanArchiveReadAsync(TestContext.Current.CancellationToken, new ArchiveWindow("query_stats", "collection_time", start, PruneFiles: true));
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = plan.Apply(BadActorBatchSql.DetailAndHandleTimes(BadActorBatchSql.HashList(pairs.Select(p => p.Hash))), start);
            cmd.Parameters.Add(P(ServerId)); cmd.Parameters.Add(P(start)); cmd.Parameters.Add(P(End));
            var t0 = System.Diagnostics.Stopwatch.GetTimestamp();
            using (var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken))
                while (await reader.ReadAsync(TestContext.Current.CancellationToken)) { }
            passOneMs.Add(System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
        }

        var files = _duckDb.ArchiveFilesFrom("query_stats", start);
        var allTimes = new[] { End.AddHours(-2), End.AddHours(-1), End.AddMinutes(-30) };
        foreach (var (label, source) in new[]
        {
            ("pass 2 over the hot table alone", LiteTextDimensions.HotSource("query_stats")),
            ("pass 2 over the archive files alone", "(SELECT * FROM read_parquet(" + DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList()) + ", union_by_name=true))"),
            ("pass 2 over the hot table and the files", DuckDbInitializer.HotWithArchiveFilesSql("query_stats", files)),
        })
        {
            var ms = new List<double>();
            for (var run = 0; run < runs; run++)
            {
                using var readLock = _duckDb.AcquireReadLock();
                using var connection = _duckDb.CreateConnection();
                await connection.OpenAsync(TestContext.Current.CancellationToken);
                using var cmd = connection.CreateCommand();
                cmd.CommandText = BadActorBatchSql.TextAndHandlesAt(BadActorBatchSql.HashList(pairs.Select(p => p.Hash)), allTimes).Replace(BadActorBatchSql.TableView, source, StringComparison.Ordinal);
                cmd.Parameters.Add(P(ServerId));
                var t0 = System.Diagnostics.Stopwatch.GetTimestamp();
                using (var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken))
                    while (await reader.ReadAsync(TestContext.Current.CancellationToken)) { }
                ms.Add(System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
            }

            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  {label}: median {Median(ms):F0} ms, range {ms.Min():F0}-{ms.Max():F0}"));
        }

        var times = passTwo.Count == 0 ? [] : Regex.Matches(passTwo[0], @"TIMESTAMP '([^']+)'").Select(m => DateTime.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture)).ToList();
        long oldBytes = 0, passOneBytes = 0, passTwoBytes = 0;
        int groups = 0, groupsHit = 0;
        var numeric = new HashSet<string> { "server_id", "database_name", "query_hash", "query_plan_hash", "collection_time", "creation_time", "max_dop", "delta_worker_time", "delta_execution_count", "delta_elapsed_time", "delta_logical_reads", "delta_spills" };
        var strings = new HashSet<string> { "query_text", "plan_handle", "statement_start_offset", "statement_end_offset" };
        var hit = new Dictionary<(string File, long Group), bool>();
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"SELECT file_name, row_group_id, path_in_schema, total_compressed_size, CAST(stats_min_value AS VARCHAR), CAST(stats_max_value AS VARCHAR) FROM parquet_metadata({DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList())})";
            var meta = new List<(string File, long Group, string Column, long Size, string? Min, string? Max)>();
            using (var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken))
                while (await r.ReadAsync(TestContext.Current.CancellationToken))
                    meta.Add((r.GetString(0), r.GetInt64(1), r.GetString(2), r.GetInt64(3), r.IsDBNull(4) ? null : r.GetString(4), r.IsDBNull(5) ? null : r.GetString(5)));
            foreach (var m in meta.Where(m => m.Column == "collection_time"))
            {
                groups++;
                var ok = DateTime.TryParse(m.Min, CultureInfo.InvariantCulture, DateTimeStyles.None, out var lo) & DateTime.TryParse(m.Max, CultureInfo.InvariantCulture, DateTimeStyles.None, out var hi);
                var overlaps = !ok || times.Any(t => t >= lo && t <= hi);
                hit[(m.File, m.Group)] = overlaps;
                if (overlaps) groupsHit++;
            }

            foreach (var m in meta)
            {
                if (numeric.Contains(m.Column) || strings.Contains(m.Column)) oldBytes += m.Size;
                if (numeric.Contains(m.Column) || m.Column == "plan_handle") passOneBytes += m.Size;
                if ((strings.Contains(m.Column) || m.Column is "query_hash" or "collection_time" or "server_id") && hit.TryGetValue((m.File, m.Group), out var h) && h) passTwoBytes += m.Size;
            }
        }

        report.AppendLine($"seeded {days} days, {perCollection} hashes per 15 minute collection, {files.Count} archive files kept, {groups} row groups, {groupsHit} hold a pass 2 time ({times.Count} times)");
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"old single statement: median {Median(oldMs):F0} ms, range {oldMs.Min():F0}-{oldMs.Max():F0}, first {oldMs[0]:F0}"));
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"two passes:           median {Median(newMs):F0} ms, range {newMs.Min():F0}-{newMs.Max():F0}, first {newMs[0]:F0}"));
        foreach (var (key, ms) in stepMs)
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  step {key}: median {Median(ms):F0} ms over {ms.Count} runs (from its start to the next step's start, the last to the end of the read)"));
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"pass 1 alone:         median {Median(passOneMs):F0} ms, range {passOneMs.Min():F0}-{passOneMs.Max():F0}"));
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"column bytes the footers say each read can touch (compressed, MiB): old {oldBytes / 1048576.0:F1}, pass 1 {passOneBytes / 1048576.0:F1}, pass 2 {passTwoBytes / 1048576.0:F1}"));
        Console.WriteLine(report.ToString());
        await File.WriteAllTextAsync(Path.Combine(Path.GetTempPath(), "bad_actor_two_pass_timing.txt"), report.ToString(), TestContext.Current.CancellationToken);
    }
}
