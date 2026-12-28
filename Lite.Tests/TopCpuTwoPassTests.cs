using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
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
/// #11246: the top-CPU drill-down is two passes (the figures from the numeric columns, then the text at the five groups' newest times). On a
/// store with archive files and hot rows it must return what the single-statement form (<see cref="ReferenceTopCpuSql"/>, kept here as the reference) returns for every column, the text included: both print the greatest text at the group's newest
/// collection_time. The seed covers a NULL creation_time tied at the newest time, a newest row
/// whose max_dop is NULL, a group with a NULL database and hash, two plans of different DOP, a group whose newest row is days older than the others,
/// a tie of texts at the newest time, one hash with two texts in the window, and rows the read must leave out (before the window start, no CPU, another
/// server, an archive file wholly before the window).
/// </summary>
public sealed class TopCpuTwoPassTests : IDisposable
{
    private const int ServerId = -112_465;
    private const int OtherServerId = -112_466;
    private const string ServerName = "top-cpu-two-pass";
    private static readonly DateTime End = new(2026, 8, 18, 14, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Start = End.AddDays(-5);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private int _nextId = 1;

    public TopCpuTwoPassTests()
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

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedAsync(
        string? database, string? hash, string planHash, DateTime at, long cpuUs, int? maxDop, DateTime? creation, string? text, int serverId = ServerId)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     creation_time, max_dop, delta_execution_count, delta_worker_time, delta_spills, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 10, $10, 1, $11)";
        foreach (var v in new object?[] { -_nextId++, at, serverId, ServerName, database, hash, planHash, creation, maxDop, cpuUs, text })
            cmd.Parameters.Add(P(v));
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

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

    private static DateTime D(int day, int hour, int minute = 0) => new(2026, 8, day, hour, minute, 0, DateTimeKind.Unspecified);

    private async Task SeedStoreAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* A: two plans of different DOP, the parallel one older (archive), the serial one newest (hot). Its older text sorts above its newest. */
        await SeedAsync("DbA", "0xA", "A1", D(14, 10), 900_000, 8, D(1, 0), "A-zz old text");
        await SeedAsync("DbA", "0xA", "A2", D(18, 13), 900_000, 2, D(17, 0), "A-aa new text");
        /* B: a NULL database and a NULL hash, which GROUP BY keeps as one group. */
        await SeedAsync(null, null, "B1", D(15, 9), 800_000, 4, D(2, 0), "B-zz old text");
        await SeedAsync(null, null, "B1", D(18, 12), 800_000, 4, D(2, 0), "B-aa new text");
        /* C: the newest row has no max_dop, which stays NULL and is not replaced by the older row's 4. */
        await SeedAsync("DbC", "0xC", "C1", D(15, 8), 700_000, 4, D(3, 0), "C-old text");
        await SeedAsync("DbC", "0xC", "C2", D(17, 20), 700_000, null, D(16, 0), "C-new text");
        /* D: two rows at the newest time, one with no creation_time (it ranks last) and the greater text, so the pick is neither the first
           nor the last row. The older row holds the group's highest DOP, 12. */
        await SeedAsync("DbD", "0xD", "D1", D(16, 7), 400_000, 12, D(4, 0), "D-zzz old text");
        await SeedAsync("DbD", "0xD", "D1", D(18, 11), 400_000, 2, null, "D-z tie text");
        await SeedAsync("DbD", "0xD", "D2", D(18, 11), 400_000, 6, D(10, 0), "D-b tie text");
        /* E: its newest row is days older than every other group's, on the first day of the window. */
        await SeedAsync("DbE", "0xE", "E2", D(13, 14, 45), 500_000, 5, D(5, 0), "E-zz old text");
        await SeedAsync("DbE", "0xE", "E1", D(13, 15), 500_000, 3, D(5, 0), "E-aa new text");
        /* X: the sixth group, cut by the limit. */
        await SeedAsync("DbX", "0xX", "X1", D(18, 10), 100_000, 1, D(6, 0), "X text");

        /* Rows the read must leave out: before the window start (archive), after the group's newest time with no CPU, another server,
           and a file wholly before the window. */
        await SeedAsync("DbA", "0xA", "A1", D(13, 14), 50_000_000, 16, D(1, 0), "A-zzzz before the window");
        await SeedAsync("DbA", "0xA", "A2", D(18, 14), 0, 2, D(17, 0), "A-zzzzz no cpu");
        await SeedAsync("DbA", "0xA", "A2", D(18, 13), 50_000_000, 16, D(17, 0), "A-zzzzzz other server", OtherServerId);
        await SeedAsync("DbOld", "0xOLD", "O1", D(10, 9), 50_000_000, 4, D(1, 0), "old file text");

        await ArchiveDaysBeforeAsync(D(17, 0), D(10, 0));
    }

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = Start,
        TimeRangeEnd = End,
        FamilyParallelism = 4,
    };

    [Fact]
    public async Task TheTwoPassRead_ReturnsTheSharedStatementsRows_AndTheTextOfTheNewestTime_OnArchiveAndHotRows()
    {
        await SeedStoreAsync();

        string? figuresSql = null;
        var finding = new AnalysisFinding
        {
            RootFactKey = "CPU_SQL_PERCENT",
            StoryPath = "CPU_SQL_PERCENT",
            PathKeys = ["CPU_SQL_PERCENT"],
            Severity = 1.0,
        };
        var collector = new DrillDownCollector(_duckDb)
        {
            StatementObserver = (key, sql) =>
            {
                if (key == "top_cpu_queries") figuresSql = sql;
            },
        };
        await collector.EnrichFindingsAsync([finding], Context());

        Assert.NotNull(finding.DrillDown);
        Assert.True(finding.DrillDown.TryGetValue("top_cpu_queries", out var raw), "top_cpu_queries was not collected");
        var shipped = JsonSerializer.SerializeToElement(raw).EnumerateArray().ToList();
        var reference = await ReadReferenceAsync();

        Assert.Equal(5, reference.Count);
        Assert.Equal(reference.Count, shipped.Count);
        for (var i = 0; i < reference.Count; i++)
        {
            var o = reference[i];
            var s = shipped[i];
            Assert.Equal((string?)o[0] ?? "", s.GetProperty("database").GetString());
            Assert.Equal((string?)o[1] ?? "", s.GetProperty("query_hash").GetString());
            Assert.Equal(Convert.ToDouble(o[2], CultureInfo.InvariantCulture) / 1000.0, s.GetProperty("total_cpu_ms").GetDouble());
            Assert.Equal(Convert.ToInt64(o[3], CultureInfo.InvariantCulture), s.GetProperty("execution_count").GetInt64());
            if (o[4] is null)
                Assert.Equal(JsonValueKind.Null, s.GetProperty("max_dop").ValueKind);
            else
                Assert.Equal(Convert.ToInt32(o[4], CultureInfo.InvariantCulture), s.GetProperty("max_dop").GetInt32());
            Assert.Equal(Convert.ToInt64(o[5], CultureInfo.InvariantCulture), s.GetProperty("spills").GetInt64());
            Assert.Equal(QueryHashIdentity.TextFor((string?)o[1], (string?)o[6] ?? ""), s.GetProperty("query_text").GetString());
            Assert.Equal(Convert.ToInt64(o[7], CultureInfo.InvariantCulture), s.GetProperty("plan_count").GetInt64());
            Assert.Equal(Convert.ToInt32(o[8], CultureInfo.InvariantCulture), s.GetProperty("max_dop_any_plan").GetInt32());
            Assert.Equal(DateTime.SpecifyKind((DateTime)o[9]!, DateTimeKind.Utc).ToString("o"), s.GetProperty("max_dop_any_plan_last_seen").GetString());
        }

        /* The groups the seed makes: rank order A, B, C, D, E, with X cut. The DOP cases by value. */
        Assert.Equal(["0xA", "", "0xC", "0xD", "0xE"], shipped.Select(s => s.GetProperty("query_hash").GetString()).ToArray());
        Assert.Equal(2, shipped[0].GetProperty("max_dop").GetInt32());
        Assert.Equal(8, shipped[0].GetProperty("max_dop_any_plan").GetInt32());
        Assert.Equal(JsonValueKind.Null, shipped[2].GetProperty("max_dop").ValueKind);
        Assert.Equal(4, shipped[2].GetProperty("max_dop_any_plan").GetInt32());
        Assert.Equal(6, shipped[3].GetProperty("max_dop").GetInt32());
        Assert.Equal(12, shipped[3].GetProperty("max_dop_any_plan").GetInt32());

        /* The text is the greatest at the group's newest time, by value as well as against the reference: A and E show the newer text
           though an older one sorts above it, B has no query hash and shows the sentence for several statements, and D's tie goes to the greater of the two texts at that time, the one whose row ranks last
           for the DOP. */
        Assert.Equal("A-aa new text", shipped[0].GetProperty("query_text").GetString());
        Assert.Equal(QueryHashIdentity.SharedText, shipped[1].GetProperty("query_text").GetString());
        Assert.Equal("C-new text", shipped[2].GetProperty("query_text").GetString());
        Assert.Equal("D-z tie text", shipped[3].GetProperty("query_text").GetString());
        Assert.Equal("E-aa new text", shipped[4].GetProperty("query_text").GetString());

        /* The read opens the archive files that can hold a row after the start and not the file wholly before it. */
        Assert.NotNull(figuresSql);
        Assert.Contains("20260814_query_stats", figuresSql, StringComparison.Ordinal);
        Assert.DoesNotContain("20260810_query_stats", figuresSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The single-statement form the top CPU list had before #11246 split Lite's read in two and #11897 gave Darling its own, kept here as the
    /// independent oracle: two window functions over every window row, nothing read per group. The two-pass read must return what it returns, every column.
    /// </summary>
    private const string ReferenceTopCpuSql = @"
WITH windowed AS
(
    -- #3648: rank each hash's rows newest-first and carry the hash-wide maximum onto every row, so the
    -- outer aggregate can name WHICH reading is current and WHEN the maximum was last seen. Explicit
    -- NULLS LAST on the tie-breakers: DuckDB and Postgres default DESC null placement differently.
    SELECT database_name, query_hash, query_plan_hash, collection_time, max_dop,
           delta_worker_time, delta_execution_count, delta_spills,
           ROW_NUMBER() OVER
           (
               PARTITION BY database_name, query_hash
               ORDER BY collection_time DESC, creation_time DESC NULLS LAST, delta_worker_time DESC NULLS LAST
           ) AS newest_rn,
           MAX(max_dop) OVER (PARTITION BY database_name, query_hash) AS max_dop_any_plan
    FROM v_query_stats
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
    AND   delta_worker_time > 0
),
top_queries AS
(
    -- #3959: ranked and cut WITHOUT the statement text. The text used to ride the window above for every
    -- row it read, to print five, and on Darling v_query_stats resolves it from the fleet's text dimension
    -- row by row. The final SELECT reads it for the five that print.
    SELECT database_name, query_hash,
           SUM(delta_worker_time)::BIGINT AS total_cpu_us,
           SUM(delta_execution_count)::BIGINT AS exec_count,
           MAX(CASE WHEN newest_rn = 1 THEN max_dop END) AS max_dop,
           SUM(delta_spills)::BIGINT AS spills,
           COUNT(DISTINCT query_plan_hash) AS plan_count,
           MAX(max_dop_any_plan) AS max_dop_any_plan,
           MAX(CASE WHEN max_dop = max_dop_any_plan THEN collection_time END) AS max_dop_any_plan_last_seen,
           MAX(collection_time) AS newest_time
    FROM windowed
    GROUP BY database_name, query_hash
    ORDER BY total_cpu_us DESC
    LIMIT 5
)
SELECT t.database_name, t.query_hash,
       t.total_cpu_us,
       t.exec_count,
       t.max_dop,
       t.spills,
       -- #3959: read for the five that print. #11246: only the rows at the group's newest collection_time
       -- (the window's own filter still bounds the read, so TimescaleDB drops chunks at plan time), so a
       -- newest row with no text prints none and the COALESCE below never reaches an older row's text.
       -- Equality first, which the (server_id, query_hash, collection_time) index serves. GROUP BY puts a
       -- NULL key's rows in one group that equality cannot match, so only a group with a NULL key reads
       -- them NULL-safe.
       COALESCE
       (
           (
               SELECT MAX(v.query_text)
               FROM v_query_stats AS v
               WHERE v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name = t.database_name
               AND   v.query_hash = t.query_hash
               AND   v.collection_time = t.newest_time
           ),
           CASE WHEN t.database_name IS NULL OR t.query_hash IS NULL THEN
           (
               SELECT MAX(v.query_text)
               FROM v_query_stats AS v
               WHERE v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name IS NOT DISTINCT FROM t.database_name
               AND   v.query_hash IS NOT DISTINCT FROM t.query_hash
               AND   v.collection_time = t.newest_time
           )
           END
       ) AS query_text,
       t.plan_count,
       t.max_dop_any_plan,
       t.max_dop_any_plan_last_seen
FROM top_queries AS t
ORDER BY t.total_cpu_us DESC";

    private async Task<List<object?[]>> ReadReferenceAsync()
    {
        var plan = await _duckDb.PlanArchiveReadAsync("query_stats", "collection_time", Start, TestContext.Current.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = plan.Apply(ReferenceTopCpuSql);
        cmd.Parameters.Add(P(ServerId));
        cmd.Parameters.Add(P(Start));
        cmd.Parameters.Add(P(End));
        var rows = new List<object?[]>();
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            var row = new object?[reader.FieldCount];
            for (var i = 0; i < row.Length; i++) row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            rows.Add(row);
        }

        return rows;
    }
}
