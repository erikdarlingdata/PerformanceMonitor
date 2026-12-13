using System.Diagnostics;
using System.Globalization;
using DuckDB.NET.Data;
using Npgsql;
using NpgsqlTypes;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// Client-side cost profile of the query_stats raw window read (<see cref="QueryStatsWindow.BuildRawWindowFileAsync"/>), on
/// rows shaped like the real collect.query_stats: every column non-null where the collector fills it, 90-char hex
/// sql_handle/plan_handle, 18-char 0x query_hash. Splits the wall time into the Npgsql half (decode + string allocation)
/// and the DuckDB appender half (append + commit to the on-disk temp file). Bench-only: needs Docker and
/// <c>DARLING_EXPORT_TEST_BENCH=1</c>; rows DARLING_EXPORT_TEST_BENCH_ROWS (default 1000000), runs DARLING_EXPORT_TEST_BENCH_RUNS (default 3).
/// </summary>
[Trait("Category", "Slow")]
public sealed class QueryStatsClientCostBenchmarkTests : IClassFixture<RawWindowReadEquivalenceTests.PgFixture>
{
    private static readonly DateTime From = new(2026, 10, 22, 11, 0, 0, DateTimeKind.Utc);

    private readonly ITestOutputHelper output;
    private readonly RawWindowReadEquivalenceTests.PgFixture pg;

    public QueryStatsClientCostBenchmarkTests(ITestOutputHelper output, RawWindowReadEquivalenceTests.PgFixture pg)
    {
        this.output = output;
        this.pg = pg;
    }

    private static ExportOptions Options() => new()
    {
        Store = "bench", FromUtc = From, ToUtc = From.AddHours(1), OutDir = "x", Tables = [],
    };

    /// <summary>A realistic value expression per raw query_stats column (i = generate_series row number).</summary>
    internal static string RealisticExpr(string column) => column switch
    {
        "server_name" => "'sql-server-' || (i % 7)",
        "database_name" => "CASE WHEN i % 50 = 0 THEN NULL ELSE 'database_' || (i % 40) END",
        "query_hash" => "'0x' || upper(substr(md5(i::text), 1, 16))",
        "query_plan_hash" => "'0x' || upper(substr(md5((i % 90000)::text), 1, 16))",
        "host_object_name" => "CASE WHEN i % 4 = 0 THEN NULL ELSE 'dbo.usp_procedure_' || (i % 500) END",
        "collection_time" => "timestamp '2026-10-22 11:00:00' + (i % 3500) * interval '1 second' + (i % 997) * interval '1 microsecond'",
        "sample_interval_seconds" => "60 + (i % 3)::int",
        "query_plan_digest" => "decode(md5(i::text) || md5((i % 90000)::text), 'hex')",
        "query_text_digest" => "decode(md5((i % 70000)::text) || md5('t'), 'hex')",
        "creation_time" => "timestamp '2026-10-20 00:00:00' + i * interval '1 second'",
        "last_execution_time" => "timestamp '2026-10-22 10:00:00' + i * interval '1 millisecond'",
        "sql_handle" => "'0x' || upper(md5(i::text) || md5((i + 1)::text) || substr(md5((i + 2)::text), 1, 24))",
        "plan_handle" => "'0x' || upper(md5((i + 3)::text) || md5((i + 4)::text) || substr(md5((i + 5)::text), 1, 24))",
        "statement_start_offset" => "(i % 4000)::int",
        "statement_end_offset" => "CASE WHEN i % 3 = 0 THEN -1 ELSE (i % 4000 + 200)::int END",
        _ when QueryStatsWindow.DuckDbTypeFor(column) == "BIGINT" => $"(i * {Array.IndexOf(QueryStatsWindow.RawColumns, column) + 7})::bigint",
        _ => throw new NotSupportedException(column),
    };

    private static string PgType(string duckDbType) => duckDbType switch
    {
        "VARCHAR" => "text", "BIGINT" => "bigint", "INTEGER" => "int", "TIMESTAMP" => "timestamp", "BLOB" => "bytea",
        _ => throw new NotSupportedException(duckDbType),
    };

    private void Load(int rows)
    {
        var cols = QueryStatsWindow.RawColumns;
        var r = pg.Psql($"""
            DROP TABLE IF EXISTS collect.query_stats;
            CREATE TABLE collect.query_stats ({string.Join(", ", cols.Select(c => $"{c} {PgType(QueryStatsWindow.DuckDbTypeFor(c))}"))});
            INSERT INTO collect.query_stats SELECT {string.Join(", ", cols.Select(RealisticExpr))} FROM generate_series(1::bigint, {rows}::bigint) i;
            CREATE INDEX ON collect.query_stats (collection_time);
            VACUUM ANALYZE collect.query_stats;
            SELECT pg_size_pretty(pg_total_relation_size('collect.query_stats'));
            """);
        Assert.True(r.code == 0, r.output);
        output.WriteLine($"loaded {rows} rows; table size: {r.output.Trim().Split('\n').LastOrDefault(l => l.Contains("MB") || l.Contains("GB"))}");
    }

    private static NpgsqlCommand Command(NpgsqlConnection c)
    {
        var command = new NpgsqlCommand(SqlBuilder.QueryStatsWindowSql, c);
        command.Parameters.Add(new NpgsqlParameter("from", NpgsqlDbType.Timestamp) { Value = DateTime.SpecifyKind(From, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter("to", NpgsqlDbType.Timestamp) { Value = DateTime.SpecifyKind(From.AddHours(1), DateTimeKind.Unspecified) });
        return command;
    }

    /// <summary>Drain only: the production typed getters, into nothing. <paramref name="text"/> false skips GetString.</summary>
    private static async Task<double> DrainAsync(NpgsqlConnectionStringBuilder b, bool text, bool sync)
    {
        var sw = Stopwatch.StartNew();
        await using var c = await StoreConnectionFactory.OpenAsync(b, default);
        await using var command = Command(c);
        await using var reader = await command.ExecuteReaderAsync(RawWindowAppender.Behavior);
        var types = QueryStatsWindow.RawColumns.Select(QueryStatsWindow.DuckDbTypeFor).ToArray();
        long sink = 0;
        while (sync ? reader.Read() : await reader.ReadAsync())
        {
            for (var i = 0; i < types.Length; i++)
            {
                if (reader.IsDBNull(i)) { continue; }
                switch (types[i])
                {
                    case "BIGINT": sink += reader.GetInt64(i); break;
                    case "INTEGER": sink += reader.GetInt32(i); break;
                    case "VARCHAR": if (text) { sink += reader.GetString(i).Length; } break;
                    case "TIMESTAMP": sink += reader.GetDateTime(i).Ticks; break;
                    case "BLOB": sink += reader.GetFieldValue<byte[]>(i).Length; break;
                }
            }
        }
        GC.KeepAlive(sink);
        return sw.Elapsed.TotalMilliseconds;
    }

    /// <summary>Reads the first <paramref name="count"/> batches of the window into appender batches (not timed).</summary>
    private static async Task<(List<RawWindowAppender.Batch> Batches, RawWindowAppender.Kind[] Kinds)> PrebuildAsync(NpgsqlConnectionStringBuilder b, int count)
    {
        await using var c = await StoreConnectionFactory.OpenAsync(b, default);
        await using var command = Command(c);
        await using var reader = await command.ExecuteReaderAsync(RawWindowAppender.Behavior);
        var types = QueryStatsWindow.RawColumns.Select(QueryStatsWindow.DuckDbTypeFor).ToArray();
        var kinds = types.Select((t, i) => RawWindowAppender.Resolve(t, reader.GetFieldType(i))).ToArray();
        var batches = new List<RawWindowAppender.Batch>();
        var batch = new RawWindowAppender.Batch(kinds);
        while (batches.Count < count && await reader.ReadAsync())
        {
            var r = batch.Rows++;
            for (var i = 0; i < kinds.Length; i++)
            {
                batch.Nulls[i][r] = reader.IsDBNull(i);
                if (batch.Nulls[i][r]) { continue; }
                switch (types[i])
                {
                    case "BIGINT": batch.Longs[i]![r] = reader.GetInt64(i); break;
                    case "INTEGER": batch.Ints[i]![r] = reader.GetInt32(i); break;
                    case "VARCHAR": batch.Strings[i]![r] = reader.GetString(i); break;
                    case "TIMESTAMP": batch.Times[i]![r] = reader.GetDateTime(i); break;
                    case "BLOB": batch.Blobs[i]![r] = reader.GetFieldValue<byte[]>(i); break;
                }
            }
            if (batch.Rows == RawWindowAppender.BatchRows) { batches.Add(batch); batch = new RawWindowAppender.Batch(kinds); }
        }
        return (batches, kinds);
    }

    /// <summary>Append only: the production AppendBatch over cycled prebuilt batches, then the appender close (flush + commit).</summary>
    private static (double AppendMs, double CloseMs, long FileBytes) AppendOnly(List<RawWindowAppender.Batch> batches, RawWindowAppender.Kind[] kinds, int rows, bool inMemory, string? extraSql = null, bool transaction = false)
    {
        var path = Path.Combine(Path.GetTempPath(), $"darling-export-bench-{Guid.NewGuid():N}.duckdb");
        var spill = path + ".spill";
        try
        {
            using var duck = inMemory ? DuckDbSession.OpenInMemory(spill) : DuckDbSession.Open(path);
            using (var create = duck.CreateCommand())
            {
                create.CommandText = (extraSql ?? "") + $"CREATE TABLE query_stats_raw ({string.Join(", ", QueryStatsWindow.RawColumns.Select(c => $"\"{c}\" {QueryStatsWindow.DuckDbTypeFor(c)}"))})";
                create.ExecuteNonQuery();
            }
            var sw = Stopwatch.StartNew();
            double appendMs;
            using var txn = transaction ? duck.BeginTransaction() : null;
            using (var appender = duck.CreateAppender("query_stats_raw"))
            {
                for (var done = 0; done < rows; done += RawWindowAppender.BatchRows)
                {
                    RawWindowAppender.AppendBatch(appender, batches[(done / RawWindowAppender.BatchRows) % batches.Count], kinds, null);
                }
                appendMs = sw.Elapsed.TotalMilliseconds;
            }
            txn?.Commit();
            var closeMs = sw.Elapsed.TotalMilliseconds - appendMs;
            duck.Close();
            return (appendMs, closeMs, inMemory ? 0 : new FileInfo(path).Length);
        }
        finally { DuckDbSession.DeleteTempDatabase(path); DuckDbSession.DeleteSpillDirectory(spill); }
    }

    /// <summary>Managed batches shaped like the realistic rows above (no store needed), so the append half can run on any box.</summary>
    internal static (List<RawWindowAppender.Batch> Batches, RawWindowAppender.Kind[] Kinds) SyntheticBatches(int count)
    {
        var types = QueryStatsWindow.RawColumns.Select(QueryStatsWindow.DuckDbTypeFor).ToArray();
        var kinds = types.Select(t => RawWindowAppender.Resolve(t, t switch
        {
            "BIGINT" => typeof(long), "INTEGER" => typeof(int), "VARCHAR" => typeof(string), "TIMESTAMP" => typeof(DateTime), _ => typeof(byte[]),
        })).ToArray();
        static string Hex(long seed, int chars)
        {
            var sb = new System.Text.StringBuilder("0x", chars + 2);
            var x = (ulong)seed * 0x9E3779B97F4A7C15UL;
            while (sb.Length < chars + 2) { x ^= x >> 29; x *= 0xBF58476D1CE4E5B9UL; sb.Append((x >> 32).ToString("X8", CultureInfo.InvariantCulture)); }
            return sb.ToString(0, chars + 2);
        }
        var batches = new List<RawWindowAppender.Batch>();
        long i = 0;
        for (var bi = 0; bi < count; bi++)
        {
            var b = new RawWindowAppender.Batch(kinds) { Rows = RawWindowAppender.BatchRows };
            for (var r = 0; r < b.Rows; r++, i++)
            {
                for (var c = 0; c < kinds.Length; c++)
                {
                    var col = QueryStatsWindow.RawColumns[c];
                    b.Nulls[c][r] = (col == "database_name" && i % 50 == 0) || (col == "host_object_name" && i % 4 == 0);
                    if (b.Nulls[c][r]) { continue; }
                    switch (types[c])
                    {
                        case "BIGINT": b.Longs[c]![r] = i * (c + 7); break;
                        case "INTEGER": b.Ints[c]![r] = (int)(i % 4000) + c; break;
                        case "TIMESTAMP": b.Times[c]![r] = new DateTime(2026, 10, 22, 11, 0, 0).AddSeconds(i % 3500).AddTicks((i % 997) * 10 + c); break;
                        case "BLOB": var blob = new byte[32]; new Random((int)(i * 31 + c)).NextBytes(blob); b.Blobs[c]![r] = blob; break;
                        default:
                            b.Strings[c]![r] = col switch
                            {
                                "server_name" => "sql-server-" + (i % 7),
                                "database_name" => "database_" + (i % 40),
                                "query_hash" => Hex(i, 16),
                                "query_plan_hash" => Hex(i % 90000 + 1_000_000_007, 16),
                                "host_object_name" => "dbo.usp_procedure_" + (i % 500),
                                "sql_handle" => Hex(i + 2_000_000_011, 88),
                                _ => Hex(i + 3_000_000_019, 88),
                            };
                            break;
                    }
                }
            }
            batches.Add(b);
        }
        return (batches, kinds);
    }

    [Fact]
    public void Benchmark_query_stats_append_half()
    {
        if (Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_BENCH") != "1") { return; }
        var rows = int.Parse(Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_BENCH_ROWS") ?? "1000000", CultureInfo.InvariantCulture);
        var runs = int.Parse(Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_BENCH_RUNS") ?? "3", CultureInfo.InvariantCulture);
        var (batches, kinds) = SyntheticBatches(16);
        var variants = new (string Name, bool InMemory, string? Sql, bool Txn)[]
        {
            ("on-disk (current)", false, null, false),
            ("on-disk, one explicit transaction", false, null, true),
            ("on-disk, checkpoint_threshold 1GB", false, "SET checkpoint_threshold = '1GB'; ", false),
            ("in-memory", true, null, false),
        };
        var results = new Dictionary<string, List<double>>();
        void Add(string k, double v) { if (!results.TryGetValue(k, out var l)) { results[k] = l = []; } l.Add(v); }
        for (var run = 0; run <= runs; run++)
        {
            foreach (var v in variants)
            {
                var res = AppendOnly(batches, kinds, rows, v.InMemory, v.Sql, v.Txn);
                if (run == 0) { continue; }
                Add($"append half, {v.Name}: AppendBatch", res.AppendMs); Add($"append half, {v.Name}: close+commit", res.CloseMs);
                Add($"append half, {v.Name}: total", res.AppendMs + res.CloseMs);
            }
        }
        output.WriteLine($"{Environment.OSVersion}; rows {rows}; runs {runs} after one warm-up; median ms");
        foreach (var (k, v) in results) { v.Sort(); output.WriteLine($"BENCH | {k} | {v[v.Count / 2]:F0} | min {v[0]:F0} max {v[^1]:F0}"); }
    }

    [Fact]
    public async Task Benchmark_query_stats_window_client_costs()
    {
        if (Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_BENCH") != "1" || pg.Builder is null) { return; }
        var rows = int.Parse(Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_BENCH_ROWS") ?? "1000000", CultureInfo.InvariantCulture);
        var runs = int.Parse(Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_BENCH_RUNS") ?? "3", CultureInfo.InvariantCulture);
        Load(rows);
        var bigBuffer = new NpgsqlConnectionStringBuilder(pg.Builder.ConnectionString) { ReadBufferSize = 1 << 20 };
        var (batches, kinds) = await PrebuildAsync(pg.Builder, 16);

        var results = new Dictionary<string, List<double>>();
        void Add(string k, double v) { if (!results.TryGetValue(k, out var l)) { results[k] = l = []; } l.Add(v); }
        for (var run = 0; run <= runs; run++)
        {
            var warm = run == 0;
            var sw = Stopwatch.StartNew();
            var path = await QueryStatsWindow.BuildRawWindowFileAsync(pg.Builder, Options(), default);
            var e2e = sw.Elapsed.TotalMilliseconds;
            var drain = RawWindowAppender.LastDrainMs;
            var size = new FileInfo(path).Length;
            QueryStatsWindow.TryDeleteTempFile(path);
            sw.Restart();
            path = await QueryStatsWindow.BuildRawWindowFileAsync(bigBuffer, Options(), default);
            var e2eBig = sw.Elapsed.TotalMilliseconds;
            QueryStatsWindow.TryDeleteTempFile(path);
            var dText = await DrainAsync(pg.Builder, text: true, sync: false);
            var dNoText = await DrainAsync(pg.Builder, text: false, sync: false);
            var dSync = await DrainAsync(pg.Builder, text: true, sync: true);
            var dBig = await DrainAsync(bigBuffer, text: true, sync: false);
            var disk = AppendOnly(batches, kinds, rows, inMemory: false);
            var mem = AppendOnly(batches, kinds, rows, inMemory: true);
            var t1 = AppendOnly(batches, kinds, rows, inMemory: false, "SET threads = 1; ");
            if (warm) { output.WriteLine($"warm-up done; temp file {size / 1048576} MB"); continue; }
            Add("e2e BuildRawWindowFileAsync", e2e); Add("  of which socket drain (LastDrainMs)", drain); Add("e2e, ReadBufferSize 1 MB", e2eBig);
            Add("drain only, typed getters", dText); Add("drain only, text columns skipped", dNoText); Add("drain only, sync Read()", dSync); Add("drain only, ReadBufferSize 1 MB", dBig);
            Add("append only, on-disk: AppendBatch", disk.AppendMs); Add("append only, on-disk: appender close", disk.CloseMs);
            Add("append only, in-memory: AppendBatch", mem.AppendMs); Add("append only, in-memory: appender close", mem.CloseMs);
            Add("append only, on-disk threads=1: AppendBatch", t1.AppendMs); Add("append only, on-disk threads=1: close", t1.CloseMs);
            Add("on-disk file MB", disk.FileBytes / 1048576.0);
        }
        output.WriteLine($"rows {rows}; runs {runs} after one warm-up; median ms");
        foreach (var (k, v) in results) { v.Sort(); output.WriteLine($"BENCH | {k} | {v[v.Count / 2]:F0} | min {v[0]:F0} max {v[^1]:F0}"); }
    }
}
