// THROWAWAY lab for #11777 (file I/O trend and FinOps utilization read). Removed before the PR is pushed.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("timing")]
public sealed class FileIoLab11777b
{
    private sealed class Capture : ILoggerProvider, ILogger
    {
        public readonly List<string> Lines = new();
        public ILogger CreateLogger(string categoryName) => this;
        public void Dispose() { }
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var m = formatter(state, exception);
            if (m.Contains("duration=", StringComparison.Ordinal) && m.Contains("Command execution completed", StringComparison.Ordinal))
            {
                lock (Lines) Lines.Add(m);
            }
        }
    }

    private static void K(string s) => Console.WriteLine("KEEP: " + s);

    private static string Short(string m)
    {
        var d = Regex.Match(m, @"duration=(\d+)ms");
        var sql = Regex.Replace(m[(m.IndexOf("):", StringComparison.Ordinal) + 2)..], @"\s+", " ").Trim();
        return $"{d.Groups[1].Value,5} ms  {sql[..Math.Min(sql.Length, 110)]}";
    }

    [Fact]
    public async Task Lab()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin) || Environment.GetEnvironmentVariable("PM_LAB") != "1", "lab");
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") ?? "0.12", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow;
        var state = new DarlingSpeedBudgetState();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin!, end, scale, state, ct);
        try
        {
            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            K($"seeded scale {scale}: file_io_stats rows {seeded.RowsByTable.GetValueOrDefault("file_io_stats")}");

            var cap = new Capture();
            var factory = LoggerFactory.Create(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(cap));
            var builder = new NpgsqlDataSourceBuilder(seeded.ConnectionString);
            builder.UseLoggerFactory(factory);
            await using var ds = builder.Build();

            // First calls of the two tools with this branch's code.
            foreach (var hours in new[] { 168, 24 })
            {
                cap.Lines.Clear();
                var sw = Stopwatch.StartNew();
                var json = await DarlingMcpTrendTools.GetFileIoTrend(ds, busy.ServerName, hours, null, null, null, ct);
                K($"get_file_io_trend {hours}h first call {sw.ElapsedMilliseconds} ms, {json.Length} bytes");
                foreach (var l in cap.Lines.ToArray().Select(Short).OrderByDescending(x => int.Parse(x[..5].Trim(), CultureInfo.InvariantCulture)).Take(3)) K("   " + l);
            }

            cap.Lines.Clear();
            var sw2 = Stopwatch.StartNew();
            var fj = await DarlingMcpFinOpsRecommendationsTools.GetFinOpsRecommendations(ds, busy.ServerName, null, ct);
            K($"get_finops_recommendations first call {sw2.ElapsedMilliseconds} ms, {fj.Length} bytes, utilization statements run {cap.Lines.Count(l => l.Contains("AS avg_cpu_pct", StringComparison.Ordinal))}");
            foreach (var l in cap.Lines.ToArray().Select(Short).OrderByDescending(x => int.Parse(x[..5].Trim(), CultureInfo.InvariantCulture)).Take(4)) K("   " + l);

            await using var c = new NpgsqlConnection(seeded.ConnectionString);
            await c.OpenAsync(ct);
            var devSql = FileIoTrendPreAggregateLiveTests.StatementBeforePreAggregation;
            var newSql = DarlingTrendReader.FileIoTrendSql;

            foreach (var (hours, bucket) in new[] { (168, 120), (24, 30) })
            {
                var start = end.AddHours(-hours);
                await Explain(c, $"{hours}h dev", devSql, busy.ServerId, start, end, bucket, ct);
                await Explain(c, $"{hours}h new", newSql, busy.ServerId, start, end, bucket, ct);
                var td = new List<long>(); var tn = new List<long>();
                for (var i = 0; i < 9; i++)
                {
                    td.Add(await TimeAsync(c, devSql, busy.ServerId, start, end, bucket, ct));
                    tn.Add(await TimeAsync(c, newSql, busy.ServerId, start, end, bucket, ct));
                }

                K($"{hours}h interleaved x9: dev {Med(td)} | new {Med(tn)}");
            }

            // Equality, with NULL database and NULL file type series added to the busy server after the timings.
            await Exec(c, @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT collection_id + 7, collection_time, server_id, server_name, NULL, 'orphan0', file_type, 10, 10, 900000, 900000, 300
FROM (SELECT DISTINCT ON (collection_time) * FROM file_io_stats WHERE server_id = $1 AND collection_time > $2 ORDER BY collection_time) x", ct, busy.ServerId, DateTime.SpecifyKind(end.AddHours(-170), DateTimeKind.Unspecified));
            await Exec(c, @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT collection_id + 8, collection_time, server_id, server_name, database_name, 'orphan1', NULL, 10, 10, 800000, 800000, 300
FROM (SELECT DISTINCT ON (collection_time) * FROM file_io_stats WHERE server_id = $1 AND collection_time > $2 ORDER BY collection_time) x", ct, busy.ServerId, DateTime.SpecifyKind(end.AddHours(-170), DateTimeKind.Unspecified));
            var names = new List<string>();
            await using (var nc = new NpgsqlCommand("SELECT DISTINCT database_name FROM file_io_stats WHERE server_id = $1 AND database_name IS NOT NULL ORDER BY 1 LIMIT 3", c))
            {
                nc.Parameters.AddWithValue(busy.ServerId);
                await using var r = await nc.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct)) names.Add(r.GetString(0));
            }

            var filters = new[] { DatabaseFilter.All, DatabaseFilter.Of(names.Take(2)), DatabaseFilter.One(names[0]) };
            foreach (var hours in new[] { 1, 6, 24, 72, 168 })
            {
                long rows = 0, diff = 0;
                foreach (var f in filters)
                {
                    foreach (var (charted, bucket) in new[] { (5, 60), (2, 1440) })
                    {
                        var start = end.AddHours(-hours);
                        rows += await Count(c, devSql, busy.ServerId, start, end, f, charted, bucket, ct);
                        diff += await Count(c, "(" + devSql + ") EXCEPT (" + newSql + ")", busy.ServerId, start, end, f, charted, bucket, ct);
                        diff += await Count(c, "(" + newSql + ") EXCEPT (" + devSql + ")", busy.ServerId, start, end, f, charted, bucket, ct);
                    }
                }

                K($"equality {hours}h: 6 filter/bucket combos, dev rows {rows}, EXCEPT diff rows {diff}");
            }
        }
        finally
        {
            await DarlingSpeedBudgetStore.DropAsync(seeded, default);
        }
    }

    private static NpgsqlCommand Cmd(NpgsqlConnection c, string sql, int serverId, DateTime start, DateTime end, DatabaseFilter f, int charted, int bucket)
    {
        var cmd = new NpgsqlCommand(sql, c);
        DarlingMcpReadParameters.AddWindow(cmd, serverId, start, end);
        cmd.Parameters.Add(f.Parameter());
        DarlingMcpReadParameters.AddInt(cmd, charted);
        DarlingMcpReadParameters.AddInt(cmd, bucket);
        cmd.CommandTimeout = 600;
        return cmd;
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct, params object[] p)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        foreach (var x in p) cmd.Parameters.AddWithValue(x);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> Count(NpgsqlConnection c, string sql, int serverId, DateTime start, DateTime end, DatabaseFilter f, int charted, int bucket, CancellationToken ct)
    {
        await using var cmd = Cmd(c, "SELECT count(*) FROM (" + sql + ") x", serverId, start, end, f, charted, bucket);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> TimeAsync(NpgsqlConnection c, string sql, int serverId, DateTime start, DateTime end, int bucket, CancellationToken ct)
    {
        await using var cmd = Cmd(c, sql, serverId, start, end, DatabaseFilter.All, 5, bucket);
        var sw = Stopwatch.StartNew();
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct)) { }
        return sw.ElapsedMilliseconds;
    }

    private static string Med(List<long> v) { var s = v.OrderBy(x => x).ToList(); return $"median {s[s.Count / 2]} ms (range {s[0]}-{s[^1]})"; }

    private static void Walk(JsonElement node, ref long decompressed, ref long window, ref long sort, ref long agg)
    {
        var type = node.TryGetProperty("Node Type", out var t) ? t.GetString() : "";
        var loops = node.TryGetProperty("Actual Loops", out var l) ? l.GetInt64() : 1;
        var rows = (long)Math.Round(node.GetProperty("Actual Rows").GetDouble() * loops);
        if (type == "Custom Scan" && node.TryGetProperty("Custom Plan Provider", out var p) && p.GetString() is "ColumnarScan" or "DecompressChunk")
            decompressed += rows + (node.TryGetProperty("Rows Removed by Filter", out var rm) ? rm.GetInt64() : 0);
        else if (type == "WindowAgg") window += rows;
        else if (type == "Sort") sort += rows;
        else if (type is "HashAggregate" or "GroupAggregate") agg += rows;
        if (node.TryGetProperty("Plans", out var kids)) foreach (var k in kids.EnumerateArray()) Walk(k, ref decompressed, ref window, ref sort, ref agg);
    }

    private static async Task Explain(NpgsqlConnection c, string label, string sql, int serverId, DateTime start, DateTime end, int bucket, CancellationToken ct)
    {
        await using var cmd = Cmd(c, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, serverId, start, end, DatabaseFilter.All, 5, bucket);
        using var doc = JsonDocument.Parse((string)(await cmd.ExecuteScalarAsync(ct))!);
        var root = doc.RootElement[0];
        var plan = root.GetProperty("Plan");
        long dec = 0, win = 0, srt = 0, agg = 0;
        Walk(plan, ref dec, ref win, ref srt, ref agg);
        var hit = plan.TryGetProperty("Shared Hit Blocks", out var h) ? h.GetInt64() : 0;
        var read = plan.TryGetProperty("Shared Read Blocks", out var r) ? r.GetInt64() : 0;
        K($"explain {label}: exec {root.GetProperty("Execution Time").GetDouble():F0} ms, plan {root.GetProperty("Planning Time").GetDouble():F0} ms, buffers hit+read {hit + read}, decompressed rows {dec}, window rows {win}, sort rows {srt}, aggregate rows {agg}");
    }
}
