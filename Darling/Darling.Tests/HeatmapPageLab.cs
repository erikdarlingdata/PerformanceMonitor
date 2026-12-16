using System;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

public sealed class HeatmapPageLab
{
    [Fact]
    public async Task Lab()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin) || Environment.GetEnvironmentVariable("PM_HEATLAB") != "1", "lab");
        var ct = CancellationToken.None;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_HEATLAB_SCALE") ?? "0.3", System.Globalization.CultureInfo.InvariantCulture);
        var w = Stopwatch.StartNew();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin!, DateTime.UtcNow, scale, phases: null, ct);
        Console.WriteLine($"KEEP: seeded in {w.Elapsed.TotalSeconds:0}s qs rows {seeded.RowsByTable["query_stats"]}");
        try
        {
            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using var ds = NpgsqlDataSource.Create(seeded.ConnectionString);
            await using (var c = await ds.OpenConnectionAsync(ct))
            {
                await using var v = new NpgsqlCommand("VACUUM ANALYZE collect.query_stats", c) { CommandTimeout = 600 };
                await v.ExecuteNonQueryAsync(ct);
                await using var n = new NpgsqlCommand($"SELECT count(*), count(query_text), count(DISTINCT query_hash), pg_size_pretty(pg_total_relation_size('collect.query_stats')) FROM collect.query_stats WHERE server_id={busy.ServerId} AND collection_time > now() - interval '24 hours'", c);
                await using var r = await n.ExecuteReaderAsync(ct);
                await r.ReadAsync(ct);
                Console.WriteLine($"KEEP: 24h busy rows {r.GetValue(0)} inline text {r.GetValue(1)} hashes {r.GetValue(2)} size {r.GetValue(3)}");
            }

            var end = DateTime.UtcNow;
            var start = end.AddHours(-24);
            foreach (var (label, bucket, limit) in new[] { ("page", 10, 1000), ("direct", 5, 100) })
            {
                for (var i = 0; i < 2; i++)
                {
                    w.Restart();
                    var json = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(ds, busy.ServerName, 24, null, DatabaseFilter.One(null), bucket, limit, null, false, null, ct);
                    Console.WriteLine($"KEEP: {label} call {i} {w.ElapsedMilliseconds} ms, {json.Length} bytes, {json[..Math.Min(json.Length, 0)]}");
                }
            }

            var sql = DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration);
            await using (var c = await ds.OpenConnectionAsync(ct))
            {
                await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, c) { CommandTimeout = 600 };
                DarlingMcpReadParameters.AddWindow(cmd, busy.ServerId, start, end);
                cmd.Parameters.Add(DatabaseFilter.One(null).Parameter());
                cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 10 });
                cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1001 });
                await using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    var line = r.GetString(0);
                    if (line.Contains("Sort") || line.Contains("Scan") || line.Contains("Aggregate") || line.Contains("Buffers") || line.Contains("Execution") || line.Contains("Planning") || line.Contains("Gather") || line.Contains("Workers"))
                        Console.WriteLine("KEEP: " + line.Trim()[..Math.Min(line.Trim().Length, 200)]);
                }
            }
        }
        finally
        {
            await DarlingSpeedBudgetStore.DropAsync(seeded, ct);
        }
    }
}
