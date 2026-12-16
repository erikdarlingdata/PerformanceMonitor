using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace Lite.Tests;

[Collection("timing")]
public sealed class L11246TimingHarness
{
    [Fact]
    public async Task Timing()
    {
        var token = TestContext.Current.CancellationToken;
        var folder = Path.Combine(Path.GetTempPath(), "l11246_" + Guid.NewGuid().ToString("N")[..6]);
        Directory.CreateDirectory(folder);
        var lines = new List<string>();
        try
        {
            var files = new List<(string Path, bool[] Served)>();
            using (var c = new DuckDBConnection("DataSource=:memory:"))
            {
                await c.OpenAsync(token);
                for (var i = 0; i < 22; i++)
                {
                    var path = Path.Combine(folder, $"202601{i + 1:00}.h{i}.v1.parquet").Replace("\\", "/");
                    PlanRegressionReducedSourceTests.WriteSyntheticDayFile(c, path, i, 24000, 42);
                    files.Add((path, new[] { true, true }));
                }
            }

            var context = new AnalysisContext { ServerId = 9994, ServerName = "SRV", TimeRangeStart = DateTime.UtcNow.AddHours(-4), TimeRangeEnd = DateTime.UtcNow };
            var strings = new DuckDbFactCollector.PlanRegressionStoreState();
            var names = new[] { "old", "A plain", "B ordered", "C threads1" };
            var times = names.ToDictionary(n => n, _ => new List<double>());
            var results = new Dictionary<string, Dictionary<(string, long, string?, long?, string?, string?), DuckDbFactCollector.BucketPartial>[]>();
            for (var run = 0; run < 9; run++)
            {
                foreach (var name in names)
                {
                    var sw = Stopwatch.StartNew();
                    using var connection = new DuckDBConnection("DataSource=:memory:");
                    await connection.OpenAsync(token);
                    Dictionary<(string, long, string?, long?, string?, string?), DuckDbFactCollector.BucketPartial>[] sums;
                    if (name == "old")
                    {
                        sums = [new(), new()];
                        foreach (var (path, _) in files)
                        {
                            var rows = (await DuckDbFactCollector.ReadDayFileRowsAsync(connection, path, context, strings, token))!;
                            DuckDbFactCollector.MergeInto(sums[0], rows);
                            DuckDbFactCollector.MergeInto(sums[1], rows);
                        }
                    }
                    else
                    {
                        if (name == "C threads1")
                        {
                            using var p = connection.CreateCommand();
                            p.CommandText = "SET threads = 1";
                            p.ExecuteNonQuery();
                        }

                        sums = await DuckDbFactCollector.ReadDayFileSumsAsync(connection, files, context, strings, token, name == "B ordered" ? " ORDER BY filename" : "");
                    }

                    sw.Stop();
                    times[name].Add(sw.Elapsed.TotalMilliseconds);
                    results[name] = sums;
                }
            }

            foreach (var name in names)
            {
                var t = times[name].OrderBy(x => x).ToList();
                var diff = name == "old" ? 0 : results[name][0].Count(kv => !results["old"][0].TryGetValue(kv.Key, out var o) || !o.Equals(kv.Value));
                lines.Add($"{name}: median {t[t.Count / 2]:0} ms, min {t[0]:0}, max {t[^1]:0}, keys {results[name][0].Count}, rows differing from old {diff}, first run {times[name][0]:0}");
            }
        }
        catch (Exception ex)
        {
            lines.Add("EXCEPTION " + ex);
        }
        finally
        {
            File.WriteAllLines(Path.Combine(Path.GetTempPath(), "l11246-timing.txt"), lines);
            try { Directory.Delete(folder, true); } catch (IOException) { }
        }
    }
}
