using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;
namespace PerformanceMonitorLite.Tests;
public sealed class TempRealStoreTimingTests
{
    [Fact]
    public async Task Run()
    {
        var ct = TestContext.Current.CancellationToken;
        const string root = @"C:\runner\m14683\work\";
        using var init = new DuckDbInitializer(root + "monitor.duckdb");
        await init.CreateArchiveViewsAsync();
        var svc = new LocalDataService(init);
        var log = new List<string>();
        async Task<List<object>> Q(string sql, params object[] ps)
        {
            using var c = init.CreateConnection(); await c.OpenAsync(ct); using var k = c.CreateCommand(); k.CommandText = sql;
            foreach (var p in ps) k.Parameters.Add(new DuckDBParameter { Value = p });
            using var r = await k.ExecuteReaderAsync(ct); var l = new List<object>(); while (await r.ReadAsync(ct)) l.Add(r.GetValue(0)); return l;
        }
        log.Add(string.Join(",", await Q("select current_setting('memory_limit') || ' ' || current_setting('threads')")));
        string Rel(int n) => StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type IN (" + string.Join(", ", Enumerable.Range(4, n).Select(i => "$" + i)) + ") AND event_xml IS NOT NULL");
        object[] P(int s, DateTime a, DateTime b, string t) => new object[] { s, a, b }.Concat(SystemHealthParser.StoredTypes(t)).ToArray();
        async Task<List<string>> Old(int s, DateTime a, DateTime b, string t) => (await Q($"SELECT event_xml FROM {Rel(SystemHealthParser.StoredTypes(t).Length)} AS ev ORDER BY event_time DESC", P(s, a, b, t))).Cast<string>().ToList();
        async Task<long> OldCount(int s, DateTime a, DateTime b, string t) => Convert.ToInt64((await Q($"SELECT COUNT(*) FROM {Rel(SystemHealthParser.StoredTypes(t).Length)} AS ev", P(s, a, b, t)))[0]);
        const string D = SystemHealthParser.SpServerDiagnosticsEvent, SC = SystemHealthParser.SchedulerMonitorEvent, WA = SystemHealthParser.WaitInfoEvent;
        var servers = (await Q("select server_id from v_system_health_events group by 1 order by count(*) desc")).Select(Convert.ToInt32).ToList();
        var hot = (DateTime)(await Q("select max(event_time) from system_health_events"))[0];
        var lo = (DateTime)(await Q("select min(event_time) from system_health_events"))[0];
        async Task<string> T(Func<Task<int>> f)
        {
            var l = new List<double>(); var n = 0;
            for (var i = 0; i < 6; i++) { var w = Stopwatch.StartNew(); n = await f(); if (i > 0) l.Add(w.Elapsed.TotalMilliseconds); }
            l.Sort(); return $"{l[2],7:F0} ({l[0]:F0}-{l[4]:F0}) n={n}";
        }
        var S = servers[0];
        async Task Tools(string lab, DateTime e)
        {
            var a = e.AddHours(-24);
            async Task One(string n, string t, Func<List<string>, int> parse, Func<Task<int>> now)
            {
                var o = await T(async () => { var k = parse(await Old(S, a, e, t)); if (k == 0) await OldCount(S, a, e, t); return k; });
                var w = await T(async () => { var k = await now(); if (k == 0) await svc.CountSystemHealthEventsAsync(S, t, 24, e); return k; });
                log.Add($"{lab,-14} {n,-10} old {o}   new {w}");
            }
            await One("memory", D, x => x.Select(SystemHealthParser.ParseMemoryConditions).Count(r => r != null && SystemHealthSignificance.IsSignificant(r)), async () => (await svc.GetMemoryConditionsAsync(S, fromDate: a, toDate: e)).Count);
            await One("cpu", D, x => x.Select(SystemHealthParser.ParseCpuTasks).Count(r => r != null && SystemHealthSignificance.IsSignificant(r)), async () => (await svc.GetCpuTasksAsync(S, fromDate: a, toDate: e)).Count);
            await One("io", D, x => x.SelectMany(SystemHealthParser.ParseIoIssues).Count(SystemHealthSignificance.IsSignificant), async () => (await svc.GetIoIssuesAsync(S, fromDate: a, toDate: e)).Count);
            await One("system", D, x => x.Select(SystemHealthParser.ParseSystemHealth).Count(r => r != null), async () => (await svc.GetSystemHealthAsync(S, fromDate: a, toDate: e)).Count);
            await One("scheduler", SC, x => x.Select(SystemHealthParser.ParseSchedulerIssue).Count(r => r != null && SystemHealthSignificance.IsSignificant(r)), async () => (await svc.GetSchedulerIssuesAsync(S, fromDate: a, toDate: e)).Count);
            await One("waits", WA, x => x.Select(SystemHealthParser.ParseSignificantWait).Count(r => r != null && SystemHealthSignificance.IsSignificant(r)), async () => (await svc.GetSignificantWaitsAsync(S, fromDate: a, toDate: e)).Count);
        }
        await Tools("idle hot+arch", hot);
        await Tools("idle archived", lo);
        using (var stop = new System.Threading.CancellationTokenSource())
        {
            var load = Enumerable.Range(0, 3).Select(i => Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                    await Q("select max(length(event_xml)) from v_system_health_events where server_id = $1 and event_time > $2", servers[i % servers.Count], hot.AddDays(-5));
            }, ct)).ToArray();
            await Tools("busy hot+arch", hot);
            stop.Cancel();
            await Task.WhenAll(load);
        }
        int windows = 0, bad = 0, nonEmpty = 0;
        foreach (var s in servers) foreach (var e in new[] { hot, lo, lo.AddHours(3), new DateTime(2026, 12, 20), new DateTime(2026, 11, 20) }) foreach (var h in new[] { 1, 6, 24, 168 }) foreach (var t in new[] { D, SC, WA })
        {
            var o = await Old(s, e.AddHours(-h), e, t); var n = await svc.ReadSystemHealthEventXmlAsync(s, e.AddHours(-h), e, t);
            var c = Convert.ToInt64((await Q(LocalDataService.SystemHealthEventCountSql(SystemHealthParser.StoredTypes(t).Length), P(s, e.AddHours(-h), e, t)))[0]);
            windows++; if (o.Count > 0) nonEmpty++;
            if (c != o.Count || !o.Order(StringComparer.Ordinal).SequenceEqual(n.Order(StringComparer.Ordinal))) bad++;
        }
        log.Add($"windows {windows} nonempty {nonEmpty} differing {bad}");
        File.WriteAllLines(@"C:\runner\m14683\out.txt", log);
    }
}
