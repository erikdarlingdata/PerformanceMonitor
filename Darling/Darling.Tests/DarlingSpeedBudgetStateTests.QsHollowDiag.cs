using System;
using System.Collections;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.DarlingFirstCallBudgetHarness;

namespace Darling.Tests;

public sealed partial class DarlingSpeedBudgetStateTests
{
    [Fact]
    public async Task Diag_QsHollow()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG");
        var lines = new List<string>();
        void L(string s) => lines.Add(s.Length > 215 ? s[..215] : s);
        var priorLogging = await PriorLoggingAsync(BaseConnectionString!, ct);
        DarlingSeeded? seeded = null;
        try
        {
            var end = DateTime.UtcNow;
            seeded = await DarlingSpeedBudgetStore.SeedAsync(BaseConnectionString!, end, 0.01, new DarlingSpeedBudgetState(), ct);
            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using var cn = new NpgsqlConnection(seeded.ConnectionString);
            await cn.OpenAsync(ct);
            async Task<string> Q(string sql)
            {
                try
                {
                    await using var c = new NpgsqlCommand(sql, cn);
                    await using var r = await c.ExecuteReaderAsync(ct);
                    var parts = new List<string>();
                    while (await r.ReadAsync(ct))
                    {
                        var vals = new List<string>();
                        for (var i = 0; i < r.FieldCount; i++) vals.Add(r.IsDBNull(i) ? "null" : Convert.ToString(r.GetValue(i)) ?? "");
                        parts.Add(string.Join("|", vals));
                    }
                    return string.Join(" ; ", parts);
                }
                catch (Exception ex) { return "ERR " + ex.Message.Split('\n')[0]; }
            }

            var facts = new StoreFacts(seeded.ConnectionString);
            await facts.LoadAsync(ct);
            var cols = (IDictionary)typeof(StoreFacts).GetField("_columns", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(facts)!;
            foreach (var col in new[] { "query_id", "database_name", "plan_id" })
            {
                var order = new List<string>();
                foreach (var item in (IEnumerable)cols[col]!) order.Add((string)item.GetType().GetField("Item1")!.GetValue(item)!);
                L($"ORDER {col}: " + string.Join(",", order.Take(5)));
                L($"BUSIEST {col} = {await facts.BusiestAsync(col, busy.ServerId, ct)}");
            }

            var s = busy.ServerId;
            L("start/end " + seeded.StartUtc.ToString("o") + " " + seeded.EndUtc.ToString("o"));
            foreach (var t in new[] { "query_store_stats", "query_store_interval_wide" })
            {
                L($"{t}: " + await Q($"SELECT count(*), min(collection_time)::date, max(collection_time)::date, count(DISTINCT query_id), count(DISTINCT database_name), min(query_id), max(query_id) FROM collect.{t} WHERE server_id={s}"));
                L($"{t} per day: " + await Q($"SELECT collection_time::date, count(*), count(DISTINCT query_id) FROM collect.{t} WHERE server_id={s} GROUP BY 1 ORDER BY 1"));
            }
            L("plan_map: " + await Q($"SELECT count(*), min(plan_id), max(plan_id), count(DISTINCT database_name) FROM collect.query_store_plan_map WHERE server_id={s}"));
            L("qs_text: " + await Q($"SELECT count(*), min(query_id), max(query_id) FROM collect.query_store_text WHERE server_id={s}"));

            var qid = await facts.BusiestAsync("query_id", s, ct);
            var db = await facts.BusiestAsync("database_name", s, ct);
            L($"PAIR query_id {qid} db {db}: stats all/24h/7d " + await Q(
                $"SELECT count(*), count(*) FILTER (WHERE collection_time >= TIMESTAMP '{seeded.EndUtc:yyyy-MM-dd HH:mm:ss}' - interval '24 hours'), count(*) FILTER (WHERE collection_time >= TIMESTAMP '{seeded.EndUtc:yyyy-MM-dd HH:mm:ss}' - interval '7 days') FROM collect.query_store_stats WHERE server_id={s} AND query_id={qid} AND database_name='{db}'"));
            L($"qid {qid} dbs in stats: " + await Q($"SELECT database_name, count(*) FROM collect.query_store_stats WHERE server_id={s} AND query_id={qid} GROUP BY 1"));
            L($"qid {qid} plans: " + await Q($"SELECT plan_id, count(*) FROM collect.query_store_stats WHERE server_id={s} AND query_id={qid} GROUP BY 1 ORDER BY 2 DESC LIMIT 3"));
            L($"plan_map for db {db}: " + await Q($"SELECT count(*), min(plan_id), max(plan_id) FROM collect.query_store_plan_map WHERE server_id={s} AND database_name='{db}'"));
            L("busiest from query_store_stats: " + await Q($"SELECT v, c FROM (SELECT query_id::text v, count(*) c FROM (SELECT query_id FROM collect.query_store_stats WHERE server_id={s} LIMIT 20000) x GROUP BY 1) y ORDER BY c DESC, v LIMIT 3"));
            L("busiest from wide: " + await Q($"SELECT v, c FROM (SELECT query_id::text v, count(*) c FROM (SELECT query_id FROM collect.query_store_interval_wide WHERE server_id={s} LIMIT 20000) x GROUP BY 1) y ORDER BY c DESC, v LIMIT 3"));
            L("coverage: " + await Q($"SELECT filled_since, applied_through FROM collect.query_store_interval_wide_coverage WHERE server_id={s}"));

            await using var ds = NpgsqlDataSource.Create(seeded.ConnectionString);
            foreach (var hours in new[] { 24, 168 })
            {
                var e = seeded.EndUtc;
                var st = e.AddHours(-hours);
                var r1 = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(ds, s, st, e, DatabaseFilter.All, 51, st.AddDays(-7), null, ct);
                L($"REGR {hours}h as run: source {r1.Source} rows {r1.Rows.Count}");
            }

            await Q($"DELETE FROM collect.query_store_interval_wide_coverage WHERE server_id={s}");
            foreach (var hours in new[] { 24, 168 })
            {
                var e = seeded.EndUtc;
                var st = e.AddHours(-hours);
                var r1 = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(ds, s, st, e, DatabaseFilter.All, 51, st.AddDays(-7), null, ct);
                L($"REGR {hours}h coverage deleted (raw): source {r1.Source} rows {r1.Rows.Count}");
            }
        }
        catch (Exception ex)
        {
            L("EXC " + ex.GetType().Name + " " + ex.Message.Split('\n')[0]);
        }
        finally
        {
            File.WriteAllLines("diag.txt", lines);
            if (seeded is not null) await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            await RestoreLoggingAsync(BaseConnectionString!, priorLogging);
        }
    }
}
