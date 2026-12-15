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

            var s = busy.ServerId;
            var e0 = $"TIMESTAMP '{seeded.EndUtc:yyyy-MM-dd HH:mm:ss}'";
            L("cols: " + await Q("SELECT string_agg(column_name, ',') FROM information_schema.columns WHERE table_schema='collect' AND table_name='query_store_stats' AND (column_name LIKE '%cpu%' OR column_name LIKE '%exec%' OR column_name LIKE '%count%')"));
            L("per day wmean cpu (Regular): " + await Q($"SELECT collection_time::date, round(sum(avg_cpu_time_us::numeric*count_executions)/nullif(sum(count_executions),0)), sum(count_executions) FROM collect.query_store_stats WHERE server_id={s} AND execution_type_desc='Regular' GROUP BY 1 ORDER BY 1"));
            L("per day aborted rows: " + await Q($"SELECT collection_time::date, count(*) FROM collect.query_store_stats WHERE server_id={s} AND execution_type_desc<>'Regular' GROUP BY 1 ORDER BY 1"));
            L("q1 per day wmean cpu: " + await Q($"SELECT collection_time::date, round(sum(avg_cpu_time_us::numeric*count_executions)/nullif(sum(count_executions),0)) FROM collect.query_store_stats WHERE server_id={s} AND query_id=1 AND execution_type_desc='Regular' GROUP BY 1 ORDER BY 1"));
            L("ratio recent24h/baseline8d..1d: n, n>1.25, max, min: " + await Q($"WITH r AS (SELECT query_id, database_name, sum(avg_cpu_time_us::numeric*count_executions) FILTER (WHERE collection_time >= {e0} - interval '24 hours') / nullif(sum(count_executions) FILTER (WHERE collection_time >= {e0} - interval '24 hours'),0) AS rec, sum(avg_cpu_time_us::numeric*count_executions) FILTER (WHERE collection_time < {e0} - interval '24 hours' AND collection_time >= {e0} - interval '8 days') / nullif(sum(count_executions) FILTER (WHERE collection_time < {e0} - interval '24 hours' AND collection_time >= {e0} - interval '8 days'),0) AS bas FROM collect.query_store_stats WHERE server_id={s} AND execution_type_desc='Regular' GROUP BY 1,2) SELECT count(*), count(*) FILTER (WHERE rec > bas*1.25), round(max(rec/bas),3), round(min(rec/bas),3) FROM r"));
            L("wide per-day wmean cpu: " + await Q($"SELECT first_execution_time::date, round(sum(avg_cpu_time_us::numeric*count_executions)/nullif(sum(count_executions),0)) FROM collect.query_store_interval_wide WHERE server_id={s} AND execution_type_desc='Regular' GROUP BY 1 ORDER BY 1"));
            await using var ds = NpgsqlDataSource.Create(seeded.ConnectionString);
            var e = seeded.EndUtc;
            var st = e.AddHours(-24);
            var r1 = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(ds, s, st, e, DatabaseFilter.All, 51, st.AddDays(-7), null, ct);
            L($"REGR 24h as run: source {r1.Source} rows {r1.Rows.Count}");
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
