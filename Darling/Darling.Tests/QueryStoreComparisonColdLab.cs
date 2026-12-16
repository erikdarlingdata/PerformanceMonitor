using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #11493 lab, removed before the PR. Seeds the speed-budget store once and answers: which form of the Viewer comparison ran, why, and where the time is. */
[Collection("timing")]
public sealed class QueryStoreComparisonColdLab
{
    private static int _kept;

    private static string Cut(string s, int n) => s.Length <= n ? s : s[..n];

    private static void K(string line)
    {
        if (_kept++ < 52)
        {
            Console.WriteLine("KEEP: " + line);
        }
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 to run the #11493 lab.");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") is { Length: > 0 } s ? s : "0.12", CultureInfo.InvariantCulture);
        var endAgo = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_END_AGO_MIN") is { Length: > 0 } a ? a : "65", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow.AddMinutes(-endAgo);
        var seedWatch = Stopwatch.StartNew();
        var state = new DarlingSpeedBudgetState();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin!, end, scale, state, ct);
        K(FormattableString.Invariant($"seed scale {scale} took {seedWatch.Elapsed.TotalSeconds:0} s, end {endAgo:0} min ago"));
        try
        {
            await RunAsync(seeded, end, ct);
        }
        finally
        {
            await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
        }
    }

    private static async Task RunAsync(DarlingSeeded seeded, DateTime end, System.Threading.CancellationToken ct)
    {
        var server = seeded.Servers.First(x => x.Kind == DarlingSeededServerKind.Busy);
        var serverId = server.ServerId;
        var topUp = new DarlingSpeedBudgetTopUp();
        var topped = await topUp.TopUpIfDueAsync(seeded.ConnectionString, end, ct);
        K($"top-up ran={topped} tables={topUp.RowsWritten.Count} wide={(topUp.RowsWritten.TryGetValue("query_store_interval_wide", out var w) ? w : 0)}");

        var now = DateTime.UtcNow;
        var cStart = now.AddHours(-24);
        var cEnd = now;
        var bStart = cStart.AddHours(-24);
        var bEnd = cEnd.AddHours(-24);
        await using var data = new ViewerDataService(seeded.ConnectionString, 5);

        var capture = await DarlingFirstCallStatementCapture.PrepareAsync(seeded.ConnectionString, ct);
        K("statement capture ready=" + capture.Ready + " " + capture.Reason);
        if (capture.Ready)
        {
            await DarlingFirstCallStatementCapture.ResetAsync(seeded.ConnectionString, ct);
        }

        /* 1. The product call as the Viewer's first call makes it. */
        var sw = Stopwatch.StartNew();
        string outcome;
        try
        {
            var items = await data.GetQueryStoreComparisonAsync(serverId, cStart, cEnd, bStart, bEnd, null, ct);
            outcome = items.Count + " rows";
        }
        catch (Exception ex)
        {
            outcome = ex.GetType().Name + ": " + ex.Message;
        }

        K($"product call {sw.ElapsedMilliseconds} ms ({outcome}); table-read failure = {data.LastComparisonTableReadFailure ?? "none (the table read answered)"}");
        if (capture.Ready)
        {
            var cap = await DarlingFirstCallStatementCapture.ReadAsync(seeded.ConnectionString, 9, ct);
            foreach (var r in cap.Top)
            {
                K($"stmt calls={r.Calls} exec={r.ExecMs:0} plan={r.PlanMs:0} ms read={r.SharedBlksRead} hit={r.SharedBlksHit} :: {Cut(Regex.Replace(r.Query, @"\s+", " "), 95)}");
            }
        }

        /* 2. The gates, the rollup and the plan, step by step, as the product takes them. */
        await using var conn = new NpgsqlConnection(seeded.ConnectionString);
        await conn.OpenAsync(ct);
        var keyReady = await QueryStoreSelfKeys.ReadyAsync(conn, null, 60, ct);
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        await using (var ro = new NpgsqlCommand("SET TRANSACTION READ ONLY", conn, tx))
        {
            await ro.ExecuteNonQueryAsync(ct);
        }

        async Task<(bool Wide, DateTime ReadStart, TimeSpan Margin)> Resolve(string name, DateTime s, DateTime e)
        {
            var t = Stopwatch.StartNew();
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                conn, serverId, s, e, e, QueryStoreIntervalWide.GridWideMinWindow, 120, logger: null, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow,
                ct, splitAtLiteralEnd: true, inTransaction: true);
            var gateMs = t.ElapsedMilliseconds;
            var margin = TimeSpan.Zero;
            if (plan.UseTable)
            {
                t.Restart();
                (margin, _) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(conn, serverId, plan.ReadStart, e, 120, ct);
                K($"{name}: gate {gateMs} ms UseTable=True DecisionFailed={plan.DecisionFailed} readStart={plan.ReadStart:MM-dd HH:mm}; margin {margin.TotalMinutes:0} min took {t.ElapsedMilliseconds} ms");
            }
            else
            {
                K($"{name}: gate {gateMs} ms UseTable=False DecisionFailed={plan.DecisionFailed} fault={plan.DecisionFault}");
            }

            return (plan.UseTable, plan.UseTable ? plan.ReadStart : s, margin);
        }

        var cur = await Resolve("current", cStart, cEnd);
        var bas = await Resolve("baseline", bStart, bEnd);
        var method = typeof(ViewerDataService).GetMethod("ComparisonHourlyRollupAvailableAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var available = await (Task<bool>)method.Invoke(data, [ct])!;
        K($"hourly rollup available (schema >= V361) = {available}");

        QueryStoreComparisonHourlyEdges.Plan? curPlan = null;
        QueryStoreComparisonHourlyEdges.Plan? basPlan = null;
        if (available)
        {
            var t = Stopwatch.StartNew();
            if (cur.Wide) curPlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(conn, tx, serverId, cur.ReadStart, cEnd, cur.Margin, ct);
            var t1 = t.ElapsedMilliseconds;
            if (bas.Wide) basPlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(conn, tx, serverId, bas.ReadStart, bEnd, bas.Margin, ct);
            K($"hourly plans: current {(curPlan is null ? "null" : curPlan.SummaryHours.Count + " hours, " + curPlan.WideRanges.Count + " wide ranges")} ({t1} ms); baseline {(basPlan is null ? "null" : basPlan.SummaryHours.Count + " hours, " + basPlan.WideRanges.Count + " wide ranges")} ({t.ElapsedMilliseconds - t1} ms)");
            if (curPlan is not null) K("current ranges: " + string.Join(" | ", curPlan.WideRanges.Take(4).Select(r => $"{r.Start:MM-dd HH:mm}..{r.End:MM-dd HH:mm}")));
        }

        await using (var probe = new NpgsqlCommand(@"
SELECT (SELECT count(*) FROM collect.query_store_compose_stamp_hours h WHERE h.hour >= $2 AND h.hour < $3),
       (SELECT count(*) FROM collect.query_store_compose_stamp_built b WHERE b.server_id = $1 AND b.hour >= $2 AND b.hour < $3),
       (SELECT count(*) FROM collect.query_store_compose_stamp_built b WHERE b.server_id = $1 AND b.hour >= $2 AND b.hour < $3 AND b.cmp_built_seq IS NULL),
       (SELECT count(*) FROM collect.query_store_compose_stamp_built b WHERE b.server_id = $1 AND b.hour >= $2 AND b.hour < $3 AND b.cmp_built_seq IS DISTINCT FROM b.late_seq),
       (SELECT count(DISTINCT c.hour) FROM collect.query_store_comparison_hourly c WHERE c.server_id = $1 AND c.hour >= $2 AND c.hour < $3),
       (SELECT count(*) FROM collect.query_store_interval_wide x WHERE x.server_id = $1 AND x.collection_time >= $2 AND x.collection_time < $3)", conn, tx))
        {
            probe.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cStart, DateTimeKind.Unspecified) });
            probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cEnd, DateTimeKind.Unspecified) });
            await using var rd = await probe.ExecuteReaderAsync(ct);
            await rd.ReadAsync(ct);
            K($"current window: stamp_hours={rd.GetInt64(0)} built={rd.GetInt64(1)} cmp_built_seq NULL={rd.GetInt64(2)} not-equal late_seq={rd.GetInt64(3)} hourly hours={rd.GetInt64(4)} wide rows={rd.GetInt64(5)}");
        }

        /* 3. The statement the product sends, and the raw one, each with EXPLAIN (ANALYZE, BUFFERS). */
        (string Sql, List<NpgsqlParameter> Extra) Build()
        {
            string sql;
            var extra = new List<NpgsqlParameter>();
            if (curPlan is null && basPlan is null)
            {
                sql = ViewerDataService.QueryStoreComparisonTableSql(cur.Wide, cur.Margin, bas.Wide, bas.Margin);
            }
            else
            {
                (sql, extra) = ViewerDataService.QueryStoreComparisonHourlySql(cur.Wide, cur.Margin, curPlan, bas.Wide, bas.Margin, basPlan);
            }

            return (keyReady ? QueryStoreSelfStatement.WithComparisonKeyTest(sql) : sql, extra);
        }

        var formName = curPlan is null && basPlan is null ? (cur.Wide || bas.Wide ? "TABLE (interval table, no hourly)" : "RAW") : "HOURLY";
        K("form chosen: " + formName);
        if (cur.Wide || bas.Wide)
        {
            var (sql, extra) = Build();
            await ExplainAsync("fast-form", conn, tx, "EXPLAIN (ANALYZE, BUFFERS) " + sql, extra, serverId, cur.ReadStart, cEnd, bas.ReadStart, bEnd, ct);
        }

        var raw = keyReady ? QueryStoreSelfStatement.WithComparisonKeyTest(ViewerDataService.QueryStoreComparisonSql) : ViewerDataService.QueryStoreComparisonSql;
        await ExplainAsync("raw-form", conn, tx, "EXPLAIN (ANALYZE, BUFFERS) " + raw, [], serverId, cStart, cEnd, bStart, bEnd, ct);
        await tx.RollbackAsync(ct);
    }

    private static async Task ExplainAsync(
        string name, NpgsqlConnection conn, NpgsqlTransaction tx, string sql, List<NpgsqlParameter> extra,
        int serverId, DateTime cs, DateTime ce, DateTime bs, DateTime be, System.Threading.CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var lines = new List<string>();
        try
        {
            await using var cmd = new NpgsqlCommand(sql, conn, tx) { CommandTimeout = 400 };
            ViewerDataService.AddComparisonParameters(cmd, serverId, cs, ce, bs, be);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            foreach (var p in extra)
            {
                cmd.Parameters.Add(p);
            }

            await using var rd = await cmd.ExecuteReaderAsync(ct);
            while (await rd.ReadAsync(ct))
            {
                lines.Add(rd.GetString(0));
            }
        }
        catch (Exception ex)
        {
            K($"{name}: EXPLAIN failed after {sw.ElapsedMilliseconds} ms: {ex.GetType().Name}: {ex.Message[..Math.Min(120, ex.Message.Length)]}");
            return;
        }

        K($"{name}: {string.Join(" ; ", lines.Where(l => l.StartsWith("Planning Time", StringComparison.Ordinal) || l.StartsWith("Execution Time", StringComparison.Ordinal)))}");
        var first = lines.FirstOrDefault(l => l.TrimStart().StartsWith("Buffers:", StringComparison.Ordinal));
        K($"{name}: top {first?.Trim()}");
        var heavy = new List<string>();
        for (var i = 0; i < lines.Count; i++)
        {
            var m = Regex.Match(lines[i], @"actual time=[\d.]+\.\.([\d.]+) rows=(\d+) loops=(\d+)");
            if (!m.Success)
            {
                continue;
            }

            var ms = double.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture) * double.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture);
            if (ms >= 400)
            {
                var buf = i + 1 < lines.Count && lines[i + 1].TrimStart().StartsWith("Buffers:", StringComparison.Ordinal) ? lines[i + 1].Trim() : "";
                heavy.Add($"{name}: {ms:0} ms {Cut(Regex.Replace(lines[i].Trim(), @"\(cost=[^)]*\)", ""), 130)} {buf}");
            }
        }

        foreach (var h in heavy.Take(8))
        {
            K(h);
        }
    }
}
