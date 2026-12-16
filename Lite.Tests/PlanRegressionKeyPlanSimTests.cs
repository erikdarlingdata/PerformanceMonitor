using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#11829 throwaway: plans the batches of a store shaped like the issue's under a modelled host.</summary>
public sealed class PlanRegressionKeyPlanSimTests
{
    private static readonly TimeSpan Target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
    private static readonly TimeSpan Fixed = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;

    private static List<PlanRegressionKeyedHoldSizer.Database> Store(int small, long smallRows, int smallKeys)
    {
        var dbs = new List<PlanRegressionKeyedHoldSizer.Database> { new("Big", 564_060, 7_180) };
        for (var i = 0; i < small; i++) dbs.Add(new($"S{i:00}", smallRows + i, smallKeys + (i % 5) * 12));
        return dbs;
    }

    private static string Plan(string label, List<PlanRegressionKeyedHoldSizer.Database> dbs, bool useKeys, bool cold, double a, double c, TimeSpan remainderCeiling)
    {
        var listedRows = dbs.Sum(d => d.Rows);
        var listedKeys = dbs.Sum(d => (long)d.Keys);
        var sizer = new PlanRegressionKeyedHoldSizer(dbs, Target, Fixed, remainderCeiling);
        var budget = DuckDbFactCollector.FirstBatchRows(listedRows, Fixed, Target, 1.0 , listedKeys);
        if (cold) budget = Math.Min(budget, DuckDbFactCollector.ColdFirstBatchRows(Fixed, Target));
        var batch = sizer.TakeFirst(budget);
        var holds = new List<(double Ms, long Rows, int Keys, int Dbs)>();
        while (true)
        {
            var ms = Fixed.TotalMilliseconds + (a * batch.DatabaseRows + c * batch.Keys) / 1000.0;
            holds.Add((ms, batch.DatabaseRows, batch.Keys, batch.Pieces.Count));
            sizer.Measured(TimeSpan.FromMilliseconds(ms), Fixed, null, true, Fixed);
            if (!sizer.HasPending) break;
            batch = sizer.TakeNext(null);
            if (holds.Count > 200) break;
        }

        return $"{label} a={a} c={c} ceil={remainderCeiling.TotalSeconds}s: statementHolds={holds.Count} first=(rows {holds[0].Rows}, keys {holds[0].Keys}, dbs {holds[0].Dbs}, {holds[0].Ms:0} ms) longest={holds.Max(h => h.Ms):0} ms total={holds.Sum(h => h.Ms):0} ms over1950={holds.Count(h => h.Ms > 1950)}";
    }

    [Fact]
    public void Sim()
    {
        var lines = new List<string>();
        foreach (var (name, dbs) in new[] { ("S1 big+8 small (~650k)", Store(8, 10_000, 45)), ("S2 big+40 small (~1.5M)", Store(40, 22_000, 45)) })
        {
            lines.Add(name + $" rows={dbs.Sum(d => d.Rows)} keys={dbs.Sum(d => (long)d.Keys)}");
            foreach (var (a, c) in new[] { (1.25, 150.0), (0.28, 150.0), (2.5, 300.0) })
                foreach (var ceil in new[] { TimeSpan.Zero, TimeSpan.FromSeconds(4) })
                    foreach (var cold in new[] { false, true })
                        lines.Add(Plan(cold ? "  cold " : "  warm ", dbs, true, cold, a, c, ceil));
        }

        File.WriteAllLines(Environment.GetEnvironmentVariable("BENCH_OUT") ?? Path.Combine(Path.GetTempPath(), "sim11829.txt"), lines);
        Assert.NotEmpty(lines);
    }
}
