using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

[Collection("timing")]
public sealed class ProcedureStatsGuardBoundTimingTemp
{
    [Fact]
    public Task Timing() =>
        ProcedureStatsGuardBoundLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await ProcedureStatsGuardBoundLiveTests.SeedCompressedHistoryAsync(c, ct, 130);
            var probeLines = new List<string>();
            await using (var cols = new NpgsqlCommand("SELECT string_agg(column_name, chr(44)) FROM information_schema.columns WHERE table_schema = chr(95) || chr(116) || 'imescaledb_catalog' AND table_name = 'chunk'", c)) { probeLines.Add("columns: " + await cols.ExecuteScalarAsync(ct)); }
            await using (var cnt = new NpgsqlCommand("SELECT count(*) FROM show_chunks('collect.procedure_stats_io_hourly'::regclass)", c)) { probeLines.Add("chunks: " + await cnt.ExecuteScalarAsync(ct)); }
            var from = new DateTime(2026, 1, 5, 1, 0, 0, DateTimeKind.Unspecified);
            var to8 = new DateTime(2026, 1, 5, 8, 0, 0, DateTimeKind.Unspecified);
            var dump = new List<string>();
            var osql = IntervalRollupCountGuard.SqlFor("procedure_stats", false, true, TimescaleSupport.ProcedureStatsIoHourlyView, byResolvedIds: true);
            var (mk, pn) = await ProcedureStatsGuardBoundLiveTests.ReadGateAsync(c, from, to8, ct);
            dump.Add("OLD " + string.Join(",", System.Text.RegularExpressions.Regex.Matches(await ProcedureStatsGuardBoundLiveTests.ExplainAsync(c, osql, from, to8, null, null, ct), "\"Relation Name\": ?\"([^\"]+)\"").Select(m => m.Groups[1].Value).Distinct()));
            dump.Add("NEW " + string.Join(",", System.Text.RegularExpressions.Regex.Matches(await ProcedureStatsGuardBoundLiveTests.ExplainAsync(c, IntervalRollupCountGuard.SqlForBound("procedure_stats", false, TimescaleSupport.ProcedureStatsIoHourlyView, byResolvedIds: true), from, to8, mk, pn, ct), "\"Relation Name\": ?\"([^\"]+)\"").Select(m => m.Groups[1].Value).Distinct()));
            File.WriteAllLines(Path.Combine(Path.GetTempPath(), "pm11356-dump.txt"), dump);
            var to = new DateTime(2026, 1, 5, 3, 0, 0, DateTimeKind.Unspecified);
            var oldSql = IntervalRollupCountGuard.SqlFor("procedure_stats", false, true, TimescaleSupport.ProcedureStatsIoHourlyView, byResolvedIds: true);
            var newSql = IntervalRollupCountGuard.SqlForBound("procedure_stats", false, TimescaleSupport.ProcedureStatsIoHourlyView, byResolvedIds: true);
            var cs = new NpgsqlConnectionStringBuilder(c.ConnectionString) { Pooling = false }.ConnectionString;
            var lines = probeLines;
            var rows = new List<(double OldFresh, double OldRepeat, double NewFresh, double NewRepeat, double OldFreshWall, double NewFreshWall)>();
            for (var i = 0; i < 1; i++)
            {
                double oldFresh, oldRepeat, newFresh, newRepeat, oldWall, newWall;
                await using (var a = new NpgsqlConnection(cs))
                {
                    await a.OpenAsync(ct);
                    await using (var one = new NpgsqlCommand("SELECT 1", a)) { await one.ExecuteScalarAsync(ct); }
                    var w = Stopwatch.GetTimestamp();
                    oldFresh = ProcedureStatsGuardBoundLiveTests.PlanningMs(await ProcedureStatsGuardBoundLiveTests.ExplainAsync(a, oldSql, from, to, null, null, ct));
                    oldWall = Stopwatch.GetElapsedTime(w).TotalMilliseconds;
                    oldRepeat = ProcedureStatsGuardBoundLiveTests.PlanningMs(await ProcedureStatsGuardBoundLiveTests.ExplainAsync(a, oldSql, from, to, null, null, ct));
                }

                await using (var b = new NpgsqlConnection(cs))
                {
                    await b.OpenAsync(ct);
                    await using (var one = new NpgsqlCommand("SELECT 1", b)) { await one.ExecuteScalarAsync(ct); }
                    var w = Stopwatch.GetTimestamp();
                    var (mark, pending) = await ProcedureStatsGuardBoundLiveTests.ReadGateAsync(b, from, to, ct);
                    newFresh = ProcedureStatsGuardBoundLiveTests.PlanningMs(await ProcedureStatsGuardBoundLiveTests.ExplainAsync(b, newSql, from, to, mark, pending, ct));
                    newWall = Stopwatch.GetElapsedTime(w).TotalMilliseconds;
                    var (mark2, pending2) = await ProcedureStatsGuardBoundLiveTests.ReadGateAsync(b, from, to, ct);
                    newRepeat = ProcedureStatsGuardBoundLiveTests.PlanningMs(await ProcedureStatsGuardBoundLiveTests.ExplainAsync(b, newSql, from, to, mark2, pending2, ct));
                }

                rows.Add((oldFresh, oldRepeat, newFresh, newRepeat, oldWall, newWall));
            }

            string Stat(string label, IEnumerable<double> xs)
            {
                var s = xs.OrderBy(x => x).ToArray();
                return string.Create(CultureInfo.InvariantCulture, $"{label}: median {s[s.Length / 2]:F1} ms, range {s[0]:F1} to {s[^1]:F1} ms ({s.Length} runs)");
            }

            lines.Add(Stat("old text, fresh connection, planning time", rows.Select(r => r.OldFresh)));
            lines.Add(Stat("old text, repeat, planning time", rows.Select(r => r.OldRepeat)));
            lines.Add(Stat("bound text, fresh connection, planning time", rows.Select(r => r.NewFresh)));
            lines.Add(Stat("bound text, repeat, planning time", rows.Select(r => r.NewRepeat)));
            lines.Add(Stat("old text, fresh connection, wall clock of the explain", rows.Select(r => r.OldFreshWall)));
            lines.Add(Stat("gate plus bound text, fresh connection, wall clock", rows.Select(r => r.NewFreshWall)));
            File.WriteAllLines(Path.Combine(Path.GetTempPath(), "pm11356-timing.txt"), lines);
        });
}
