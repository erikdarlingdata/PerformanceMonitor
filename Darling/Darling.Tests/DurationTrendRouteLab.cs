using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #11775 throwaway lab (deleted before the push): seeds, reads the summary_cover inputs, EXPLAINs the two tools' statements. PM_DURATION_LAB=1. */
[Collection("timing")]
public sealed class DurationTrendRouteLab
{
    private static void Say(string line) => Console.WriteLine("KEEP: " + line);

    private static async Task<string> ScalarAsync(NpgsqlConnection c, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        await using var r = await cmd.ExecuteReaderAsync();
        var parts = new List<string>();
        while (await r.ReadAsync())
        {
            var cols = new List<string>();
            for (var i = 0; i < r.FieldCount; i++) cols.Add(Convert.ToString(r.GetValue(i), CultureInfo.InvariantCulture) ?? "NULL");
            parts.Add(string.Join(" | ", cols));
        }
        return string.Join(" ;; ", parts);
    }

    private static async Task ExplainAsync(NpgsqlConnection c, string label, string sql, int serverId, DateTime start, DateTime end)
    {
        await using (var prep = new NpgsqlCommand("DEALLOCATE ALL", c)) await prep.ExecuteNonQueryAsync();
        await using (var prep = new NpgsqlCommand("PREPARE q(int, timestamp, timestamp, text[], int) AS " + sql, c)) await prep.ExecuteNonQueryAsync();
        var s = start.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        var e = end.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        var lines = new List<string>();
        await using (var cmd = new NpgsqlCommand($"EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) EXECUTE q({serverId}, '{s}', '{e}', NULL, 15)", c))
        await using (var r = await cmd.ExecuteReaderAsync())
        {
            while (await r.ReadAsync()) lines.Add(r.GetString(0));
        }

        var executed = new SortedDictionary<string, int>();
        var never = new SortedSet<string>();
        foreach (var l in lines)
        {
            var m = Regex.Match(l, @"(Scan|Only Scan) (?:using \S+ )?on (\S+)");
            if (!m.Success) continue;
            var rel = Regex.Replace(m.Groups[2].Value, @"_hyper_\d+_\d+_chunk", "_chunk");
            if (l.Contains("never executed", StringComparison.Ordinal)) never.Add(rel);
            else executed[rel] = executed.GetValueOrDefault(rel) + 1;
        }

        Say($"{label} EXECUTED scans: {string.Join(", ", executed.Select(kv => kv.Key + "x" + kv.Value))}");
        Say($"{label} NEVER executed: {string.Join(", ", never)}");
        foreach (var l in lines.Where(l => l.Contains("Execution Time", StringComparison.Ordinal) || l.Contains("Planning Time", StringComparison.Ordinal))) Say($"{label} {l.Trim()}");
        var top = lines.FirstOrDefault(l => l.Contains("Buffers:", StringComparison.Ordinal));
        Say($"{label} first Buffers line: {top?.Trim()}");
        Say($"{label} plan lines={lines.Count}");
        foreach (var l in lines.Where(l => l.Contains("InitPlan", StringComparison.Ordinal) || l.Contains("CTE summary_cover", StringComparison.Ordinal) || l.Contains("One-Time Filter", StringComparison.Ordinal)).Take(8)) Say($"{label} :: {l.Trim()}");
    }

    private static async Task ProbeAsync(NpgsqlConnection c, string label, int serverId)
    {
        Say($"{label} qs summary oldest/newest/rows: " + await ScalarAsync(c, $"SELECT min(collection_time), max(collection_time), count(*) FROM collect.query_stats_collection WHERE server_id = {serverId}"));
        Say($"{label} qs floor: " + await ScalarAsync(c, $"SELECT valid_from FROM collect.query_stats_collection_floor WHERE server_id = {serverId}"));
        Say($"{label} qs raw min/max/rows(no hole count): " + await ScalarAsync(c, $"SELECT min(collection_time), max(collection_time), count(DISTINCT collection_time) FROM collect.query_stats WHERE server_id = {serverId}"));
        Say($"{label} qs raw collections newer than newest summary: " + await ScalarAsync(c, $"SELECT count(DISTINCT collection_time), min(collection_time), max(collection_time) FROM collect.query_stats WHERE server_id = {serverId} AND collection_time > (SELECT max(collection_time) FROM collect.query_stats_collection WHERE server_id = {serverId})"));
        Say($"{label} qs raw collections WITHOUT a summary row: " + await ScalarAsync(c, $"SELECT count(*) FROM (SELECT DISTINCT collection_time FROM collect.query_stats WHERE server_id = {serverId}) q WHERE NOT EXISTS (SELECT 1 FROM collect.query_stats_collection s WHERE s.server_id = {serverId} AND s.collection_time = q.collection_time)"));
        Say($"{label} ps totals oldest/newest/rows: " + await ScalarAsync(c, $"SELECT min(collection_time), max(collection_time), count(*) FROM collect.procedure_stats_totals WHERE server_id = {serverId}"));
        Say($"{label} ps raw min/max/collections: " + await ScalarAsync(c, $"SELECT min(collection_time), max(collection_time), count(DISTINCT collection_time) FROM collect.procedure_stats WHERE server_id = {serverId}"));
        Say($"{label} ps raw collections WITHOUT a totals row: " + await ScalarAsync(c, $"SELECT count(*) FROM (SELECT DISTINCT collection_time FROM collect.procedure_stats WHERE server_id = {serverId}) q WHERE NOT EXISTS (SELECT 1 FROM collect.procedure_stats_totals s WHERE s.server_id = {serverId} AND s.collection_time = q.collection_time)"));
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_DURATION_LAB") == "1", "PM_DURATION_LAB=1");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_LAB_SCALE") ?? "0.03", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow;
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, end, scale, new DarlingSpeedBudgetState(), ct);
        Say($"seeded scale {scale}; end={seeded.EndUtc:O} query_stats={seeded.RowsByTable.GetValueOrDefault("query_stats")} procedure_stats={seeded.RowsByTable.GetValueOrDefault("procedure_stats")}");
        var ok = false;
        try
        {
            var server = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using var c = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(seeded.ConnectionString) { Pooling = false }.ConnectionString);
            await c.OpenAsync(ct);
            await using (var tz = new NpgsqlCommand("SET TIME ZONE 'UTC'", c)) await tz.ExecuteNonQueryAsync(ct);
            for (var pass = 0; pass < 2; pass++)
            {
                var label = pass == 0 ? "SEEDED" : "TRUNCATED";
                if (pass == 1)
                {
                    await using var t = new NpgsqlCommand("TRUNCATE collect.query_stats_collection, collect.procedure_stats_totals", c);
                    await t.ExecuteNonQueryAsync(ct);
                }

                await ProbeAsync(c, label, server.ServerId);
                var now = DateTime.UtcNow;
                var start = now.AddHours(-24);
                await ExplainAsync(c, label + " query", DarlingTrendReader.QueryDurationTrendFilteredSql, server.ServerId, start, now);
                await ExplainAsync(c, label + " proc", DarlingTrendReader.ProcedureDurationTrendFilteredSql, server.ServerId, start, now);
            }

            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(ok, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
        }
    }
}
