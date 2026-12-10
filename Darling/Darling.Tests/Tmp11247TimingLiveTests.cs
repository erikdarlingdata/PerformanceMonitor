using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>TEMPORARY (#11247 evidence, removed before the final push): times the stitched daily range statement, old text against new, at 366 days.</summary>
public sealed class Tmp11247TimingLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task Time366DayCall_OldAgainstNew()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var lines = new List<string>();
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, -1022618, "a10226-io-daily-three-way", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            var today = LiveClock.Now().Date;
            const int rows = 3000;
            await IoDailyThreeWayStitchLiveTests.SeedAsync(connection, TimescaleSupport.QueryStatsDailyView, today, 82, 366, 0, ct, rowsPerDay: 500);
            await IoDailyThreeWayStitchLiveTests.SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, 62, 81, 0, ct, rowsPerDay: rows);
            await IoDailyThreeWayStitchLiveTests.SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, 62, 81, 1, ct);
            await IoDailyThreeWayStitchLiveTests.SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, 1, 61, 0, ct, rowsPerDay: rows);
            await IoDailyThreeWayStitchLiveTests.SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, 1, 61, 1, ct);

            foreach (var view in new[] { TimescaleSupport.QueryStatsDailyView, TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStatsIoDailyView })
            {
                var m = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
                var rel = $"\"{m!.Value.Schema}\".\"{m.Value.Name}\"";
                try
                {
                    await Exec(connection, $"SELECT count(compress_chunk(c, true)) FROM show_chunks('{rel}') AS c", ct);
                    lines.Add($"compressed {view}");
                }
                catch (PostgresException e)
                {
                    lines.Add($"not compressed {view}: {e.MessageText}");
                }

                await Exec(connection, $"ANALYZE {rel}", ct);
            }

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var start = today.AddDays(-366);
            var leg = coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start);
            Assert.NotNull(leg);
            lines.Add($"cut {leg.Value.Boundary:O} today {today:O}");
            var newSql = DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start);

            var ceiling = new Regex(@"queries_ceiling_successor AS \(.*?\),\s*queries AS \(", RegexOptions.Singleline);
            var arm = new Regex(@"\(SELECT g\.d, z\.c.*?WHERE z\.n > 0\)", RegexOptions.Singleline);
            var probes = Regex.Match(newSql, @"FROM collect\.(\w+) WHERE server_id = \$1 AND bucket >= (TIMESTAMP '[^']+') AND bucket < (TIMESTAMP '[^']+')");
            Assert.True(probes.Success);
            var successor = probes.Groups[1].Value;
            var boundary = probes.Groups[2].Value;
            var cut = probes.Groups[3].Value;
            var oldFrom = $"(SELECT server_id, bucket, query_hash FROM collect.{successor} WHERE bucket < {cut} UNION ALL SELECT server_id, bucket, query_hash FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= {cut}) AS successor_io";
            var oldCeiling = $"queries_ceiling_successor AS (\n SELECT date_trunc('day', max(bucket)) AS last_day, date_trunc('day', max(bucket) + INTERVAL '86400 seconds') AS raw_from FROM {oldFrom} WHERE server_id = $1 AND bucket >= {boundary}\n),\n queries AS (";
            var oldArm = $"SELECT x.d, COUNT(x.query_hash) AS c FROM (SELECT DISTINCT date_trunc('day', bucket) AS d, query_hash FROM {oldFrom} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND bucket >= {boundary}) AS x GROUP BY x.d";
            Assert.Matches(ceiling, newSql);
            Assert.Matches(arm, newSql);
            var ceilingOnly = ceiling.Replace(newSql, _ => oldCeiling, 1);
            var armOnly = arm.Replace(newSql, _ => oldArm, 1);
            var oldSql = arm.Replace(ceilingOnly, _ => oldArm, 1);

            var windows = new (string Name, DateTime From, DateTime To)[]
            {
                ("366 days", start, today),
                ("midday 366", start.AddHours(12), today.AddHours(-6)),
                ("90 days", today.AddDays(-90), today),
            };
            var shapes = new (string Name, string Sql)[] { ("old f9399352a", oldSql), ("K2 only", armOnly), ("S5 only", ceilingOnly), ("new K2+S5", newSql) };
            foreach (var w in windows)
            {
                List<string>? reference = null;
                foreach (var shape in shapes)
                {
                    if (connection.State != System.Data.ConnectionState.Open)
                    {
                        await connection.OpenAsync(ct);
                    }

                    try
                    {
                        var got = await Rows(connection, shape.Sql, w.From, w.To, ct);
                        reference ??= got;
                        lines.Add($"{w.Name} | {shape.Name} | rows {got.Count} same as first: {reference.SequenceEqual(got)}");
                    }
                    catch (Exception e) when (e is NpgsqlException or TimeoutException)
                    {
                        lines.Add($"{w.Name} | {shape.Name} | ROWS TIMEOUT {e.Message}");
                        await using var c2 = new NpgsqlConnection(scratch.ConnectionString);
                        await c2.OpenAsync(ct);
                        await using var cmd = Command(c2, "EXPLAIN " + shape.Sql, w.From, w.To);
                        await using var r = await cmd.ExecuteReaderAsync(ct);
                        while (await r.ReadAsync(ct))
                        {
                            lines.Add("   PLAN " + r.GetString(0));
                        }
                    }
                }

                reference ??= new List<string>();

                lines.Add($"rows {w.Name}: {reference.Count}");
                for (var run = 0; run < 4; run++)
                {
                    foreach (var shape in shapes)
                    {
                        string exec, plan, buffers;
                        if (connection.State != System.Data.ConnectionState.Open)
                        {
                            await connection.OpenAsync(ct);
                        }

                        try
                        {
                            (exec, plan, buffers) = await Explain(connection, shape.Sql, w.From, w.To, ct);
                        }
                        catch (Exception e) when (e is NpgsqlException or TimeoutException)
                        {
                            lines.Add($"{w.Name} | {shape.Name} | run {run} | TIMEOUT {e.Message}");
                            await using var c3 = new NpgsqlConnection(scratch.ConnectionString);
                            await c3.OpenAsync(ct);
                            await using var cmd = Command(c3, "EXPLAIN " + shape.Sql, w.From, w.To);
                            await using var r = await cmd.ExecuteReaderAsync(ct);
                            while (await r.ReadAsync(ct))
                            {
                                lines.Add("   PLAN " + r.GetString(0));
                            }

                            continue;
                        }

                        lines.Add($"{w.Name} | {shape.Name} | run {(run == 0 ? "warmup" : run.ToString(CultureInfo.InvariantCulture))} | exec {exec} ms | plan {plan} ms | buffers {buffers}");
                    }
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            File.WriteAllLines(Path.Combine(AppContext.BaseDirectory, "t11247.txt"), lines);
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static NpgsqlCommand Command(NpgsqlConnection c, string sql, DateTime from, DateTime to)
    {
        var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 40 };
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = -1022618 });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = to });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(from) });
        return cmd;
    }

    private static async Task<List<string>> Rows(NpgsqlConnection c, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var cmd = Command(c, sql, from, to);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var parts = new string[r.FieldCount];
            for (var i = 0; i < parts.Length; i++)
            {
                parts[i] = r.IsDBNull(i) ? "NULL" : Convert.ToString(r.GetValue(i), CultureInfo.InvariantCulture) ?? "";
            }

            rows.Add(string.Join("|", parts));
        }

        return rows;
    }

    private static async Task<(string Exec, string Plan, string Buffers)> Explain(NpgsqlConnection c, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        string exec = "?", plan = "?", buffers = "?";
        await using var cmd = Command(c, "EXPLAIN (ANALYZE, BUFFERS) " + sql, from, to);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var first = true;
        while (await r.ReadAsync(ct))
        {
            var line = r.GetString(0);
            if (line.Contains("Execution Time:", StringComparison.Ordinal)) { exec = line.Split(':')[1].Trim().Replace(" ms", "", StringComparison.Ordinal); }
            else if (line.Contains("Planning Time:", StringComparison.Ordinal)) { plan = line.Split(':')[1].Trim().Replace(" ms", "", StringComparison.Ordinal); }
            else if (first && line.Contains("Buffers:", StringComparison.Ordinal)) { first = false; buffers = line.Trim(); }
        }

        return (exec, plan, buffers);
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        cmd.CommandTimeout = 600;
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
