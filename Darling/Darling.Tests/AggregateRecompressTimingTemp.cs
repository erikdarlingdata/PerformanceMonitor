using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: TEMPORARY measurement for #10007, deleted before the PR. */
public sealed class AggregateRecompressTimingTemp
{
    private const string View = TimescaleSupport.QueryStatsIntervalDailyView;

    [Fact]
    public async Task Timing()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        var report = new StringBuilder("TIMING ");
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "needs timescale");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
            await AggregateRecompressDrainLiveTests.ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await AggregateRecompressDrainLiveTests.ExecAsync(connection, AggregateRecompressDrainLiveTests.AlterSql(View, "bucket DESC"), ct);

            var materialization = (await TimescaleSupport.ResolveMaterializationAsync(connection, View, ct))!.Value;
            var relation = $"\"{materialization.Schema}\".\"{materialization.Name}\"";
            var seed = (await AggregateRecompressDrainLiveTests.SeedSqlAsync(connection, materialization.Schema, materialization.Name, relation, ct))
                .Replace("g % 100", "g % 3000", StringComparison.Ordinal).Replace("generate_series(0, 29999)", "generate_series(0, 599999)", StringComparison.Ordinal)
                .Replace("g / 10000", "g / 30000", StringComparison.Ordinal);
            var first = LiveClock.Now().Date.AddDays(-21);
            await AggregateRecompressDrainLiveTests.ExecSeedAsync(connection, seed, first, ct);
            await AggregateRecompressDrainLiveTests.CompressAllAsync(connection, relation, ct);
            await AggregateRecompressDrainLiveTests.ExecAsync(connection, AggregateRecompressDrainLiveTests.AlterSql(View, PlanCacheDailyCompressionOrder.OrderBy), ct);
            await AggregateRecompressDrainLiveTests.ExecAsync(connection,
                $"INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome) VALUES (now() AT TIME ZONE 'UTC', '{View}', '{PlanCacheDailyCompressionOrder.OrderBy}', 'applied')", ct);
            var hash = (await AggregateRecompressDrainLiveTests.ScalarAsync(connection, $"SELECT query_hash FROM {relation} WHERE query_hash::text LIKE '%7e6f6c4b2f0e4d6e8f1a2b3c4d5e6f70%' LIMIT 1", ct))!;
            var chunkCount = (long)(await AggregateRecompressDrainLiveTests.ScalarAsync(connection, $"SELECT count(*) FROM show_chunks('{relation}'::regclass)", ct))!;
            report.Append($"chunks={chunkCount} ");
            await AggregateRecompressDrainLiveTests.ExecAsync(connection, "INSERT INTO servers (server_id, server_name) VALUES (1, 'recompress-10007-1'), (2, 'recompress-10007-2') ON CONFLICT DO NOTHING", ct);

            var sql = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + DarlingMcpQueryFleetSummaryTools.BuildMidSql("collect.query_stats_interval_hourly AS f", "collect." + View + " AS d");
            var dStart = first.AddDays(1);
            var dEnd = first.AddDays(20);
            async Task MeasureAsync(string label)
            {
                for (var i = 0; i < 3; i++)
                {
                    await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
                    command.Parameters.Add(new NpgsqlParameter { Value = hash });
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, first);
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, first.AddDays(21));
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, first);
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, 200);
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, DBNull.Value);
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, dStart);
                    command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, dEnd);
                    var json = (string)(await command.ExecuteScalarAsync(ct))!;
                    using var doc = JsonDocument.Parse(json);
                    var root = doc.RootElement[0];
                    var plan = root.GetProperty("Plan");
                    if (i == 0 && label == "before")
                    {
                        var nodes = System.Text.RegularExpressions.Regex.Matches(json, "\"(Node Type|Relation Name|Actual Rows|Subplans Removed|Shared Read Blocks|Shared Hit Blocks)\": (\"[^\"]*\"|[0-9]+)");
                        report.Append("PLAN " + string.Join(",", nodes.Select(m => m.Groups[1].Value.Replace("Shared ", "S").Replace(" Blocks", "").Replace("Relation Name", "R").Replace("Actual Rows", "AR").Replace("Node Type", "N") + "=" + m.Groups[2].Value.Trim('"'))).Substring(0, 1800) + "; ");
                    }
                    report.Append($"{label}#{i + 1}: hit={plan.GetProperty("Shared Hit Blocks").GetInt64()} read={plan.GetProperty("Shared Read Blocks").GetInt64()} exec_ms={root.GetProperty("Execution Time").GetDouble():F1}; ");
                }
            }

            await MeasureAsync("before");
            var logger = new CapturingTestLogger();
            var drain = new PerfmonRegroupDrain(
                async token =>
                {
                    var c = new NpgsqlConnection(scratch.ConnectionString);
                    await c.OpenAsync(token);
                    return c;
                },
                logger, 30, TimeSpan.Zero, (_, _) => Task.CompletedTask);
            var run = await drain.RunAggregatesDetailedAsync(ct);
            report.Append($"drain done={run.Done} end={run.End}; ");
            foreach (var line in logger.Lines.Where(l => l.Contains("re-grouped " + View, StringComparison.Ordinal)).Take(3))
            {
                report.Append(line.Length > 170 ? line[^170..] : line).Append(" | ");
            }

            await MeasureAsync("after");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }

        Assert.Fail(report.ToString());
    }
}
