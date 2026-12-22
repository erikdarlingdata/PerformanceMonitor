using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class ZzTrendProbeTests
{
    [Fact]
    public async Task Probe()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        var log = new StringBuilder();
        foreach (var days in new[] { 1, 7 })
        {
            await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var connection = await source.OpenConnectionAsync(ct);
            var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            await Run($@"
ALTER TABLE collect.pg_connection_stats SET (autovacuum_enabled = false);
ALTER TABLE collect.pg_write_stats SET (autovacuum_enabled = false);
INSERT INTO collect.pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, total_connections, groups_total, sessions_established, state_is_redacted)
SELECT m, (now() AT TIME ZONE 'utc') - make_interval(mins => m), 7, 'p', TRUE, FALSE, 40 + m % 5, 8, 1000000 - m * 3, FALSE FROM generate_series(0, {days * 1440}) AS m;
INSERT INTO collect.pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, state, database_name, username, connections, new_connections, long_idle_connections, state_is_redacted)
SELECT 1000000 + m * 10 + g, (now() AT TIME ZONE 'utc') - make_interval(mins => m), 7, 'p', FALSE, FALSE, (ARRAY['active','idle','idle in transaction','(hidden)'])[1 + g % 4], 'db' || g, 'u', 3, 0, 0, FALSE
FROM generate_series(0, {days * 1440}) AS m, generate_series(1, 8) AS g;
INSERT INTO collect.pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time)
SELECT m, (now() AT TIME ZONE 'utc') - make_interval(mins => m), 7, 'p', TIMESTAMP '2026-01-01' FROM generate_series(0, {days * 1440}) AS m;");

            foreach (var phase in new[] { "noanalyze", "analyzed" })
            {
                if (phase == "analyzed") await Run("ANALYZE collect.pg_connection_stats; ANALYZE collect.pg_write_stats;");
                foreach (var bucket in new[] { 1, 10 })
                {
                    await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + DarlingPgConnectionStatsReader.TrendSql, connection) { CommandTimeout = 90 };
                    command.Parameters.AddWithValue(7);
                    command.Parameters.AddWithValue(end.AddDays(-days));
                    command.Parameters.AddWithValue(end.AddMinutes(1));
                    command.Parameters.AddWithValue(bucket);
                    var lines = new System.Collections.Generic.List<string>();
                    try
                    {
                        await using var reader = await command.ExecuteReaderAsync(ct);
                        while (await reader.ReadAsync(ct)) lines.Add(reader.GetString(0));
                    }
                    catch (Exception ex) { lines.Add("Execution Time: FAILED " + ex.Message); }
                    log.AppendLine($"== days={days} {phase} bucket={bucket} {lines.LastOrDefault(l => l.Contains("Execution Time"))}");
                    if (bucket == 1)
                        foreach (var l in lines.Where(l => l.Contains("Nested Loop") || l.Contains("Rows Removed by Join") || (l.Contains("Scan") && (l.Contains("pg_connection_stats") || l.Contains("_hyper") || l.Contains("on peaks") || l.Contains("on rates")))).Take(9))
                            log.AppendLine("   " + (l.Length > 170 ? l[..170] : l).TrimEnd());
                }
            }

            async Task Run(string sql)
            {
                await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "trend-probe.txt"), log.ToString());
    }
}
