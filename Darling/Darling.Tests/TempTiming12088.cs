using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class TempTiming12088
{
    [Fact]
    public async Task Time()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 99, "timing-12088", ct);
        var end = new DateTime(2026, 8, 2, 0, 0, 0, DateTimeKind.Unspecified);
        var start = end.AddHours(-24);
        async Task Exec(string sql) { await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 }; await cmd.ExecuteNonQueryAsync(ct); }
        await Exec($@"INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries)
SELECT 99, g, CASE WHEN g = 1 THEN E'SELECT pg_sleep($1)\n/* PerformanceMonitor Darling */' ELSE 'SELECT c' || g || ' FROM t' || g || ' WHERE id = ' || chr(36) || '1' END,
       '{start:yyyy-MM-dd HH:mm:ss}', '{start:yyyy-MM-dd HH:mm:ss}',
       CASE WHEN g <= 30 THEN '[{{""u"":10,""d"":16384}}]'::jsonb ELSE NULL END
FROM generate_series(1, 2000) g");
        await Exec($@"INSERT INTO pg_statement_stats
 (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
  calls, total_exec_time_ms, max_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, temp_blks_read, temp_blks_written,
  delta_calls, delta_total_exec_time_ms, delta_rows)
SELECT row_number() OVER (), '{start:yyyy-MM-dd HH:mm:ss}'::timestamp + (s * interval '5 minutes'), 99, 'timing-12088', q, 16384,
       CASE WHEN q <= 30 THEN 10 ELSE 20 END, TRUE, 100, 5000, 9.5, 250, 10, 5, 0, 0,
       10, CASE WHEN q = 1 THEN 300000 ELSE (q % 50) + 1 END, 3
FROM generate_series(0, 287) s, generate_series(1, 2000) q");
        await Exec("ANALYZE pg_statement_stats; ANALYZE pg_statement_text");
        var filter = a("AND   NOT ({IsServiceStatementSql} AND");
        var sql = DarlingPgStatementReader.PgTopQueriesSql;
        var marker = "            AND   NOT (coalesce(bool_and(";
        var at = sql.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(at > 0, "marker");
        var eol = sql.IndexOf('\n', at);
        var oldSql = sql.Remove(at, eol - at + 1);
        var sb = new StringBuilder();
        foreach (var (label, text) in new[] { ("old", oldSql), ("new", sql), ("old", oldSql), ("new", sql) })
        {
            for (var i = 0; i < 5; i++)
            {
                await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + text, c) { CommandTimeout = 600 };
                cmd.Parameters.AddWithValue(99);
                cmd.Parameters.AddWithValue(start);
                cmd.Parameters.AddWithValue(end);
                cmd.Parameters.AddWithValue(21);
                cmd.Parameters.AddWithValue(true);
                var plan = new StringBuilder();
                await using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct)) plan.AppendLine(r.GetString(0));
                var lines = plan.ToString().Split('\n');
                var ex = lines.First(l => l.StartsWith("Execution Time", StringComparison.Ordinal)).Trim();
                var pl = lines.First(l => l.StartsWith("Planning Time", StringComparison.Ordinal)).Trim();
                var buf = lines.FirstOrDefault(l => l.StartsWith("Buffers", StringComparison.Ordinal))?.Trim() ?? "";
                sb.AppendLine($"{label} run {i}: {ex} | {pl} | {buf}");
                if (label == "new" && i == 4) File.WriteAllText("plan-new.txt", plan.ToString());
            }
        }
        File.WriteAllText("timing12088.txt", sb.ToString());
    }
    private static string a(string s) => s;
}
