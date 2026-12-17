using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class TmpExplain11915
{
    private const string OldSql = """
        WITH narrow AS MATERIALIZED (
            SELECT q.database_name, q.query_hash, q.collection_time, q.collection_id, q.query_text_digest
            FROM collect.query_stats AS q
            LEFT JOIN (SELECT digest FROM query_text_dim WHERE query_text IS NOT NULL) AS dn ON dn.digest = q.query_text_digest
            WHERE q.server_id = $1
            AND   q.query_hash = ANY($4)
            AND   q.collection_time > $2
            AND   q.collection_time <= $3
            AND   (q.query_text IS NOT NULL OR dn.digest IS NOT NULL)
        ),
        winners AS (
            SELECT DISTINCT ON (database_name, query_hash) database_name, query_hash, collection_time, collection_id, query_text_digest
            FROM narrow
            ORDER BY database_name, query_hash, collection_time DESC, collection_id DESC
        )
        SELECT COALESCE(w.database_name, '') AS database_name,
               w.query_hash AS query_hash,
               COALESCE(t.query_text, d.query_text) AS query_text
        FROM winners AS w
        LEFT JOIN LATERAL (
            SELECT q.query_text
            FROM collect.query_stats AS q
            WHERE q.server_id = $1
            AND   q.query_hash = w.query_hash
            AND   q.collection_time = w.collection_time
            AND   q.collection_id = w.collection_id
            AND   q.database_name IS NOT DISTINCT FROM w.database_name
            LIMIT 1
        ) AS t ON TRUE
        LEFT JOIN query_text_dim AS d ON d.digest = w.query_text_digest
        ORDER BY w.database_name, w.query_hash
        """;

    [Fact]
    public async Task Explain()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString)) { await c.OpenAsync(ct); await PgMigrations.MigrateAsync(c, ct); }
        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = DateTime.UtcNow.Date.AddHours(DateTime.UtcNow.Hour);
        var sb = new StringBuilder();
        await using (var c = await postgres.OpenConnectionAsync(ct))
        {
            await TimescaleSupport.ConvertToHypertablesAsync(c, NullLogger.Instance, ct);
            async Task Exec(string sql) { await using var k = new NpgsqlCommand(sql, c) { CommandTimeout = 600 }; await k.ExecuteNonQueryAsync(ct); }
            await Exec("SELECT set_chunk_time_interval('collect.query_stats', interval '6 hours')");
            await PgTableTuning.ApplyAsync(c, NullLogger.Instance, ct);
            await Exec("INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES (7, 's7', 's7', TRUE, now(), now())");
            var e = end.ToString("yyyy-MM-dd HH:mm:ss");
            /* 3 hashes, hash 1 and 2 in two databases, hash 3 in one: 14000 rows per hash across the last 26 hours; 40 percent of rows carry no inline text. */
            await Exec($@"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                           query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                 SELECT g * 10 + h, '{e}'::timestamp - (g * interval '6 seconds'), 7, 's7',
                        CASE WHEN h = 3 OR g % 2 = 0 THEN 'DbA' ELSE 'DbB' END, '0xH' || h, '0xP', '0xH', '0xP',
                        CASE WHEN g % 5 < 2 THEN NULL ELSE repeat('SELECT col FROM t WHERE x = ' || g, 40) END,
                        CASE WHEN g % 5 < 2 THEN sha256(('d' || g)::bytea) END, 1, 1000, 2000, 300
                 FROM generate_series(1, 14000) AS g, generate_series(1, 3) AS h");
            await Exec("INSERT INTO collect.query_text_dim (digest, query_text, last_seen) SELECT sha256(('d' || g)::bytea), 'dim text ' || g, now() FROM generate_series(1, 14000) g WHERE g % 5 = 0");
            await Exec("INSERT INTO collect.query_text_dim (digest, query_text, last_seen) SELECT sha256(('f' || g)::bytea), 'filler ' || g, now() FROM generate_series(1, 300000) g");
            await Exec("ANALYZE collect.query_stats");
            await Exec("ANALYZE collect.query_text_dim");
        }

        var start = end.AddHours(-24);
        var pairs = new[] { ("DbA", "0xH1"), ("DbB", "0xH1"), ("DbA", "0xH2"), ("DbB", "0xH2"), ("DbA", "0xH3") };
        async Task<List<string>> Plan(string sql, bool shaped)
        {
            var lines = new List<string>();
            await using var k = postgres.CreateCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql);
            DarlingMcpReadParameters.AddWindow(k, 7, start, end);
            k.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = shaped ? pairs.Select(p => p.Item2).ToArray() : pairs.Select(p => p.Item2).Distinct().ToArray() });
            if (shaped) k.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Item1).ToArray() });
            await using var r = await k.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct)) lines.Add(r.GetString(0));
            return lines;
        }

        for (var round = 0; round < 3; round++)
        {
            foreach (var (name, sql, shaped) in new[] { ("OLD", OldSql, false), ("NEW", DarlingWhoDroveItReader.StatementTextSql, true) })
            {
                var plan = await Plan(sql, shaped);
                sb.AppendLine($"== {name} round {round}");
                if (round == 2 && name == "NEW") { foreach (var l in plan) sb.AppendLine(l); }
                else { sb.AppendLine(plan.First(l => l.StartsWith("Planning")) + " | " + plan.First(l => l.StartsWith("Execution Time")) + " | " + string.Join(" ", plan.Where(l => l.Contains("Buffers:")).Take(1))); }
            }
        }

        throw new Exception("PLANS\n" + sb);
    }
}
