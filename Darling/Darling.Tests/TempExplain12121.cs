using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

public sealed class TempExplain12121
{
    [Fact]
    public async Task Explain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await ExecAsync(store, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT g, 'pg-' || g, 'S' || g, TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM generate_series(1, 3) g", ct);
        /* 3 servers x 300 query ids x 12 samples per hour x 4 hours = 43,200 stats rows, 50 fingerprints per server. */
        await ExecAsync(store, @"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries, statement_fingerprint)
SELECT s, q, 'q' || q, timestamp '2026-11-18 00:00', timestamp '2026-11-18 08:00', NULL, md5('fp' || (q % 50))::uuid
FROM generate_series(1, 3) s, generate_series(1, 300) q", ct);
        await ExecAsync(store, @"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries, statement_fingerprint)
SELECT s, q, 'q' || q, timestamp '2026-10-18 00:00', timestamp '2026-10-18 08:00', NULL, md5('fp' || q)::uuid
FROM generate_series(1, 3) s, generate_series(1001, 80000) q", ct);
        await ExecAsync(store, @"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
SELECT row_number() OVER (), timestamp '2026-11-18 03:00' + (h * 60 + k * 5) * interval '1 minute', s, 'pg-' || s, q, 5 + q % 2, 10, TRUE, 100, 10, 100, 4, 10, 8, 'db'
FROM generate_series(1, 3) s, generate_series(1, 300) q, generate_series(0, 3) h, generate_series(0, 11) k", ct);
        await ExecAsync(store, "ANALYZE collect.pg_statement_stats; ANALYZE collect.pg_statement_text;", ct);

        var oldSql = @"INSERT INTO collect.pg_statement_fingerprint_hourly
                (server_id, hour_start, statement_fingerprint, database_id, database_name, calls, total_exec_time_ms, rows_returned)
            SELECT 1, timestamp '2026-11-18 04:00', t.statement_fingerprint, s.database_id, max(s.database_name),
                   sum(s.delta_calls), coalesce(sum(s.delta_total_exec_time_ms), 0), coalesce(sum(s.delta_rows), 0)
            FROM collect.pg_statement_stats AS s
            LEFT JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid
            WHERE s.server_id = 1
            AND   s.collection_time >= timestamp '2026-11-18 04:00' AND s.collection_time < timestamp '2026-11-18 04:00' + interval '1 hour'
            AND   s.delta_calls > 0
            AND   NOT coalesce(jsonb_contains(t.own_entries, jsonb_build_array(jsonb_build_object('u', s.user_id, 'd', s.database_id))), false)
            GROUP BY t.statement_fingerprint, s.database_id";
        var newSql = PgStatementFingerprintHourly.BuildHourSql.Replace("$1::integer", "1").Replace("$2::timestamp", "timestamp '2026-11-18 04:00'");
        var lines = new List<string>();
        foreach (var (name, sql) in new[] { ("OLD", "EXPLAIN (ANALYZE, BUFFERS) " + oldSql), ("NEW", "EXPLAIN (ANALYZE, BUFFERS) " + newSql), ("OLD", "EXPLAIN (ANALYZE, BUFFERS) " + oldSql), ("NEW", "EXPLAIN (ANALYZE, BUFFERS) " + newSql) })
        {
            await using var tx = await store.BeginTransactionAsync(ct);
            await using var cmd = new NpgsqlCommand(sql, store, tx);
            lines.Add("=== " + name);
            await using (var r = await cmd.ExecuteReaderAsync(ct))
            {
                while (await r.ReadAsync(ct)) { lines.Add(r.GetString(0)); }
            }
            await tx.RollbackAsync(ct);
        }
        await System.IO.File.WriteAllLinesAsync("explain-12121.txt", lines, ct);
        throw new Exception("EXPLAIN OUTPUT" + Environment.NewLine + string.Join(Environment.NewLine, lines));
    }
}
