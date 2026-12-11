using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: temporary exploration, deleted before the PR is final. */
public sealed class Explore11220Temp
{
    [Fact]
    public async Task Explore()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "x");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        Assert.True(scratch.TimescaleEnabled);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await PgTableTuning.ApplyAsync(connection, null, ct);
        DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);
        await Exec(connection, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES (71, 'x', 'x', TRUE, 16, now(), now())", ct);
        var ins = @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 900000000 + n, t, 71, 'x', 'dbA', q, 5000 + (n % 3), '0xQ' || q, '0xP' || q, 'SELECT 1', NULL, 10, 1000, 800, t
              FROM (SELECT n, 1 + (random() * 20000)::int AS q, @s + (interval '1 minute' * (random() * 165 * 60)::int) AS t FROM generate_series(1, 600000) AS n) AS g";
        await using (var c = new NpgsqlCommand(ins, connection) { CommandTimeout = 600 })
        {
            c.Parameters.AddWithValue("s", U(start));
            await c.ExecuteNonQueryAsync(ct);
        }

        await Exec(connection, "DELETE FROM query_store_stats WHERE query_id BETWEEN 46 AND 50", ct);
        await using (var c = new NpgsqlCommand(@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 950000000 + q * 10 + k, @e - interval '1 hour' * (CASE WHEN q <= 45 THEN 2 ELSE 30 + k END), 71, 'x', 'dbA', q, 100 + q + k, '0xQ', '0xP', 'SELECT 1', NULL, 10, 1000, 800, @e - interval '1 hour' * (CASE WHEN q <= 45 THEN 2 ELSE 30 + k END)
              FROM generate_series(1, 50) AS q, generate_series(0, 3) AS k WHERE (q <= 45 AND k = 0) OR q > 45", connection))
        {
            c.Parameters.AddWithValue("e", U(end));
            await c.ExecuteNonQueryAsync(ct);
        }

        await Exec(connection, TimescaleSupport.EnableCompressionSql("query_store_stats"), ct);
        await using (var c = new NpgsqlCommand("SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('query_store_stats'::regclass, older_than => @cut) AS c", connection) { CommandTimeout = 900 })
        {
            c.Parameters.Add(new NpgsqlParameter { ParameterName = "cut", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(end.Date.AddDays(-1)) });
            await c.ExecuteNonQueryAsync(ct);
        }

        await Exec(connection, "ANALYZE query_store_stats", ct);

        var full = DarlingStoredPlanReader.QueryStoreRecentPlansSql;
        var cut = full.IndexOf("picked_raw AS", StringComparison.Ordinal);
        var prefix = full[..cut].TrimEnd().TrimEnd(',');
        var oi = prefix.IndexOf("older_raw AS", StringComparison.Ordinal);
        var head = prefix[..oi];
        var tail = prefix[oi..];
        const string Sel = "\nSELECT database_name, query_id, plan_id, last_execution_time FROM older_raw";
        var dbs = Enumerable.Repeat("dbA", 50).ToArray();
        var qs = Enumerable.Range(1, 50).Select(i => (long)i).ToArray();

        var openSql = head.TrimEnd().TrimEnd(',') + "\nSELECT database_name, query_id FROM open_groups ORDER BY 2";
        var open = new List<long>();
        await using (var c = Cmd(connection, openSql, dbs, qs, start, end, null, null))
        await using (var r = await c.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct)) { open.Add(r.GetInt64(1)); }
        }

        var sb = new StringBuilder();
        sb.AppendLine("open groups: " + string.Join(",", open)); await using (var vc = new NpgsqlCommand("SELECT version() || ' ts ' || (SELECT extversion FROM pg_extension WHERE extname='timescaledb')", connection)) { sb.AppendLine("VERSION " + (string?)await vc.ExecuteScalarAsync(ct)); }
        var oDbs = open.Select(_ => "dbA").ToArray();
        var oQs = open.ToArray();

        var variants = new List<(string Name, string Sql, bool B)>();
        variants.Add(("CUR", head + tail + Sel, false));
        var a = tail.Replace("s.query_id = ANY($3::bigint[])", "s.query_id = ANY((SELECT array_agg(o2.query_id) FROM open_groups AS o2)::bigint[])")
                    .Replace("s.database_name = ANY($2::text[])", "s.database_name = ANY((SELECT array_agg(o2.database_name) FROM open_groups AS o2)::text[])");
        variants.Add(("A", head + a + Sel, false));
        var b = tail.Replace("s.query_id = ANY($3::bigint[])", "s.query_id = ANY($8::bigint[])")
                    .Replace("s.database_name = ANY($2::text[])", "s.database_name = ANY($7::text[])")
                    .Replace("JOIN open_groups AS o", "JOIN unnest($7::text[], $8::bigint[]) AS o(database_name, query_id)")
                    .Replace("AND   EXISTS (SELECT 1 FROM open_groups)", "AND   cardinality($8::bigint[]) > 0");
        variants.Add(("B", head + b + Sel, true));
        var lit = tail.Replace("s.query_id = ANY($3::bigint[])", "s.query_id = ANY(ARRAY[" + string.Join(",", open) + "]::bigint[])")
                    .Replace("s.database_name = ANY($2::text[])", "s.database_name = ANY(ARRAY[" + string.Join(",", open.Select(_ => "'dbA'")) + "]::text[])");
        variants.Add(("LIT", head + lit + Sel, false));

        foreach (var v in variants)
        {
            var rows = new List<string>();
            await using (var c = Cmd(connection, v.Sql, dbs, qs, start, end, v.B ? oDbs : null, v.B ? oQs : null))
            await using (var r = await c.ExecuteReaderAsync(ct))
            {
                while (await r.ReadAsync(ct)) { rows.Add($"{r.GetString(0)}|{r.GetInt64(1)}|{r.GetInt64(2)}|{r.GetDateTime(3):O}"); }
            }

            rows.Sort(StringComparer.Ordinal);
            sb.AppendLine($"== {v.Name} rows={rows.Count} hash={Convert.ToHexString(System.Security.Cryptography.MD5.HashData(Encoding.UTF8.GetBytes(string.Join("\n", rows))))[..8]}");
            for (var pass = 0; pass < 2; pass++)
            {
                var plan = new List<string>();
                await using (var c = Cmd(connection, "EXPLAIN (ANALYZE, BUFFERS, VERBOSE) " + v.Sql, dbs, qs, start, end, v.B ? oDbs : null, v.B ? oQs : null))
                await using (var r = await c.ExecuteReaderAsync(ct))
                {
                    while (await r.ReadAsync(ct)) { plan.Add(r.GetString(0)); }
                }

                if (pass == 1)
                {
                    sb.AppendLine(string.Join("\n", plan));
                }
            }
        }

        Directory.CreateDirectory("C:/runner/explore-11220");
        File.WriteAllText("C:/runner/explore-11220/plans.txt", sb.ToString());
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static NpgsqlCommand Cmd(NpgsqlConnection connection, string sql, string[] dbs, long[] qs, DateTime start, DateTime end, string[]? oDbs, long[]? oQs)
    {
        var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 71 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = dbs });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = qs });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        if (oDbs is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = oDbs });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = oQs });
        }

        return command;
    }
}
