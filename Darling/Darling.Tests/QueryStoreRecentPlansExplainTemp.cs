using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRecentPlansExplainTemp
{
    [Fact]
    public async Task ExplainOldAndNew()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "x");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);
        await using var c = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, null, ct);
        Assert.True(scratch.TimescaleEnabled);
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await PgTableTuning.ApplyAsync(c, null, ct);

        async Task Exec(string sql, params (string N, object V)[] ps)
        {
            await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
            foreach (var (n, v) in ps) cmd.Parameters.AddWithValue(n, v);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await Exec("INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES (91, 'x', 'x', TRUE, 16, @t, @t)", ("t", U(end)));
        await Exec(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time, execution_type_desc, runtime_stats_interval_id, interval_start_time_utc)
              SELECT 1000000 + row_number() OVER (), ts, 91, 'x', 'db' || d, q, 1000 + q, '0xQ', '0xP', 'SELECT 1', 10, 1000, 800, ts - interval '30 minutes', ts - interval '10 minutes', 'Regular', (extract(epoch FROM ts) / 3600)::bigint, ts - interval '30 minutes'
              FROM generate_series(0, 24) AS d, generate_series(1, 250) AS q, generate_series(@s::timestamp, @e::timestamp - interval '30 hours', interval '1 hour') AS ts",
            ("s", U(start)), ("e", U(end)));
        await Exec(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time, execution_type_desc, runtime_stats_interval_id, interval_start_time_utc)
              VALUES (7, @t, 91, 'x', 'dbZ', 1, 1, '0xQ', '0xP', 'SELECT 1', 10, 1000, 800, @t, @t, 'Regular', 1, @t)", ("t", U(start.AddDays(-4))));

        var batches = new List<DateTime>();
        await using (var q = new NpgsqlCommand("SELECT DISTINCT collection_time FROM query_store_stats WHERE server_id = 91 ORDER BY 1", c))
        await using (var r = await q.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct)) batches.Add(r.GetDateTime(0));
        }

        foreach (var b in batches)
        {
            await using var apply = new NpgsqlCommand(QueryStoreIntervalWide.UpsertSql, c) { CommandTimeout = 900 };
            apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 91 });
            apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(b) });
            apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = Enumerable.Range(0, 25).Select(i => "db" + i).Append("dbZ").ToArray() });
            await apply.ExecuteNonQueryAsync(ct);
        }

        await Exec("INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES (91, @f, @a)", ("f", U(start.AddDays(-5))), ("a", U(end)));
        await Exec(TimescaleSupport.EnableCompressionSql("query_store_stats"));
        await Exec("SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('query_store_stats'::regclass, older_than => @cut) AS c", ("cut", U(end.Date)));
        await Exec("CREATE INDEX IF NOT EXISTS ix_query_store_interval_wide_db_query_first_exec ON collect.query_store_interval_wide (server_id, database_name, query_id, first_execution_time)");
        await Exec("ANALYZE query_store_stats");
        await Exec("ANALYZE collect.query_store_interval_wide");

        var dbs = new List<string>();
        var qs = new List<long>();
        for (var d = 0; d < 5; d++) for (var q = 1; q <= 10; q++) { dbs.Add("db" + d); qs.Add(q); }

        var gate = await QueryStoreIntervalWide.ResolveReadAsync(c, 91, start, end, end, TimeSpan.Zero, 120, null, QueryStoreIntervalWide.LegacyRows.Allow, ct, splitAtLiteralEnd: true);
        var lines = new List<string> { $"gate UseTable={gate.UseTable} clamp={gate.ClampedStart:o}" };

        async Task<List<string>> Explain(bool useTable)
        {
            var o = new List<string>();
            await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) " + DarlingStoredPlanReader.QueryStoreRecentPlansSql, c) { CommandTimeout = 300 };
            cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 91 });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = dbs.ToArray() });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = qs.ToArray() });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(start) });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(end) });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = useTable });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(gate.ClampedStart) });
            await using var rd = await cmd.ExecuteReaderAsync(ct);
            while (await rd.ReadAsync(ct)) o.Add(rd.GetString(0));
            return o;
        }

        foreach (var useTable in new[] { false, false, true, true })
        {
            var plan = await Explain(useTable);
            var batches1 = plan.Where(l => l.Contains("atches decompressed") || l.Contains("atches Decompressed") || l.Contains("atches removed by bloom") || l.Contains("atches Removed")).Select(l => l.Trim()).ToList();
            var totalBuffers = (plan.FirstOrDefault(l => l.TrimStart().StartsWith("Buffers:", StringComparison.Ordinal)) ?? "").Trim();
            var exec = plan.FirstOrDefault(l => l.StartsWith("Execution Time", StringComparison.Ordinal)) ?? "";
            lines.Add($"useTable={useTable} | {string.Join(" ; ", batches1)} | top {totalBuffers} | {exec}");
            lines.AddRange(plan.Where(l => l.Contains("ColumnarScan") || l.Contains("Decompress") || l.Contains("atches") || l.Contains("Rows Removed") || l.Contains("on query_store_interval_wide") || l.Contains("Index Scan") && l.Contains("interval")).Select(l => "    " + l.Trim()).Take(14));
        }

        Assert.Fail("EXPLAINLINES\n" + string.Join("\n", lines.Select(l => "EXPL: " + l)));
    }
}
