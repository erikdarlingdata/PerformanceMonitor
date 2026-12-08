using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("live-postgres")]
public sealed class TempExplainServerConfig
{
    [Fact]
    public async Task Explain()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        using var c = new NpgsqlConnection(cs);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        async Task<string> Q(string sql)
        {
            using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 300 };
            var sb = new System.Text.StringBuilder();
            using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct)) { sb.Append("Total: ").Append(r.GetValue(0)).Append('\n'); }
            return sb.ToString();
        }
        await Q("DELETE FROM server_config WHERE server_id BETWEEN 900000 AND 900100");
        await Q("INSERT INTO server_config (config_id, server_id, server_name, capture_time, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced) " +
                "SELECT row_number() OVER () + 1000000000, 900000 + s, 'tmp-' || s, date_trunc('hour', now() AT TIME ZONE 'UTC') - make_interval(hours => h), 'setting ' || n, n, n, true, false " +
                "FROM generate_series(1,40) s, generate_series(0, 14*24-1) h, generate_series(1,100) n WHERE h % 24 = 0 OR h < 24");
        Console.WriteLine("Total: chunks " + await Q("SELECT count(*) FROM show_chunks('server_config')"));
        try { await Q("SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('server_config', older_than => now() - interval '3 days') c"); }
        catch (Exception e) { Console.WriteLine("Total: compress failed " + e.Message); }
        Console.WriteLine("Total: compressed chunks " + await Q("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'server_config' AND is_compressed"));
        var sql = "EXPLAIN (ANALYZE, BUFFERS) SELECT capture_time, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced FROM server_config WHERE server_id = 900007 AND capture_time = (SELECT max(capture_time) FROM server_config WHERE server_id = 900007)";
        await Q(sql);
        Console.WriteLine("Total: ===EXPLAIN warm\n" + await Q(sql));
        await Q("DELETE FROM server_config WHERE server_id BETWEEN 900000 AND 900100");
    }
}
