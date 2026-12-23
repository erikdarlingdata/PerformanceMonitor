using System;
using System.Diagnostics;
using System.Text;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("live-postgres")]
public sealed class ZzMeasure12817
{
    [Fact]
    public async Task Measure()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        foreach (var server in new[] { 990001, 990002 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $@"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate, database_name, user_name, application_name, message, raw_line_hash, relation_name, bytes, statement_fingerprint)
SELECT {server}000000000 + i, t + interval '30 seconds', {server}, 'm{server}', t,
 CASE WHEN i % 100 < 90 THEN 'connection' WHEN i % 100 < 96 THEN 'error' WHEN i % 100 < 98 THEN 'temp_file' ELSE 'lock_wait' END,
 CASE WHEN i % 100 BETWEEN 90 AND 95 THEN 'ERROR' ELSE 'LOG' END,
 CASE WHEN i % 100 BETWEEN 90 AND 95 THEN (ARRAY['42P01','23505','28P01','57014','40001'])[1 + i % 5] END,
 'db' || (i % 5), 'user' || (i % 20), 'app' || (i % 30), 'connection authorized: user=someone database=somewhere application_name=thing number ' || i, md5('{server}' || i), 'public.t' || (i % 40), 8192, 'fp' || (i % 200)
FROM (SELECT i, $1::timestamp - ((i::float8 * 604800 / 1000000) * interval '1 second') AS t FROM generate_series(1, 1000000) AS i) AS g", end);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE pg_log_events");
        await using var source = NpgsqlDataSource.Create(cs!);
        var sb = new StringBuilder();
        foreach (var hours in new[] { 24, 24, 24, 168, 168, 168 })
        {
            var w = Stopwatch.StartNew();
            var s = await DarlingPgLogSummaryReader.GetSummaryAsync(source, 990001, end.AddHours(-hours), end.AddSeconds(1), null, default, 10, ct);
            sb.AppendLine($"MEASURE {hours}h {w.Elapsed.TotalSeconds:F2}s families={s.Families.Count} buckets={s.Buckets.Count}");
        }

        await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + DarlingPgLogSummaryReader.SummarySql, connection) { CommandTimeout = 300 };
        cmd.Parameters.AddWithValue(990001);
        cmd.Parameters.AddWithValue(end.AddHours(-24));
        cmd.Parameters.AddWithValue(end);
        for (var i = 0; i < 5; i++) cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
        cmd.Parameters.AddWithValue((double)900);
        cmd.Parameters.AddWithValue(10);
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                var line = r.GetString(0);
                if (line.Contains("Scan") || line.Contains("Sort Method") || line.Contains("Execution Time") || line.Contains("external")) sb.AppendLine("MEASURE " + line);
            }
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_log_events WHERE server_id IN (990001, 990002)");
        System.IO.File.WriteAllText(@"C:\runner\labout\m12817.txt", sb.ToString());
    }
}
