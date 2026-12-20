using System;
using System.IO;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("live-postgres")]
public sealed class PgWaitInsightsExplainTemp
{
    [Fact]
    public async Task Explain()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, -120553, "explain-pi", ct);

        /* 6000 PI rows: 600 statements x 10 windows, three events, over 24 hours; 60000 stats rows over 700 queryids and another server's 60000. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.pg_wait_insights (collection_id, collection_time, server_id, server_name, window_start, window_end, sql_id, sql_db_id, sql_text, wait_event_type, wait_event, active_sessions)
SELECT g * 100 + e, now() at time zone 'utc' - make_interval(mins => w * 5), -120553, 'explain-pi', now() at time zone 'utc' - make_interval(mins => w * 5 + 5), now() at time zone 'utc' - make_interval(mins => w * 5),
       'S-' || g, CASE WHEN g % 14 = 0 THEN 'pi-' || g WHEN g % 2 = 0 THEN (g + 1000)::text ELSE (-(g + 1000))::text END, 'SELECT ' || g, 'CPU', 'ev' || e, (g % 7 + 1) * 0.1
FROM generate_series(1, 600) g, generate_series(0, 9) w, generate_series(1, 1) e");
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, delta_calls, delta_total_exec_time_ms, delta_rows)
SELECT g * 1000 + s, now() at time zone 'utc' - make_interval(mins => s), srv, 'x', CASE WHEN g % 2 = 0 THEN (g + 1000) ELSE -(g + 1000) END, 1, 10, true, 100, 1000, 5, 50, 0
FROM generate_series(1, 700) g, generate_series(1, 85) s, unnest(ARRAY[-120553, -120554]) srv");
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.pg_wait_insights; ANALYZE collect.pg_statement_stats");

        var lines = new System.Collections.Generic.List<string>();
        foreach (var prefix in new[] { "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) ", "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) " })
        {
            await using var command = new NpgsqlCommand(prefix + DarlingPgWaitSamplingReader.PgWaitInsightsSql, connection);
            command.Parameters.AddWithValue(-120553);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-24), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(1), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(21);
            lines.Add("-- run");
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        await using (var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) " + DarlingPgWaitSamplingReader.PgWaitInsightsForQuerySql.Replace("$2::bigint::text", "'1002'"), connection))
        {
            command.Parameters.AddWithValue(-120553);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-24), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(1), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(20);
            command.CommandText = command.CommandText.Replace("$3", "$2").Replace("$4", "$3").Replace("$5", "$4");
            lines.Add("-- per query");
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        Directory.CreateDirectory("C:/runner/labout");
        File.WriteAllLines("C:/runner/labout/explain-pi.txt", lines);
    }
}
