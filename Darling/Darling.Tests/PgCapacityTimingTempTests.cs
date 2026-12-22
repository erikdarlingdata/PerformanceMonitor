using System;
using System.IO;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: temporary timing run, deleted before the PR. */
public sealed class PgCapacityTimingTempTests
{
    [Fact]
    public async Task Time()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        /* 3 servers, 10 databases, 30 days: host and database counters every 5 and 1 minutes, sizes hourly, wraparound every 5 minutes, sequences daily (200). */
        foreach (var sql in new[]
        {
            "INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, data_dir_mount, data_dir_total_bytes, data_dir_free_bytes, disks) SELECT row_number() OVER (), t, s, 'x', '/data', 1000000000000, 500000000000 - (extract(epoch from t)::bigint % 1000000), '[{\"mount\":\"/data\",\"total_bytes\":1000000000000,\"free_bytes\":5000000000},{\"mount\":\"/wal\",\"total_bytes\":2000000000,\"free_bytes\":1000000000}]' FROM generate_series((now() at time zone 'utc') - interval '30 days', now() at time zone 'utc', interval '5 minutes') t, generate_series(1,3) s",
            "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends) SELECT row_number() OVER (), t, s, 'x', 'db' || d, d FROM generate_series((now() at time zone 'utc') - interval '30 days', now() at time zone 'utc', interval '1 minute') t, generate_series(1,3) s, generate_series(1,10) d",
            "INSERT INTO pg_database_size_stats (collection_id, collection_time, server_id, server_name, database_name, size_bytes) SELECT row_number() OVER (), t, s, 'x', 'db' || d, 1000000 * d FROM generate_series((now() at time zone 'utc') - interval '60 days', now() at time zone 'utc', interval '1 hour') t, generate_series(1,3) s, generate_series(1,10) d",
            "INSERT INTO pg_wraparound_stats (collection_id, collection_time, server_id, server_name, database_name, frozen_xid_age, min_multixid_age, autovacuum_freeze_max_age, autovacuum_multixact_freeze_max_age, xids_remaining, multixids_remaining) SELECT row_number() OVER (), t, s, 'x', 'db' || d, 1000000, 100, 200000000, 400000000, 2000000000, 2000000000 FROM generate_series((now() at time zone 'utc') - interval '30 days', now() at time zone 'utc', interval '5 minutes') t, generate_series(1,3) s, generate_series(1,10) d",
            "INSERT INTO pg_sequence_capacity (collection_id, collection_time, server_id, server_name, database_name, schema_name, sequence_name, column_type, last_value, min_value, max_value, increment_by, cycle, readable) SELECT row_number() OVER (), t, s, 'x', 'db' || d, 'public', 'seq' || q, 'integer', extract(day from t)::bigint * 100, 1, 2147483647, 1, false, true FROM generate_series((now() at time zone 'utc') - interval '30 days', now() at time zone 'utc', interval '1 day') t, generate_series(1,3) s, generate_series(1,10) d, generate_series(1,20) q",
        })
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 500 };
            await command.ExecuteNonQueryAsync(ct);
        }

        using var output = new StreamWriter(Environment.GetEnvironmentVariable("PM_TIMING_OUT")!);
        for (var pass = 1; pass <= 3; pass++)
        {
            for (var server = 1; server <= 3; server++)
            {
                var from = DateTime.UtcNow;
                var data = await DarlingPgCapacityForecastReader.ReadAsync(source, server, DateTime.UtcNow, ct);
                var forecast = PgCapacityForecast.Build(data, DateTime.UtcNow);
                output.WriteLine($"pass {pass} server {server}: {(DateTime.UtcNow - from).TotalMilliseconds:0} ms, host {data.Host.Rows.Count}, sizes {data.Sizes.Rows.Count}, peaks {data.Connections.Rows.Count}, ages {data.Ages.Rows.Count}, errors {data.Host.Error}{data.Sizes.Error}{data.Connections.Error}{data.Ages.Error}{data.Wraparound.Error}{data.Sequences.Error}");
            }
        }
    }
}
