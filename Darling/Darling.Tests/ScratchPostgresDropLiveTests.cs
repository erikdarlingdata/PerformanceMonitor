using System;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's
   rows, so it is deliberately NOT [Collection("live-postgres")]. It is not [Collection("timing")] either: that collection
   runs alone, and this test's few seconds would add to a leg's wall. */

/// <summary>
/// #10745: TimescaleDB's launcher starts a scheduler in every clone when it next wakes, so a clone made without
/// <c>scheduler: true</c> still runs the store's policy jobs. Its drop must therefore quiesce first (#5480), or a
/// <c>DROP DATABASE ... WITH (FORCE)</c> kills a policy worker mid-run, the 0xC0000005 crash that takes a CI leg down.
/// </summary>
public sealed class ScratchPostgresDropLiveTests
{
    [Fact]
    public async Task TheDropOfADefaultClone_WaitsForARunningJobWorker_ToFinish()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10745 live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        /* The default clone: no scheduler: true. */
        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var disposed = false;
        try
        {
            string applicationName;
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await using (var probe = new NpgsqlCommand("SELECT to_regclass('_timescaledb_config.bgw_job') IS NOT NULL", connection))
                {
                    Assert.SkipUnless((bool)(await probe.ExecuteScalarAsync(ct))!,
                        "TimescaleDB is not available on this PostgreSQL, so a clone has no job scheduler.");
                }

                /* Stands in for the launcher's next wake, which would start the clone's scheduler on its own. */
                await using (var start = new NpgsqlCommand("SELECT _timescaledb_functions.start_background_workers()", connection))
                {
                    start.CommandTimeout = 120;
                    await start.ExecuteNonQueryAsync(ct);
                }

                await using (var make = new NpgsqlCommand(
                    "CREATE PROCEDURE public.sleep_10745(job_id int, config jsonb) LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_catalog.pg_sleep(5); END $$", connection))
                {
                    await make.ExecuteNonQueryAsync(ct);
                }

                int jobId;
                await using (var add = new NpgsqlCommand("SELECT add_job('public.sleep_10745', '1 hour', initial_start => now())", connection))
                {
                    jobId = (int)(await add.ExecuteScalarAsync(ct))!;
                }

                await using var name = new NpgsqlCommand("SELECT application_name FROM timescaledb_information.jobs WHERE job_id = $1", connection);
                name.Parameters.AddWithValue(jobId);
                applicationName = (string)(await name.ExecuteScalarAsync(ct))!;
            }

            var adminBuilder = new NpgsqlConnectionStringBuilder(baseCs) { Database = "postgres", Pooling = false };
            await using var admin = new NpgsqlConnection(adminBuilder.ConnectionString);
            await admin.OpenAsync(ct);

            DateTime? workerStart = null;
            var deadline = DateTime.UtcNow.AddSeconds(60);
            while (workerStart is null && DateTime.UtcNow < deadline)
            {
                await using var find = new NpgsqlCommand(
                    "SELECT backend_start FROM pg_stat_activity WHERE datname = $1 AND application_name = $2", admin);
                find.Parameters.AddWithValue(scratch.DatabaseName);
                find.Parameters.AddWithValue(applicationName);
                var seen = await find.ExecuteScalarAsync(ct);
                if (seen is DateTime started)
                {
                    workerStart = started;
                    break;
                }

                await Task.Delay(500, ct);
            }

            Assert.True(workerStart is not null, "the job's worker never started in the clone within 60 seconds.");

            string dbg;
            await using (var d = new NpgsqlCommand("SELECT string_agg(backend_type || '|' || application_name || '|' || coalesce(state,''), ' ; ') FROM pg_stat_activity WHERE datname = $1", admin))
            {
                d.Parameters.AddWithValue(scratch.DatabaseName);
                dbg = (await d.ExecuteScalarAsync(ct))?.ToString() ?? "none";
            }
            Console.Error.WriteLine("DBG10745 " + dbg);
            await scratch.DisposeAsync();
            disposed = true;

            await using var age = new NpgsqlCommand("SELECT clock_timestamp() - $1", admin);
            age.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, DateTime.SpecifyKind(workerStart!.Value, DateTimeKind.Utc));
            var elapsed = (TimeSpan)(await age.ExecuteScalarAsync(ct))!;

            /* A drop that waited let the worker finish its 5 second sleep. A drop that killed it returns a second or two after
               the worker was seen. */
            Assert.True(elapsed >= TimeSpan.FromSeconds(5),
                $"the drop returned {elapsed.TotalSeconds:F1} s after the worker started, before its 5 s sleep ended: the drop did not wait for it.");
        }
        finally
        {
            if (!disposed)
            {
                await scratch.DisposeAsync();
            }
        }
    }
}
