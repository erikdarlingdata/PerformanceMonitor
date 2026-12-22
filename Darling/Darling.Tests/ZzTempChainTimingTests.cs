// TEMPORARY timing harness. Deleted before the PR is finished.
using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class ZzTempChainTimingTests
{
    private const int ServerId = 12_662;

    [Theory]
    [InlineData(500, 1, false)]
    [InlineData(200, 10, false)]
    [InlineData(100, 60, false)]
    [InlineData(100, 60, true)]
    public async Task Time(int waiters, int captures, bool hyper)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        var outPath = Environment.GetEnvironmentVariable("CHAIN_OUT");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString) || string.IsNullOrEmpty(outPath), "timing harness");

        var ct = TestContext.Current.CancellationToken;
        var shape = $"{waiters}x{captures}{(hyper ? " hypertable" : "")}";
        void Log(string line) => File.AppendAllText(outPath!, $"{shape} {line}\n");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var setup = new NpgsqlConnection(builder.ConnectionString);
        await setup.OpenAsync(ct);
        await PgMigrations.MigrateAsync(setup, ct);
        if (hyper)
        {
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "no TimescaleDB");
            await TimescaleSupport.ConvertToHypertablesAsync(setup, null, ct);
        }

        async Task Run(string sql)
        {
            await using var command = new NpgsqlCommand(sql, setup) { CommandTimeout = 300 };
            await command.ExecuteNonQueryAsync(ct);
        }

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        async Task Seed(long idBase, DateTime first, int captureCount, int waiterCount)
        {
            await using var insert = new NpgsqlCommand("""
                INSERT INTO collect.pg_blocking_edges
                    (collection_id, collection_time, server_id, server_name, blocked_pid, blocking_pid,
                     blocking_backend_id, database_name, blocked_query, blocked_query_duration_ms, blocking_query,
                     query_text_may_be_truncated, blocking_is_idle_in_transaction)
                SELECT $1 + row_number() OVER (), $2 + c * interval '1 second', $3, 'queue', 100 + w, 100 + a, 100 + a, 'appdb',
                       'waiter ' || (100 + w), (100 + w) * 1000, 'update queue', false, false
                FROM generate_series(1, $4) AS c, generate_series(1, $5) AS w, generate_series(0, w - 1) AS a
                """, setup) { CommandTimeout = 300 };
            insert.Parameters.AddWithValue(idBase);
            insert.Parameters.AddWithValue(first);
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(captureCount);
            insert.Parameters.AddWithValue(waiterCount);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await Seed(0, now.AddHours(-2), 10, 20);
        await Run("ANALYZE collect.pg_blocking_edges");
        if (!hyper)
        {
            await Run("ALTER TABLE collect.pg_blocking_edges SET (autovacuum_enabled = false)");
        }

        await Seed(1_000_000_000, now.AddMinutes(-10), captures, waiters);

        var start = now.AddHours(-1);
        var end = now.AddMinutes(1);
        var limited = new NpgsqlConnectionStringBuilder(builder.ConnectionString) { Options = "-c statement_timeout=30000" };
        await using var postgres = NpgsqlDataSource.Create(limited.ConnectionString);

        async Task Measure(string name, Func<Task<int>> read)
        {
            var clock = Stopwatch.StartNew();
            try
            {
                var rows = await read();
                Log($"{name}: {clock.ElapsedMilliseconds} ms, {rows} rows");
            }
            catch (Exception ex)
            {
                Log($"{name}: FAILED after {clock.ElapsedMilliseconds} ms: {ex.GetType().Name} {(ex as PostgresException)?.SqlState}");
            }
        }

        async Task<int> Plain(string sql)
        {
            await using var command = postgres.CreateCommand(sql);
            command.CommandTimeout = 40;
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            command.Parameters.AddWithValue(20);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var count = 0;
            while (await reader.ReadAsync(ct)) count++;
            return count;
        }

        async Task Explain(string label, bool noNestLoop)
        {
            await using var connection = await postgres.OpenConnectionAsync(ct);
            await using var transaction = await connection.BeginTransactionAsync(ct);
            if (noNestLoop)
            {
                await using var set = new NpgsqlCommand(NoNestLoopRead.NoNestLoopSql, connection, transaction);
                await set.ExecuteNonQueryAsync(ct);
            }

            await using var command = new NpgsqlCommand("EXPLAIN " + DarlingPgBlockingReader.PgBlockingChainsSql, connection, transaction);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            command.Parameters.AddWithValue(20);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) File.AppendAllText(outPath + ".explain", $"{label} {reader.GetString(0)}\n");
        }

        async Task Both(string state)
        {
            for (var pass = 1; pass <= 2; pass++)
            {
                await Measure($"{state} chains pass {pass}", async () => (await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, start, end, 20, ct)).Count);
                await Measure($"{state} deduped pass {pass}", async () => (await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(postgres, ServerId, start, end, 20, ct)).Count);
            }
        }

        if (waiters == 500)
        {
            await Explain("before", noNestLoop: false);
            await Explain("after", noNestLoop: true);
            await Measure("new, no setting", () => Plain(DarlingPgBlockingReader.PgBlockingChainsSql));
        }

        await Both("new");
        await Run("ANALYZE collect.pg_blocking_edges");
        await Both("analyzed");
    }
}
