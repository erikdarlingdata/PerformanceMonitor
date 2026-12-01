/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10177: the Top Procedures grid's raw read (a one day window) groups every procedure the window holds, and at the session's
/// default work memory that grouping spills to disk. The read now holds the Top Queries grid's 64MB work memory scope, so it runs in
/// memory, and its rows are the ones the statement gives with no cap.
///
/// <para>The proof is by behaviour: the viewer's own connections are started with 4MB of work memory and a 1MB temporary file limit
/// (<c>-c work_mem=4MB -c temp_file_limit=1MB</c>), so a read that spills fails outright. The seed holds 40,000 procedures, a few
/// times what 4MB of grouping state holds, each with one row. The rows are compared with the same statement run on a connection with
/// no cap, over a window of whole hours and one of part hours.</para>
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProcedureStatsGridWorkMemLiveTests
{
    private const int ServerId = -101770;
    private const int Procedures = 40_000;
    private static readonly DateTime D = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task GridRead_RunsInItsOwnWorkMemory_AndTheRowsEqualTheUncappedStatement()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live Top Procedures work memory test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "proc-grid-workmem", ct);

        var bodySucceeded = false;
        try
        {
            await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + p, $1::timestamp + (p % 1500) * interval '1 minute', {ServerId}, 'proc-grid-workmem',
       'Db' || (p % 3), 'dbo', 'usp_' || p, 'P ', '0x' || lpad(to_hex(p), 40, '0'),
       1 + (p % 9), 500 + p, 1000 + p * 7, 60
FROM generate_series(1, {Procedures}) AS p", connection))
            {
                seed.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, D);
                Assert.Equal(Procedures, await seed.ExecuteNonQueryAsync(ct));
            }

            await using (var analyze = new NpgsqlCommand("ANALYZE collect.procedure_stats", connection))
            {
                await analyze.ExecuteNonQueryAsync(ct);
            }

            var capped = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c work_mem=4MB -c temp_file_limit=1MB" }.ConnectionString;
            await using var viewer = new ViewerDataService(capped);

            var wholeHours = (Start: D, End: D.AddHours(25));
            var partHours = (Start: D.AddMinutes(20), End: D.AddHours(24).AddMinutes(40));
            foreach (var window in new[] { wholeHours, partHours })
            {
                var expected = await UncappedAsync(connection, window.Start, window.End, ct);
                Assert.Equal(50, expected.Count);

                var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, window.Start, window.End, cancellationToken: ct);
                Assert.Equal("raw", read.Tier);
                Assert.Equal(expected, read.Rows.Select(Line).ToList());
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask, ct);
        }
    }

    private static string Line(ViewerProcedureStatsRow row) =>
        $"{row.DatabaseName}.{row.SchemaName}.{row.ObjectName}|{row.ObjectType}|{row.TotalExecutions}|{row.TotalCpuUs}|{row.TotalElapsedUs}";

    /// <summary>The raw statement the grid runs, on the test's own connection (no work memory or temp file cap), no database filter, 50 rows.</summary>
    private static async Task<List<string>> UncappedAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ViewerDataService.TopProceduresSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, start);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, 50);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(ct);
        var lines = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            lines.Add($"{reader.GetString(0)}.{reader.GetString(1)}.{reader.GetString(2)}|{reader.GetString(3)}|{reader.GetInt64(4)}|{reader.GetInt64(5)}|{reader.GetInt64(6)}");
        }

        return lines;
    }
}
