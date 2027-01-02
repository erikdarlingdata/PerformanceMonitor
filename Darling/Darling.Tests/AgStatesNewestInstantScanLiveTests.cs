/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>Finding a server's newest availability group collection reads one chunk of its history (#14673).</summary>
public sealed class AgStatesNewestInstantScanLiveTests
{
    [Theory]
    [InlineData("ag_replica_states")]
    [InlineData("ag_database_replica_states")]
    public Task TheNewestInstant_ReadsOnlyTheNewestChunk(string table) => RunAsync(async (scratch, connection, ct) =>
    {
        const int ServerId = 885001;
        var timescale = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipUnless(timescale, "TimescaleDB is not available on this store: there are no chunks to leave out.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);

        var now = Now();
        await StoreRowSeed.InsertAsync(connection, "servers", ServerId, "HOST", now, ct);
        for (var day = 0; day < 5; day++)
        {
            await StoreRowSeed.InsertAsync(connection, table, ServerId, "HOST", now.AddDays(-day), ct);
        }

        var sql = table == "ag_replica_states" ? DarlingAgStatesReader.ReplicaNewestInstantSql : DarlingAgStatesReader.DatabaseNewestInstantSql;
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = ServerId });
        var plan = new System.Collections.Generic.List<string>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                plan.Add(reader.GetString(0));
            }
        }

        var chunks = plan.Where(l => l.Contains("_chunk", StringComparison.Ordinal) && l.Contains(" on ", StringComparison.Ordinal)).ToList();
        Assert.True(chunks.Count(l => !l.Contains("never executed", StringComparison.Ordinal)) == 1, string.Join("\n", plan));
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }

    private static DateTime Now()
    {
        var now = LiveClock.Now();
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
