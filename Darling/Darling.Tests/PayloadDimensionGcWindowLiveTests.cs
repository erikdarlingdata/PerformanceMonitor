/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10025: the dimension GC's batch (<see cref="PayloadDimensions.CursoredDeleteSql"/>) finds the rows it deletes through a
/// heap window as well as by primary key. These seed two scratch stores alike and drain both, one with the shipped statement
/// and one with <see cref="ProbeOnlySql"/>, the statement that probes the primary key for every due stamp. Each batch must
/// return the same stamps on both, the two stores must keep the same rows, and those rows must be the ones the GC's rule
/// keeps. The seed holds what can make the window miss: due rows written far from the rest of their batch, live rows and
/// rows with a fresh stamp inside the window, stamps behind the cutoff whose row is fresh (more of them than the cap, at the
/// bottom of the stamp index), and rows with no stamp. The shipped drain must also probe the primary key fewer times than
/// it deletes rows, read from the transaction's own index statistics, never from a timing.
/// </summary>
/* #1776 own-store: every fact mints its own scratch databases through ScratchPostgres and touches nothing on the shared one. */
public sealed class PayloadDimensionGcWindowLiveTests
{
    private const string Skip =
        "Set DARLING_TEST_PG to a Postgres connection string to run the live dimension GC window tests (each mints its own scratch database).";

    private const int Cap = 20;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Theory]
    [InlineData(PayloadDimensions.QueryTextDimTable)]
    [InlineData(PayloadDimensions.QueryPlanDimTable)]
    public async Task TheWindowedBatch_DeletesWhatTheProbeOnlyBatchDeletes_AndProbesTheKeyFewerTimesThanItDeletes(string dimTable)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var shippedStore = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var referenceStore = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var shipped = await OpenAsync(shippedStore, ct);
        await using var reference = await OpenAsync(referenceStore, ct);

        var now = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var cutoff = now.AddDays(-3);
        var expectedKept = new List<string>();
        var expectedGone = 0;
        foreach (var connection in new[] { shipped, reference })
        {
            expectedKept.Clear();
            expectedGone = 0;
            var minute = 0;

            /* 30 stamps at the bottom of the stamp index, behind the cutoff, whose wide row is fresh: they take no place under
               the cap, so a batch has to read past them. */
            for (var i = 0; i < 30; i++)
            {
                var payload = Payload("fresh-wide", i);
                await InsertAsync(connection, dimTable, payload, now.AddHours(-1), ct);
                await SetStampAsync(connection, dimTable, payload, cutoff.AddDays(-2).AddMinutes(minute++), ct);
                expectedKept.Add(payload);
            }

            /* 300 due rows written in stamp order, so a batch's rows sit together on the heap. Every tenth slot also writes a
               live row and a row whose stamp is fresh while its own last_seen is old, both on the same pages. */
            var scattered = new List<(string Payload, DateTime Stamp)>();
            for (var i = 0; i < 300; i++)
            {
                var stamp = cutoff.AddDays(-1).AddMinutes(minute++);
                var payload = Payload("due", i);
                await InsertAsync(connection, dimTable, payload, stamp, ct);
                expectedGone++;
                if (i % 10 == 0)
                {
                    var live = Payload("live", i);
                    await InsertAsync(connection, dimTable, live, now.AddHours(-2), ct);
                    expectedKept.Add(live);
                    var freshStamp = Payload("fresh-stamp", i);
                    await InsertAsync(connection, dimTable, freshStamp, cutoff.AddDays(-1), ct);
                    await SetStampAsync(connection, dimTable, freshStamp, now.AddHours(-2), ct);
                    expectedKept.Add(freshStamp);
                }

                /* Every seventh slot leaves a stamp in this run whose row is written after all the others. */
                if (i % 7 == 3)
                {
                    scattered.Add((Payload("scattered", i), cutoff.AddDays(-1).AddMinutes(minute++)));
                }
            }

            /* Filler rows between the batch rows and the scattered rows, so the scattered rows land pages away. */
            for (var i = 0; i < 400; i++)
            {
                var filler = Payload("filler", i);
                await InsertAsync(connection, dimTable, filler, now.AddHours(-3), ct);
                expectedKept.Add(filler);
            }

            foreach (var (payload, stamp) in scattered)
            {
                await InsertAsync(connection, dimTable, payload, stamp, ct);
                expectedGone++;
            }

            /* Rows with no stamp: the GC adopts them before its batches, and the batch itself never sees them. */
            for (var i = 0; i < 5; i++)
            {
                var payload = Payload("unstamped", i);
                await InsertAsync(connection, dimTable, payload, cutoff.AddDays(-1), ct);
                await ExecuteAsync(connection, $"DELETE FROM {PayloadDimensionSeen.TableName(dimTable)} WHERE digest = $1", ct, Bytea(PayloadDimensions.Digest(payload)));
                expectedKept.Add(payload);
            }

            await ExecuteAsync(connection, $"ANALYZE collect.{dimTable}", ct);
            await ExecuteAsync(connection, $"ANALYZE {PayloadDimensionSeen.TableName(dimTable)}", ct);
        }

        /* The count is the difference of two reads inside one transaction: the view also holds the counts of earlier
           transactions the backend has not reported yet (the seed's foreign key checks probe the same key), and nothing is
           reported while a transaction is open. */
        await using var transaction = await shipped.BeginTransactionAsync(ct);
        var keyScansBefore = await KeyScansAsync(shipped, transaction, dimTable, ct);
        var shippedBatches = await DrainAsync(shipped, transaction, dimTable, cutoff, (cap, hasCursor) => PayloadDimensions.CursoredDeleteSql(dimTable, cap, hasCursor), ct);
        var keyProbes = await KeyScansAsync(shipped, transaction, dimTable, ct) - keyScansBefore;
        await transaction.CommitAsync(ct);
        var referenceBatches = await DrainAsync(reference, null, dimTable, cutoff, (cap, hasCursor) => ProbeOnlySql(dimTable, cap, hasCursor), ct);

        Assert.Equal(referenceBatches.Count, shippedBatches.Count);
        for (var i = 0; i < referenceBatches.Count; i++)
        {
            Assert.Equal(referenceBatches[i], shippedBatches[i]);
        }

        var deleted = shippedBatches.Sum(b => b.Count);
        Assert.Equal(expectedGone, deleted);
        var expected = expectedKept.Select(p => Hex(PayloadDimensions.Digest(p))).Order().ToArray();
        Assert.Equal(expected, await DigestsAsync(reference, dimTable, ct));
        Assert.Equal(expected, await DigestsAsync(shipped, dimTable, ct));
        Assert.True(keyProbes < deleted, $"the shipped drain probed {dimTable}'s primary key {keyProbes} time(s) for {deleted} deleted row(s)");
    }

    /// <summary>
    /// The batch that finds every due row by a primary key probe, the shape the shipped batch must match row for row: the first
    /// <paramref name="cap"/> stamps behind the cutoff, in stamp order, whose row's own <c>last_seen</c> is behind it too.
    /// </summary>
    private static string ProbeOnlySql(string dimTable, int cap, bool hasCursor) =>
        "WITH due AS (\n" +
        $"    SELECT s.digest, s.last_seen FROM {PayloadDimensionSeen.TableName(dimTable)} s\n" +
        "    CROSS JOIN LATERAL (\n" +
        $"        SELECT k.digest FROM collect.{dimTable} k\n" +
        "        WHERE k.digest = s.digest\n" +
        "        AND   k.last_seen < $1\n" +
        "        OFFSET 0) AS x\n" +
        "    WHERE s.last_seen < $1\n" +
        (hasCursor ? "    AND   s.last_seen >= $2\n" : string.Empty) +
        $"    ORDER BY s.last_seen LIMIT {cap.ToString(CultureInfo.InvariantCulture)}),\n" +
        "gone AS (\n" +
        $"    DELETE FROM collect.{dimTable} d USING due\n" +
        "    WHERE d.digest = due.digest\n" +
        "    AND   d.last_seen < $1\n" +
        "    RETURNING due.last_seen)\n" +
        "SELECT last_seen FROM gone";

    /// <summary>Drains the way the retention pass does: the first batch without a cursor, each next one at the newest stamp
    /// the batch before it deleted, until a batch deletes fewer rows than the cap. Returns each batch's stamps, sorted.</summary>
    private static async Task<List<List<DateTime>>> DrainAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string dimTable, DateTime cutoff, Func<int, bool, string> sql, CancellationToken ct)
    {
        var batches = new List<List<DateTime>>();
        DateTime? cursor = null;
        while (true)
        {
            await using var command = new NpgsqlCommand(sql(Cap, cursor is not null), connection, transaction) { CommandTimeout = 180 };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff });
            if (cursor is not null)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cursor.Value });
            }

            var stamps = new List<DateTime>();
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    stamps.Add(DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified));
                }
            }

            stamps.Sort();
            batches.Add(stamps);
            if (stamps.Count < Cap)
            {
                return batches;
            }

            cursor = stamps[^1];
        }
    }

    /// <summary>How many index scans the backend has started on the dimension table and not yet reported. Its one index is its primary key.</summary>
    private static async Task<long> KeyScansAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string dimTable, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT idx_scan FROM pg_stat_xact_user_tables WHERE schemaname = 'collect' AND relname = $1", connection, transaction);
        command.Parameters.AddWithValue(dimTable);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static string Payload(string kind, int i) => $"gc-window-{kind}-{i.ToString("D4", CultureInfo.InvariantCulture)}";

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static Task InsertAsync(NpgsqlConnection connection, string dimTable, string payload, DateTime lastSeen, CancellationToken ct) =>
        ExecuteAsync(
            connection,
            $"INSERT INTO collect.{dimTable} (digest, {PayloadDimensions.PayloadColumnOf(dimTable)}, last_seen) VALUES ($1, $2, $3)",
            ct, Bytea(PayloadDimensions.Digest(payload)), payload, lastSeen);

    private static Task SetStampAsync(NpgsqlConnection connection, string dimTable, string payload, DateTime stamp, CancellationToken ct) =>
        ExecuteAsync(
            connection,
            $"UPDATE {PayloadDimensionSeen.TableName(dimTable)} SET last_seen = $1 WHERE digest = $2",
            ct, stamp, Bytea(PayloadDimensions.Digest(payload)));

    private static async Task<string[]> DigestsAsync(NpgsqlConnection connection, string dimTable, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT digest FROM collect.{dimTable}", connection);
        var digests = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            digests.Add(Hex((byte[])reader.GetValue(0)));
        }

        return digests.Order().ToArray();
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.Add(value as NpgsqlParameter ?? new NpgsqlParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static string Hex(byte[] value) => Convert.ToHexString(value);
}
