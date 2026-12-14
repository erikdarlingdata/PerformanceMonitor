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
using System.Text.Json;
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
///
/// <para>The stamps (#10025): the reference store holds the stamp table's cascading foreign key, which deletes the stamp of
/// each deleted row by a lookup of the stamp table's primary key, and the shipped store's batch deletes them itself by heap
/// position. Both stores must be left with the same stamps, and the shipped drain must start no scan of the stamp table's
/// primary key for a deleted row, read from the same statistics. The planner scans that key when it plans a batch (it reads
/// the two ends of the digest range from the index to cost a merge join on the digest), the same number of times whatever
/// the batch deletes, so the test counts the scans of planning one batch alone (EXPLAIN, never run) and allows the drain
/// that many a batch. The other tests are the stamps the cascade never met: a stamp with no
/// dimension row, and a stamp refreshed alone while the batch holds its row.</para>
///
/// <para>The plan (#10025): the planner estimates one row for the output of every <c>DELETE</c> of a position list, so a batch
/// that joins two such outputs plans a nested loop that reads one of them once per row of the other, and at a few due rows
/// among many it does. The plan test seeds a store where about one row in twenty is due, runs <c>EXPLAIN (ANALYZE, FORMAT
/// JSON)</c> of the shipped batch in a transaction it rolls back, and reads from the plan's nodes (counts, never a
/// time) that no CTE scan ran more than once.</para>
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

        /* The reference store deletes a row's stamp as a build with the cascading foreign key does. */
        await ExecuteAsync(reference, PayloadDimensionSeen.ForeignKeySql(dimTable), ct);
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

        /* Each count is the difference of two reads inside one transaction: the statistics also hold the counts of earlier
           transactions the backend has not reported yet (the seed looks stamps up by key), and nothing is reported while a
           transaction is open. */
        await using var transaction = await shipped.BeginTransactionAsync(ct);
        var (planScans, stampPlanLines) = await PlanStampKeyScansAsync(shipped, transaction, dimTable, cutoff, ct);
        var keyScansBefore = await KeyScansAsync(shipped, transaction, dimTable, ct);
        var stampKeyScansBefore = await StampKeyScansAsync(shipped, transaction, dimTable, ct);
        var shippedBatches = await DrainAsync(shipped, transaction, dimTable, cutoff, (cap, hasCursor) => PayloadDimensions.CursoredDeleteSql(dimTable, cap, hasCursor), ct);
        var keyProbes = await KeyScansAsync(shipped, transaction, dimTable, ct) - keyScansBefore;
        var stampKeyProbes = await StampKeyScansAsync(shipped, transaction, dimTable, ct) - stampKeyScansBefore;
        await transaction.CommitAsync(ct);

        await using var referenceTransaction = await reference.BeginTransactionAsync(ct);
        var referenceStampKeyScansBefore = await StampKeyScansAsync(reference, referenceTransaction, dimTable, ct);
        var referenceBatches = await DrainAsync(reference, referenceTransaction, dimTable, cutoff, (cap, hasCursor) => ProbeOnlySql(dimTable, cap, hasCursor), ct);
        var referenceStampKeyProbes = await StampKeyScansAsync(reference, referenceTransaction, dimTable, ct) - referenceStampKeyScansBefore;
        await referenceTransaction.CommitAsync(ct);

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

        /* The stamps: every kept row has its stamp but the five written without one, on both stores, and no deleted row left
           one. The cascade looks a stamp up by key for every deleted row, and the shipped drain for none. The scans its
           transaction does count are the planner's. The batch joins the stamp table to the dimension on the digest, and to cost
           a merge join the planner reads the lowest and the highest digest of each side from its index, which is the stamp key
           here. Planning the statement without running it measures those reads above, and the drain is allowed that many scans
           a batch and not one more. */
        var expectedStamps = expectedKept.Where(p => !p.Contains("-unstamped-", StringComparison.Ordinal)).Select(p => Hex(PayloadDimensions.Digest(p))).Order().ToArray();
        Assert.Equal(expectedStamps, await StampDigestsAsync(reference, dimTable, ct));
        Assert.Equal(expectedStamps, await StampDigestsAsync(shipped, dimTable, ct));
        Assert.True(referenceStampKeyProbes >= deleted, $"the cascade looked a stamp up by key {referenceStampKeyProbes} time(s) for {deleted} deleted row(s)");
        Assert.True(
            stampKeyProbes <= planScans * shippedBatches.Count,
            $"the shipped drain looked a stamp up by key {stampKeyProbes} time(s) for {deleted} deleted row(s), and planning one batch scans the key {planScans} time(s) " +
            $"over {shippedBatches.Count} batch(es). The plan's stamp table nodes: {stampPlanLines}");
    }

    /// <summary>
    /// Stamps with no dimension row, more of them than the cap, at the bottom of the stamp index: what a delete of a dimension
    /// row that is not the GC's leaves. Each batch deletes them like the stamps of due rows, under the same cap, so the
    /// drain moves past them and deletes every due row behind them, a batch that holds both deletes both, and the rule's
    /// kept rows and a fresh stamp with no row stay. Three stamps whose row is fresh sit below them all, so the first batch
    /// takes some of its stamps past its first <see cref="Cap"/>.
    /// </summary>
    [Theory]
    [InlineData(PayloadDimensions.QueryTextDimTable)]
    [InlineData(PayloadDimensions.QueryPlanDimTable)]
    public async Task StampsWithNoDimensionRow_AtTheBottomOfTheStampIndex_AreDeleted_AndTheDrainDeletesTheDueRowsBehindThem(string dimTable)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var store = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(store, ct);

        var now = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var cutoff = now.AddDays(-3);
        var minute = 0;
        var keptRows = new List<string>();
        var keptStamps = new List<string>();

        for (var i = 0; i < 3; i++)
        {
            var payload = Payload("lone-fresh-wide", i);
            await InsertAsync(connection, dimTable, payload, now.AddHours(-1), ct);
            await SetStampAsync(connection, dimTable, payload, cutoff.AddDays(-2).AddMinutes(minute++), ct);
            keptRows.Add(payload);
            keptStamps.Add(payload);
        }

        /* 45 rows whose dimension row is then deleted by a statement that is not the GC's, which leaves the stamp. */
        var loneStamps = new List<DateTime>();
        for (var i = 0; i < 45; i++)
        {
            var payload = Payload("lone", i);
            var stamp = cutoff.AddDays(-2).AddMinutes(minute++);
            await InsertAsync(connection, dimTable, payload, stamp, ct);
            await ExecuteAsync(connection, $"DELETE FROM collect.{dimTable} WHERE digest = $1", ct, Bytea(PayloadDimensions.Digest(payload)));
            loneStamps.Add(stamp);
        }

        var dueStamps = new List<DateTime>();
        for (var i = 0; i < 30; i++)
        {
            var stamp = cutoff.AddDays(-1).AddMinutes(minute++);
            await InsertAsync(connection, dimTable, Payload("lone-due", i), stamp, ct);
            dueStamps.Add(stamp);
        }

        /* A stamp with no dimension row that is not behind the cutoff stays. */
        var freshLone = Payload("lone-fresh", 0);
        await InsertAsync(connection, dimTable, freshLone, now.AddHours(-2), ct);
        await ExecuteAsync(connection, $"DELETE FROM collect.{dimTable} WHERE digest = $1", ct, Bytea(PayloadDimensions.Digest(freshLone)));
        keptStamps.Add(freshLone);

        for (var i = 0; i < 5; i++)
        {
            var payload = Payload("lone-live", i);
            await InsertAsync(connection, dimTable, payload, now.AddHours(-2), ct);
            keptRows.Add(payload);
            keptStamps.Add(payload);
        }

        await ExecuteAsync(connection, $"ANALYZE collect.{dimTable}", ct);
        await ExecuteAsync(connection, $"ANALYZE {PayloadDimensionSeen.TableName(dimTable)}", ct);
        Assert.Equal(84, (await StampDigestsAsync(connection, dimTable, ct)).Length);
        Assert.Equal(38, (await DigestsAsync(connection, dimTable, ct)).Length);

        var batches = await DrainAsync(connection, null, dimTable, cutoff, (cap, hasCursor) => PayloadDimensions.CursoredDeleteSql(dimTable, cap, hasCursor), ct);

        /* Two batches of stamps with no row, one that holds the last five of them and the first fifteen due rows, and the rest. */
        var expectedBatches = new[]
        {
            loneStamps.Take(20).ToList(),
            loneStamps.Skip(20).Take(20).ToList(),
            loneStamps.Skip(40).Concat(dueStamps.Take(15)).ToList(),
            dueStamps.Skip(15).ToList(),
        };
        Assert.Equal(expectedBatches.Length, batches.Count);
        for (var i = 0; i < expectedBatches.Length; i++)
        {
            Assert.Equal(expectedBatches[i], batches[i]);
        }

        Assert.Equal(keptRows.Select(p => Hex(PayloadDimensions.Digest(p))).Order().ToArray(), await DigestsAsync(connection, dimTable, ct));
        Assert.Equal(keptStamps.Select(p => Hex(PayloadDimensions.Digest(p))).Order().ToArray(), await StampDigestsAsync(connection, dimTable, ct));
    }

    /// <summary>
    /// A refresh that moves a stamp while a batch holds its dimension row skips that row, so the stamp alone is refreshed and
    /// the batch deletes the row. The refresh here holds the stamp until the batch is waiting for it (read from
    /// <c>pg_stat_activity</c>, never a timing) and then commits. The batch deletes the dimension row and the refreshed stamp
    /// with it, so no stamp is left without its row to hold back the next insert of that content. The plan dimension is not
    /// here: its batch locks the stamps it reads and skips one a refresh holds, so a plan refreshed alone keeps its stamp and
    /// its legacy row (#11516, <c>PlanContentWriterLiveTests</c>).
    /// </summary>
    [Theory]
    [InlineData(PayloadDimensions.QueryTextDimTable)]
    public async Task AStampRefreshedAloneWhileTheBatchWaitsForIt_GoesWithItsDimensionRow(string dimTable)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var store = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var writer = await OpenAsync(store, ct);
        await using var gc = await OpenAsync(store, ct);
        await using var watcher = await OpenAsync(store, ct);

        var now = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var cutoff = now.AddDays(-3);
        var first = cutoff.AddDays(-1);
        var second = first.AddMinutes(1);
        await InsertAsync(writer, dimTable, Payload("moved", 0), first, ct);
        await InsertAsync(writer, dimTable, Payload("moved", 1), second, ct);

        /* A batch that still waits after the refresh has committed fails with an error instead of holding the test host. */
        await ExecuteAsync(gc, "SET lock_timeout = '120s'", ct);

        bool waited;
        List<List<DateTime>> batches;
        await using (var transaction = await writer.BeginTransactionAsync(ct))
        {
            await using (var refresh = new NpgsqlCommand($"UPDATE {PayloadDimensionSeen.TableName(dimTable)} SET last_seen = $1 WHERE digest = $2", writer, transaction))
            {
                refresh.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                refresh.Parameters.Add(Bytea(PayloadDimensions.Digest(Payload("moved", 0))));
                Assert.Equal(1, await refresh.ExecuteNonQueryAsync(ct));
            }

            var drain = DrainAsync(gc, null, dimTable, cutoff, (cap, hasCursor) => PayloadDimensions.CursoredDeleteSql(dimTable, cap, hasCursor), ct);
            waited = await WaitsOnALockHeldByAsync(watcher, gc.ProcessID, writer.ProcessID, drain, ct);
            await transaction.CommitAsync(ct);
            batches = await drain;
        }

        Assert.True(waited, "the batch finished, or ran for a minute, without waiting on the stamp the refresh's transaction held");
        Assert.Equal(new[] { first, second }, Assert.Single(batches));
        Assert.Empty(await DigestsAsync(writer, dimTable, ct));
        Assert.Empty(await StampDigestsAsync(writer, dimTable, ct));
    }

    /// <summary>
    /// #10025: at a few due rows among many (one in twenty here, every statistic exact after the ANALYZE), the planner
    /// estimates one row for the output of each <c>DELETE</c> of a position list. A batch that joins two of those outputs
    /// plans a nested loop with a CTE scan on its inner side, which runs once per row of the outer side: at 25,000 rows a
    /// batch that is hundreds of millions of comparisons. The shipped batch (both forms) runs under
    /// <c>EXPLAIN (ANALYZE, FORMAT JSON)</c> in a transaction that is rolled back, and the plan must hold no CTE scan with
    /// more than one loop. The check reads loop counts from the plan, never a time, and the statement must delete every due
    /// row, so the plan is the one of a batch that did the work.
    /// </summary>
    [Theory]
    [InlineData(PayloadDimensions.QueryTextDimTable)]
    [InlineData(PayloadDimensions.QueryPlanDimTable)]
    public async Task TheBatchPlan_RunsNoCteScanMoreThanOnce_WhenAFewRowsAmongManyAreDue(string dimTable)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var store = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(store, ct);

        /* 24,000 rows, 1,200 of them due: every row is read by ANALYZE, so the estimates do not depend on a sample. The rows are
           written in stamp order, the due ones first, so their stamps and their heap positions run together. */
        const int Rows = 24000;
        const int Due = 1200;
        const int PlanCap = 1500;
        var now = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var cutoff = now.AddDays(-3);
        await using (var seed = new NpgsqlCommand(
            $"INSERT INTO collect.{dimTable} (digest, {PayloadDimensions.PayloadColumnOf(dimTable)}, last_seen)\n" +
            "SELECT sha256(convert_to(p.payload, 'UTF8')), p.payload,\n" +
            $"       CASE WHEN p.i <= {Due.ToString(CultureInfo.InvariantCulture)} THEN $1 + p.i * interval '1 second' ELSE $2 END\n" +
            $"FROM (SELECT g AS i, 'gc-plan-shape-' || g AS payload FROM generate_series(1, {Rows.ToString(CultureInfo.InvariantCulture)}) AS g ORDER BY g) AS p",
            connection))
        {
            seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff.AddDays(-1) });
            seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now.AddHours(-1) });
            Assert.Equal(Rows, await seed.ExecuteNonQueryAsync(ct));
        }

        await ExecuteAsync(connection, $"ANALYZE collect.{dimTable}", ct);
        await ExecuteAsync(connection, $"ANALYZE {PayloadDimensionSeen.TableName(dimTable)}", ct);
        Assert.Equal(Rows, (await StampDigestsAsync(connection, dimTable, ct)).Length);

        foreach (var hasCursor in new[] { false, true })
        {
            string planJson;
            await using (var transaction = await connection.BeginTransactionAsync(ct))
            {
                await using (var explain = new NpgsqlCommand(
                    "EXPLAIN (ANALYZE, FORMAT JSON) " + PayloadDimensions.CursoredDeleteSql(dimTable, PlanCap, hasCursor), connection, transaction) { CommandTimeout = 180 })
                {
                    explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff });
                    if (hasCursor)
                    {
                        explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff.AddDays(-30) });
                    }

                    await using var reader = await explain.ExecuteReaderAsync(ct);
                    Assert.True(await reader.ReadAsync(ct));
                    planJson = reader.GetFieldValue<string>(0);
                }

                await transaction.RollbackAsync(ct);
            }

            var cteScans = new List<(string Name, long Loops)>();
            long deletedRows = 0;
            using (var plan = JsonDocument.Parse(planJson))
            {
                WalkPlan(plan.RootElement[0].GetProperty("Plan"), dimTable, cteScans, ref deletedRows);
            }

            var form = hasCursor ? "with" : "without";
            Assert.True(cteScans.Count > 0, $"the batch's plan {form} a cursor holds no CTE scan, so its shape is not the one this test reads: {planJson}");
            Assert.Equal(Due, deletedRows);
            var repeated = cteScans.Where(c => c.Loops > 1).Select(c => $"CTE scan of {c.Name} ran {c.Loops.ToString("N0", CultureInfo.InvariantCulture)} times").ToList();
            Assert.False(
                repeated.Count > 0,
                $"the batch {form} a cursor over {Rows.ToString("N0", CultureInfo.InvariantCulture)} rows with {Due.ToString("N0", CultureInfo.InvariantCulture)} due: {string.Join("; ", repeated)}");
        }
    }

    /// <summary>
    /// Reads every node of an <c>EXPLAIN (ANALYZE, FORMAT JSON)</c> plan: each CTE scan's CTE name and loop count, and the
    /// rows the delete node of <paramref name="dimTable"/> returned. Both counts are read as numbers with a fraction, which
    /// is how PostgreSQL 18 writes the rows of a node.
    /// </summary>
    private static void WalkPlan(JsonElement node, string dimTable, List<(string Name, long Loops)> cteScans, ref long deletedRows)
    {
        var nodeType = node.GetProperty("Node Type").GetString();
        if (nodeType == "CTE Scan")
        {
            cteScans.Add((node.GetProperty("CTE Name").GetString()!, (long)Math.Round(node.GetProperty("Actual Loops").GetDouble())));
        }
        else if (nodeType == "ModifyTable"
            && node.TryGetProperty("Operation", out var operation) && operation.GetString() == "Delete"
            && node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == dimTable)
        {
            deletedRows += (long)Math.Round(node.GetProperty("Actual Rows").GetDouble() * node.GetProperty("Actual Loops").GetDouble());
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                WalkPlan(child, dimTable, cteScans, ref deletedRows);
            }
        }
    }

    /// <summary>
    /// The batch that finds every due row by a primary key probe, the shape the shipped batch must match row for row: the first
    /// <paramref name="cap"/> stamps behind the cutoff, in stamp order, whose row's own <c>last_seen</c> is behind it too. It
    /// deletes dimension rows only and leaves each stamp to the stamp table's cascading foreign key.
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

    /// <summary>How many index scans the backend has started on the stamp table's primary key and not yet reported.</summary>
    private static async Task<long> StampKeyScansAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string dimTable, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_stat_get_xact_numscans(to_regclass($1))", connection, transaction);
        command.Parameters.AddWithValue("collect." + PayloadDimensionSeen.PrimaryKeyName(dimTable));
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// How many scans of the stamp table's primary key planning one batch starts, and the lines of its plan that name the stamp
    /// table. Each form of the statement is planned by EXPLAIN with the batch's own parameters and never run, and the count is
    /// the larger of the two.
    /// </summary>
    private static async Task<(long Scans, string StampPlanLines)> PlanStampKeyScansAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string dimTable, DateTime cutoff, CancellationToken ct)
    {
        long most = 0;
        var lines = new List<string>();
        foreach (var hasCursor in new[] { false, true })
        {
            var before = await StampKeyScansAsync(connection, transaction, dimTable, ct);
            await using (var explain = new NpgsqlCommand("EXPLAIN " + PayloadDimensions.CursoredDeleteSql(dimTable, Cap, hasCursor), connection, transaction))
            {
                explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff });
                if (hasCursor)
                {
                    explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff.AddDays(-30) });
                }

                await using var reader = await explain.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var line = reader.GetString(0).Trim();
                    if (hasCursor && line.Contains(PayloadDimensionSeen.SeenName(dimTable), StringComparison.Ordinal))
                    {
                        lines.Add(line);
                    }
                }
            }

            most = Math.Max(most, await StampKeyScansAsync(connection, transaction, dimTable, ct) - before);
        }

        return (most, string.Join(" | ", lines));
    }

    /// <summary>Whether <paramref name="waiterPid"/> waits on a lock <paramref name="holderPid"/> holds, asked until it does or <paramref name="statement"/> ends.</summary>
    private static async Task<bool> WaitsOnALockHeldByAsync(NpgsqlConnection watcher, int waiterPid, int holderPid, Task statement, CancellationToken ct)
    {
        for (var i = 0; i < 600 && !statement.IsCompleted; i++)
        {
            await using var command = new NpgsqlCommand(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock' AND $2 = ANY (pg_blocking_pids(pid))",
                watcher);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = waiterPid });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = holderPid });
            if ((long)(await command.ExecuteScalarAsync(ct))! > 0)
            {
                return true;
            }

            await Task.Delay(100, ct);
        }

        return false;
    }

    private static async Task<string[]> StampDigestsAsync(NpgsqlConnection connection, string dimTable, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT digest FROM {PayloadDimensionSeen.TableName(dimTable)}", connection);
        var digests = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            digests.Add(Hex((byte[])reader.GetValue(0)));
        }

        return digests.Order().ToArray();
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
