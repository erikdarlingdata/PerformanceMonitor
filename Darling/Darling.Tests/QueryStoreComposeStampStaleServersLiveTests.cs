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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.ComposeStampLiveSupport;
using static Darling.Tests.QueryStoreComposeStampLiveTests;

namespace Darling.Tests;

/// <summary>
/// #10221: a rebuild of a built Query Store compose hour covers only the servers whose pair is stale (<c>DARLING_TEST_PG</c>). One late row for one
/// server rewrites that server's stamp, hash-hourly and top-hourly rows and its ledger row, and nothing of the other servers (their rows keep their
/// <c>xmin</c>, their ledger rows are not written), while the fleet table, which spans servers, is rebuilt whole from the hour's stamp rows. The
/// hour after the rebuild equals the hour a whole-hour rebuild gives. A pair a late writer bumps or creates after the build read its sequences stays
/// stale. An hour whose pairs are all stale builds for every server. The top-only pass covers the servers whose <c>top_built_seq</c> trails.
/// Every assertion reads store state (row versions, ledger values, content), never the build's source.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class QueryStoreComposeStampStaleServersLiveTests
{
    private const string Stamp = "collect.query_store_compose_stamp";
    private const string HashHourly = "collect.query_store_hash_hourly";
    private const string TopHourly = "collect.query_store_top_hourly";
    private const string Fleet = "collect.query_store_compose_fleet";
    private const string Ledger = "collect.query_store_compose_stamp_built";

    private static string TimeWhere(DateTime hour, int? server = null) =>
        $"collection_time >= TIMESTAMP '{At(hour)}' AND collection_time < TIMESTAMP '{At(hour.AddHours(1))}'" + (server is { } s ? $" AND server_id = {s}" : string.Empty);

    private static string HourWhere(DateTime hour, int? server = null) =>
        $"hour = TIMESTAMP '{At(hour)}'" + (server is { } s ? $" AND server_id = {s}" : string.Empty);

    /// <summary>The row versions (<c>xmin</c>, sorted) of the rows a statement of the build writes for one server: equal before and after means the build wrote none of them.</summary>
    private static Task<string> XminsAsync(NpgsqlConnection connection, string table, string where, CancellationToken ct) =>
        TextAsync(connection, $"SELECT COALESCE(string_agg(xmin::text, ',' ORDER BY xmin::text::bigint), '') FROM {table} WHERE {where}", ct);

    /// <summary>The rows a later transaction than <paramref name="boundary"/> wrote.</summary>
    private static Task<long> RewrittenAsync(NpgsqlConnection connection, string table, string where, long boundary, CancellationToken ct) =>
        CountAsync(connection, $"SELECT count(*) FROM {table} WHERE {where} AND xmin::text::bigint > {boundary.ToString(CultureInfo.InvariantCulture)}", ct);

    private static Task<long> RowsAsync(NpgsqlConnection connection, string table, string where, CancellationToken ct) =>
        CountAsync(connection, $"SELECT count(*) FROM {table} WHERE {where}", ct);

    /// <summary>The ledger rows of the given servers for the hour as text, every column, so a rewrite with the same values still shows through <see cref="XminsAsync"/>.</summary>
    private static Task<string> LedgerAsync(NpgsqlConnection connection, DateTime hour, string servers, CancellationToken ct) =>
        TextAsync(connection, $"SELECT COALESCE(string_agg(b::text, '|' ORDER BY b.server_id), '') FROM {Ledger} AS b WHERE b.hour = TIMESTAMP '{At(hour)}' AND b.server_id IN ({servers})", ct);

    /// <summary>The content of the hour's rows in the four rollup tables, as one hash over the rows' text, so two builds of the hour can be compared whatever order the rows are stored in.</summary>
    private static Task<string> ContentAsync(NpgsqlConnection connection, DateTime hour, CancellationToken ct) => TextAsync(connection, $@"
SELECT md5(
    (SELECT COALESCE(string_agg(t::text, '|' ORDER BY t::text), '') FROM {Stamp} AS t WHERE {TimeWhere(hour)})
 || (SELECT COALESCE(string_agg(t::text, '|' ORDER BY t::text), '') FROM {HashHourly} AS t WHERE {HourWhere(hour)})
 || (SELECT COALESCE(string_agg(t::text, '|' ORDER BY t::text), '') FROM {TopHourly} AS t WHERE {HourWhere(hour)})
 || (SELECT COALESCE(string_agg(t::text, '|' ORDER BY t::text), '') FROM {Fleet} AS t WHERE {TimeWhere(hour)}))", ct);

    /// <summary>The transaction id this statement ran in, in the 32 bits <c>xmin</c> shows: a row version a later statement wrote has a larger <c>xmin</c>.</summary>
    private static Task<long> BoundaryAsync(NpgsqlConnection connection, CancellationToken ct) => CountAsync(connection, "SELECT txid_current() & 4294967295", ct);

    private static Task<long> AllFourSequencesEqualLateSeqAsync(NpgsqlConnection connection, DateTime hour, int server, CancellationToken ct) => CountAsync(connection,
        $"SELECT count(*) FROM {Ledger} WHERE {HourWhere(hour, server)} AND built_seq = late_seq AND hash_built_seq = late_seq AND fleet_built_seq = late_seq AND top_built_seq = late_seq", ct);

    [Fact]
    public async Task ALateRowForOneServer_RebuildsOnlyThatServersRows_TheFleetHourWhole_AndTheHourEqualsAWholeHourRebuild()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-5);

            /* Teeth: every server has rows in every table and a valid ledger row for the hour before the late row lands. */
            foreach (var server in new[] { 1, 2, 3 })
            {
                Assert.True(await RowsAsync(connection, Stamp, TimeWhere(hour, server), ct) > 0, $"server {server} has no stamp rows");
                Assert.True(await RowsAsync(connection, HashHourly, HourWhere(hour, server), ct) > 0, $"server {server} has no hash-hourly rows");
                Assert.True(await RowsAsync(connection, TopHourly, HourWhere(hour, server), ct) > 0, $"server {server} has no top-hourly rows");
                Assert.Equal(1, await AllFourSequencesEqualLateSeqAsync(connection, hour, server, ct));
            }

            var untouchedBefore = new List<(string Table, string Where, string Xmins)>();
            foreach (var server in new[] { 2, 3 })
            {
                foreach (var (table, where) in new[] { (Stamp, TimeWhere(hour, server)), (HashHourly, HourWhere(hour, server)), (TopHourly, HourWhere(hour, server)), (Ledger, HourWhere(hour, server)) })
                {
                    untouchedBefore.Add((table, where, await XminsAsync(connection, table, where, ct)));
                }
            }

            var ledgerBefore = await LedgerAsync(connection, hour, "2, 3", ct);
            var boundary = await BoundaryAsync(connection, ct);

            /* One late row for server 1, in the built hour: its pair is stale, the pairs of servers 2 and 3 are not. */
            await InsertRowAsync(connection, 1, hour.AddMinutes(10), 9_100_001, ct);
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {Ledger} WHERE {HourWhere(hour)} AND built_seq IS DISTINCT FROM late_seq", ct));

            var tick = await TickAtAsync(source, ClockWithin(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(1, tick.BuiltStale);
            Assert.Equal(0, await StalePairsAsync(connection, ct));

            /* Servers 2 and 3: no row of theirs in any table was written, and their ledger rows are the same rows with the same values. */
            foreach (var (table, where, xmins) in untouchedBefore)
            {
                Assert.Equal(xmins, await XminsAsync(connection, table, where, ct));
            }

            Assert.Equal(ledgerBefore, await LedgerAsync(connection, hour, "2, 3", ct));

            /* Server 1: every row of it in the three server tables is a new version, and its four sequences all equal its late_seq. */
            foreach (var (table, where) in new[] { (Stamp, TimeWhere(hour, 1)), (HashHourly, HourWhere(hour, 1)), (TopHourly, HourWhere(hour, 1)) })
            {
                var total = await RowsAsync(connection, table, where, ct);
                Assert.True(total > 0);
                Assert.Equal(total, await RewrittenAsync(connection, table, where, boundary, ct));
            }

            Assert.Equal(1, await AllFourSequencesEqualLateSeqAsync(connection, hour, 1, ct));
            Assert.True(await CountAsync(connection, $"SELECT count(*) FROM {Stamp} WHERE {TimeWhere(hour, 1)} AND module_name = 'modX'", ct) > 0, "the late row is in the rebuilt rollup");

            /* The fleet table spans servers: its hour is rebuilt whole, from the hour's stamp rows. */
            var fleetTotal = await RowsAsync(connection, Fleet, TimeWhere(hour), ct);
            Assert.True(fleetTotal > 0);
            Assert.Equal(fleetTotal, await RewrittenAsync(connection, Fleet, TimeWhere(hour), boundary, ct));

            Assert.Equal(0, await MismatchesAsync(connection, hour, hour.AddHours(1), ct));

            /* Equal to a whole-hour rebuild: put every pair of the hour behind its late writes, so the next tick covers every server, and the content must not move. */
            var partial = await ContentAsync(connection, hour, ct);
            await ExecAsync(connection, $"UPDATE {Ledger} SET late_seq = late_seq + 1 WHERE {HourWhere(hour)}", ct);
            var boundaryAll = await BoundaryAsync(connection, ct);
            var again = await TickAtAsync(source, ClockWithin(hourNow), ct);
            Assert.Equal(0, again.Failed);
            Assert.Equal(1, again.BuiltStale);
            foreach (var server in new[] { 1, 2, 3 })
            {
                foreach (var (table, where) in new[] { (Stamp, TimeWhere(hour, server)), (HashHourly, HourWhere(hour, server)), (TopHourly, HourWhere(hour, server)), (Ledger, HourWhere(hour, server)) })
                {
                    var total = await RowsAsync(connection, table, where, ct);
                    Assert.Equal(total, await RewrittenAsync(connection, table, where, boundaryAll, ct));
                }
            }

            Assert.Equal(partial, await ContentAsync(connection, hour, ct));
            Assert.Equal(0, await MismatchesAsync(connection, hour, hour.AddHours(1), ct));
            Assert.Equal(0, await StalePairsAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task APairBumpedOrCreatedAfterTheBuildReadItsSequences_StaysStale_AndTheNextTickBuildsOnlyThoseServers()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-6);
            await EnrollAsync(connection, 4, hourNow, ct);

            /* Server 1 is stale when the build reads the hour's pairs. Servers 2 (valid) and 4 (no pair yet) are not covered by this build. */
            await InsertRowAsync(connection, 1, hour.AddMinutes(10), 9_100_001, ct);
            Assert.Equal(0, await RowsAsync(connection, Ledger, HourWhere(hour, 4), ct));
            var builtSeqTwo = await CountAsync(connection, $"SELECT built_seq FROM {Ledger} WHERE {HourWhere(hour, 2)}", ct);
            var two = new List<(string Table, string Where, string Xmins)>();
            foreach (var (table, where) in new[] { (Stamp, TimeWhere(hour, 2)), (HashHourly, HourWhere(hour, 2)), (TopHourly, HourWhere(hour, 2)) })
            {
                two.Add((table, where, await XminsAsync(connection, table, where, ct)));
            }

            var ran = false;
            await using (var builder = await source.OpenConnectionAsync(ct))
            {
                /* The seam runs after the build wrote its rows and ledger rows and before it commits. A separate session lands a late row for server 2
                   (its pair is valid in the build's read, and the build holds no lock on it) and one for server 4 (no pair in the build's read), and commits. */
                var built = await QueryStoreComposeStamp.BuildHourAsync(builder, hour, ClockWithin(hourNow), ct, beforeCommit: async () =>
                {
                    await using var writer = new NpgsqlConnection(scratch.ConnectionString);
                    await writer.OpenAsync(ct);
                    /* A write that waits on a lock the build holds fails here after 10 s instead of blocking the test host. */
                    await ExecAsync(writer, "SET lock_timeout = '10s'", ct);
                    await InsertRowAsync(writer, 2, hour.AddMinutes(20), 9_100_002, ct);
                    await InsertRowAsync(writer, 4, hour.AddMinutes(25), 9_100_003, ct);
                    ran = true;
                });
                Assert.NotNull(built);
            }

            Assert.True(ran, "the seam ran");

            /* The build covered server 1 against the late_seq it read. Servers 2 and 4 stayed behind their late writes, and the build wrote nothing of server 2. */
            Assert.Equal(1, await AllFourSequencesEqualLateSeqAsync(connection, hour, 1, ct));
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {Ledger} WHERE {HourWhere(hour, 2)} AND built_seq = {builtSeqTwo} AND late_seq > built_seq", ct));
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {Ledger} WHERE {HourWhere(hour, 4)} AND built_seq IS DISTINCT FROM late_seq", ct));
            Assert.Equal(2, await StalePairsAsync(connection, ct));
            foreach (var (table, where, xmins) in two)
            {
                Assert.Equal(xmins, await XminsAsync(connection, table, where, ct));
            }

            /* The next tick covers servers 2 and 4 only: server 1 and server 3 keep the versions the first build gave them. */
            var oneAfterFirst = await XminsAsync(connection, Stamp, TimeWhere(hour, 1), ct);
            var threeBefore = await XminsAsync(connection, Stamp, TimeWhere(hour, 3), ct);
            var oneHashAfterFirst = await XminsAsync(connection, HashHourly, HourWhere(hour, 1), ct);
            var boundary = await BoundaryAsync(connection, ct);
            var tick = await TickAtAsync(source, ClockWithin(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(1, tick.BuiltStale);
            Assert.Equal(0, await StalePairsAsync(connection, ct));
            Assert.Equal(oneAfterFirst, await XminsAsync(connection, Stamp, TimeWhere(hour, 1), ct));
            Assert.Equal(oneHashAfterFirst, await XminsAsync(connection, HashHourly, HourWhere(hour, 1), ct));
            Assert.Equal(threeBefore, await XminsAsync(connection, Stamp, TimeWhere(hour, 3), ct));
            foreach (var server in new[] { 2, 4 })
            {
                var total = await RowsAsync(connection, Stamp, TimeWhere(hour, server), ct);
                Assert.True(total > 0, $"server {server} has no stamp rows after the tick");
                Assert.Equal(total, await RewrittenAsync(connection, Stamp, TimeWhere(hour, server), boundary, ct));
                Assert.Equal(1, await AllFourSequencesEqualLateSeqAsync(connection, hour, server, ct));
            }

            Assert.Equal(0, await MismatchesAsync(connection, hour, hour.AddHours(1), ct));
            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheTopOnlyPass_RebuildsOnlyTheServersWhoseTopSequenceTrails()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-7);
            var untouched = new List<(string Table, string Where, string Xmins)>();
            foreach (var (table, where) in new[]
            {
                (Stamp, TimeWhere(hour)), (HashHourly, HourWhere(hour)), (Fleet, TimeWhere(hour)),
                (TopHourly, HourWhere(hour, 2)), (TopHourly, HourWhere(hour, 3)), (Ledger, HourWhere(hour, 2)), (Ledger, HourWhere(hour, 3)),
            })
            {
                untouched.Add((table, where, await XminsAsync(connection, table, where, ct)));
            }

            var contentBefore = await ContentAsync(connection, hour, ct);
            var boundary = await BoundaryAsync(connection, ct);

            /* Server 1's top rows are behind (its top insert failed once, say). Its other three sequences and every other pair are valid. */
            await ExecAsync(connection, $"UPDATE {Ledger} SET top_built_seq = NULL WHERE {HourWhere(hour, 1)}", ct);
            var tick = await TickAtAsync(source, ClockWithin(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(1, tick.Built);

            foreach (var (table, where, xmins) in untouched)
            {
                Assert.Equal(xmins, await XminsAsync(connection, table, where, ct));
            }

            var total = await RowsAsync(connection, TopHourly, HourWhere(hour, 1), ct);
            Assert.True(total > 0);
            Assert.Equal(total, await RewrittenAsync(connection, TopHourly, HourWhere(hour, 1), boundary, ct));
            Assert.Equal(1, await AllFourSequencesEqualLateSeqAsync(connection, hour, 1, ct));
            Assert.Equal(contentBefore, await ContentAsync(connection, hour, ct));
            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}
