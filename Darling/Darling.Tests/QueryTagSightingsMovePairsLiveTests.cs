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
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #10099: the last-seen stamp of a key that is seen again moves in <c>collect.query_tag_sighting_stamps</c>, and the sighting
/// row is written only on an insert or a fill. A sighting was last seen at the later of the two stamps, so every reader of
/// last-seen has to give the answer it gave when the stamp lived on the sighting row. Each theory row is one combination of the
/// settings the change depends on (#10075): the key's state, the kind of sighting, the retention the purge runs at and the rule
/// test window. It drives the real writer, the purge's own slice method and the rule test read, and checks each against what
/// the sighting row alone used to say for the same sightings. Every pair of values of two settings is in at least one row.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class QueryTagSightingsMovePairsLiveTests(SharedScratchStore shared) : IClassFixture<SharedScratchStore>
{
    private const int Server = 7;
    private const string Key = "0x00000001";
    private const string Wide = "collect.query_tag_sightings";
    private const string Stamps = "collect.query_tag_sighting_stamps";
    private const string Slim = "collect.query_tag_sightings_slim";

    private static readonly string BackdateSql = string.Create(
        CultureInfo.InvariantCulture, $"interval '{(long)QueryTagSightingWriter.ReSightingBackdate.TotalSeconds} seconds'");

    private static readonly string WidthSql = string.Create(
        CultureInfo.InvariantCulture, $"interval '{(long)QueryTagSightingWriter.ReSightingRefreshWidth.TotalSeconds} seconds'");

    private static List<QueryTagSighting> Sighted(string? objectName) =>
    [
        new QueryTagSighting(
            QueryTagKeyKind.Hash, Key, "Sales", objectName is null ? null : new QueryTagObject("Sales", "dbo", objectName), "App", "svc", "H1", "select 1"),
    ];

    /* Each write runs on a data source of its own, closed before anything is read: a backend reports its counters when it exits. */
    private static async Task WriteAsync(string connectionString, List<QueryTagSighting> sightings, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        Assert.Equal(1, await QueryTagSightingWriter.RecordAsync(postgres, Server, sightings, null, ct));
    }

    private static async Task RunAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        await using var command = postgres.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<DateTimeOffset> StampAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return new DateTimeOffset(((DateTime)(await command.ExecuteScalarAsync(ct))!).ToUniversalTime());
    }

    private static Task<string> WideVersionAsync(NpgsqlConnection store, CancellationToken ct) =>
        TextAsync(store, $"SELECT COALESCE(max(xmin::text || '|' || ctid::text || '|' || last_seen::text), 'none') FROM {Wide} WHERE server_id = {Server}", ct);

    private static Task<string> StampTextAsync(NpgsqlConnection store, CancellationToken ct) =>
        TextAsync(store, $"SELECT COALESCE(max(last_seen::text), 'none') FROM {Stamps} WHERE server_id = {Server}", ct);

    private static async Task<long> WideUpdatesAsync(string connectionString, CancellationToken ct)
    {
        await using var c = new NpgsqlConnection(connectionString);
        await c.OpenAsync(ct);
        return await CountAsync(c, $"SELECT n_tup_upd FROM pg_stat_user_tables WHERE relid = '{Wide}'::regclass", ct);
    }

    /// <summary>
    /// The red proof (#10099), by count: a plain re-sighting of a key whose stamp is due writes no version of its sighting row.
    /// The writer before this change moved <c>last_seen</c> on the row itself, which is one update that can never be heap-only.
    /// </summary>
    [Fact]
    public async Task ADuePlainReSighting_WritesNoVersionOfTheSightingRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        /* A store of its own: a pooled session of another test can report its update counts late, between the two reads below. */
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var store = await OpenStoreAsync(scratch, ct);

        /* The due key is seeded by an insert, so the table has taken no update before the sighting whatever the statistics have caught up with. */
        await RunAsync(
            scratch.ConnectionString,
            $"INSERT INTO {Wide} (server_id, key_kind, key, database_name, object_name, application_name, login_name, host_name, text_sample, seen_count, last_seen) "
            + $"VALUES ({Server}, 'hash', '{Key}', 'Sales', 'Sales.dbo.Proc1', 'App', 'svc', 'H1', 'select 1', 1, now() - {BackdateSql} - {WidthSql} - interval '1 minute')",
            ct);
        string versionBefore = await WideVersionAsync(store, ct);
        long updatesBefore = await WideUpdatesAsync(scratch.ConnectionString, ct);

        await WriteAsync(scratch.ConnectionString, Sighted("Proc1"), ct);

        string versionAfter = await WideVersionAsync(store, ct);
        long updatesAfter = await WideUpdatesAsync(scratch.ConnectionString, ct);
        int versionsWritten = versionBefore == versionAfter ? 0 : 1;
        Assert.True(
            versionsWritten == 0 && updatesAfter == updatesBefore,
            $"a due plain re-sighting wrote {versionsWritten} new version(s) of its sighting row, n_tup_upd +{updatesAfter - updatesBefore} on {Wide}");
    }

    [Theory]
    [InlineData("new", "fill", 1, 0)]
    [InlineData("new", "plain", 30, 24)]
    [InlineData("due", "fill", 30, 0)]
    [InlineData("due", "plain", 1, 24)]
    [InlineData("due", "plain", 30, 0)]
    [InlineData("notdue", "fill", 1, 24)]
    [InlineData("notdue", "plain", 30, 0)]
    [InlineData("notdue", "plain", 1, 0)]
    [InlineData("cold", "none", 1, 0)]
    [InlineData("cold", "none", 30, 24)]
    [InlineData("cold", "none", 1, 24)]
    [InlineData("cold", "none", 30, 0)]
    public async Task EveryReaderOfLastSeen_AnswersAsTheSightingRowAloneDid(string state, string sighting, int retentionDays, int windowHours)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        var connectionString = await shared.ResetAsync(BaseConnectionString!, ct);
        await using var store = new NpgsqlConnection(connectionString);
        await store.OpenAsync(ct);
        int hours = windowHours == 0 ? QueryTagSightingWriter.MinTestWindowHours : windowHours;
        int days = DarlingRetention.QueryTagSightingsRetentionDays(retentionDays, _ => retentionDays);
        Assert.Equal(retentionDays, days);
        bool fill = sighting == "fill";

        /* The key as the store holds it before the sighting. A key that is not new has a sighting row last written two days before the
           purge's cutoff: a due key has no stamp row, a key that is not due has one inside the refresh width, and a cold key has one
           half a day newer than its sighting row and still past the cutoff. */
        string? coldSeen = null;
        if (state != "new")
        {
            await WriteAsync(connectionString, Sighted(fill ? null : "Proc1"), ct);
            await ExecAsync(store, string.Create(CultureInfo.InvariantCulture, $"UPDATE {Wide} SET last_seen = now() - interval '{days + 2} days'"), ct);
            string? stamp = state switch
            {
                "notdue" => $"now() - {BackdateSql} - interval '1 hour'",
                "cold" => string.Create(CultureInfo.InvariantCulture, $"now() - interval '{days + 1} days' - interval '12 hours'"),
                _ => null,
            };
            if (stamp is not null)
            {
                await ExecAsync(
                    store,
                    $"INSERT INTO {Stamps} (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen) "
                    + $"SELECT server_id, key_kind, key, database_name, application_name, login_name, host_name, {stamp} FROM {Wide}",
                    ct);
            }

            if (state == "cold")
            {
                coldSeen = await StampTextAsync(store, ct);
            }
        }

        string versionBefore = await WideVersionAsync(store, ct);
        string stampBefore = state == "new" ? "none" : await StampTextAsync(store, ct);

        /* The sighting. A new key's fill is a second sighting in the same pass that brings the object name the first lacked. */
        if (state == "new")
        {
            await WriteAsync(connectionString, Sighted(fill ? null : "Proc1"), ct);
        }

        if (sighting != "none" && (state != "new" || fill))
        {
            await WriteAsync(connectionString, Sighted("Proc1"), ct);
        }

        /* The write shape. The sighting row is written by an insert or a fill and by nothing else, and the stamp row moves only for
           a due key that is plainly seen again, to the backdated stamp the sighting row used to take. */
        bool wideWritten = state == "new" || fill;
        string versionAfter = await WideVersionAsync(store, ct);
        Assert.True(wideWritten == (versionBefore != versionAfter), $"{state}/{sighting}: sighting row {versionBefore} then {versionAfter}");
        if (wideWritten)
        {
            Assert.Equal(1, await CountAsync(store, $"SELECT count(*) FROM {Wide} WHERE last_seen > now() - interval '1 minute' AND object_name = 'Sales.dbo.Proc1'", ct));
        }

        bool stampMoved = state == "due" && !fill;
        string stampAfter = await StampTextAsync(store, ct);
        if (stampMoved)
        {
            Assert.Equal(1, await CountAsync(store, $"SELECT count(*) FROM {Stamps} WHERE last_seen <= now() - {BackdateSql} AND last_seen > now() - {BackdateSql} - interval '1 minute'", ct));
        }
        else
        {
            Assert.Equal(stampBefore, stampAfter);
        }

        /* What the sighting row alone used to say for the same sightings: now() after an insert or a fill, the backdated stamp
           after a due move, and otherwise the stamp of the last move, which is the stamp row set up above. */
        DateTimeOffset expected = wideWritten
            ? await StampAsync(store, $"SELECT last_seen FROM {Wide}", ct)
            : await StampAsync(store, $"SELECT last_seen FROM {Stamps}", ct);

        /* The purge at this retention, through the service's own slice method until it finds nothing. A key still being seen stays
           and leaves no slim row. A cold key moves out, its slim row carries the time it was last seen, and its stamp goes with it. */
        var cutoff = DateTime.UtcNow.AddDays(-days);
        var (moved, cursor) = await DarlingRetention.ExecuteSightingsMoveSliceAsync(store, cutoff, null, ct);
        for (int i = 0; i < 3 && cursor is not null; i++)
        {
            var (more, next) = await DarlingRetention.ExecuteSightingsMoveSliceAsync(store, cutoff, cursor, ct);
            moved += more;
            cursor = next;
        }

        bool cold = state == "cold";
        Assert.Equal(cold ? 1 : 0, moved);
        Assert.Equal(cold ? 0 : 1, await CountAsync(store, $"SELECT count(*) FROM {Wide}", ct));
        Assert.Equal(cold ? 1 : 0, await CountAsync(store, $"SELECT count(*) FROM {Slim}", ct));
        if (cold)
        {
            Assert.Equal(coldSeen, await TextAsync(store, $"SELECT max(last_seen::text) FROM {Slim}", ct));
        }

        /* The bound: after a purge, every stamp left belongs to a sighting row, so the stamps are never more than the sightings. */
        Assert.Equal(0, await CountAsync(
            store,
            $"SELECT count(*) FROM {Stamps} AS p WHERE NOT EXISTS (SELECT 1 FROM {Wide} AS w WHERE w.server_id = p.server_id AND w.key_kind = p.key_kind AND w.key = p.key)",
            ct));
        Assert.Equal(cold ? 0 : (stampBefore == "none" && !stampMoved ? 0 : 1), await CountAsync(store, $"SELECT count(*) FROM {Stamps}", ct));

        /* The rule test read at this window: a key still being seen comes back once, with its text sample and the last-seen above. */
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        var read = await new QueryTagRuleStore(postgres).ReadSightingsAsync(Server, DateTimeOffset.UtcNow.AddHours(-hours), 100, ct);
        if (cold)
        {
            Assert.Empty(read);
            return;
        }

        var row = Assert.Single(read);
        Assert.Equal(Key, row.Key);
        Assert.Equal("select 1", row.TextSample);
        Assert.Equal("Sales.dbo.Proc1", row.ObjectName);
        Assert.Equal(expected, row.LastSeen);
    }

    /// <summary>
    /// The rule test read's cut keeps the keys seen most recently by the later of the two stamps: a key whose stamp row is the
    /// newest comes first, ahead of a key whose sighting row is newer than its own.
    /// </summary>
    [Fact]
    public async Task TheRuleTestRead_OrdersAndCuts_ByTheLaterOfTheTwoStamps()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        var connectionString = await shared.ResetAsync(BaseConnectionString!, ct);
        await using var store = new NpgsqlConnection(connectionString);
        await store.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        var keys = Enumerable.Range(1, 4)
            .Select(i => new QueryTagSighting(QueryTagKeyKind.Hash, "0xK" + i.ToString(CultureInfo.InvariantCulture), "Sales", null, "App", "svc", "H1", "select " + i))
            .ToList();
        Assert.Equal(4, await QueryTagSightingWriter.RecordAsync(postgres, Server, keys, null, ct));

        /* Sighting rows: K1 5 h ago, K2 4 h, K3 3 h, K4 2 days. Stamp rows: K1 1 h ago (the newest of all), K4 2 h ago. */
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - CASE key WHEN '0xK1' THEN interval '5 hours' WHEN '0xK2' THEN interval '4 hours' WHEN '0xK3' THEN interval '3 hours' ELSE interval '2 days' END", ct);
        await ExecAsync(
            store,
            $"INSERT INTO {Stamps} (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen) "
            + $"SELECT server_id, key_kind, key, database_name, application_name, login_name, host_name, now() - CASE key WHEN '0xK1' THEN interval '1 hour' ELSE interval '2 hours' END FROM {Wide} WHERE key IN ('0xK1', '0xK4')",
            ct);

        /* Three stamps with no sighting row, newer than every key's: a key moved out whose stamp the purge has not pruned yet. They take no place in the cut. */
        await ExecAsync(
            store,
            $"INSERT INTO {Stamps} (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen) "
            + $"SELECT {Server}, 'hash', '0xO' || g, 'Sales', 'App', 'svc', 'H1', now() - interval '30 minutes' FROM generate_series(1, 3) AS g",
            ct);

        var rules = new QueryTagRuleStore(postgres);
        var all = await rules.ReadSightingsAsync(Server, DateTimeOffset.UtcNow.AddHours(-24), 100, ct);
        Assert.Equal(new[] { "0xK1", "0xK4", "0xK3", "0xK2" }, all.Select(r => r.Key).ToArray());
        var cut = await rules.ReadSightingsAsync(Server, DateTimeOffset.UtcNow.AddHours(-24), 2, ct);
        Assert.Equal(new[] { "0xK1", "0xK4" }, cut.Select(r => r.Key).ToArray());
        var otherServer = await rules.ReadSightingsAsync(Server + 1, DateTimeOffset.UtcNow.AddHours(-24), 100, ct);
        Assert.Empty(otherServer);
    }
}
