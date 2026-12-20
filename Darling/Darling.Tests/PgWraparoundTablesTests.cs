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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12133 on a live PostgreSQL: what the collector's own query reads from pg_class, and what the read answers from stored rows.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgWraparoundTablesLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the wraparound tables live tests.");
        return connectionString!;
    }

    /* A relation's frozen id is set back by hand so the ordering does not depend on how many transactions the cluster ran: a superuser may update pg_class in a scratch database.
       The 32-bit id is the 64-bit txid modulo 2^32. A multixact id is moved the same way from the next one, which mxid_age('1') says (next minus 1). */
    private static async Task SetXidAgeAsync(NpgsqlConnection connection, CancellationToken ct, string relation, long age) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_catalog.pg_class SET relfrozenxid = (((txid_current() % 4294967296) - $1 + 4294967296) % 4294967296)::text::xid WHERE oid = $2::regclass",
            age, relation);

    private static async Task SetMultixactAgeAsync(NpgsqlConnection connection, CancellationToken ct, string relation, long age) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_catalog.pg_class SET relminmxid = (((pg_catalog.mxid_age('1'::xid)::bigint + 1 - $1) + 4294967296) % 4294967296)::text::xid WHERE oid = $2::regclass",
            age, relation);

    private static async Task<List<PgWraparoundTablesCollector.Row>> ReadAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgWraparoundTablesCollector.QueryText, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgWraparoundTablesCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task TheCollectorQuery_RanksByTheOlderCounter_NamesTheOwnerOfAToastRelation_AndFlagsATempTable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.tbl_old (id integer, note text);
CREATE TABLE public.tbl_mid (id integer);
CREATE TABLE public.tbl_young (id integer);
CREATE TABLE public.tbl_multi (id integer);
CREATE TABLE public.tbl_parent (id integer) PARTITION BY RANGE (id);
CREATE MATERIALIZED VIEW public.mv_old AS SELECT 1 AS n;
CREATE INDEX ix_tbl_mid ON public.tbl_mid (id);");

        /* The orphaned temporary table of a session that is still connected: another backend's pg_temp schema, which autovacuum does not touch. */
        await using var other = new NpgsqlConnection(scratch.ConnectionString);
        await other.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(other, ct, "CREATE TEMP TABLE orphan_tmp (id integer, note text)");

        var toast = (string)(await new NpgsqlCommand("SELECT reltoastrelid::regclass::text FROM pg_class WHERE oid = 'public.tbl_old'::regclass", connection).ExecuteScalarAsync(ct))!;
        await SetXidAgeAsync(connection, ct, toast, 4_000_000);
        await SetXidAgeAsync(connection, ct, "public.tbl_old", 3_000_000);
        await SetXidAgeAsync(connection, ct, await TempRelationAsync(connection, ct), 2_500_000);
        /* The multixact counter alone: its xid is young, and it still ranks above a relation whose xid is older than any young one. */
        await SetMultixactAgeAsync(connection, ct, "public.tbl_multi", 2_000_000);
        /* #12280: a new table's relfrozenxid is the id of the OLDEST transaction running anywhere on the cluster when it was made (RecentXmin), not the next id. On a cluster the other test
           classes share, a transaction one of them holds open puts that id behind by every id used since, so the age of a table nobody touched read in the thousands on the Linux leg. The xid is
           set like every other relation's here, so the age is the one this test names. */
        await SetXidAgeAsync(connection, ct, "public.tbl_multi", 10);
        await SetXidAgeAsync(connection, ct, "public.tbl_mid", 1_500_000);
        await SetXidAgeAsync(connection, ct, "public.mv_old", 1_000_000);

        var rows = await ReadAsync(connection, ct);

        /* The union of the top 20 by each counter: at least one full list, at most two. */
        Assert.InRange(rows.Count, PgWraparoundTablesCollector.PerDatabaseLimit, 2 * PgWraparoundTablesCollector.PerDatabaseLimit);
        Assert.All(rows, r => Assert.Equal(scratch.DatabaseName, r.DatabaseName));
        var top = rows.Take(6).ToList();
        Assert.Equal(
            new[] { "toast", "tbl_old", "orphan_tmp", "tbl_multi", "tbl_mid", "mv_old" },
            top.Select(r => r.RelKind == "t" ? "toast" : r.RelationName).ToArray());

        /* A TOAST relation names the table that owns it, and the other kinds name none. */
        Assert.Equal(("t", "public", "tbl_old"), (top[0].RelKind, top[0].OwnerSchema, top[0].OwnerTable));
        Assert.Equal("pg_toast", top[0].SchemaName);
        Assert.All(top.Skip(1), r => Assert.Null(r.OwnerTable));
        Assert.Equal(new[] { "t", "r", "r", "r", "r", "m" }, top.Select(r => r.RelKind).ToArray());

        /* Only the other session's temporary table is flagged, and it sits in a pg_temp schema. */
        var orphan = top[2];
        Assert.True(orphan.IsTemp);
        Assert.StartsWith("pg_temp_", orphan.SchemaName, StringComparison.Ordinal);
        Assert.All(rows.Where(r => r.RelationName != "orphan_tmp" && r.SchemaName?.Contains("temp", StringComparison.Ordinal) != true), r => Assert.False(r.IsTemp));

        /* The multixact counter ranks the relation by itself: its xid age is nowhere near its place. */
        var multi = top[3];
        Assert.InRange(multi.MultixidAge!.Value, 2_000_000, 2_000_100);
        /* The set age is 10 and ids other classes use while this one runs add to it: far under the 2,000,000 the relation ranks by, and under every xid age set above. */
        Assert.True(multi.XidAge < 100_000, $"xid age {multi.XidAge}");

        /* The older counter is what the list sorts on, and the list is in descending order of it. */
        var worst = rows.Select(r => Math.Max(r.XidAge ?? 0, r.MultixidAge ?? 0)).ToList();
        Assert.Equal(worst.OrderByDescending(a => a).ToList(), worst);

        /* A partitioned table, an index and a young plain table carry nothing to rank: the parent and the index are not read at all. */
        Assert.DoesNotContain(rows, r => r.RelationName is "tbl_parent" or "ix_tbl_mid");
    }

    /// <summary>
    /// #12133 review: the two counters stop writes separately, so the kept rows must hold each counter's oldest relation. Twenty-five relations whose MultiXact age is far above every
    /// XID age push the XID holder out of a top 20 ranked by the older of the two raw ages, and an XID alert then has no table to name.
    /// </summary>
    [Fact]
    public async Task TheCollectorQuery_KeepsEachCountersHolder_WhenMultixactAgesFillTheTopTwenty()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var multiCount = PgWraparoundTablesCollector.PerDatabaseLimit + 5;
        for (var i = 0; i < multiCount; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE TABLE public.tbl_multi_{i:00} (id integer)");
            await SetMultixactAgeAsync(connection, ct, $"public.tbl_multi_{i:00}", 5_000_000 + i * 10_000L);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE TABLE public.tbl_xid_holder (id integer)");
        await SetXidAgeAsync(connection, ct, "public.tbl_xid_holder", 3_000_000);

        var rows = await ReadAsync(connection, ct);

        /* The XID holder has the oldest XID age and the smallest MultiXact age of the lot, which a ranking by the older raw age drops. */
        Assert.Equal("tbl_xid_holder", rows.OrderByDescending(r => r.XidAge).First().RelationName);
        /* The MultiXact holder is the oldest by that counter, and the 20 oldest by it are all kept. */
        Assert.Equal($"tbl_multi_{multiCount - 1:00}", rows.OrderByDescending(r => r.MultixidAge).First().RelationName);
        var keptMulti = rows.Where(r => r.RelationName!.StartsWith("tbl_multi_", StringComparison.Ordinal)).Select(r => r.RelationName).ToHashSet();
        for (var i = multiCount - PgWraparoundTablesCollector.PerDatabaseLimit; i < multiCount; i++)
        {
            Assert.Contains($"tbl_multi_{i:00}", keptMulti);
        }

        Assert.InRange(rows.Count, PgWraparoundTablesCollector.PerDatabaseLimit, 2 * PgWraparoundTablesCollector.PerDatabaseLimit);
    }

    private static async Task<string> TempRelationAsync(NpgsqlConnection connection, CancellationToken ct) =>
        (string)(await new NpgsqlCommand(
            "SELECT c.oid::regclass::text FROM pg_class c WHERE c.relname = 'orphan_tmp' AND c.relpersistence = 't'", connection).ExecuteScalarAsync(ct))!;

    private static async Task InsertAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string database, string relation,
        string relkind, string? ownerTable, long? xidAge, long? multixidAge, bool isTemp = false) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_wraparound_tables
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, relation_name, relkind, owner_schema, owner_table, xid_age, multixid_age, relpages, is_temp)
VALUES ($1, $2, $3, $4, $5, 'public', $6, $7, 'public', $8, $9, $10, 10, $11)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, database, relation, relkind, ownerTable, xidAge, multixidAge, isTemp);

    [Fact]
    public async Task TheRead_ListsTheNewestCaptureOldestFirst_NamesTheCounter_AndSeparatesEmptyFromUnavailable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912133, "wrap-tables-srv", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912134, "wrap-tables-none", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* An older capture that names a relation the newest one no longer has: it is not read. */
        await InsertAsync(connection, ct, 912133, "wrap-tables-srv", now.AddHours(-3), "appdb", "dropped_tbl", "r", null, 2_000_000_000, 5);
        await InsertAsync(connection, ct, 912133, "wrap-tables-srv", now.AddMinutes(-5), "appdb", "events", "r", null, 150_000_000, 10);
        await InsertAsync(connection, ct, 912133, "wrap-tables-srv", now.AddMinutes(-5), "appdb", "pg_toast_1", "t", "events", 120_000_000, 0);
        await InsertAsync(connection, ct, 912133, "wrap-tables-srv", now.AddMinutes(-5), "appdb", "locks", "r", null, 40, 300_000_000);
        await InsertAsync(connection, ct, 912133, "wrap-tables-srv", now.AddMinutes(-5), "otherdb", "orphan_tmp", "r", null, 90_000_000, 0, isTemp: true);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgWraparoundTablesTools.GetPgWraparoundTables(dataSource, "wrap-tables-srv", cancellationToken: ct));
        var root = doc.RootElement;
        var listed = root.GetProperty("relations").EnumerateArray().ToList();

        Assert.Equal(new[] { "locks", "events", "pg_toast_1", "orphan_tmp" }, listed.Select(r => r.GetProperty("relation").GetString()).ToArray());
        Assert.Equal("multixact", listed[0].GetProperty("counter").GetString());
        /* Each database's oldest relation per counter is marked, because the first listed row is the nearest wall and not always the relation a one-counter alert names. */
        string[] Holds(int i) => listed[i].GetProperty("holds_floor_of").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.Equal(new[] { "multixact" }, Holds(0));
        Assert.Equal(new[] { "xid" }, Holds(1));
        Assert.Empty(Holds(2));
        Assert.Equal(new[] { "xid", "multixact" }, Holds(3));
        Assert.Equal(300_000_000L, listed[0].GetProperty("worst_age").GetInt64());
        Assert.Equal("xid", listed[1].GetProperty("counter").GetString());
        Assert.Equal("public.events", listed[2].GetProperty("owner_table").GetString());
        Assert.Equal("toast", listed[2].GetProperty("kind").GetString());
        Assert.True(listed[3].GetProperty("is_temp").GetBoolean());
        Assert.Equal(1, root.GetProperty("temp_relations").GetInt32());

        /* A database filter narrows the rows and a limit cuts them, and says so. */
        using var one = JsonDocument.Parse(await DarlingMcpPgWraparoundTablesTools.GetPgWraparoundTables(dataSource, "wrap-tables-srv", database_name: "appdb", limit: 1, cancellationToken: ct));
        Assert.Equal("locks", Assert.Single(one.RootElement.GetProperty("relations").EnumerateArray()).GetProperty("relation").GetString());
        Assert.True(one.RootElement.GetProperty("truncated").GetBoolean());

        /* A capture that exists with no row for the named database is empty, a server with no capture at all is unavailable. */
        using var empty = JsonDocument.Parse(await DarlingMcpPgWraparoundTablesTools.GetPgWraparoundTables(dataSource, "wrap-tables-srv", database_name: "nodb", cancellationToken: ct));
        Assert.Equal("empty", empty.RootElement.GetProperty("status").GetString());
        using var none = JsonDocument.Parse(await DarlingMcpPgWraparoundTablesTools.GetPgWraparoundTables(dataSource, "wrap-tables-none", cancellationToken: ct));
        Assert.Equal("unavailable", none.RootElement.GetProperty("status").GetString());
    }
}
