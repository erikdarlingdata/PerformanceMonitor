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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #11220: the recent-plan pick of get_query_store_regressions (<c>DarlingStoredPlanReader.QueryStoreRecentPlansSql</c>) joined the
/// raw snapshots to the page's wanted groups, and the planner hash-joined, so the read cost grew with the server's whole window instead
/// of the page. The pick now carries the page's query ids and database names as <c>= ANY</c> filters on the raw scan, so only the wanted
/// groups' rows reach the join, and its answer must not change. These tests plant a store with a known pick for every kind of group (newest
/// plan, a tie, a group only the interval table holds, a group whose raw snapshot is newest, groups with nothing in the window), run
/// the shipped statement and the statement as it was before, and assert the picks are the same.
/// </summary>
public sealed class QueryStoreRecentPlansPickLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live recent-plan test (it mints its own scratch database).";
    private const int ServerId = 71;
    private const int OtherServerId = 72;
    private const int NoiseQueries = 9000;

    /// <summary>The statement before #11220, verbatim except for the doc comment: the raw arm joins the snapshots to the wanted groups.</summary>
    internal static readonly string OldRecentPlansSql = $$"""
        WITH wanted AS
        (
            SELECT w.database_name, w.query_id
            FROM unnest($2::text[], $3::bigint[]) AS w(database_name, query_id)
        ),
        picked_raw AS
        (
            SELECT DISTINCT ON (s.database_name, s.query_id)
                s.database_name, s.query_id, s.plan_id
            FROM query_store_stats AS s
            JOIN wanted AS w
              ON  w.database_name = s.database_name
              AND w.query_id = s.query_id
            WHERE s.server_id = $1
            AND   s.collection_time >= $4
            AND   s.collection_time <= $5
            AND   s.last_execution_time >= $4
            AND   s.plan_id IS NOT NULL
            ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC
        ),
        picked_interval AS
        (
            SELECT DISTINCT ON (i.database_name, i.query_id)
                i.database_name, i.query_id, i.plan_id
            FROM collect.query_store_interval_wide AS i
            JOIN wanted AS w
              ON  w.database_name = i.database_name
              AND w.query_id = i.query_id
            WHERE i.server_id = $1
            AND   i.first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   i.first_execution_time <= $5 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   i.last_execution_time >= $4
            AND   i.collection_time <= $5
            AND   i.plan_id IS NOT NULL
            AND   EXISTS
                  (
                      SELECT 1
                      FROM wanted AS w2
                      WHERE NOT EXISTS
                            (
                                SELECT 1
                                FROM picked_raw AS r2
                                WHERE r2.database_name = w2.database_name
                                AND   r2.query_id = w2.query_id
                            )
                  )
            AND   NOT EXISTS
                  (
                      SELECT 1
                      FROM picked_raw AS r
                      WHERE r.database_name = i.database_name
                      AND   r.query_id = i.query_id
                  )
            ORDER BY i.database_name, i.query_id, i.last_execution_time DESC, i.plan_id DESC
        ),
        picked AS
        (
            SELECT database_name, query_id, plan_id FROM picked_raw
            UNION ALL
            SELECT database_name, query_id, plan_id FROM picked_interval
        )
        SELECT
            p.database_name,
            p.query_id,
            p.plan_id,
            d.query_plan_xml,
            d.query_plan_gz,
            CASE WHEN m.plan_id IS NULL THEN
            (
                SELECT t.query_plan_text
                FROM query_store_stats AS t
                WHERE t.server_id = $1
                AND   t.database_name = p.database_name
                AND   t.query_id = p.query_id
                AND   t.plan_id = p.plan_id
                AND   t.collection_time >= $4
                AND   t.collection_time <= $5
                AND   t.query_plan_text IS NOT NULL
                ORDER BY t.collection_time DESC
                LIMIT 1
            ) END AS inline_plan_text
        FROM picked AS p
        LEFT JOIN collect.query_store_plan_map AS m
          ON  m.server_id = $1
          AND m.database_name = p.database_name
          AND m.plan_id = p.plan_id
        LEFT JOIN query_plan_dim AS d
          ON d.digest = m.digest
        """;

    /// <summary>One group of the page and the plan the pick must name (null: the group has no row in the answer).</summary>
    private static readonly (string Database, long QueryId, long? Plan)[] Groups =
    [
        ("dbA", 1, 12),     /* two plans: the newer last_execution_time wins, and a newer NULL-plan row is skipped */
        ("dbA", 2, 22),     /* a tie on last_execution_time goes to the higher plan_id (an older row has a higher plan_id still) */
        ("dbB", 1, 31),     /* the same query_id in another database */
        ("dbA", 4, 42),     /* only the interval table holds it in the window */
        ("dbA", 5, 51),     /* raw answers, though the interval table holds a newer plan for it */
        ("dbA", 6, null),   /* no snapshot at all */
        ("dbA", 7, null),   /* its only snapshot is collected after the window end */
        ("dbA", 8, null),   /* its only snapshot ran before the window start */
        ("dbC", 1, 301),    /* #11220: the slice row is newest, but too close to the slice start to settle the group, so the older chunk is read too */
        ("dbC", 2, 312),    /* the slice row re-reports an old interval (stale last_execution_time), so the older chunk's plan wins */
        ("dbC", 3, 321),    /* nothing in the slice, the plan is in the compressed history only */
        ("dbC", 4, 334),    /* a tie on last_execution_time between the slice and the older chunk: the higher plan_id (the slice's) wins */
        ("dbC", 5, 342),    /* the same tie with the higher plan_id in the older chunk */
        /* #11220: the older step reads the OPEN groups' ids only, and an open group's newest snapshot may sit in a compressed chunk before the slice. A settled
           group's older snapshot cannot change the answer even if it were read: the join to open_groups drops it, and its last_execution_time is earlier than
           the slice row's, which picked_raw orders by first. dbG 1 shows a settled group keeps its slice plan, not a leak. */
        ("dbG", 1, 701),    /* settled by a slice row, with an older compressed snapshot (702): the slice's plan answers */
        ("dbG", 2, 711),    /* open: its newest snapshot (711) is in a compressed chunk before the slice, an older one carries the higher plan_id 712 */
        /* #11220: the inline plan text. Mapped and unmapped groups, with and without text, so the batched text read must name each one. */
        ("dbD", 1, 401),    /* mapped: the map's plan answers, and the inline text on its snapshot is ignored */
        ("dbD", 2, 411),    /* unmapped, no snapshot holds text: the inline text is null */
        ("dbD", 3, 421),    /* unmapped, text on two compressed snapshots and none on the newest: the newest snapshot holding text wins */
        ("dbD", 4, 432),    /* unmapped without text, while the group's older plan 431 holds text: another plan's text must not leak in */
        ("dbD", 5, 441),    /* unmapped, text on the uncompressed snapshot only */
        /* #11333: unmapped plans with text before and after a bound at end - 20 h (the second test), the newest snapshot of each holding none */
        ("dbF", 1, 601),
        ("dbF", 2, 611),
        ("dbE", 1, 501), ("dbE", 2, 502), ("dbE", 3, 503), ("dbE", 4, 504), ("dbE", 5, 505), ("dbE", 6, 506), ("dbE", 7, 507),
                            /* unmapped without text in compressed history: the measured shape, where the per-group read found nothing for every group */
    ];

    /// <summary>The inline text the pick must return for a plan: the planted text of the group's newest snapshot holding any, else empty.</summary>
    private static string ExpectedText(long plan) => plan switch
    {
        42 or 401 or 411 or 432 => "",
        421 => "new-421",
        >= 501 and <= 507 => "",
        _ => "plan-text-" + plan,
    };

    /// <summary>The plan XML the pick must return for a plan: only the mapped plan 401 has a dimension row.</summary>
    private static string ExpectedXml(long plan) => plan == 401 ? Plan401Xml : "";

    private const string Plan401Xml = "<ShowPlanXML id=\"401\"/>";
    private const string DefaultText = "\0default";

    [Fact]
    public async Task TheShippedPick_IsTheOldPick_ForEveryGroup()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenSeededAsync(scratch, start, end, ct);

        /* #11333: the bound sits at the window end, so every seeded text row is before it and the shipped read answers as the old one. */
        await SetInlineTextBoundAsync(connection, end, ct);

        var databases = Groups.Select(g => g.Database).Append("dbA").ToArray();
        var queries = Groups.Select(g => g.QueryId).Append(1L).ToArray();

        var bound = await ReadBoundAsync(scratch, ct);
        Assert.True(bound is { } at && Math.Abs((at - end.AddHours(1)).TotalMilliseconds) < 1, "the bound is the stamp plus one hour");
        var shipped = await RunAsync(connection, DarlingStoredPlanReader.QueryStoreRecentPlansSql, databases, queries, start, end, ct, shipped: true, inlineTextBound: bound);
        var before = await RunAsync(connection, OldRecentPlansSql, databases, queries, start, end, ct);
        var withFilters = await RunAsync(connection, FiltersOnlyRecentPlansSql, databases, queries, start, end, ct);

        var expected = Groups.Where(g => g.Plan is not null)
            .Select(g => $"{g.Database}|{g.QueryId}|{g.Plan}|{ExpectedText(g.Plan!.Value)}|{ExpectedXml(g.Plan.Value)}")
            .OrderBy(x => x, StringComparer.Ordinal).ToList();
        Assert.Equal(expected, before);
        Assert.Equal(before, withFilters);
        Assert.Equal(before, shipped);
    }

    /// <summary>
    /// #11220: the older step reads only the groups the slice left open. A page of settled groups has no open group, so it reads no
    /// older row, and each group answers with its slice plan (dbG 1 included, whose older compressed snapshot is older than its slice row).
    /// </summary>
    [Fact]
    public async Task APageWithNoOpenGroup_ReadsNoOlderRow_AndNamesTheSlicePlans()
    {
        await AssertPageMatchesTheOldPickAsync(g => g.Database is "dbA" && g.QueryId is 1 or 2 or 5 || g.Database is "dbB" or "dbG" && g.QueryId is 1);
    }

    /// <summary>
    /// #11220: a page where every group is open (no settled slice row) reads the older step for all of them, the compressed snapshots
    /// included, and a group with no snapshot at all (dbA 6) stays out of the answer.
    /// </summary>
    [Fact]
    public async Task APageWhereEveryGroupIsOpen_PicksFromTheCompressedHistory()
    {
        await AssertPageMatchesTheOldPickAsync(g => g.Database is "dbC" || g.Database is "dbG" && g.QueryId is 2 || g.Database is "dbA" && g.QueryId is 6 or 8);
    }

    /// <summary>
    /// #11220: a page where some groups settle in the slice and some stay open (the older step carries only the open ones' ids).
    /// </summary>
    [Fact]
    public async Task APageOfSettledAndOpenGroups_PicksEachGroupsOwnPlan()
    {
        await AssertPageMatchesTheOldPickAsync(g => g.Database is "dbA" or "dbB" or "dbC" or "dbG");
    }

    /// <summary>The shipped pick of a page (the groups <paramref name="onPage"/> keeps) equals the planted answer and the statement before #11220.</summary>
    private static async Task AssertPageMatchesTheOldPickAsync(Func<(string Database, long QueryId, long? Plan), bool> onPage)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenSeededAsync(scratch, start, end, ct);
        await SetInlineTextBoundAsync(connection, end, ct);

        var page = Groups.Where(onPage).ToArray();
        Assert.NotEmpty(page);
        var databases = page.Select(g => g.Database).ToArray();
        var queries = page.Select(g => g.QueryId).ToArray();
        var bound = await ReadBoundAsync(scratch, ct);
        var shipped = await RunAsync(connection, DarlingStoredPlanReader.QueryStoreRecentPlansSql, databases, queries, start, end, ct, shipped: true, inlineTextBound: bound);
        var before = await RunAsync(connection, OldRecentPlansSql, databases, queries, start, end, ct);

        var expected = page.Where(g => g.Plan is not null)
            .Select(g => $"{g.Database}|{g.QueryId}|{g.Plan}|{ExpectedText(g.Plan!.Value)}|{ExpectedXml(g.Plan.Value)}")
            .OrderBy(x => x, StringComparer.Ordinal).ToList();
        Assert.Equal(expected, before);
        Assert.Equal(before, shipped);
    }

    /// <summary>
    /// #11333: the inline text read stops at the stamp of the rung that first ran with the plan map, plus an hour. A row collected before
    /// the bound still answers (dbF 2, an older snapshot of an unmapped plan). A row collected after it does not (dbF 1). Such a row cannot
    /// exist in a store, because no build that applied the rung writes inline text, so the second half pins the bound, not a field shape.
    /// The picks (plan and XML) do not depend on the bound.
    /// </summary>
    [Fact]
    public async Task TheInlineTextRead_StopsAtTheRungsStamp()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenSeededAsync(scratch, start, end, ct);

        /* The stamp is end - 21 h, so the bound is end - 20 h: dbF 2's text (end - 50 h) is before it, dbF 1's (end - 10 h) after it. */
        await SetInlineTextBoundAsync(connection, end.AddHours(-21), ct);

        var databases = Groups.Select(g => g.Database).Append("dbA").ToArray();
        var queries = Groups.Select(g => g.QueryId).Append(1L).ToArray();
        var shipped = await RunAsync(
            connection, DarlingStoredPlanReader.QueryStoreRecentPlansSql, databases, queries, start, end, ct, shipped: true, inlineTextBound: await ReadBoundAsync(scratch, ct));
        var before = await RunAsync(connection, OldRecentPlansSql, databases, queries, start, end, ct);

        Assert.Contains("dbF|2|611|plan-text-611|", shipped);
        Assert.Contains("dbF|1|601||", shipped);
        Assert.Equal(before.Select(Picked).ToList(), shipped.Select(Picked).ToList());

        static string Picked(string row)
        {
            var cells = row.Split('|');
            return $"{cells[0]}|{cells[1]}|{cells[2]}|{cells[4]}";
        }
    }

    /// <summary>
    /// #11333: a store with no stamp for the rung has NO bound, never a bound that drops every row. The read answers as the unbounded one,
    /// including the row after where a stamp would have cut it.
    /// </summary>
    [Fact]
    public async Task TheInlineTextRead_WithNoStampForTheRung_HasNoBound()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenSeededAsync(scratch, start, end, ct);

        await using (var delete = new NpgsqlCommand("DELETE FROM darling_schema_version WHERE version = $1", connection))
        {
            delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DarlingStoredPlanReader.InlineTextLastRung });
            Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
        }

        var bound = await ReadBoundAsync(scratch, ct);
        Assert.Null(bound);

        var databases = Groups.Select(g => g.Database).Append("dbA").ToArray();
        var queries = Groups.Select(g => g.QueryId).Append(1L).ToArray();
        var shipped = await RunAsync(connection, DarlingStoredPlanReader.QueryStoreRecentPlansSql, databases, queries, start, end, ct, shipped: true, inlineTextBound: bound);
        var before = await RunAsync(connection, OldRecentPlansSql, databases, queries, start, end, ct);

        Assert.Contains("dbF|1|601|plan-text-601|", shipped);
        Assert.Equal(before, shipped);
    }

    /// <summary>The bound the product reads before the statement, through its own reader on a data source over the scratch store.</summary>
    private static async Task<DateTime?> ReadBoundAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        return await DarlingStoredPlanReader.ReadInlineTextBoundAsync(dataSource, ct);
    }

    /// <summary>Opens a connection on the scratch store, migrates and tunes it as the service does, seeds it and compresses the older chunks.</summary>
    private static async Task<NpgsqlConnection> OpenSeededAsync(ScratchPostgres scratch, DateTime start, DateTime end, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var connection = new NpgsqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
            if (scratch.TimescaleEnabled)
            {
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
                await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
                await stop.ExecuteNonQueryAsync(ct);
            }

            /* The service's own order: the tuning list creates idx_query_store_stats_server_db_query_plan_time, the index the pair filter reads. */
            await PgTableTuning.ApplyAsync(connection, null, ct);
            await SeedAsync(connection, start, end, ct);
            await CompressOlderChunksAsync(connection, scratch.TimescaleEnabled, end, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>#11333: stamps the rung the inline text read bounds on. The scratch store applied it when it was built, long before the seeded window.</summary>
    private static async Task SetInlineTextBoundAsync(NpgsqlConnection connection, DateTime appliedAt, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("UPDATE darling_schema_version SET applied_at = $1 WHERE version = $2", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(appliedAt, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DarlingStoredPlanReader.InlineTextLastRung });
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }

    /// <summary>
    /// #11220: the raw chunks older than the end's day compress, as the policy does a day and an hour after a chunk closes, so the older
    /// step of the pick reads compressed batches. A store without TimescaleDB has no chunks to compress.
    /// </summary>
    private static async Task CompressOlderChunksAsync(NpgsqlConnection connection, bool timescale, DateTime end, CancellationToken ct)
    {
        if (!timescale)
        {
            return;
        }

        await using (var enable = new NpgsqlCommand(TimescaleSupport.EnableCompressionSql("query_store_stats"), connection))
        {
            await enable.ExecuteNonQueryAsync(ct);
        }

        await using var compress = new NpgsqlCommand(
            "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('query_store_stats'::regclass, older_than => @cut) AS c", connection)
        { CommandTimeout = 600 };
        compress.Parameters.Add(new NpgsqlParameter { ParameterName = "cut", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.Date, DateTimeKind.Unspecified) });
        await compress.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The statement as #11253 shipped it (the old one plus the two <c>= ANY</c> filters on the raw pick), the commit before the slice (#11220).</summary>
    private static readonly string FiltersOnlyRecentPlansSql = OldRecentPlansSql.Replace(
        "ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC",
        "AND   s.query_id = ANY($3::bigint[]) AND s.database_name = ANY($2::text[]) ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC",
        StringComparison.Ordinal);

    private static async Task<List<string>> RunAsync(
        NpgsqlConnection connection, string sql, string[] databases, long[] queries, DateTime start, DateTime end, CancellationToken ct,
        bool shipped = false, DateTime? inlineTextBound = null)
    {
        NpgsqlCommand Command(string text)
        {
            var command = new NpgsqlCommand(text, connection);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databases });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = queries });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            if (shipped)
            {
                /* #11333: the shipped statement's $6, the bound the product read before it (null: no bound). */
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Timestamp,
                    Value = inlineTextBound is { } b ? DateTime.SpecifyKind(b, DateTimeKind.Unspecified) : (object)DBNull.Value,
                });

                /* #11220: $7 and $8, the gate's answer. This class seeds no coverage row, so the gate says raw: the interval table is never read. */
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = false });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
            }

            return command;
        }

        var rows = new List<string>();
        await using (var command = Command(sql))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add($"{reader.GetString(0)}|{reader.GetInt64(1)}|{reader.GetInt64(2)}|{(reader.IsDBNull(5) ? "" : reader.GetString(5))}|{(reader.IsDBNull(3) ? "" : reader.GetString(3))}");
            }
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        async Task Exec(string sql, params (string Name, object Value)[] values)
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
            foreach (var (name, value) in values)
            {
                command.Parameters.AddWithValue(name, value);
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

        await Exec(
            @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
              VALUES (@a, 'recent-plans-a', 'recent-plans-a', TRUE, 16, @t, @t), (@b, 'recent-plans-b', 'recent-plans-b', TRUE, 16, @t, @t)",
            ("a", ServerId), ("b", OtherServerId), ("t", U(end)));

        var raw = new List<(int Server, string Db, long Q, long? P, DateTime Collected, DateTime Last, string? Text)>();
        /* The inline text defaults to 'plan-text-<plan_id>' (null for a NULL plan); pass null for a snapshot that carries none. */
        void Row(string db, long q, long? p, DateTime collected, DateTime last, int server = ServerId, string? text = DefaultText)
            => raw.Add((server, db, q, p, collected, last, text == DefaultText ? (p is null ? null : "plan-text-" + p) : text));

        Row("dbA", 1, 11, end.AddHours(-30), end.AddHours(-30));
        Row("dbA", 1, 12, end.AddHours(-2), end.AddHours(-2));
        Row("dbA", 1, null, end.AddHours(-1), end.AddHours(-1));
        Row("dbA", 2, 21, end.AddHours(-5), end.AddHours(-5));
        Row("dbA", 2, 22, end.AddHours(-5), end.AddHours(-5));
        Row("dbA", 2, 23, end.AddHours(-50), end.AddHours(-50));
        Row("dbB", 1, 31, end.AddHours(-6), end.AddHours(-6));
        Row("dbA", 4, 41, end.AddHours(-3), start.AddHours(-1));
        Row("dbA", 5, 51, end.AddHours(-4), end.AddHours(-4));
        Row("dbA", 7, 71, end.AddHours(1), end.AddHours(1));
        Row("dbA", 8, 81, end.AddHours(-9), start.AddHours(-9));
        Row("dbA", 1, 99, end.AddHours(-1), end.AddHours(-1), OtherServerId);

        /* #11220: groups the 24 hour slice does not settle. The slice starts at end - 24 h and settles a group only past start + 1 h. */
        Row("dbC", 1, 301, end.AddHours(-3), end.AddHours(-23.5));
        Row("dbC", 1, 302, end.AddHours(-40), end.AddHours(-40));
        Row("dbC", 2, 311, end.AddHours(-2), end.AddHours(-30));
        Row("dbC", 2, 312, end.AddHours(-26), end.AddHours(-26));
        Row("dbC", 3, 321, end.AddHours(-100), end.AddHours(-100));
        Row("dbC", 4, 334, end.AddHours(-2), end.AddHours(-25.5));
        Row("dbC", 4, 333, end.AddHours(-25), end.AddHours(-25.5));
        Row("dbC", 5, 341, end.AddHours(-2), end.AddHours(-25.5));
        Row("dbC", 5, 342, end.AddHours(-25), end.AddHours(-25.5));

        Row("dbG", 1, 701, end.AddHours(-2), end.AddHours(-2));
        Row("dbG", 1, 702, end.AddHours(-60), end.AddHours(-60));
        Row("dbG", 2, 711, end.AddHours(-40), end.AddHours(-40));
        Row("dbG", 2, 712, end.AddHours(-100), end.AddHours(-100));

        /* #11220: the inline text of groups with and without a map row. The older snapshots sit in compressed chunks. */
        Row("dbD", 1, 401, end.AddHours(-3), end.AddHours(-3));
        Row("dbD", 2, 411, end.AddHours(-3), end.AddHours(-3), text: null);
        Row("dbD", 2, 411, end.AddHours(-70), end.AddHours(-70), text: null);
        Row("dbD", 3, 421, end.AddHours(-100), end.AddHours(-100), text: "old-421");
        Row("dbD", 3, 421, end.AddHours(-60), end.AddHours(-60), text: "new-421");
        Row("dbD", 3, 421, end.AddHours(-3), end.AddHours(-3), text: null);
        Row("dbD", 4, 431, end.AddHours(-50), end.AddHours(-50));
        Row("dbD", 4, 432, end.AddHours(-2), end.AddHours(-2), text: null);
        Row("dbD", 5, 441, end.AddHours(-1), end.AddHours(-1));
        Row("dbF", 1, 601, end.AddHours(-10), end.AddHours(-10));
        Row("dbF", 1, 601, end.AddHours(-2), end.AddHours(-2), text: null);
        Row("dbF", 2, 611, end.AddHours(-50), end.AddHours(-50));
        Row("dbF", 2, 611, end.AddHours(-3), end.AddHours(-3), text: null);
        for (var q = 1; q <= 7; q++)
        {
            Row("dbE", q, 500 + q, end.AddHours(-80), end.AddHours(-80), text: null);
        }

        await using (var insert = new NpgsqlCommand(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 700000000 + t.n, t.at, t.s, 'recent-plans', t.db, t.q, t.p, '0xQ' || t.q, '0xP' || coalesce(t.p, 0), 'SELECT 1', t.txt, 10, 1000, 800, t.lt
              FROM unnest($1::timestamp[], $2::int[], $3::text[], $4::bigint[], $5::bigint[], $6::timestamp[], $7::text[]) WITH ORDINALITY AS t(at, s, db, q, p, lt, txt, n)", connection))
        {
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = raw.Select(r => U(r.Collected)).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = raw.Select(r => r.Server).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = raw.Select(r => r.Db).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = raw.Select(r => r.Q).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = raw.Select(r => r.P).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = raw.Select(r => U(r.Last)).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = raw.Select(r => r.Text).ToArray() });
            await insert.ExecuteNonQueryAsync(ct);
        }

        /* The map and dimension rows of the mapped plan (dbD 1, plan 401) only: every other plan has no map row, the shape of an older store. */
        var digest = PayloadDimensions.Digest(Plan401Xml);
        await using (var dim = new NpgsqlCommand("INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3)", connection))
        {
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = digest });
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Plan401Xml });
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(end) });
            await dim.ExecuteNonQueryAsync(ct);
        }

        await using (var map = new NpgsqlCommand(
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, 'dbD', 401, $2, '0x401', $3)", connection))
        {
            map.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            map.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = digest });
            map.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(end) });
            await map.ExecuteNonQueryAsync(ct);
        }

        /* The noise: other queries of the same server across the whole window, the rows the old statement read and threw away. */
        await Exec(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 800000000 + q * 10 + k, @s + (interval '1 hour' * ((q * 7 + k * 25) % 165)), @server, 'recent-plans', 'noise' || (q % 4), 1000 + q, 5000 + q, '0xQ' || q, '0xP' || q,
                     'SELECT /* noise query text, long enough to make a row about as wide as a real one */ ' || q, NULL, 10, 1000, 800, @s + (interval '1 hour' * ((q * 7 + k * 25) % 165))
              FROM generate_series(1, @n) AS q, generate_series(0, 5) AS k",
            ("s", U(start)), ("server", ServerId), ("n", NoiseQueries));

        /* The interval table: a group the raw table has nothing for (dbA 4), and a newer plan for a group raw answers (dbA 5). */
        await Exec(
            @"INSERT INTO collect.query_store_interval_wide
                  (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
              VALUES
                  (@e1, @server, 'dbA', 4, 42, 'Regular', @f1, @e1, '0xQ4', 10, 1000, 800, NULL, 4001, @f1),
                  (@e1, @server, 'dbA', 5, 52, 'Regular', @f1, @e1, '0xQ5', 10, 1000, 800, NULL, 5001, @f1)",
            ("e1", U(end.AddHours(-1))), ("f1", U(end.AddHours(-2))), ("server", ServerId));

        await Exec("ANALYZE query_store_stats");
        await Exec("ANALYZE collect.query_store_interval_wide");
    }
}
