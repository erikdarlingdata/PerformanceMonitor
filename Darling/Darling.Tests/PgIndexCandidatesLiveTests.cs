/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12277: get_pg_index_candidates on a live store, from seeded predicate, foreign key, index usage and table counter rows.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgIndexCandidatesLiveTests
{
    private const int ServerId = 912277;
    private const string ServerName = "idxcand-srv";

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the index candidate live tests.");
        return connectionString!;
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Source)> OpenAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return (scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    private static async Task<JsonDocument> ReadAsync(NpgsqlDataSource source, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(source, ServerName, hours_back: 48, cancellationToken: ct));

    private static Task PredicateAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string table, string column, long queryId = 7, long rowsFiltered = 900) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO pg_predicate_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, operator, query_id,
     sample_count, rows_evaluated, rows_filtered, worst_estimate_error_ratio, sample_rate)
VALUES ($1, $2, $3, $4, 'app', 'public', $5, $6, '=', $7, 120, 1000, $8, 1.5, 0.01)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, table, column, queryId, rowsFiltered);

    private static Task ForeignKeyAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string table, string columns, bool partitioned) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO pg_index_gaps
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_columns, covering_columns,
     constraint_name, referenced_schema, referenced_table, table_bytes, index_is_unique, index_backs_constraint, is_partitioned)
VALUES ($1, $2, $3, $4, 'app', 'public', $5, 'fk_without_index', $6, $6, $7, 'public', 'customers', 20000000, false, false, $8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, table, columns, table + "_fk", partitioned);

    private static Task IndexAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string table, string index, string columns) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1, $2, $3, $4, 'app', 'public', $5, $6, 5, 0, 0, 0, 0, 1000000, 20000000, false, false, true, true,
        false, false, false, false, 'btree', 1, 'CREATE INDEX ' || $6 || ' ON public.' || $5 || ' USING btree (' || $7 || ')', NULL)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, table, index, columns);

    private static Task RunAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string collector) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(at));

    private static string State(JsonElement root, string source) =>
        root.GetProperty("sources").EnumerateArray().Single(s => s.GetProperty("name").GetString() == source).GetProperty("state").GetString()!;

    [Fact]
    public async Task EachSourceGivesACandidate_WithItsOverlap_ItsWriteCost_AndAnUnrunVerification()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "status");
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "customer_id", queryId: 8);
        await ForeignKeyAsync(connection, ct, now.AddHours(-6), "items", "\"order_id\"", partitioned: true);
        /* orders.customer_id is the leading column of a stored index, so the candidate is covered by it. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 'ix_orders_cust_created', 5, 0, 0, 0, 0, 1000000, 20000000, false, false, true, true,
        false, false, false, false, 'btree', 2, 'CREATE INDEX ix_orders_cust_created ON public.orders USING btree (customer_id, created_at)', NULL)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddHours(-2)), ServerId, ServerName);
        /* A day of hourly counters for orders (NULL before the counters existed must not start the series), none for items. */
        async Task CountersAsync(DateTime at, long? ins, long? upd, long? del, long? hot) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes, heap_pages, toast_bytes,
     index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages, fillfactor,
     bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available, n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 1000000000, 122070, 0, 0, 1000, 0, 0, $2, 100, 100, 100, 1000000, 50.00, false, 8, false, $5, $6, $7, $8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, ins, upd, del, hot);
        await CountersAsync(now.AddDays(-3), null, null, null, null);
        await CountersAsync(now.AddDays(-1), 1_000, 1_000, 0, 500);
        await CountersAsync(now, 2_000, 1_500, 1_000, 750);

        using var doc = await ReadAsync(source, ct);
        var root = doc.RootElement;
        Assert.Equal("ok", root.GetProperty("status").GetString());
        Assert.Equal("used", State(root, "qualstats"));
        Assert.Equal("used", State(root, "fk"));

        var candidates = root.GetProperty("candidates").EnumerateArray().ToList();
        Assert.Equal(3, candidates.Count);

        var status = candidates.Single(c => c.GetProperty("columns")[0].GetString() == "status");
        Assert.Equal("qualstats", status.GetProperty("sources")[0].GetString());
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.orders (status);", status.GetProperty("create_statement").GetString());
        Assert.Equal("none", status.GetProperty("overlap").GetProperty("kind").GetString());
        Assert.Equal("not_run", status.GetProperty("verification").GetProperty("status").GetString());
        Assert.Equal(7L.ToString(), status.GetProperty("queries_served")[0].GetProperty("queryid").GetString());
        Assert.Equal(90.0, status.GetProperty("evidence").GetProperty("filtered_pct").GetDouble(), 3);
        var cost = status.GetProperty("write_cost");
        Assert.Equal(2_500.0, cost.GetProperty("ins_upd_del_per_day").GetDouble(), 3);
        Assert.Equal(0.5, cost.GetProperty("hot_update_share").GetDouble(), 3);

        var covered = candidates.Single(c => c.GetProperty("columns")[0].GetString() == "customer_id");
        Assert.Equal("covered_by", covered.GetProperty("overlap").GetProperty("kind").GetString());
        Assert.Equal("ix_orders_cust_created", covered.GetProperty("overlap").GetProperty("index").GetString());
        Assert.Equal("customer_id", candidates[^1].GetProperty("columns")[0].GetString());

        var fk = candidates.Single(c => c.GetProperty("table").GetString() == "items");
        Assert.Equal("fk", fk.GetProperty("sources")[0].GetString());
        Assert.Equal("CREATE INDEX ON public.items (order_id);", fk.GetProperty("create_statement").GetString());
        Assert.True(fk.GetProperty("is_partitioned").GetBoolean());
        Assert.Equal(JsonValueKind.Null, fk.GetProperty("write_cost").ValueKind);
        Assert.Equal("unknown", fk.GetProperty("overlap").GetProperty("kind").GetString());

        /* #12317: a data source says when its rows were captured, the newest foreign key capture and the newest predicate row. */
        static DateTime At(JsonElement root, string source) =>
            DateTime.Parse(root.GetProperty("sources").EnumerateArray().Single(s => s.GetProperty("name").GetString() == source).GetProperty("captured_at").GetString()!,
                null, System.Globalization.DateTimeStyles.RoundtripKind).ToUniversalTime();
        Assert.Equal(now.AddHours(-3), At(root, "qualstats"));
        Assert.Equal(now.AddHours(-6), At(root, "fk"));
        Assert.False(root.GetProperty("summary").GetProperty("predicates_truncated").GetBoolean());
        Assert.All(root.GetProperty("sources").EnumerateArray(), s => Assert.False(s.GetProperty("truncated").GetBoolean()));
    }

    /// <summary>#13472: the index gap run stored a duplicate index of one database and could not read another.</summary>
    [Fact]
    public async Task AForeignKeySourceThatDidNotReadEveryDatabase_ReadsTheSameInTheViewerAndTheTool()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var ___ = source;

        var now = DateTime.UtcNow;
        await ForeignKeyAsync(connection, ct, now.AddMinutes(-30), "orders", "customer_id", partitioned: false);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_index_gaps SET kind = 'duplicate_index'");
        /* The run of the day before read every database. It says nothing for this one. */
        await RunAsync(connection, ct, now.AddHours(-24), "pg_index_gaps");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
              VALUES ($1, $2, $3, 'pg_index_gaps', $4, 12, 'SUCCESS', 1, 'Could not read 1 of 2 databases: locked (timeout)')",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddMinutes(-30)));

        using var tool = await ReadAsync(source, ct);
        await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(scratch.ConnectionString);
        var read = await viewer.GetPgIndexCandidatesAsync(ServerId, ServerName, now.AddHours(-48), now, ct);

        Assert.Equal("unavailable", State(tool.RootElement, "fk"));
        Assert.Equal("unavailable", read.Sources.Single(s => s.Name == PgIndexCandidates.SourceForeignKey).State);
    }

    [Fact]
    public async Task APredicateReadCutAtItsCap_SaysSoOnTheSourceTheSummaryAndTheWarnings_AndOneAtTheCapDoesNot()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* Cap plus one predicate rows: the cap is three here, so four columns of one table. */
        foreach (var column in new[] { "a", "b", "c", "d" })
            await PredicateAsync(connection, ct, now.AddHours(-3), "orders", column);

        using var cut = JsonDocument.Parse(await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidatesCore(source, ServerName, 48, null, 25, null, maxPredicates: 3, ct));
        var qualstats = cut.RootElement.GetProperty("sources").EnumerateArray().Single(s => s.GetProperty("name").GetString() == "qualstats");
        Assert.Equal("used", qualstats.GetProperty("state").GetString());
        Assert.True(qualstats.GetProperty("truncated").GetBoolean());
        Assert.Equal(3, qualstats.GetProperty("cap").GetInt32());
        Assert.Equal(3, qualstats.GetProperty("rows").GetInt32());
        Assert.Contains("busiest 3", qualstats.GetProperty("reason").GetString());
        Assert.True(cut.RootElement.GetProperty("summary").GetProperty("predicates_truncated").GetBoolean());
        Assert.Equal(3, cut.RootElement.GetProperty("summary").GetProperty("candidates").GetInt32());
        Assert.Contains(cut.RootElement.GetProperty("warnings").EnumerateArray(), w => w.GetString()!.Contains("busiest 3", StringComparison.Ordinal));

        /* Exactly the cap is the whole set, not a cut one. */
        using var whole = JsonDocument.Parse(await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidatesCore(source, ServerName, 48, null, 25, null, maxPredicates: 4, ct));
        Assert.False(whole.RootElement.GetProperty("summary").GetProperty("predicates_truncated").GetBoolean());
        Assert.Equal(4, whole.RootElement.GetProperty("summary").GetProperty("candidates").GetInt32());
        Assert.Empty(whole.RootElement.GetProperty("warnings").EnumerateArray());
    }

    [Fact]
    public async Task APredicateWhoseNewestSampleFilteredNothing_NamesNoCandidate_AndTakesNoPlaceUnderTheCap()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await PredicateAsync(connection, ct, now.AddHours(-4), "orders", "status");
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "status", rowsFiltered: 0);
        await RunAsync(connection, ct, now.AddHours(-3), "pg_predicate_stats");
        using (var none = await ReadAsync(source, ct))
        {
            Assert.Equal("empty", State(none.RootElement, "qualstats"));
            Assert.Equal(0, none.RootElement.GetProperty("candidates").GetArrayLength());
        }

        /* A run that skips a database without the extension stores rows and logs a note, so it is not a clean run. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collection_log SET error_message = '1 of 2 databases failed' WHERE collector_name = 'pg_predicate_stats'");
        using (var partial = await ReadAsync(source, ct))
        {
            Assert.Equal("unavailable", partial.RootElement.GetProperty("status").GetString());
            Assert.Contains(partial.RootElement.GetProperty("sources").EnumerateArray(), s => s.GetProperty("reason").GetString() == PgIndexCandidateComposition.NoStoredPredicateNamesOne);
        }

        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "customer_id", queryId: 8);
        using var one = JsonDocument.Parse(await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidatesCore(source, ServerName, 48, null, 25, null, maxPredicates: 1, ct));
        Assert.Equal("customer_id", Assert.Single(one.RootElement.GetProperty("candidates").EnumerateArray()).GetProperty("columns")[0].GetString());
        Assert.False(one.RootElement.GetProperty("summary").GetProperty("predicates_truncated").GetBoolean());
    }

    [Fact]
    public async Task TheServicesOwnStatement_NamesNoCandidate()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await PredicateAsync(connection, ct, now.AddHours(-3), "job_run_details", "status");
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries)
VALUES ($1, 7, 'SELECT 1', $2, $2, '[{""u"":10,""d"":1}]'::jsonb)", ServerId, DarlingMcpTestData.Naive(now));
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "customer_id", queryId: 8);

        using var doc = await ReadAsync(source, ct);
        Assert.Equal("customer_id", Assert.Single(doc.RootElement.GetProperty("candidates").EnumerateArray()).GetProperty("columns")[0].GetString());
    }

    [Fact]
    public async Task AnIndexAbsentFromTheNewestUsageCaptureOfItsTable_IsNotCountedAsExisting()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "customer_id");
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "status", queryId: 8);
        /* The first capture has an index on customer_id. The newer capture of the same table does not: it was dropped in between. */
        await IndexAsync(connection, ct, now.AddHours(-30), "orders", "ix_orders_cust", "customer_id");
        await IndexAsync(connection, ct, now.AddHours(-30), "orders", "ix_orders_status", "status");
        await IndexAsync(connection, ct, now.AddHours(-2), "orders", "ix_orders_status", "status");

        using var doc = await ReadAsync(source, ct);
        var candidates = doc.RootElement.GetProperty("candidates").EnumerateArray().ToList();
        var dropped = candidates.Single(c => c.GetProperty("columns")[0].GetString() == "customer_id");
        Assert.Equal("none", dropped.GetProperty("overlap").GetProperty("kind").GetString());
        var kept = candidates.Single(c => c.GetProperty("columns")[0].GetString() == "status");
        Assert.Equal("same", kept.GetProperty("overlap").GetProperty("kind").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("already_served").GetInt32());
    }

    /// <summary>#13392: the newest usage capture of the database decides, so a table's last index that was dropped covers nothing.
    /// A newer run that left the database out says nothing about its indexes.</summary>
    [Fact]
    public async Task TheLastIndexOfATable_CountsUntilANewerCaptureOfItsDatabaseLacksIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await PredicateAsync(connection, ct, now.AddHours(-3), "orders", "customer_id");
        await IndexAsync(connection, ct, now.AddHours(-30), "orders", "ix_orders_cust", "customer_id");
        await IndexAsync(connection, ct, now.AddHours(-2), "elsewhere", "ix_elsewhere", "id");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_index_usage_stats SET database_name = 'other' WHERE server_id = $1 AND table_name = 'elsewhere'", ServerId);

        async Task<string?> OverlapAsync()
        {
            using var doc = await ReadAsync(source, ct);
            return Assert.Single(doc.RootElement.GetProperty("candidates").EnumerateArray()).GetProperty("overlap").GetProperty("kind").GetString();
        }

        Assert.Equal("same", await OverlapAsync());

        await IndexAsync(connection, ct, now.AddHours(-1), "customers", "ix_customers", "id");
        Assert.Equal("unknown", await OverlapAsync());
    }

    [Fact]
    public async Task ATargetWithNoQualstats_GivesForeignKeyCandidatesOnly_AndSaysQualstatsIsNotCollected()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;

        /* An Aurora target that does not offer pg_qualstats: an engine limit, not a setup step. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $1, postgres_major_version = 16 WHERE server_id = $2", MonitoredEngineKind.AuroraPostgres, ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_extension_availability (collection_id, collection_time, server_id, server_name, database_name, extension_name, state, is_monitoring_relevant)
VALUES ($1, $2, $3, $4, 'app', 'pg_qualstats', 'absent', TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-1)), ServerId, ServerName);
        await ForeignKeyAsync(connection, ct, DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-6), "items", "\"order_id\"", partitioned: false);

        using var doc = await ReadAsync(source, ct);
        var root = doc.RootElement;
        Assert.Equal("ok", root.GetProperty("status").GetString());
        Assert.Equal("not_collected", State(root, "qualstats"));
        Assert.Equal("used", State(root, "fk"));
        var only = Assert.Single(root.GetProperty("candidates").EnumerateArray());
        Assert.Equal("fk", only.GetProperty("sources")[0].GetString());
        Assert.Empty(root.GetProperty("warnings").EnumerateArray());

        /* PostgreSQL refuses CREATE INDEX on a standby, so the answer for one says where to run the statement. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET is_in_recovery = true WHERE server_id = $1", ServerId);
        using var replica = await ReadAsync(source, ct);
        Assert.Equal(DarlingPgIndexGapsReader.ReplicaNote, Assert.Single(replica.RootElement.GetProperty("warnings").EnumerateArray()).GetString());
    }

    [Fact]
    public async Task EmptyIsAnsweredOnlyWhenEverySourceReadClean_AndAFailedSourceIsUnavailable()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

        /* A new server: nothing stored and nothing logged, so no source can say it looked. */
        using (var fresh = await ReadAsync(source, ct))
        {
            Assert.Equal("unavailable", fresh.RootElement.GetProperty("status").GetString());
            Assert.Equal("unavailable", State(fresh.RootElement, "qualstats"));
            Assert.Equal("unavailable", State(fresh.RootElement, "fk"));
        }

        /* Both collectors ran clean and stored nothing: a true negative. */
        await RunAsync(connection, ct, now.AddHours(-3), "pg_predicate_stats");
        await RunAsync(connection, ct, now.AddHours(-3), "pg_index_gaps");
        using (var clean = await ReadAsync(source, ct))
        {
            Assert.Equal("empty", clean.RootElement.GetProperty("status").GetString());
            Assert.Equal("empty", State(clean.RootElement, "qualstats"));
            Assert.Equal("empty", State(clean.RootElement, "fk"));
            Assert.Equal(0, clean.RootElement.GetProperty("candidates").GetArrayLength());
        }

        /* #13451: the clean run did not look at an excluded database or at one the server does not have. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES ($1, $2, 'h1', ARRAY['left_out', 'scratch_*'])", ServerId, ServerName);
        foreach (var database in new[] { "collected", "left_out", "scratch_1" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit) VALUES ($1, $2, $3, $4, $5, 0, 0, 0, 0)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-1)), ServerId, ServerName, database);
        }

        foreach (var (database, state) in new[] { ("collected", "empty"), ("left_out", "not_collected"), ("scratch_1", "not_collected"), ("no_such_database", "not_collected") })
        {
            using var named = JsonDocument.Parse(await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(source, ServerName, hours_back: 48, database_name: database, cancellationToken: ct));
            Assert.Equal(state, State(named.RootElement, "qualstats"));
            Assert.Equal(state, State(named.RootElement, "fk"));
            Assert.Equal(state == "empty", named.RootElement.GetProperty("status").GetString() == "empty");
        }

        /* #13617: the list of three hours ago is not stored, so an excluded database is unavailable there. */
        using (var past = JsonDocument.Parse(await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(
            source, ServerName, hours_back: 48, as_of: now.AddHours(-3).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture), database_name: "left_out", cancellationToken: ct)))
        {
            Assert.Equal("unavailable", State(past.RootElement, "qualstats"));
            Assert.Equal("unavailable", State(past.RootElement, "fk"));
        }

        /* The predicate store cannot be read: that source is unavailable and the answer is not an all-clear. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE pg_predicate_stats RENAME TO pg_predicate_stats_renamed");
        using var failed = await ReadAsync(source, ct);
        Assert.Equal("unavailable", failed.RootElement.GetProperty("status").GetString());
        Assert.Equal("unavailable", State(failed.RootElement, "qualstats"));
        Assert.Equal("empty", State(failed.RootElement, "fk"));
    }
}
