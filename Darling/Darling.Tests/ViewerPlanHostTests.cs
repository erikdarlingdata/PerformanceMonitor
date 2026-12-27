/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the Plan Viewer host reads. Each plants query/query-store
/// rows — with and without a stored plan — for a negative sentinel server, then asserts the on-demand plan
/// fetch returns the exact stored text (newest wins) and the grid's has_query_plan gate reflects presence.
/// Shares the serialized "live-postgres" collection and cleans up in finally.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerPlanHostLivePostgresTests
{
    private const int QueryStatsPlanServerId = -970811;
    private const int QueryStatsNoPlanServerId = -970812;
    private const int QueryStorePlanServerId = -970813;
    private const int QueryStatsRegressedPlanServerId = -971176;
    private const int QueryStatsUnstoredPlanServerId = -971177;
    private const int QueryStatsFetchedLaterServerId = -971353;

    /* A small but well-formed ShowPlanXML — the reads only round-trip the text (the WPF host parses it),
       so any stable string proves the fetch; a realistic plan keeps the fixture honest. */
    private const string SamplePlanXml =
        "<?xml version=\"1.0\" encoding=\"utf-16\"?>" +
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" +
        "<StmtSimple StatementText=\"SELECT 1\" StatementId=\"1\" StatementType=\"SELECT\" />" +
        "</Statements></Batch></BatchSequence></ShowPlanXML>";

    private const string NewerPlanXml =
        "<?xml version=\"1.0\" encoding=\"utf-16\"?>" +
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" +
        "<StmtSimple StatementText=\"SELECT 2\" StatementId=\"1\" StatementType=\"SELECT\" />" +
        "</Statements></Batch></BatchSequence></ShowPlanXML>";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task QueryStatsPlan_FetchesNewestStoredXml_AndGridFlagsHasPlan_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live query-stats plan test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "query_stats", QueryStatsPlanServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(cs!);
        var end = TruncateToSeconds(DateTime.UtcNow);
        var start = end.AddHours(-24);
        var older = start.AddHours(1);
        var newer = start.AddHours(2);

        var bodySucceeded = false;
        try
        {
            /* Same (database, query_hash) captured twice with different plans — the newer collection wins. */
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsPlanServerId, older, "StackOverflow", "0xPLAN",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT plan", planXml: SamplePlanXml);
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsPlanServerId, newer, "StackOverflow", "0xPLAN",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT plan", planXml: NewerPlanXml);

            var plan = await viewer.GetQueryStatsPlanXmlAsync(QueryStatsPlanServerId, "StackOverflow", "0xPLAN");
            Assert.Equal(NewerPlanXml, plan); /* newest non-null plan for the key */

            var rows = await viewer.GetTopQueriesByCpuAsync(QueryStatsPlanServerId, start, end);
            var row = Assert.Single(rows);
            Assert.Equal("0xPLAN", row.QueryHash);
            Assert.True(row.HasQueryPlan); /* bool_or over the group: a plan exists -> column enabled */

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "query_stats", QueryStatsPlanServerId, cleanupCt));
        }
    }

    /// <summary>
    /// #7175: the history window's per-row Download and View Stored Plan pass the row's own plan hash. A query that
    /// regressed has an old plan on its old snapshot rows and a new plan on the newest, and the read must hand back
    /// the plan the clicked row names, not the newest one. A hash with no stored text falls back to the newest plan.
    /// </summary>
    [Fact]
    public async Task QueryStatsPlan_RowPlanHash_ReturnsThatRowsPlan_NotTheNewest_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live row-plan test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "query_stats", QueryStatsRegressedPlanServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(cs!);
        var t = TruncateToSeconds(DateTime.UtcNow).AddHours(-3);

        var bodySucceeded = false;
        try
        {
            /* Same query_hash, two plans: the old plan on the first two snapshots, the regressed plan on the newest. */
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsRegressedPlanServerId, t, "StackOverflow", "0xREGRESSED",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT r", planXml: SamplePlanXml, planHash: "0xOLDPLAN");
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsRegressedPlanServerId, t.AddMinutes(10), "StackOverflow", "0xREGRESSED",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT r", planXml: SamplePlanXml, planHash: "0xOLDPLAN");
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsRegressedPlanServerId, t.AddMinutes(20), "StackOverflow", "0xREGRESSED",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT r", planXml: NewerPlanXml, planHash: "0xNEWPLAN");

            Assert.Equal(SamplePlanXml,
                await viewer.GetQueryStatsPlanXmlAsync(QueryStatsRegressedPlanServerId, "StackOverflow", "0xREGRESSED", "0xOLDPLAN"));
            Assert.Equal(NewerPlanXml,
                await viewer.GetQueryStatsPlanXmlAsync(QueryStatsRegressedPlanServerId, "StackOverflow", "0xREGRESSED", "0xNEWPLAN"));
            /* No hash (the Top Queries row) and a hash with no stored plan both read the newest plan. */
            Assert.Equal(NewerPlanXml,
                await viewer.GetQueryStatsPlanXmlAsync(QueryStatsRegressedPlanServerId, "StackOverflow", "0xREGRESSED"));
            Assert.Equal(NewerPlanXml,
                await viewer.GetQueryStatsPlanXmlAsync(QueryStatsRegressedPlanServerId, "StackOverflow", "0xREGRESSED", "0xNEVERSTORED"));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "query_stats", QueryStatsRegressedPlanServerId, cleanupCt));
        }
    }

    /// <summary>
    /// #7175: a row whose own plan text was never stored (the plan was over the capture cap, or the tick stored no
    /// plan) gets the newest plan, and the read says whose plan that is. The window names its saved file and its
    /// title from that answer, so the file carries the newest plan's hash, not the clicked row's.
    /// </summary>
    [Fact]
    public async Task QueryStatsPlan_RowPlanNeverStored_ReportsTheNewestPlansHash_AndFlagsTheFallback_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live row-plan fallback test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "query_stats", QueryStatsUnstoredPlanServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(cs!);
        var t = TruncateToSeconds(DateTime.UtcNow).AddHours(-3);

        var bodySucceeded = false;
        try
        {
            /* The old plan's snapshot stored no plan text. The newest snapshot holds the new plan. */
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsUnstoredPlanServerId, t, "StackOverflow", "0xUNSTORED",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT u", planXml: null, planHash: "0xOLDPLAN");
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsUnstoredPlanServerId, t.AddMinutes(20), "StackOverflow", "0xUNSTORED",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT u", planXml: NewerPlanXml, planHash: "0xNEWPLAN");

            var fallback = await viewer.GetQueryStatsPlanAsync(QueryStatsUnstoredPlanServerId, "StackOverflow", "0xUNSTORED", "0xOLDPLAN");
            Assert.NotNull(fallback);
            Assert.Equal(NewerPlanXml, fallback.PlanXml);
            Assert.Equal("0xNEWPLAN", fallback.PlanId); /* the file is named for the plan inside it */
            Assert.True(fallback.IsFallback);

            var own = await viewer.GetQueryStatsPlanAsync(QueryStatsUnstoredPlanServerId, "StackOverflow", "0xUNSTORED", "0xNEWPLAN");
            Assert.NotNull(own);
            Assert.Equal("0xNEWPLAN", own.PlanId);
            Assert.False(own.IsFallback);

            var noRow = await viewer.GetQueryStatsPlanAsync(QueryStatsUnstoredPlanServerId, "StackOverflow", "0xUNSTORED");
            Assert.NotNull(noRow);
            Assert.False(noRow.IsFallback); /* no row named, so nothing was substituted */

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "query_stats", QueryStatsUnstoredPlanServerId, cleanupCt));
        }
    }

    /// <summary>
    /// #13520: two plans of one query, both too large to collect and fetched later. The row's plan hash picks its plan, under
    /// whatever handle it is held. The handle decides only for a plan without a hash.
    /// </summary>
    [Fact]
    public async Task QueryStatsPlan_PlansFetchedLater_EachRowGetsItsOwn_AndAMissingOneIsFlagged_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live fetched-plan test.");

        const string OlderXml = "<StmtSimple QueryPlanHash=\"0xA1\" />";
        const string NewerXml = "<StmtSimple QueryPlanHash=\"0xB2\" />";
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, "query_stats", QueryStatsFetchedLaterServerId, ct);
        await DeleteRowsAsync(connection, "collect.oversized_plan_backlog", QueryStatsFetchedLaterServerId, ct);

        await using var viewer = new ViewerDataService(cs!);
        var t = TruncateToSeconds(DateTime.UtcNow).AddHours(-3);
        Task<StoredPlanRead?> ReadAsync(string? planHash, string? handle) =>
            viewer.GetQueryStatsPlanAsync(QueryStatsFetchedLaterServerId, "StackOverflow", "0xLARGE", planHash, handle);

        var bodySucceeded = false;
        try
        {
            using (var backlog = new NpgsqlCommand(@"
INSERT INTO collect.oversized_plan_backlog
    (server_id, collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset, database_name, query_hash,
     observed_bytes, first_seen_at, last_seen_at, plan_xml, captured_at)
VALUES
    ($1, 'query_stats', '0xH1', '0xSQLHANDLE', 0, 10, 'StackOverflow', '0xLARGE', 600000, $2, $2, $3, $2),
    ($1, 'query_stats', '0xH2', '0xSQLHANDLE', 0, 10, 'StackOverflow', '0xLARGE', 600000, $2, $2, $4, $2 + interval '10 minutes'),
    ($1, 'query_stats', '0xH3', '0xSQLHANDLE', 0, 10, 'StackOverflow', '0xLARGE', 600000, $2, $2, '<nohash />', $2 - interval '10 minutes')", connection))
            {
                backlog.Parameters.AddWithValue(QueryStatsFetchedLaterServerId);
                backlog.Parameters.AddWithValue(DateTime.SpecifyKind(t, DateTimeKind.Unspecified));
                backlog.Parameters.AddWithValue(OlderXml);
                backlog.Parameters.AddWithValue(NewerXml);
                await backlog.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(new StoredPlanRead(OlderXml, "0xA1", null, false), await ReadAsync("0xA1", "0xH1"));
            Assert.Equal(new StoredPlanRead(NewerXml, "0xB2", null, false), await ReadAsync("0xB2", "0xH2"));
            /* The plan is held under another handle than the row's, or the row names none: its hash still finds it. */
            Assert.Equal(new StoredPlanRead(OlderXml, "0xA1", null, false), await ReadAsync("0xA1", "0xH2"));
            Assert.Equal(new StoredPlanRead(OlderXml, "0xA1", null, false), await ReadAsync("0xA1", null));
            /* The handle now holds another plan than the row ran with: that is another plan, not the row's. */
            Assert.Equal(new StoredPlanRead(NewerXml, null, null, true), await ReadAsync("0xC3", "0xH1"));
            Assert.Equal(new StoredPlanRead("<nohash />", "0xC3", null, false), await ReadAsync("0xC3", "0xH3"));

            /* A smaller plan was collected: it does not hide the fetched plan of the older row. */
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsFetchedLaterServerId, t.AddMinutes(20), "StackOverflow", "0xLARGE",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT l", planXml: SamplePlanXml, planHash: "0xD4");
            Assert.Equal(new StoredPlanRead(OlderXml, "0xA1", null, false), await ReadAsync("0xA1", "0xH1"));
            Assert.Equal(new StoredPlanRead(SamplePlanXml, "0xD4", t.AddMinutes(20), true), await ReadAsync("0xC3", "0xH1"));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteRowsAsync(cleanup, "query_stats", QueryStatsFetchedLaterServerId, cleanupCt);
                await DeleteRowsAsync(cleanup, "collect.oversized_plan_backlog", QueryStatsFetchedLaterServerId, cleanupCt);
            });
        }
    }

    [Fact]
    public async Task QueryStatsPlan_NullPlan_FetchReturnsNull_AndGridFlagIsFalse_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live no-plan test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "query_stats", QueryStatsNoPlanServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(cs!);
        var end = TruncateToSeconds(DateTime.UtcNow);
        var start = end.AddHours(-24);

        var bodySucceeded = false;
        try
        {
            /* A query with activity but no captured plan (query_plan_xml NULL). */
            await InsertQueryStatsWithPlanAsync(connection, QueryStatsNoPlanServerId, start.AddHours(1), "StackOverflow", "0xNOPLAN",
                deltaExec: 1, deltaWorker: 10_000, deltaElapsed: 20_000, queryText: "SELECT noplan", planXml: null);

            var plan = await viewer.GetQueryStatsPlanXmlAsync(QueryStatsNoPlanServerId, "StackOverflow", "0xNOPLAN");
            Assert.Null(plan);

            var rows = await viewer.GetTopQueriesByCpuAsync(QueryStatsNoPlanServerId, start, end);
            var row = Assert.Single(rows);
            Assert.False(row.HasQueryPlan); /* no plan captured -> column disabled */

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "query_stats", QueryStatsNoPlanServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task QueryStorePlan_RoundTripsStoredText_ByQueryIdAndPlanId_NullElsewhere_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live query-store plan test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "query_store_stats", QueryStorePlanServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(cs!);
        var t = TruncateToSeconds(DateTime.UtcNow).AddHours(-1);

        var bodySucceeded = false;
        try
        {
            /* plan_id 7 has a stored plan; plan_id 9 (same query) has none. */
            await InsertQueryStoreWithPlanAsync(connection, QueryStorePlanServerId, t, "StackOverflow",
                queryId: 42, planId: 7, execCount: 3, queryText: "SELECT qs", planText: SamplePlanXml);
            await InsertQueryStoreWithPlanAsync(connection, QueryStorePlanServerId, t, "StackOverflow",
                queryId: 42, planId: 9, execCount: 3, queryText: "SELECT qs", planText: null);

            var plan = await viewer.GetQueryStorePlanTextAsync(QueryStorePlanServerId, "StackOverflow", 42, 7);
            Assert.Equal(SamplePlanXml, plan);

            /* The NULL-plan plan_id and an absent plan_id both fetch null. */
            Assert.Null(await viewer.GetQueryStorePlanTextAsync(QueryStorePlanServerId, "StackOverflow", 42, 9));
            Assert.Null(await viewer.GetQueryStorePlanTextAsync(QueryStorePlanServerId, "StackOverflow", 42, 999));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "query_store_stats", QueryStorePlanServerId, cleanupCt));
        }
    }

    // ── Insert helpers (mirror ViewerQueriesTests' column lists + the trailing plan column) ──

    private static async Task InsertQueryStatsWithPlanAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, string databaseName, string queryHash,
        long deltaExec, long deltaWorker, long deltaElapsed, string queryText, string? planXml, string planHash = "0xPLANHASH")
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name,
     database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
     last_execution_time, creation_time, sample_interval_seconds,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
     delta_rows, delta_logical_writes, delta_physical_reads, delta_spills,
     total_clr_time, plan_generation_num, query_text, query_plan_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue("viewer-plan-e2e");
        command.Parameters.AddWithValue(databaseName);
        command.Parameters.AddWithValue(queryHash);
        command.Parameters.AddWithValue(planHash);
        command.Parameters.AddWithValue("0xSQLHANDLE");
        command.Parameters.AddWithValue("0xPLANHANDLE");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc.AddHours(-1), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(60);
        command.Parameters.AddWithValue(deltaExec);
        command.Parameters.AddWithValue(deltaWorker);
        command.Parameters.AddWithValue(deltaElapsed);
        command.Parameters.AddWithValue(100L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(queryText);
        command.Parameters.AddWithValue((object?)planXml ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertQueryStoreWithPlanAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, string databaseName,
        long queryId, long planId, long execCount, string queryText, string? planText)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name,
     database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, module_name,
     execution_type_desc, first_execution_time, last_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
     avg_physical_io_reads, avg_rowcount, avg_clr_time_us, avg_log_bytes_used, avg_tempdb_space_used,
     avg_num_physical_io_reads, avg_query_max_used_memory, min_dop, max_dop,
     plan_type, plan_forcing_type, is_forced_plan, force_failure_count, compatibility_level, query_plan_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
        $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue("viewer-qs-plan-e2e");
        command.Parameters.AddWithValue(databaseName);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(planId);
        command.Parameters.AddWithValue("0xQSHASH");
        command.Parameters.AddWithValue("0xQSPLANHASH");
        command.Parameters.AddWithValue(queryText);
        command.Parameters.AddWithValue("dbo.usp_Qs");
        command.Parameters.AddWithValue("Regular");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc.AddHours(-1), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(execCount);
        command.Parameters.AddWithValue(2000L);
        command.Parameters.AddWithValue(1000L);
        command.Parameters.AddWithValue(100L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(10L);
        command.Parameters.AddWithValue(50L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(5L);
        command.Parameters.AddWithValue(1024L);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue("Compiled");
        command.Parameters.AddWithValue("None");
        command.Parameters.AddWithValue(false);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(160);
        command.Parameters.AddWithValue((object?)planText ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, string table, int serverId, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {serverId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
