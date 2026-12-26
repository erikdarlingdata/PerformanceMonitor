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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12277 part C review: the Viewer's note over the candidate list says what each source state means, never the all-clear for a source that did not read clean.</summary>
public sealed class ViewerPgIndexCandidateNoteTests
{
    private static PgIndexCandidateComposition.SourceResult S(string name, string state, string? reason = null) => new(name, state, reason, 0);

    [Theory]
    [InlineData("not_collected", "is not collected on this server")]
    [InlineData("precondition", "is waiting on a setup step on the monitored server")]
    [InlineData("unavailable", "gave no answer for this range")]
    public void AnEmptyList_WhenASourceDidNotReadClean_GivesThatStatesWords_NotTheAllClear(string state, string words)
    {
        var note = PgIndexCandidateNote.Compose(
            [S(PgIndexCandidates.SourceQualstats, state, "the reason"), S(PgIndexCandidates.SourceForeignKey, state)], 0, 0, []);

        Assert.Contains(words, note, StringComparison.Ordinal);
        Assert.Contains("the reason", note, StringComparison.Ordinal);
        Assert.Equal(2, note.Split("not an all-clear").Length); // said once, however many sources were not read
        Assert.DoesNotContain("no sampled predicate and no foreign key without an index", note, StringComparison.Ordinal);
    }

    [Fact]
    public void AnEmptyList_WhenEverySourceReadClean_IsTheTrueNegative()
    {
        var note = PgIndexCandidateNote.Compose(
            [S(PgIndexCandidates.SourceQualstats, "empty"), S(PgIndexCandidates.SourceForeignKey, "empty")], 0, 0, []);

        Assert.StartsWith("No index candidate in this window: every source that can run", note, StringComparison.Ordinal);
        Assert.DoesNotContain("not an all-clear", note, StringComparison.Ordinal);
    }

    [Fact]
    public void ASourceThatCannotRun_BesideAnEmptyOne_StillGivesTheTrueNegative_AsTheToolDoes()
    {
        var sources = new List<PgIndexCandidateComposition.SourceResult>
        {
            S(PgIndexCandidates.SourceQualstats, "not_collected"), S(PgIndexCandidates.SourceForeignKey, "empty"),
        };

        Assert.Equal("empty", PgIndexCandidateComposition.TopStatus(sources, 0));
        Assert.StartsWith("No index candidate in this window: every source that can run", PgIndexCandidateNote.Compose(sources, 0, 0, []), StringComparison.Ordinal);
    }

    [Fact]
    public void SixtyCandidates_ListedFifty_SayTheTopFiftyOfSixty()
    {
        var note = PgIndexCandidateNote.Compose([S(PgIndexCandidates.SourceQualstats, "used")], 60, 50, []);

        Assert.Contains("top 50 of 60", note);
    }

    [Fact]
    public void OneCandidate_IsSingular()
    {
        var note = PgIndexCandidateNote.Compose([S(PgIndexCandidates.SourceQualstats, "used")], 1, 50, []);

        Assert.Contains("1 ranked candidate ", note, StringComparison.Ordinal);
    }

    [Fact]
    public void FortyCandidates_ListedAll_SayTheCount_AndAnUnreadSourceIsNamedBesideThem()
    {
        var note = PgIndexCandidateNote.Compose(
            [S(PgIndexCandidates.SourceQualstats, "used"), S(PgIndexCandidates.SourceForeignKey, "precondition", "a setup step")], 40, 40, ["A note."]);

        Assert.StartsWith("40 ranked candidates", note, StringComparison.Ordinal);
        Assert.Contains("Foreign keys without an index is waiting on a setup step", note, StringComparison.Ordinal);
        Assert.EndsWith("A note.", note, StringComparison.Ordinal);

        var unread = PgIndexCandidateNote.Compose([S(PgIndexCandidates.SourceQualstats, "used"), S(PgIndexCandidates.SourceForeignKey, "unavailable")], 40, 40, []);
        Assert.EndsWith("This is not an all-clear.", unread, StringComparison.Ordinal);
    }

    [Fact]
    public void TheViewerWait_OutlastsTheBatchWorstCase_AndEndsBeforeTheCommandLease()
    {
        /* 15 s sign-in + the 120 s budget + 20 s candidate reset + 120 s final reset = 275 s from the claim (HypotheticalIndexBatch.TimeBudgetSeconds). */
        Assert.True(PgIndexCandidateSelection.CommandTimeout > TimeSpan.FromSeconds(15 + 120 + 20 + 120));
        Assert.True(PgIndexCandidateSelection.CommandTimeout < DarlingCommandExecutor.StaleCommandTimeout);
    }
}

/// <summary>#12277 part C review: the Viewer's answer for a source with no rows reads the same stored facts the service does, on a live store.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class ViewerPgIndexSourceMissLiveTests
{
    private const int ServerId = 912336;
    private const string ServerName = "idxcand-viewer-srv";

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Source)> OpenAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the Viewer index candidate live tests.");
        var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
        return (scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    private static Task<PgIndexCandidateComposition.SourceResult> MissAsync(NpgsqlDataSource source, DateTime now, CancellationToken ct) =>
        ViewerDataService.PgIndexSourceMissAsync(
            source, ServerId, ServerName, PgIndexCandidates.SourceForeignKey, PgIndexCandidateComposition.ForeignKeyCollector, now.AddHours(-48), now, ct);

    [Fact]
    public async Task ASourceWithNoRows_IsUnavailable_WithoutACleanRun_AndEmpty_WithOne_AndNeverUsed()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

        var neverRan = await MissAsync(source, now, ct);
        Assert.Equal("unavailable", neverRan.State);
        Assert.Equal("Nothing was collected for it in this window. Check Collection Health.", neverRan.Reason);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1, $2, $3, 'pg_index_gaps', $4, 12, 'SUCCESS', 0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddHours(-2)));

        var ran = await MissAsync(source, now, ct);
        Assert.Equal("empty", ran.State);
        Assert.Contains("completed a clean run", ran.Reason, StringComparison.Ordinal);
    }

    /// <summary>#13286: a run that skips a database without the extension logs a note, so it is not a clean run although it stored rows.</summary>
    [Fact]
    public async Task StoredPredicatesThatNameNoCandidate_WithoutACleanRun_AreNoAllClear_AndNotMissing()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
              VALUES ($1, $2, $3, 'pg_predicate_stats', $4, 12, 'SUCCESS', 1, '1 of 2 databases failed')",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddHours(-2)));
        Task<PgIndexCandidateComposition.SourceResult> Miss() => ViewerDataService.PgIndexSourceMissAsync(
            source, ServerId, ServerName, PgIndexCandidates.SourceQualstats, PgIndexCandidateComposition.QualstatsCollector, now.AddHours(-48), now, ct);
        Assert.NotEqual(PgIndexCandidateComposition.NoStoredPredicateNamesOne, (await Miss()).Reason);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_predicate_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, operator, query_id,
     sample_count, rows_evaluated, rows_filtered, worst_estimate_error_ratio, sample_rate)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 'status', '=', 7, 120, 1000, 0, 1.5, 0.01)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddHours(-2)), ServerId, ServerName);
        var miss = await Miss();
        Assert.Equal("unavailable", miss.State);
        Assert.Equal(PgIndexCandidateComposition.NoStoredPredicateNamesOne, miss.Reason);
    }

    /// <summary>#12963: a run that stored rows proves nothing once those rows are purged. A run that stored none still does.</summary>
    [Theory]
    [InlineData(5, "unavailable")]
    [InlineData(0, "empty")]
    public async Task ACleanRun_InAWindowOlderThanTheKeptRows_IsUnavailable_OnlyWhenItStoredRows(int rowsCollected, string state)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;
        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddDays(-45);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(end.AddDays(-55)));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1, $2, $3, 'pg_index_gaps', $4, 12, 'SUCCESS', $5)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end.AddHours(-2)), rowsCollected);

        Assert.Equal(state, (await MissAsync(source, end, ct)).State);
    }

    [Fact]
    public async Task ASourceOnAServerThatDoesNotCollectIt_IsNotCollected_NotEmpty()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* A SQL Server target holds no pg_index_gaps, however clean its log reads. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'sqlserver' WHERE server_id = $1", ServerId);

        var miss = await MissAsync(source, now, ct);

        Assert.Equal("not_collected", miss.State);
    }

    /// <summary>#12336: an Aurora target whose census shows pg_qualstats absent is an engine limit in the Viewer, in the service's words, however clean the collector's log reads.</summary>
    [Fact]
    public async Task AnAuroraTargetWithoutPgQualstats_IsNotCollected_InTheServicesWords_NotEmpty()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = source;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1, $2, $3, 'pg_predicate_stats', $4, 12, 'SUCCESS', 0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddHours(-2)));
        Task<PgIndexCandidateComposition.SourceResult> Miss() => ViewerDataService.PgIndexSourceMissAsync(
            source, ServerId, ServerName, PgIndexCandidates.SourceQualstats, PgIndexCandidateComposition.QualstatsCollector, now.AddHours(-48), now, ct);

        /* #12551: Aurora never offers pg_qualstats, so the engine kind answers with no census row. */
        var viewer = await Miss();
        var envelope = await DarlingEngineCapability.NotCollectedStatusAsync(source, ServerId, ServerName, PgIndexCandidateComposition.QualstatsCollector, ct);
        Assert.NotNull(envelope);
        using var document = System.Text.Json.JsonDocument.Parse(envelope!);
        Assert.Equal("not_collected", document.RootElement.GetProperty("status").GetString());
        Assert.Equal("not_collected", viewer.State);
        Assert.Equal(document.RootElement.GetProperty("message").GetString(), viewer.Reason);
    }
}
