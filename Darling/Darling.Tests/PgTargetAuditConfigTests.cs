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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Lane 44 of #3691 (line 70, Erik's ruling 2026-09-22) — <c>audit_config</c> answers a PostgreSQL target with
/// the target's own settings, executed end to end against a planted <c>pg_server_config</c> snapshot.
///
/// <para><b>What this file proves that a source pin cannot.</b> The projection is a payload SHAPE promise made in
/// the tool's description: one row per <c>CONFIG_PG_*</c> fact, <c>setting</c> naming the <c>pg_settings</c> row an
/// operator would go set, <c>current_value</c> a STRING carrying its unit, <c>engine</c> where <c>edition</c> sits
/// on the SQL Server arm, and <c>suggested_value</c> null unless a value can be sized. Every one of those is a property of the
/// serialized JSON — a shape that compiles and string-pins perfectly while emitting <c>"current_value": 4</c> or
/// a <c>suggested_value</c> no stored fact supports. So the pass runs, the tool runs, and the JSON is read.
/// <see cref="PgTargetMcpSurfaceTests.AuditConfig_ProjectsConfigPgFacts_ForAPostgresTarget"/> holds the arm's
/// structure; this holds what a caller receives.</para>
///
/// <para><b>Two arms, because rider 1 is an engine difference.</b> The stock target's rows are graded by the pass
/// (the two knobs at their shipped defaults are <c>review</c> at 0.4; the tuned convention checks are <c>ok</c>),
/// and on Aurora <c>checkpoint_timeout</c> and <c>max_wal_size</c> become <c>not_applicable</c> — counted on their
/// own summary line, EXCLUDED from <c>settings_checked</c>, and carrying the sentence that says the storage layer
/// owns checkpointing. A knob the engine does not consult is not a finding and was not checked; folding it into
/// either count would make the audit overstate both what it looked at and what it found.</para>
///
/// <para><b>Absences asserted as absences.</b> <c>threshold_lineage</c> is <c>null</c> on every config row — not
/// 0 — because the config family's bars are PostgreSQL's own shipped defaults and there is no chosen number to
/// disclose (<c>PgTargetScorer.Config</c> states this in its class summary); <c>object_name</c> is OMITTED on a
/// server-level row rather than null, so a reader of a <c>shared_buffers</c> row is never invited to wonder which
/// table it meant; and <c>total_physical_memory_mb</c> is <c>null</c> on a stock target because nothing reports
/// the host's RAM there. Asserting <c>0</c> or <c>null</c>-as-present in any of those places would pin the exact
/// lie each one exists to avoid.</para>
///
/// <para>Gated on <c>DARLING_TEST_PG</c> like every live class here, serialized on the shared store, and cleaned
/// up through <see cref="LiveStoreCleanup"/> on its own connection.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetAuditConfigTests
{
    private const string StockServerName = "darling-pg-audit-config-stock";
    private static readonly int StockServerId = ServerIdHelper.GetDeterministicHashCode(StockServerName);
    private const string AuroraServerName = "darling-pg-audit-config-aurora";
    private static readonly int AuroraServerId = ServerIdHelper.GetDeterministicHashCode(AuroraServerName);
    private const string NoFactsServerName = "darling-pg-audit-config-nofacts";
    private static readonly int NoFactsServerId = ServerIdHelper.GetDeterministicHashCode(NoFactsServerName);
    private const string SizingServerName = "darling-pg-audit-config-sizing";
    private static readonly int SizingServerId = ServerIdHelper.GetDeterministicHashCode(SizingServerName);

    /// <summary>
    /// The stock arm: <c>engine</c> present and <c>edition</c> absent, one row per planted <c>CONFIG_PG_*</c> fact
    /// with its setting name and a unit-carrying string value, statuses off the pass's severities, and a
    /// <c>suggested_value</c> only once the host's memory is stored.
    /// </summary>
    [Fact]
    public async Task APostgresTarget_ProjectsItsConfigPgFacts_WithUnitsAndSuggestions()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the audit_config projection e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, StockServerId, StockServerName, MonitoredEngineKind.Postgres, 18, ct);

            var windowEnd = TruncateToMinutes(DateTime.UtcNow).AddMinutes(-1);
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, StockServerId, StockServerName, windowEnd.AddMinutes(-30), ct);
            await PgTargetKnobsTests.PlantConfigSnapshotAsync(connection, StockServerId, StockServerName, windowEnd.AddMinutes(-30), ct);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var json = await DarlingMcpTools.AuditConfig(service, postgres, StockServerName);

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            /* The engine token stands where the SQL Server arm's edition does — and edition is not merely empty
               here, it is absent: a PostgreSQL payload carrying "edition": null would be the same false
               edition-awareness #3653 removed from the description. */
            Assert.Equal(StockServerName, root.GetProperty("server").GetString());
            Assert.Equal(MonitoredEngineKind.Postgres, root.GetProperty("engine").GetString());
            Assert.False(root.TryGetProperty("edition", out _));

            /* Nothing measured the host's RAM on a stock target: null, never 0. */
            Assert.Equal(JsonValueKind.Null, root.GetProperty("total_physical_memory_mb").ValueKind);

            var rows = root.GetProperty("recommendations").EnumerateArray().ToList();
            Assert.NotEmpty(rows);

            /* Every row: a setting name that is not the fact key, a STRING current_value, a status from the
               vocabulary, a recommendation with both halves of the advice, a null suggested_value (no host memory), and
               threshold_lineage null rather than 0 (the config family stamps no lineage — the bar is
               PostgreSQL's own default). */
            foreach (var row in rows)
            {
                var factKey = row.GetProperty("fact_key").GetString()!;
                Assert.StartsWith(PgTargetFactKeys.ConfigPrefix, factKey, StringComparison.Ordinal);
                Assert.Equal(PgTargetFactKeys.ConfigPgSettingName(factKey), row.GetProperty("setting").GetString());
                Assert.Equal(JsonValueKind.String, row.GetProperty("current_value").ValueKind);
                Assert.Contains(row.GetProperty("status").GetString(), new[] { "ok", "review", "warning", "not_applicable" });
                Assert.False(string.IsNullOrWhiteSpace(row.GetProperty("recommendation").GetString()));
                Assert.Equal(JsonValueKind.Null, row.GetProperty("suggested_value").ValueKind);
                Assert.Equal(JsonValueKind.Null, row.GetProperty("threshold_lineage").ValueKind);
            }

            JsonElement Row(string key) => rows.Single(r => r.GetProperty("fact_key").GetString() == key);

            /* The two knobs at their shipped defaults: the advisory band (0.4) spells `review`, and each value
               reads as an operator set it — 128 MB, 1 GB — not as the raw megabyte double. */
            var sharedBuffers = Row(PgTargetFactKeys.ConfigSharedBuffers);
            Assert.Equal("shared_buffers", sharedBuffers.GetProperty("setting").GetString());
            Assert.Equal("128 MB", sharedBuffers.GetProperty("current_value").GetString());
            Assert.Equal("review", sharedBuffers.GetProperty("status").GetString());
            Assert.Contains("the initdb default", sharedBuffers.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);
            /* object_name is OMITTED on a server-level setting, not null. */
            Assert.False(sharedBuffers.TryGetProperty("object_name", out _));

            var maxWal = Row(PgTargetFactKeys.ConfigMaxWalSize);
            Assert.Equal("1 GB", maxWal.GetProperty("current_value").GetString());
            Assert.Equal("review", maxWal.GetProperty("status").GetString());

            /* The convention checks the snapshot planted TUNED score 0 and read `ok` — and their units are the
               three shapes the formatter distinguishes: megabytes, a bare ratio, and a boolean word. */
            var effectiveCache = Row(PgTargetFactKeys.ConfigEffectiveCacheSize);
            Assert.Equal("8 GB", effectiveCache.GetProperty("current_value").GetString());
            Assert.Equal("ok", effectiveCache.GetProperty("status").GetString());

            var randomPageCost = Row(PgTargetFactKeys.ConfigRandomPageCost);
            Assert.Equal("random_page_cost", randomPageCost.GetProperty("setting").GetString());
            Assert.Equal("1.1", randomPageCost.GetProperty("current_value").GetString());
            Assert.Equal("ok", randomPageCost.GetProperty("status").GetString());

            var trackIoTiming = Row(PgTargetFactKeys.ConfigTrackIoTiming);
            Assert.Equal("on", trackIoTiming.GetProperty("current_value").GetString());
            Assert.Equal("ok", trackIoTiming.GetProperty("status").GetString());

            /* checkpoint_timeout is base-0 context on a stock target: reported, ok, in seconds-as-set. */
            var checkpointTimeout = Row(PgTargetFactKeys.ConfigCheckpointTimeout);
            Assert.Equal("checkpoint_timeout", checkpointTimeout.GetProperty("setting").GetString());
            Assert.Equal("5 min", checkpointTimeout.GetProperty("current_value").GetString());
            Assert.Equal("ok", checkpointTimeout.GetProperty("status").GetString());

            /* wal_compression off is the shipped value and the boolean's other word. */
            Assert.Equal("off", Row(PgTargetFactKeys.ConfigWalCompression).GetProperty("current_value").GetString());

            /* The summary counts what the rows say, and nothing is not_applicable on a stock target. */
            var summary = root.GetProperty("summary");
            Assert.Equal(rows.Count, summary.GetProperty("settings_checked").GetInt32());
            Assert.Equal(rows.Count(r => r.GetProperty("status").GetString() == "warning"), summary.GetProperty("warnings").GetInt32());
            Assert.Equal(rows.Count(r => r.GetProperty("status").GetString() == "review"), summary.GetProperty("needs_review").GetInt32());
            Assert.Equal(0, summary.GetProperty("not_applicable").GetInt32());
            Assert.True(summary.GetProperty("needs_review").GetInt32() >= 2, "both shipped-default knobs are advisory rows on this snapshot");

            /* With host memory, a severity 0 row outside its range reads review and carries the value. */
            await using (var host = new NpgsqlCommand(
                "INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, memory_total_bytes, memory_free_bytes, memory_cache_bytes) VALUES ($1, $2, $3, $4, $5, $5 / 4, $5 / 4)", connection))
            {
                host.Parameters.AddWithValue(CollectionIdGenerator.Next());
                host.Parameters.AddWithValue(DarlingMcpTestData.Naive(windowEnd.AddMinutes(-30)));
                host.Parameters.AddWithValue(StockServerId);
                host.Parameters.AddWithValue(StockServerName);
                host.Parameters.AddWithValue(64L * 1024 * 1024 * 1024);
                await host.ExecuteNonQueryAsync(ct);
            }

            using var sized = JsonDocument.Parse(await DarlingMcpTools.AuditConfig(service, postgres, StockServerName));
            var cacheRow = sized.RootElement.GetProperty("recommendations").EnumerateArray()
                .Single(r => r.GetProperty("fact_key").GetString() == PgTargetFactKeys.ConfigEffectiveCacheSize);
            Assert.Equal("review", cacheRow.GetProperty("status").GetString());
            Assert.Equal("48 GB", cacheRow.GetProperty("suggested_value").GetString());
            Assert.Contains("75 percent", cacheRow.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// Rider 1 of Erik's ruling: on <c>aurora-postgres</c> the two checkpointing knobs read
    /// <c>not_applicable</c> — counted on their own line, out of <c>settings_checked</c>, and each carrying the
    /// sentence that says who actually owns checkpointing there. The same snapshot, the same tool, one column
    /// of the registry different.
    /// </summary>
    [Fact]
    public async Task AnAuroraTarget_RendersTheCheckpointingKnobsNotApplicable_AndExcludesThemFromTheCheckedCount()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the audit_config Aurora e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, AuroraServerId, AuroraServerName, MonitoredEngineKind.AuroraPostgres, 17, ct);

            var windowEnd = TruncateToMinutes(DateTime.UtcNow).AddMinutes(-1);
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, AuroraServerId, AuroraServerName, windowEnd.AddMinutes(-30), ct);
            await PgTargetKnobsTests.PlantConfigSnapshotAsync(connection, AuroraServerId, AuroraServerName, windowEnd.AddMinutes(-30), ct);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var json = await DarlingMcpTools.AuditConfig(service, postgres, AuroraServerName);

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            Assert.Equal(MonitoredEngineKind.AuroraPostgres, root.GetProperty("engine").GetString());

            var rows = root.GetProperty("recommendations").EnumerateArray().ToList();
            JsonElement Row(string key) => rows.Single(r => r.GetProperty("fact_key").GetString() == key);

            /* The knob the collector stamps (lane 15 / #3728 §A4) and the context fact the ENGINE makes moot:
               both not_applicable, both still REPORTING the parameter group's value, because what Aurora holds
               for a knob it ignores is a fact about the parameter group and worth seeing. */
            var maxWal = Row(PgTargetFactKeys.ConfigMaxWalSize);
            Assert.Equal("not_applicable", maxWal.GetProperty("status").GetString());
            Assert.Equal("1 GB", maxWal.GetProperty("current_value").GetString());
            /* Lane 15's own composed sentence, verbatim from PgTargetAdvice.Write's Aurora arm — the headline
               says it is not a finding HERE and the remediation redirects to where Aurora does report write
               pressure. Asserted as the composed pair this tool renders (headline + " " + remediation), which
               is what a caller reads. */
            Assert.Contains("not a finding on Aurora, where the engine does not consult it",
                maxWal.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);
            Assert.Contains("Read write pressure where Aurora reports it",
                maxWal.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);

            var checkpointTimeout = Row(PgTargetFactKeys.ConfigCheckpointTimeout);
            Assert.Equal("not_applicable", checkpointTimeout.GetProperty("status").GetString());
            Assert.Equal("5 min", checkpointTimeout.GetProperty("current_value").GetString());
            Assert.Contains("Not applicable on Aurora PostgreSQL", checkpointTimeout.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);

            /* shared_buffers (#8322): the parameter group's formula or the Serverless capacity sizes it, so the row reads
               not_applicable, still reporting the parameter group's value, with a sentence that names
               the parameter group and not initdb. */
            var sharedBuffers = Row(PgTargetFactKeys.ConfigSharedBuffers);
            Assert.Equal("not_applicable", sharedBuffers.GetProperty("status").GetString());
            Assert.Equal("128 MB", sharedBuffers.GetProperty("current_value").GetString());
            Assert.Contains("unless the parameter group holds a fixed value", sharedBuffers.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);
            Assert.DoesNotContain("initdb", sharedBuffers.GetProperty("recommendation").GetString()!, StringComparison.Ordinal);

            /* Counted apart, and out of the checked count: three knobs the service owns were not checked. */
            var summary = root.GetProperty("summary");
            Assert.Equal(3, summary.GetProperty("not_applicable").GetInt32());
            Assert.Equal(rows.Count - 3, summary.GetProperty("settings_checked").GetInt32());
            Assert.Equal(0, rows.Count(r => r.GetProperty("status").GetString() == "not_applicable") - 3);

            /* And neither is a finding: the Aurora rows are reported, never warned. */
            Assert.DoesNotContain(new[] { maxWal, checkpointTimeout }, r => r.GetProperty("status").GetString() == "warning");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #10204: a PostgreSQL target whose pass holds no config facts answers a word from the status vocabulary, never a private
    /// one (it used to answer <c>no_config_data</c>). With no snapshot and no logged skip it is <c>unavailable</c>, so it is not read as
    /// an all-clear. When the pg_server_config collector's newest run recorded a named skip, that skip is the answer, as
    /// it is for every other read: <c>precondition</c>.
    /// </summary>
    [Fact]
    public async Task APostgresTarget_WithNoConfigFacts_AnswersUnavailable_AndPreconditionOnANamedSkip()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the audit_config no-facts e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, NoFactsServerId, NoFactsServerName, MonitoredEngineKind.Postgres, 18, ct);

            var windowEnd = TruncateToMinutes(DateTime.UtcNow).AddMinutes(-1);
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, NoFactsServerId, NoFactsServerName, windowEnd.AddMinutes(-30), ct);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();

            var noSkip = await DarlingMcpTools.AuditConfig(service, postgres, NoFactsServerName);
            Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(noSkip));

            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1,$2,$3,'pg_server_config',$4,0,'PERMISSIONS',$5,0,0,0)",
                CollectionIdGenerator.Next(), NoFactsServerId, NoFactsServerName,
                DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-1)),
                "permission denied for function pg_show_all_settings (pg_server_config)");

            var skipped = await DarlingMcpTools.AuditConfig(service, postgres, NoFactsServerName);
            Assert.Equal("precondition", DarlingMcpTestData.StatusOf(skipped));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>The settings sized from the measured workload get their value through the tool. With no
    /// <c>pg_database_stats</c> samples nothing was observed, and the setting rows still come back.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WorkloadSizedSettings_NeedObservedTime_AndTheRowsNeverDo(bool observed)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the audit_config sizing e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, SizingServerId, SizingServerName, MonitoredEngineKind.Postgres, 18, ct);

            var first = TruncateToMinutes(DateTime.UtcNow).AddMinutes(-50);
            await PgTargetKnobsTests.PlantConfigSnapshotAsync(connection, SizingServerId, SizingServerName, first, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, memory_total_bytes, memory_free_bytes, memory_cache_bytes) VALUES ($1, $2, $3, $4, $5, $5 / 4, $5 / 4)",
                CollectionIdGenerator.Next(), first, SizingServerId, SizingServerName, 64L * 1024 * 1024 * 1024);

            /* 4 MB of WAL a second, 80 percent of it full-page images, and 9 of 10 checkpoints requested. */
            const long walBytesPerStep = 4L * 1024 * 1024 * 1200;
            for (var step = 0; step < 3; step++)
            {
                var at = first.AddMinutes(step * 20);
                if (observed)
                    await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, SizingServerId, SizingServerName, at, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, wal_records, wal_fpi, wal_bytes) VALUES ($1, $2, $3, $4, $5, $6, $5 + $6, $7, $7, $8)",
                    CollectionIdGenerator.Next(), at, SizingServerId, SizingServerName,
                    (long)step, step * 9L, step * (walBytesPerStep / 8192 * 8 / 10), (decimal)(step * walBytesPerStep));
            }

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            using var doc = JsonDocument.Parse(await DarlingMcpTools.AuditConfig(service, postgres, SizingServerName));
            var rows = doc.RootElement.GetProperty("recommendations").EnumerateArray().ToList();
            string? Suggested(string key) =>
                rows.Single(r => r.GetProperty("fact_key").GetString() == key).GetProperty("suggested_value").GetString();

            Assert.Equal(observed ? "3 GB" : null, Suggested(PgTargetFactKeys.ConfigMaxWalSize));
            Assert.Equal(observed ? "lz4" : null, Suggested(PgTargetFactKeys.ConfigWalCompression));
            Assert.Equal("48 GB", Suggested(PgTargetFactKeys.ConfigEffectiveCacheSize));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Azure Monitor never gives memory in bytes, so an Azure server is not told to set up a metrics read. No resource id is stored here.</summary>
    [Fact]
    public async Task AnAzureTarget_IsToldNoValueCanBeSized_NotToSetUpAMetricsRead()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the audit_config Azure e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, SizingServerId, SizingServerName, MonitoredEngineKind.AzurePostgres, 16, ct);
            await PgTargetKnobsTests.PlantConfigSnapshotAsync(connection, SizingServerId, SizingServerName, TruncateToMinutes(DateTime.UtcNow).AddMinutes(-30), ct);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            using var doc = JsonDocument.Parse(await DarlingMcpTools.AuditConfig(service, postgres, SizingServerName));
            var row = doc.RootElement.GetProperty("recommendations").EnumerateArray()
                .Single(r => r.GetProperty("fact_key").GetString() == PgTargetFactKeys.ConfigSharedBuffers);
            var text = row.GetProperty("recommendation").GetString()!;

            Assert.Equal(JsonValueKind.Null, row.GetProperty("suggested_value").ValueKind);
            Assert.Contains("Azure Monitor", text, StringComparison.Ordinal);
            Assert.DoesNotContain("metrics read", text, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static DateTime TruncateToMinutes(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id IN ({StockServerId}, {AuroraServerId}, {NoFactsServerId}, {SizingServerId}); " +
            $"DELETE FROM pg_server_config WHERE server_id IN ({StockServerId}, {AuroraServerId}, {NoFactsServerId}, {SizingServerId}); " +
            $"DELETE FROM pg_host_stats WHERE server_id IN ({StockServerId}, {SizingServerId}); " +
            $"DELETE FROM pg_write_stats WHERE server_id = {SizingServerId}; " +
            $"DELETE FROM collection_log WHERE server_id IN ({NoFactsServerId}); " +
            $"DELETE FROM analysis_findings WHERE server_id IN ({StockServerId}, {AuroraServerId}, {NoFactsServerId}, {SizingServerId}); " +
            $"DELETE FROM analysis_muted WHERE server_id IN ({StockServerId}, {AuroraServerId}, {NoFactsServerId}, {SizingServerId}); " +
            $"DELETE FROM servers WHERE server_id IN ({StockServerId}, {AuroraServerId}, {NoFactsServerId}, {SizingServerId});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
