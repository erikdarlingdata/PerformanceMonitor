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
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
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
/// <see cref="PgTargetFactCollector"/> (#3542): the PostgreSQL-target fact collector's SELF-pin census and
/// dialect pins, and the gated end-to-end that is the plumbing lane's exit criterion.
///
/// <para><b>Why a self-pin and not a parity pin (D1).</b> <c>PgFactCollectorTests</c> censuses
/// <see cref="PgFactCollector"/> against Lite's <c>DuckDbFactCollector</c> by name because the two are a
/// method-for-method port. This collector has no Lite twin — Lite monitors no PostgreSQL target — so the
/// census here anchors on nothing but itself, and its value shifts accordingly: not "matches Lite" but
/// "changes are deliberate". A content lane that adds a family must add its method here, in the same PR,
/// and say why.</para>
///
/// <para><b>The exit criterion (gated on <c>DARLING_TEST_PG</c>).</b> A server stamped <c>engine_kind =
/// postgres</c> with a day of <c>pg_database_stats</c> and nothing else: <c>analyze_server</c> answers
/// <c>empty</c> with a coverage block at ~1.0 — not <c>insufficient_data</c> (the span gate measured the
/// wrong table) and not <c>unavailable</c> (no coverage witness stamped the window) — and a sibling with two
/// hours of history is held by the span gate. That is the whole claim of this lane: the pipeline runs for a
/// PostgreSQL target on the right series, with nothing yet to say.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetFactCollectorTests
{
    private const string ServerName = "darling-pg-target-plumbing-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string YoungServerName = "darling-pg-target-plumbing-young";
    private static readonly int YoungServerId = ServerIdHelper.GetDeterministicHashCode(YoungServerName);


    /* ---------------- ungated: census, SQL inventory, dialect ---------------- */



    [Fact]
    public void AllSql_PgDialect_NoDuckDbOnlyConstructs_NoBareNow_PositionalParams()
    {
        foreach (var sql in PgTargetFactCollector.AllSql)
        {
            var upper = sql.ToUpperInvariant();
            Assert.DoesNotContain("QUALIFY", upper, StringComparison.Ordinal);
            Assert.DoesNotContain("NOW(", upper, StringComparison.Ordinal);
            Assert.DoesNotContain("CURRENT_TIMESTAMP", upper, StringComparison.Ordinal);
            Assert.DoesNotContain("READ_PARQUET", upper, StringComparison.Ordinal);
            Assert.DoesNotContain("N'", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
            /* Every read is server-scoped. */
            Assert.Contains("server_id = $1", sql, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The V4 view half of the SQL Server pin drops (PostgreSQL collector tables are view-less); the collector
    /// catalog half stays, plus <c>servers</c> — the one registry table an analysis read may name.
    /// </summary>
    [Fact]
    public void AllSql_EveryFromJoinTarget_ResolvesToACollectorTable_TheRegistry_OrACte()
    {
        var tables = CollectorCatalog.All.Select(s => s.TargetTable).ToHashSet(StringComparer.Ordinal);
        tables.Add("servers");
        /* One admission beyond the collector tables and the registry (#3542, between waves): the xmin-horizon arm
           of the vacuum family (#3537 / #3642's honest denominator) counts SUCCESS captures from collection_log,
           because "how many minutes of the window did the collector actually observe" is a question only the log
           answers. Not a v_ view, not a SQL Server table by another name; nothing else is admitted. */
        tables.Add("collection_log");
        /* #12299: the registry read asks whether an Azure resource id is stored, which only config_monitored_servers holds. Read for that one
           flag and never for display. */
        tables.Add("config_monitored_servers");
        /* #7567: the top-statements read leaves out the service's own statements, which only pg_statement_text can
           name (the marker comment is in the stored text, and pg_statement_stats keeps none). A real store table, read
           only for that anti-join and never for display: the text itself stays the drill-down's. */
        tables.Add("pg_statement_text");

        /* #3691 v2 plumbing: the tables the v2 lanes read are collector tables already — the catalog admits them
           with no edit here — but a lane building on that must not discover otherwise at CI, so each is pinned
           by name with the lane that reads it. A table leaving CollectorCatalog fails here, not in the lane. */
        foreach (var (table, lane) in new[]
        {
            ("pg_io_stats", "lane 11 — I/O latency"),
            ("pg_replication_stats", "lane 12 — replication lag"),
            ("pg_replication_slot_stats", "lane 12 — slot retention / slot xmin"),
            ("pg_table_bloat_stats", "lane 13 — table bloat trend (hourly)"),
            ("pg_index_bloat", "lane 13 — index bloat trend (daily)"),
            ("pg_deadlocks", "lane 16 — deadlock drill-down"),
            ("pg_blocking_edges", "lane 16 — deadlock / blocking drill-down"),
            ("pg_lock_stats", "lane 14 — idle-in-transaction lock holders"),
            ("pg_wait_sampling", "lane 15 / lane 5 residue — the stock sampled wait estimate"),
            /* wave 3 (#3691 between waves): the blocking family's three tables, pinned for lane 17. */
            ("pg_log_events", "lane 17 — the lock_wait event family"),
            ("pg_session_states", "lane 17 — long-running active statements (lane 14 reads it too)"),
            /* v3 (#3691 plumbing): the plan, kernel and buffer-composition families' tables, pinned for lanes 27 / 28 /
               29 / 30. The memory family's host columns ride pg_cpu_utilization's row (V136, lane R5 — no pg_host_memory
               table), pinned here for lane 32. */
            ("pg_plan_capture", "lane 27 — plan_hash flips and captured plan_json (lane 30 reads the Seq Scan nodes)"),
            ("pg_statement_stats", "lane 27 — the per-statement mean-ms step (lane 7's bad actors read it too)"),
            ("pg_column_stats", "lane 27 — top_value_frequency skew behind parameter sensitivity"),
            ("pg_predicate_stats", "lane 30 — predicate evaluation count and selectivity beside the Seq Scan"),
            ("pg_kernel_stats", "lane 28 — pg_stat_kcache user/system CPU time, the self-hosted CPU proxy"),
            ("pg_extension_availability", "lane 28 — whether pg_stat_kcache is installed, READ before the kernel rows are (the first analysis read of the daily availability capture)"),
            ("pg_buffer_usage", "lane 29 — the buffer-composition drill-down on PG_BUFFER_CACHE_PRESSURE"),
            ("pg_cpu_utilization", "lane 32 — the V136 host-memory columns beside the capacity percent (lane 9 reads it too)"),
            /* lane 38 (#3691): the object-growth family's table — R5's V136 catalog row, read for the first time here (the
               plumbing left it unpinned until the first reader arrived). */
            ("pg_database_size_stats", "lane 38 — the hourly per-database size series and its instance total, trended over fourteen days"),
        })
        {
            Assert.True(tables.Contains(table), $"{table} ({lane}) is not a CollectorCatalog target table; the v2 lane that reads it would fail the FROM/JOIN census");
        }

        foreach (var sql in PgTargetFactCollector.AllSql)
        {
            var scanSql = Regex.Replace(sql, @"--[^\n]*", " ");
            scanSql = Regex.Replace(scanSql, @"\bIS\s+(?:NOT\s+)?DISTINCT\s+FROM\b", " ", RegexOptions.IgnoreCase);
            // #12233: a CTE may be declared AS MATERIALIZED or AS NOT MATERIALIZED.
            var ctes = Regex.Matches(scanSql, @"(?:WITH|,)\s*(\w+)\s+AS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\(", RegexOptions.Singleline)
                .Select(m => m.Groups[1].Value)
                .ToHashSet(StringComparer.Ordinal);

            // #12188: skip the LATERAL keyword and a function call after it, which is not a table. The \b stops a cut-short name from matching.
            foreach (Match m in Regex.Matches(scanSql, @"\b(?:FROM|JOIN)\s+(?:LATERAL\s+)?(\w+)\b(?!\s*\()", RegexOptions.IgnoreCase))
            {
                var target = m.Groups[1].Value;
                Assert.True(
                    tables.Contains(target) || ctes.Contains(target),
                    $"FROM/JOIN target '{target}' resolves to no collector table, the registry, or a CTE in:\n{sql}");
            }

            /* No v_ view: the SQL Server analysis reads go through Lite's passthrough views; PostgreSQL tables
               have none, and a v_ reference here would be a SQL Server table by another name. */
            Assert.DoesNotMatch(new Regex(@"\bFROM\s+v_"), scanSql);
        }
    }

    /* ---------------- the coverage witness ---------------- */




    /* ---------------- gated: the exit criterion ---------------- */

    [Fact]
    public async Task APostgresTargetWithADayOfHistory_ReturnsEmptyWithFullCoverage_AndAYoungOneIsHeldByTheSpanGate()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the PostgreSQL-target plumbing e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);
            await RegisterServerAsync(connection, YoungServerId, YoungServerName, "aurora-postgres", 17, ct);

            /* Whole-minute bounds so the PG microsecond comparisons are exact; the window ends a minute
               ago so "now" inside the tool is safely past every planted row. */
            var windowEnd = TruncateToMinutes(DateTime.UtcNow).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);

            /* 25 hours of history: one old row carries the span, one row a minute covers the window. */
            await PlantDatabaseStatsAsync(connection, ServerId, ServerName, windowEnd.AddHours(-25), ct);
            for (var minute = 0; minute <= 4 * 60 + 1; minute++)
                await PlantDatabaseStatsAsync(connection, ServerId, ServerName, windowStart.AddMinutes(minute - 1), ct);

            /* Two hours for the young sibling: under the gate on the RIGHT series. */
            for (var minute = 0; minute <= 120; minute++)
                await PlantDatabaseStatsAsync(connection, YoungServerId, YoungServerName, windowEnd.AddMinutes(-minute), ct);

            /* ── the collector alone: full coverage from the pg_database_stats series, one metadata fact. */
            var collector = new PgTargetFactCollector(postgres);
            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await collector.CollectFactsAsync(context);

            var coverage = context.Coverage!;
            Assert.False(coverage.IsPartial);
            Assert.Equal(1.0, coverage.Fraction, precision: 6);
            Assert.Equal(14_400_000, coverage.ObservedMs, precision: 3);
            Assert.Equal(241, coverage.SampleCount);

            /* Two facts, deliberately, since lane 32 (#3691 §4b): the registry fact, and the memory family's honesty arm —
               a STOCK target has no host-memory source by architecture (the only pg_cpu_utilization writer is gated to
               Aurora), so PG_HOST_MEMORY_PRESSURE is emitted unavailable with reason_no_host_memory_source, base 0,
               rooting nothing. Every other family is still silent on this fixture: no snapshot, flat counters, no rows. */
            Assert.Equal(2, facts.Count);
            var major = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ServerMajorVersion);
            Assert.Equal(PgTargetSources.ConfigSource, major.Source);
            Assert.Equal(18, major.Value);
            Assert.Equal(0, major.Metadata["is_aurora"]);
            var hostMemory = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostMemoryPressure);
            Assert.Equal(1, hostMemory.Metadata["unavailable"]);
            Assert.Equal(1, hostMemory.Metadata[PgTargetScorer.HostMemoryReasonNoSourceKey]);

            /* ── the service routes to the PostgreSQL set off the registry, for both PostgreSQL tokens. */
            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var (engine, kind) = await service.ResolveEngineAsync(ServerId, ct);
            Assert.Equal("postgres", kind);
            Assert.IsType<PgTargetFactCollector>(engine.Collector);
            Assert.Equal(DarlingAnalysisService.PgTargetDataSpanSql, engine.DataSpanSql);
            var (youngEngine, youngKind) = await service.ResolveEngineAsync(YoungServerId, ct);
            Assert.Equal("aurora-postgres", youngKind);
            Assert.Same(engine, youngEngine);

            /* ── THE EXIT CRITERION: the real analyze_server tool. */
            var analysis = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName, 4);
            using (var doc = JsonDocument.Parse(analysis))
            {
                var root = doc.RootElement;
                Assert.Equal("empty", root.GetProperty("status").GetString());
                /* The all-clear envelope carries its structured payload under hints (McpHelpers.Status). */
                var hints = root.GetProperty("hints");
                var cov = hints.GetProperty("coverage");
                Assert.False(cov.GetProperty("partial").GetBoolean());
                Assert.InRange(cov.GetProperty("observed_fraction").GetDouble(), 0.98, 1.0);
                Assert.True(hints.GetProperty("persisted").GetBoolean());
            }

            /* The facts read shows the one pg_config fact under its source, and the source filter accepts it; total_facts
               is the unfiltered count — that fact plus the memory family's stock honesty arm (PG_HOST_MEMORY_PRESSURE
               unavailable, lane 32 — the collector pin above). */
            var factsJson = await DarlingMcpTools.GetAnalysisFacts(service, postgres, ServerName, 4, PgTargetSources.ConfigSource);
            using (var doc = JsonDocument.Parse(factsJson))
            {
                var root = doc.RootElement;
                Assert.Equal(2, root.GetProperty("total_facts").GetInt32());
                Assert.False(root.GetProperty("coverage").GetProperty("partial").GetBoolean());
                var fact = Assert.Single(root.GetProperty("facts").EnumerateArray());
                Assert.Equal(PgTargetFactKeys.ServerMajorVersion, fact.GetProperty("key").GetString());
                Assert.Equal(PgTargetSources.ConfigSource, fact.GetProperty("source").GetString());
            }

            /* ── the span gate, on the PostgreSQL series: two hours is not a day. */
            var young = await DarlingMcpTools.AnalyzeServer(service, postgres, YoungServerName, 4);
            using (var doc = JsonDocument.Parse(young))
            {
                var root = doc.RootElement;
                Assert.Equal("insufficient_data", root.GetProperty("status").GetString());
                var message = root.GetProperty("message").GetString()!;
                Assert.Contains("have 2.0 hours", message, StringComparison.Ordinal);
                /* Stamped: the NULL-kind caveat is not owed. */
                Assert.DoesNotContain("engine stamp", message, StringComparison.Ordinal);
            }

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

    internal static async Task RegisterServerAsync(
        NpgsqlConnection connection, int serverId, string serverName, string? engineKind, int? postgresMajor, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, $3, $4, $5, $5)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, engine_kind = EXCLUDED.engine_kind, postgres_major_version = EXCLUDED.postgres_major_version;", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)engineKind ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = postgresMajor.HasValue ? postgresMajor.Value : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One <c>pg_database_stats</c> row as the collector writes it: one database, flat counters — the
    /// plumbing pass reads only the collection SERIES (span and coverage), never the values.</summary>
    internal static async Task PlantDatabaseStatsAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime at, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
VALUES ($1, $2, $3, $4, 'appdb', 1000, 10, 100, 9000, 0, 0, 0, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ServerId}, {YoungServerId}); " +
            $"DELETE FROM analysis_findings WHERE server_id IN ({ServerId}, {YoungServerId}); " +
            $"DELETE FROM analysis_muted WHERE server_id IN ({ServerId}, {YoungServerId}); " +
            $"DELETE FROM servers WHERE server_id IN ({ServerId}, {YoungServerId});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

}
