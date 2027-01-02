/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. The three get_alert_history facts read the whole fleet, so a shared store hands them other classes'
   alerts and servers (#10363). */

/// <summary>
/// #7194: get_analysis_findings and get_analysis_facts ask "was this window collected at all" of the engine's own
/// series, as the analysis pass does: <c>pg_database_stats</c> on a PostgreSQL target, <c>wait_stats</c> on a SQL Server
/// one. Before, both always asked <c>wait_stats</c>, so a quiet PostgreSQL window answered "window_truncated true" and
/// "collection of wait_stats may have stopped" about a table that engine never writes. #7309: get_alert_history probes the
/// whole fleet's floor over both tables, so a PostgreSQL-only fleet is covered too.
/// </summary>
public sealed class AnalysisReadCoverageTableEngineLiveTests
{
    private const string PgServerName = "darling-7194-pg-target";
    private const string SqlServerName = "darling-7194-sql-target";
    private static readonly int PgServerId = ServerIdHelper.GetDeterministicHashCode(PgServerName);
    private static readonly int SqlServerId = ServerIdHelper.GetDeterministicHashCode(SqlServerName);

    [Fact]
    public async Task PostgresTarget_WithPgDatabaseStatsAndNoWaitStats_FindingsWindowIsCovered()
    {
        await RunAsync(async (postgres, analysisService, ct) =>
        {
            await using (var runs = postgres.CreateCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT (SELECT COALESCE(MAX(log_id), 0) FROM collect.collection_log) + n, s.server_id, s.server_name, 'pg_database_stats',
       (now() AT TIME ZONE 'UTC') - n * interval '5 minutes', 12, 'SUCCESS', 1
FROM collect.servers AS s CROSS JOIN generate_series(0, 300) AS n WHERE s.server_name = $1"))
            {
                runs.Parameters.Add(new NpgsqlParameter { Value = PgServerName });
                await runs.ExecuteNonQueryAsync(ct);
            }

            var json = await DarlingMcpTools.GetAnalysisFindings(analysisService, postgres, PgServerName, 24, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
            var hints = HintsOf(doc.RootElement, json);
            Assert.False(hints.GetProperty("window_truncated").GetBoolean(), json);
            Assert.DoesNotContain("wait_stats", json, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task PostgresTarget_WithNoCollectedRows_NamesPgDatabaseStatsNotWaitStats()
    {
        await RunAsync(async (postgres, analysisService, ct) =>
        {
            /* The server with no rows at all: the notice still has to name the table this engine writes. */
            await using var connection = await postgres.OpenConnectionAsync(ct);
            await DeleteStatsAsync(connection, ct);

            var findings = await DarlingMcpTools.GetAnalysisFindings(analysisService, postgres, PgServerName, 24, cancellationToken: ct);
            using (var doc = JsonDocument.Parse(findings))
            {
                var note = HintsOf(doc.RootElement, findings).GetProperty("truncation_note").GetString();
                Assert.Contains("pg_database_stats", note, StringComparison.Ordinal);
                Assert.DoesNotContain("wait_stats", note, StringComparison.Ordinal);
            }

            var facts = await DarlingMcpTools.GetAnalysisFacts(analysisService, postgres, PgServerName, 24, cancellationToken: ct);
            using (var doc = JsonDocument.Parse(facts))
            {
                Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
                var note = HintsOf(doc.RootElement, facts).GetProperty("truncation_note").GetString();
                Assert.Contains("pg_database_stats", note, StringComparison.Ordinal);
                Assert.DoesNotContain("wait_stats", note, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task SqlServerTarget_KeepsWaitStats_ForFindingsAndFacts()
    {
        await RunAsync(async (postgres, analysisService, ct) =>
        {
            var findings = await DarlingMcpTools.GetAnalysisFindings(analysisService, postgres, SqlServerName, 24, cancellationToken: ct);
            using (var doc = JsonDocument.Parse(findings))
            {
                var hints = HintsOf(doc.RootElement, findings);
                Assert.True(hints.GetProperty("window_truncated").GetBoolean(), findings);
                Assert.Contains("wait_stats", hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
            }

            var facts = await DarlingMcpTools.GetAnalysisFacts(analysisService, postgres, SqlServerName, 24, cancellationToken: ct);
            using (var doc = JsonDocument.Parse(facts))
            {
                Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
                Assert.Contains("wait_stats", HintsOf(doc.RootElement, facts).GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task PostgresOnlyFleet_AlertHistoryWindowIsCovered_AndNamesNoWaitStats()
    {
        /* #7309: get_alert_history probes the whole fleet's floor. A fleet whose only collecting target is PostgreSQL (pg_database_stats
           rows, no wait_stats row anywhere) used to read as "no collection of wait_stats, collection may have stopped". */
        await RunAsync(async (postgres, analysisService, ct) =>
        {
            var json = await FleetAlertHistoryAsync(postgres, ct);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
            Assert.False(HintsOf(doc.RootElement, json).GetProperty("window_truncated").GetBoolean(), json);
            Assert.DoesNotContain("may have stopped", json, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task SqlServerOnlyFleet_AlertHistoryWindowIsCovered_ByWaitStats()
    {
        await RunAsync(async (postgres, analysisService, ct) =>
        {
            await using var connection = await postgres.OpenConnectionAsync(ct);
            await DeleteStatsAsync(connection, ct);
            var now = DateTime.UtcNow;
            for (var i = 0; i <= 23; i++)
            {
                using var insert = new NpgsqlCommand(@"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
VALUES ($1, $2, $3, $4, 'SOS_SCHEDULER_YIELD', 5, 50)", connection);
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(DateTime.SpecifyKind(now.AddHours(-23 + i), DateTimeKind.Unspecified));
                insert.Parameters.AddWithValue(SqlServerId);
                insert.Parameters.AddWithValue(SqlServerName);
                await insert.ExecuteNonQueryAsync(ct);
            }

            var json = await FleetAlertHistoryAsync(postgres, ct);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
            Assert.False(HintsOf(doc.RootElement, json).GetProperty("window_truncated").GetBoolean(), json);
        });
    }

    [Fact]
    public async Task FleetWithNoCollectionAnywhere_AlertHistoryStillSaysCollectionMayHaveStopped()
    {
        await RunAsync(async (postgres, analysisService, ct) =>
        {
            await using var connection = await postgres.OpenConnectionAsync(ct);
            await DeleteStatsAsync(connection, ct);

            var json = await FleetAlertHistoryAsync(postgres, ct);
            using var doc = JsonDocument.Parse(json);
            var hints = HintsOf(doc.RootElement, json);
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), json);
            Assert.Contains("collection may have stopped", hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData(null, "wait_stats")]
    [InlineData("sqlserver", "wait_stats")]
    [InlineData("postgres", "pg_database_stats")]
    [InlineData("aurora-postgres", "pg_database_stats")]
    public void CoverageTableFor_FollowsTheEngineMapping(string? engineKind, string expected) =>
        Assert.Equal(expected, DarlingAnalysisService.CoverageTableFor(engineKind));

    /* #10363: a missing hints object used to surface as a bare KeyNotFoundException with no answer to read. The whole answer rides in the failure now. */
    private static JsonElement HintsOf(JsonElement root, string answer) =>
        root.TryGetProperty("hints", out var hints)
            ? hints
            : throw new Xunit.Sdk.XunitException("The answer carries no hints object: " + answer);

    /// <summary>
    /// The fleet-wide get_alert_history answer, read with a logger so a coverage probe that fails reaches the failure message (#10363): a probe
    /// that throws costs the answer its hints (McpWindowNotice.Unavailable), and the three tests below read hints and nothing else.
    /// </summary>
    private static async Task<string> FleetAlertHistoryAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var probeLog = new ProbeLog();
        var json = await DarlingMcpAlertTools.GetAlertHistory(postgres, null, 24, 50, logger: probeLog, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        if (!doc.RootElement.TryGetProperty("hints", out _))
        {
            throw new Xunit.Sdk.XunitException(
                "The answer carries no hints object: " + json
                + " Web scope set on this flow: " + (DarlingServerResolver.WebAllowedServerIds is not null)
                + ". The coverage probe logged: " + (probeLog.Text.Length == 0 ? "nothing" : probeLog.Text));
        }

        return json;
    }

    private sealed class ProbeLog : Microsoft.Extensions.Logging.ILogger
    {
        private readonly System.Text.StringBuilder _text = new();

        public string Text => _text.ToString();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            _text.Append('[').Append(logLevel).Append("] ").Append(formatter(state, exception));
            if (exception is not null)
            {
                _text.Append(' ').Append(exception);
            }
        }
    }

    private static async Task RunAsync(Func<NpgsqlDataSource, DarlingAnalysisService, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live coverage-table test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, PgServerId, PgServerName, "postgres", ct);
            await RegisterAsync(connection, SqlServerId, SqlServerName, null, ct);

            /* Hourly pg_database_stats samples across the last 23 hours: the window's first sample lands inside the
               90-minute slack of a 24-hour window's start, so a covered window reads as covered. No wait_stats row anywhere. */
            var now = DateTime.UtcNow;
            for (var i = 0; i <= 23; i++)
            {
                using var insert = new NpgsqlCommand(@"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit)
VALUES ($1, $2, $3, $4, 'postgres', 100, 1, 10, 1000)", connection);
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(DateTime.SpecifyKind(now.AddHours(-23 + i), DateTimeKind.Unspecified));
                insert.Parameters.AddWithValue(PgServerId);
                insert.Parameters.AddWithValue(PgServerName);
                await insert.ExecuteNonQueryAsync(ct);
            }

            await body(postgres, new DarlingAnalysisService(postgres), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task RegisterAsync(NpgsqlConnection connection, int serverId, string serverName, string? engineKind, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date, engine_kind)
VALUES ($1, $2, $2, TRUE, $3, $3, $4)
ON CONFLICT (server_id) DO UPDATE SET engine_kind = EXCLUDED.engine_kind, is_enabled = TRUE", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(engineKind is null ? DBNull.Value : engineKind);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteStatsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM pg_database_stats WHERE server_id = {PgServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
