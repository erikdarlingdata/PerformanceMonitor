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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12396, Darling's twin of Lite's <c>CollectionHealthDagLinkZeroToolTests</c>: the availability group collectors and their
/// distributed link collectors store nothing on a server without the feature, and get_collection_health counted them among the
/// collectors that need a look beside a HEALTHY band. They read as an explained zero now, whole in the default call, a collector
/// that stored rows and then stored none still reads as stopped, and the default call cuts output_finding at a word boundary.
/// </summary>
[Collection("live-postgres")]
public sealed class CollectionHealthDagLinkZeroLiveTests
{
    private const string ServerName = "darling-collection-health-dag-zero-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static readonly string[] FeatureCollectors =
    {
        "ag_replica_states", "ag_database_replica_states", "dag_link_states", "dag_link_db_states",
    };

    /// <summary>Seven days of one run a minute, the most runs one collector can have inside the health window.</summary>
    private const int SevenDayMinuteRuns = 7 * 24 * 60;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task CollectorsOfAFeatureTheServerLacks_ReadAsAnExplainedZero_WholeInTheDefaultCall()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            await InsertRunsAsync(connection, "running_jobs", 0, ct);
            foreach (var name in FeatureCollectors)
            {
                await InsertRunsAsync(connection, name, 0, ct);
            }

            using var cutDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            using var wholeDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true));
            var cut = Rows(cutDoc);
            var whole = Rows(wholeDoc);
            var jobsFinding = whole["running_jobs"].GetProperty("output_finding").GetString();
            Assert.False(string.IsNullOrWhiteSpace(jobsFinding));

            var jobsRuns = whole["running_jobs"].GetProperty("total_runs").GetInt64();
            var findings = new HashSet<string?>();
            foreach (var name in FeatureCollectors)
            {
                var row = whole[name];
                var finding = row.GetProperty("output_finding").GetString();
                var runs = row.GetProperty("total_runs").GetInt64();
                Assert.Equal("HEALTHY", cut[name].GetProperty("status").GetString());
                Assert.Equal(finding, cut[name].GetProperty("output_finding").GetString());
                Assert.False(cut[name].TryGetProperty("output_finding_truncated", out var truncated) && truncated.GetBoolean());

                /* The row carries the shared formatter's answer for its own collector name and counts. */
                Assert.Equal(
                    CollectorHealthClassifier.FormatOutputFindingForCollector(
                        name, row.GetProperty("rows_stored").GetInt64(), runs, row.GetProperty("denied_since_last_success").GetBoolean(),
                        row.GetProperty("note_count").GetInt64(), faultedRuns: 0),
                    finding);

                /* Same run count as a zero-normal collector, and not that collector's sentence or the generic snapshot one. */
                Assert.Equal(jobsRuns, runs);
                Assert.NotEqual(jobsFinding, finding);
                Assert.NotEqual(
                    CollectorHealthClassifier.FormatOutputFinding(0, runs, deniedSinceLastSuccess: false, noteCount: 0, faultedRuns: 0, isEventCollector: false),
                    finding);
                findings.Add(finding);
            }

            Assert.Single(findings);

            /* The collectors counted as needing a look are the ones that are not compact and not an explained zero: none here. */
            var compactCount = cut.Values.Count(r => r.TryGetProperty("compact", out var compact) && compact.GetBoolean());
            var explainedCount = FeatureCollectors.Length + 1;
            Assert.Equal(explainedCount, cut.Count - compactCount);
            Assert.Equal(
                CollectorDetailNote.Build(compactCount, cut.Count, partialCount: 0, notCollectedCount: 0, explainedZeroCount: explainedCount),
                cutDoc.RootElement.GetProperty("collector_detail_note").GetString());
        });
    }

    [Fact]
    public async Task TheFeatureCollectorSentence_FitsTheDefaultCutWhole_AtTheMostRunsASevenDayWindowHolds()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            foreach (var name in FeatureCollectors)
            {
                await InsertOneRunAMinuteAsync(connection, name, ct);
            }

            using var cutDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            using var wholeDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true));
            var cut = Rows(cutDoc);
            var whole = Rows(wholeDoc);

            foreach (var name in FeatureCollectors)
            {
                Assert.Equal(SevenDayMinuteRuns, whole[name].GetProperty("total_runs").GetInt64());
                Assert.Equal("HEALTHY", cut[name].GetProperty("status").GetString());
                Assert.False(string.IsNullOrWhiteSpace(whole[name].GetProperty("output_finding").GetString()));
                Assert.Equal(whole[name].GetProperty("output_finding").GetString(), cut[name].GetProperty("output_finding").GetString());
                Assert.False(cut[name].TryGetProperty("output_finding_truncated", out var truncated) && truncated.GetBoolean());
            }
        });
    }

    [Fact]
    public async Task TheZeroIsNormalSentence_KeepsItsRunCountInTheDefaultCut_AtTheMostRunsASevenDayWindowHolds()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            await InsertOneRunAMinuteAsync(connection, "running_jobs", ct);

            using var cutDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            using var wholeDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true));
            var cut = Rows(cutDoc)["running_jobs"].GetProperty("output_finding").GetString()!;

            Assert.Equal(SevenDayMinuteRuns, Rows(wholeDoc)["running_jobs"].GetProperty("total_runs").GetInt64());
            Assert.Contains(SevenDayMinuteRuns.ToString("N0", CultureInfo.InvariantCulture), cut, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData("ag_replica_states")]
    [InlineData("ag_database_replica_states")]
    [InlineData("dag_link_states")]
    [InlineData("dag_link_db_states")]
    public async Task CollectorThatStoredRowsAndNowStoresNone_StillReadsAsStopped(string collector)
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            var now = DateTime.UtcNow;
            for (var i = 0; i < 4; i++)
            {
                await InsertLogRowAsync(connection, collector, now.AddMinutes(-310 - i * 30), 5, ct);
            }

            await InsertRunsAsync(connection, collector, 0, ct);

            using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            var row = Rows(doc)[collector];

            Assert.NotEqual("HEALTHY", row.GetProperty("status").GetString());
            Assert.True(row.GetProperty("regressed_from_productive").GetBoolean());
        });
    }

    [Fact]
    public async Task OutputFinding_CutByTheDefaultCall_EndsAtAWholeWord()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            await InsertRunsAsync(connection, "database_scoped_config", 0, ct);

            using var cutDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            using var wholeDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true));
            var cut = Rows(cutDoc)["database_scoped_config"];
            var shown = cut.GetProperty("output_finding").GetString()!;
            var full = Rows(wholeDoc)["database_scoped_config"].GetProperty("output_finding").GetString()!;

            Assert.True(cut.GetProperty("output_finding_truncated").GetBoolean());
            var kept = 0;
            while (kept < shown.Length && kept < full.Length && shown[kept] == full[kept])
            {
                kept++;
            }

            Assert.InRange(kept, 1, full.Length - 1);
            Assert.True(char.IsWhiteSpace(full[kept]), "the cut text stops mid-word");
        });
    }

    private static Dictionary<string, JsonElement> Rows(JsonDocument doc) =>
        doc.RootElement.GetProperty("collectors").EnumerateArray().ToDictionary(r => r.GetProperty("collector").GetString()!);

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health distributed availability group test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task InsertRunsAsync(NpgsqlConnection connection, string collectorName, int rowsCollected, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        for (var i = 0; i < 6; i++)
        {
            await InsertLogRowAsync(connection, collectorName, now.AddMinutes(-i * 30 - 2), rowsCollected, ct);
        }
    }

    private static async Task InsertOneRunAMinuteAsync(NpgsqlConnection connection, string collectorName, CancellationToken ct)
    {
        var ids = new long[SevenDayMinuteRuns];
        for (var i = 0; i < ids.Length; i++)
        {
            ids[i] = CollectionIdGenerator.Next();
        }

        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message)
SELECT t.id, (now() AT TIME ZONE 'UTC') - ((t.ord - 1) * interval '1 minute') - interval '5 seconds', $2, $3, $4, 'SUCCESS', 40, 0, NULL
FROM unnest($1) WITH ORDINALITY AS t(id, ord)", connection);
        command.Parameters.AddWithValue(ids);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(collectorName);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RegisterServerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, 15, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertLogRowAsync(
        NpgsqlConnection connection, string collectorName, DateTime collectionTime, int rowsCollected, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message)
VALUES ($1,$2,$3,$4,$5,'SUCCESS',40,$6,NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(collectorName);
        command.Parameters.AddWithValue(rowsCollected);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
