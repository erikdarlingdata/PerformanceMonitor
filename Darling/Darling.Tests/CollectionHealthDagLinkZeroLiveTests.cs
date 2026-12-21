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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12396, Darling's twin of Lite's <c>CollectionHealthDagLinkZeroToolTests</c>: the distributed availability group link
/// collectors store nothing on a server with no distributed group, and get_collection_health counted them among the
/// collectors that need a look beside a HEALTHY band. They read as an explained zero now, a link collector that stored rows
/// and then stored none still reads as stopped, and the default call cuts output_finding at a word boundary.
/// </summary>
[Collection("live-postgres")]
public sealed class CollectionHealthDagLinkZeroLiveTests
{
    private const string ServerName = "darling-collection-health-dag-zero-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task DagLinkCollectors_OnAServerWithNoDistributedGroup_AreNotCountedAsNeedingALook()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            await InsertRunsAsync(connection, "dag_link_states", 0, ct);
            await InsertRunsAsync(connection, "dag_link_db_states", 0, ct);

            using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            var rows = doc.RootElement.GetProperty("collectors").EnumerateArray().ToDictionary(r => r.GetProperty("collector").GetString()!);
            var note = doc.RootElement.GetProperty("collector_detail_note").GetString()!;

            foreach (var name in new[] { "dag_link_states", "dag_link_db_states" })
            {
                Assert.Equal("HEALTHY", rows[name].GetProperty("status").GetString());
                Assert.False(string.IsNullOrWhiteSpace(rows[name].GetProperty("output_finding").GetString()));
            }

            Assert.Contains(" 0 need a look", note, StringComparison.Ordinal);
            Assert.Contains(" 2 are HEALTHY and stored nothing", note, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task DagLinkCollector_ThatStoredRowsAndNowStoresNone_StillReadsAsStopped()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            var now = DateTime.UtcNow;
            for (var i = 0; i < 4; i++)
            {
                await InsertLogRowAsync(connection, "dag_link_states", now.AddMinutes(-310 - i * 30), 5, ct);
            }

            await InsertRunsAsync(connection, "dag_link_states", 0, ct);

            using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            var rows = doc.RootElement.GetProperty("collectors").EnumerateArray().ToDictionary(r => r.GetProperty("collector").GetString()!);
            var note = doc.RootElement.GetProperty("collector_detail_note").GetString()!;

            var link = rows["dag_link_states"];
            Assert.NotEqual("HEALTHY", link.GetProperty("status").GetString());
            Assert.True(link.GetProperty("regressed_from_productive").GetBoolean());
            Assert.Contains(" 1 needs a look", note, StringComparison.Ordinal);
            Assert.DoesNotContain("stored nothing", note, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task OutputFinding_CutByTheDefaultCall_EndsAtAWholeWord()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await InsertRunsAsync(connection, "wait_stats", 40, ct);
            await InsertRunsAsync(connection, "running_jobs", 0, ct);

            using var cutDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName));
            using var wholeDoc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true));
            var cut = cutDoc.RootElement.GetProperty("collectors").EnumerateArray()
                .Single(r => r.GetProperty("collector").GetString() == "running_jobs");
            var whole = wholeDoc.RootElement.GetProperty("collectors").EnumerateArray()
                .Single(r => r.GetProperty("collector").GetString() == "running_jobs");

            Assert.True(cut.GetProperty("output_finding_truncated").GetBoolean());
            var shown = cut.GetProperty("output_finding").GetString()!;
            var kept = shown[..shown.IndexOf("...", StringComparison.Ordinal)];
            var full = whole.GetProperty("output_finding").GetString()!;
            Assert.StartsWith(kept, full, StringComparison.Ordinal);
            Assert.True(char.IsWhiteSpace(full[kept.Length]), "the cut text stops mid-word");
        });
    }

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
