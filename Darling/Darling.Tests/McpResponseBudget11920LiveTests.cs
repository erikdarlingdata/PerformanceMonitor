/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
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
/// #11920: <c>run_custom_view_panel</c> answered a 168 hour panel in 912,853 characters against the 32,768-byte response budget,
/// with no marker. A panel over the budget now keeps the newest rows that fit and says so (<c>budget_truncated</c>,
/// <c>budget_note</c>), and a panel that fits is answered exactly as before. The row cap's own sentence is covered by
/// <c>ComposeStoreAvailability.BuildRowCapNotice</c>'s tests and is not changed here.
/// </summary>
[Collection("live-postgres")]
public sealed class McpResponseBudget11920LiveTests
{
    private const string ServerName = "mcp-budget-11920";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private const string GroupedPanel =
        "{\"server\":\"" + ServerName + "\",\"hours\":24,\"panel\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"wait_type\"],\"viz\":\"line\"}}";

    private static async Task WithStoreAsync(int waitTypes, Func<NpgsqlDataSource, CancellationToken, Task> body, int annotationEvents = 0)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11920 response-budget tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        /* One row per wait type in each of the last three hours: waitTypes * 3 rows after the hourly sum, one per (bucket, wait_type). */
        await using (var seed = new NpgsqlCommand(
            "INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) " +
            "SELECT (h * 100000 + w)::bigint, date_trunc('hour', now() AT TIME ZONE 'UTC') - make_interval(hours => h) + interval '10 minutes', $1, $2, " +
            "'WAIT_TYPE_' || lpad(w::text, 5, '0'), 10, 1000 + w " +
            "FROM generate_series(1, 3) AS h, generate_series(1, $3) AS w", connection)
        {
            Parameters = { new() { Value = ServerId }, new() { Value = ServerName }, new() { Value = waitTypes } },
        })
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        /* #11949: annotationEvents events in each of four overlay sources, one every minute counting back from now, so all of them fall inside the 24 hour window. */
        if (annotationEvents > 0)
        {
            var at = "(now() AT TIME ZONE 'UTC') - make_interval(mins => n)";
            string[] seeds =
            [
                $"INSERT INTO collect.deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, database_name, victim_process_id, victim_sql_text, deadlock_graph_xml) SELECT n::bigint, {at}, $1, $2, {at}, 'AppDatabase', 'process1', 'SELECT 1', '<deadlock />' FROM generate_series(1, $3) AS n",
                $"INSERT INTO collect.blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, wait_time_ms, blocking_spid, blocked_spid, blocking_status, database_name, contentious_object) SELECT n::bigint, {at}, $1, $2, {at}, 12000, 60, 61, 'suspended', 'AppDb', 'dbo.SomeContendedObject' FROM generate_series(1, $3) AS n",
                $"INSERT INTO collect.long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, object_name) SELECT n::bigint, {at}, $1, $2, {at}, 'sql_batch_completed', 'dbo.SomeLongRunningProcedure' FROM generate_series(1, $3) AS n",
                $"INSERT INTO collect.system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml) SELECT n::bigint, {at}, $1, $2, {at}, 'sp_server_diagnostics_component_result', '<event />' FROM generate_series(1, $3) AS n",
            ];
            foreach (var sql in seeds)
            {
                await using var seedOverlay = new NpgsqlCommand(sql, connection)
                {
                    Parameters = { new() { Value = ServerId }, new() { Value = ServerName }, new() { Value = annotationEvents } },
                };
                await seedOverlay.ExecuteNonQueryAsync(ct);
            }
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    [Fact]
    public async Task RunCustomViewPanel_OverTheBudget_KeepsTheNewestRows_AndSaysItWasCut()
    {
        await WithStoreAsync(waitTypes: 600, async (postgres, ct) =>
        {
            var reply = await DarlingMcpCustomViewTools.RunCustomViewPanel(postgres, GroupedPanel, cancellationToken: ct);
            Assert.False(McpHelpers.IsErrorEnvelope(reply), reply[..Math.Min(reply.Length, 400)]);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes,
                $"the reply was {Encoding.UTF8.GetByteCount(reply):N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

            using var doc = JsonDocument.Parse(reply);
            var root = doc.RootElement;
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains("response budget", note, StringComparison.Ordinal);
            Assert.Contains("timeBucket", note, StringComparison.Ordinal);

            /* The cut drops the OLDEST rows: what is kept ends on the newest bucket. 600 rows are seeded for that bucket and far fewer than 600
               fit the budget, so what is kept is part of the newest bucket alone, not all of it and not an older bucket. */
            var rows = root.GetProperty("rows").EnumerateArray().ToList();
            Assert.InRange(rows.Count, 1, 599);
            var buckets = rows.Select(r => DateTime.Parse(r.GetProperty("bucket").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AdjustToUniversal)).ToList();
            Assert.Equal(buckets.OrderBy(b => b), buckets);
            Assert.Equal(buckets.Max(), buckets[^1]);
            Assert.Single(buckets.Distinct());
            /* ...and it is the newest bucket in the store, which an inverted cut (the first rows kept) would not be. */
            await using var newest = postgres.CreateCommand("SELECT max(date_trunc('hour', collection_time)) FROM collect.wait_stats");
            Assert.Equal((DateTime)(await newest.ExecuteScalarAsync(ct))!, buckets[0]);
            Assert.Equal(rows.Count, root.GetProperty("rows").GetArrayLength());
        });
    }

    [Fact]
    public async Task RunCustomViewPanel_UnderTheBudget_IsAnsweredWholeWithNoBudgetField()
    {
        await WithStoreAsync(waitTypes: 5, async (postgres, ct) =>
        {
            var reply = await DarlingMcpCustomViewTools.RunCustomViewPanel(postgres, GroupedPanel, cancellationToken: ct);
            using var doc = JsonDocument.Parse(reply);
            var root = doc.RootElement;
            Assert.Equal(15, root.GetProperty("rows").GetArrayLength());
            Assert.False(root.TryGetProperty("budget_truncated", out _));
            Assert.False(root.TryGetProperty("budget_note", out _));
        });
    }

    private const string GroupedPanelWithOverlays =
        "{\"server\":\"" + ServerName + "\",\"hours\":24,\"panel\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"wait_type\"],\"viz\":\"line\"," +
        "\"annotations\":[\"deadlocks\",\"blocked_process_reports\",\"long_query_completions\",\"system_health_events\"]}}";

    /// <summary>
    /// #11949: four overlay sources of 200 events each carry more than the whole 32 KB budget, with 15 rows that are a small part of the reply.
    /// The cut used to touch only rows: it went down to one row, left the reply over budget, and the note blamed the rows. Now the overlays are cut
    /// to the newest events of each source, the 15 rows stay whole, and the note says the overlays were cut.
    /// </summary>
    [Fact]
    public async Task RunCustomViewPanel_WithFourDenseOverlaySources_CutsTheOverlays_NotTheRows()
    {
        await WithStoreAsync(waitTypes: 5, async (postgres, ct) =>
        {
            var reply = await DarlingMcpCustomViewTools.RunCustomViewPanel(postgres, GroupedPanelWithOverlays, cancellationToken: ct);
            Assert.False(McpHelpers.IsErrorEnvelope(reply), reply[..Math.Min(reply.Length, 400)]);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes,
                $"the reply was {Encoding.UTF8.GetByteCount(reply):N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

            using var doc = JsonDocument.Parse(reply);
            var root = doc.RootElement;
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains("annotation overlays were cut to the newest", note, StringComparison.Ordinal);
            Assert.Contains("fewer annotation sources", note, StringComparison.Ordinal);
            Assert.DoesNotContain("rows were read", note, StringComparison.Ordinal);
            Assert.Equal(15, root.GetProperty("rows").GetArrayLength());

            var sources = root.GetProperty("annotations").EnumerateArray().ToList();
            Assert.Equal(
                new[] { "deadlocks", "blocked_process_reports", "long_query_completions", "system_health_events" },
                sources.Select(s => s.GetProperty("source").GetString()!).ToArray());
            var counts = sources.Select(s => s.GetProperty("events").GetArrayLength()).ToArray();
            Assert.All(counts, count => Assert.InRange(count, 1, 199));
            Assert.Single(counts.Distinct());
            foreach (var source in sources)
            {
                var stamps = source.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("ts").GetString()!).ToList();
                Assert.Equal(stamps.OrderBy(t => t, StringComparer.Ordinal), stamps);
            }
        }, annotationEvents: 300);
    }
}
