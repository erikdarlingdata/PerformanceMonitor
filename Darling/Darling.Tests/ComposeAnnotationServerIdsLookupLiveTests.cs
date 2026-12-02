/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10279, live: one run of a scoped panel resolves its scoped names to registry ids once, however many annotation sources it carries. The
/// panel read resolves them, and the server-clock read and every annotation read bind that same array. The count is the registry lookups
/// (<see cref="ServerScopeSql.ResolveIdsSql"/>) Npgsql ran on a scratch database during the run, taken with a control command first so a
/// renamed driver tag reads as a failure and not as a silent zero. The run is the product's own (<see cref="DarlingWebEndpoints.RunComposedPanelAsync"/>)
/// over a panel with two annotation sources, one of them server-local (which adds the clock read), and the answer must carry both sources so a
/// count of one is not a run that skipped its annotations.
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeAnnotationServerIdsLookupLiveTests
{
    private const int ServerId = -10279201;
    private const string Storage = "ann-ids-srv";

    private const string Panel =
        "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
        "\"annotations\":[\"deadlocks\",\"default_trace_events\"]}";

    [Fact]
    public async Task AScopedPanelWithTwoAnnotationSourcesAndAServerLocalClock_ResolvesItsServerIdsOnce()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the annotation id lookup live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = LiveClock.AnchoredEnd();

        await using (var seed = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString))
        {
            await seed.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(seed, ServerId, Storage, ct);
            await using var wait = new NpgsqlCommand(@"
INSERT INTO collect.wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES (1, $1, $2, $3, 'CXPACKET', 1, 100, 0, 1, 100, 0)", seed);
            wait.Parameters.AddWithValue(DateTime.SpecifyKind(end.AddHours(-1), DateTimeKind.Unspecified));
            wait.Parameters.AddWithValue(ServerId);
            wait.Parameters.AddWithValue(Storage);
            await wait.ExecuteNonQueryAsync(ct);
        }

        var body = new JsonObject
        {
            ["panel"] = JsonNode.Parse(Panel),
            ["windowStart"] = DateTime.SpecifyKind(end.AddHours(-3), DateTimeKind.Unspecified).ToString("o", System.Globalization.CultureInfo.InvariantCulture),
            ["windowEnd"] = DateTime.SpecifyKind(end, DateTimeKind.Unspecified).ToString("o", System.Globalization.CultureInfo.InvariantCulture),
            ["server"] = Storage,
        };

        /* Both counters are process-wide listeners on Npgsql's ActivitySource, scoped to this scratch database by name. */
        using var lookups = new NpgsqlCommandCounter(scratch.DatabaseName, "FROM collect.servers AS reg", "ORDER BY reg.server_id");
        using var controlLookups = new NpgsqlCommandCounter(scratch.DatabaseName, "annotation_ids_lookup_control");

        /* The control: one command through the same data source the run reads through. If the listener cannot see the database name or the
           command text, this fails here with a reason, and the lookup count below is never read as a silent zero. */
        await using (var control = dataSource.CreateCommand("SELECT 1 AS annotation_ids_lookup_control"))
        {
            await control.ExecuteScalarAsync(ct);
        }

        Assert.True(controlLookups.Count == 1,
            $"The Npgsql activity listener counted {controlLookups.Count} control commands on '{scratch.DatabaseName}' instead of 1, so it cannot see the database name or the command text.");

        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(dataSource, body, ct, nowUtc: end);

        Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
        var annotations = (JsonArray)outcome.Payload!["annotations"]!;
        Assert.Equal(2, annotations.Count);
        Assert.True(lookups.Count == 1,
            $"One scoped run with two annotation sources and a server-local clock ran {lookups.Count} registry id lookups; the run resolves once and the clock read and every annotation read reuse the array.");
    }
}
