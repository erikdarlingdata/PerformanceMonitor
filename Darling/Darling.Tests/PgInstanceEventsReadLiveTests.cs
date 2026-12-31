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
/// #12056: <c>get_pg_instance_events</c> through the real tool against the live store. The window and the kind filter, a refused kind, the
/// engine answer on a stock PostgreSQL target (never an empty timeline), and a role without <c>rds:DescribeEvents</c> reported as the
/// precondition it is rather than as a quiet instance.
/// </summary>
[Collection("live-postgres")]
public sealed class PgInstanceEventsReadLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -120562;
    private const string ServerName = "pg-instance-events-read";
    private const string Collector = "pg_instance_events";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheWindowAndTheKindFilter_SelectTheEvents_NewestFirst_AndAnUnknownKindIsRefused()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            await InsertEventAsync(connection, ct, minutesAgo: 60, "maintenance", "A system update is available");
            await InsertEventAsync(connection, ct, minutesAgo: 120, "failover", "A failover completed");
            await InsertEventAsync(connection, ct, minutesAgo: 30 * 60, "restart", "The instance restarted");

            /* The default 24 hour window leaves the restart out, newest first. */
            var day = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal(["maintenance", "failover"], Kinds(day));
            Assert.Equal(2, day.GetProperty("total_events").GetInt32());

            /* hours_back reaches the older event. */
            var week = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 48, cancellationToken: ct));
            Assert.Equal(["maintenance", "failover", "restart"], Kinds(week));

            /* The kind filter keeps one kind, and total_events counts under it. */
            var failover = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(
                postgres, ServerName, hours_back: 48, event_kind: "Failover", cancellationToken: ct));
            Assert.Equal(["failover"], Kinds(failover));
            Assert.Equal(1, failover.GetProperty("total_events").GetInt32());

            /* A page cut by limit says so, and total_events still counts the window. */
            var page = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(
                postgres, ServerName, hours_back: 48, limit: 1, cancellationToken: ct));
            Assert.Equal(["maintenance"], Kinds(page));
            Assert.True(page.GetProperty("truncated").GetBoolean());
            Assert.Equal(3, page.GetProperty("total_events").GetInt32());

            /* A typo is the caller's mistake, never "no events of that kind". */
            var refused = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(
                postgres, ServerName, event_kind: "failovr", cancellationToken: ct));
            Assert.Equal("invalid", refused.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task AStockPostgresTarget_AnswersNotCollected_AnRdsTargetWithARunAnswersEmpty_AndAnAuroraTargetWithNoneSaysNothingWasWatched()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);

            /* No run of the collector on record: the gate shut this target out, so the read says the engine is why. */
            var stock = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("not_collected", stock.GetProperty("status").GetString());
            Assert.Contains("PostgreSQL", stock.GetProperty("message").GetString(), StringComparison.Ordinal);

            /* The same target once the collectors have run for it (an RDS endpoint): nothing stored is the quiet answer. */
            await InsertWatchedDayAsync(connection, ct, Collector, "pg_instance_metrics", "pg_instance_cluster");
            var rds = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("empty", rds.GetProperty("status").GetString());

            /* An Aurora target is never told it has no control plane. With no run on record nothing was watched (#12948). */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            var aurora = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Contains("did not run in this range", aurora.GetProperty("events_note").GetString(), StringComparison.Ordinal);
            Assert.Equal("unavailable", aurora.GetProperty("events_status").GetString());
        });
    }

    [Fact]
    public async Task ARoleWithoutDescribeEvents_IsReportedAsThePrecondition_NotAsAQuietInstance()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            await InsertRunAsync(connection, ct, CollectorRuntimePrecondition.DegradedStatus, "The role is not authorized to perform rds:DescribeEvents. Nothing was read.");

            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));

            Assert.Equal(CollectorRuntimePrecondition.StatusWord, answer.GetProperty("status").GetString());
            Assert.Contains("rds:DescribeEvents", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ARunThatEndedInError_AnswersUnavailableWithItsErrorClass_NotAsAWindowAwsLeftQuiet()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var throttle = new Amazon.Runtime.AmazonServiceException(
                "Rate exceeded for account 111111111111", (Exception?)null, Amazon.Runtime.ErrorType.Sender, "Throttling", "req-1", System.Net.HttpStatusCode.BadRequest);
            await InsertRunAsync(connection, ct, "ERROR", PerformanceMonitor.Darling.Service.Targets.RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", throttle));

            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));

            Assert.Equal("unavailable", answer.GetProperty("status").GetString());
            var message = answer.GetProperty("message").GetString()!;
            Assert.Contains("Throttling", message, StringComparison.Ordinal);
            Assert.DoesNotContain("111111111111", message, StringComparison.Ordinal);
            Assert.DoesNotContain("healthy answer", message, StringComparison.Ordinal);

            /* #13326: good runs until an hour ago are near enough for the rule to call the day watched, and the failure since then is still named. */
            await InsertWatchedDayAsync(connection, ct, Collector, "pg_database_stats");
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "DELETE FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'SUCCESS' AND collection_time > $3",
                ServerId, Collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-60)));
            var full = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Null(full.GetProperty("events_status").GetString());
            Assert.Contains("Throttling", full.GetProperty("events_note").GetString(), StringComparison.Ordinal);
            Assert.StartsWith(full.GetProperty("failed_run_note").GetString()!, full.GetProperty("events_note").GetString(), StringComparison.Ordinal);

            await InsertWatchedDayAsync(connection, ct, "pg_instance_metrics", "pg_instance_cluster");
            var brief = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("empty", brief.GetProperty("status").GetString());
            Assert.Contains("Throttling", brief.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal("all_clear", brief.GetProperty("hints").GetProperty("window_state").GetString());
            Assert.Contains("Throttling", brief.GetProperty("hints").GetProperty("failed_run_note").GetString(), StringComparison.Ordinal);

            await InsertRunAtAsync(connection, ct, DateTime.UtcNow);
            var caughtUp = await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct);
            Assert.DoesNotContain("Throttling", caughtUp, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AnErrorRunStoredBeforeErrorClasses_NamesThatInsteadOfUnclassified()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            /* #12119: the text an ERROR run held before the bracketed class was stored. */
            await InsertRunAsync(connection, ct, "ERROR", "RDS DescribeEvents failed: Rate exceeded for account 111111111111");

            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));

            Assert.Equal("unavailable", answer.GetProperty("status").GetString());
            var message = answer.GetProperty("message").GetString()!;
            Assert.Contains("recorded_before_error_classes", message, StringComparison.Ordinal);
            Assert.DoesNotContain("unclassified", message, StringComparison.Ordinal);
            Assert.DoesNotContain("111111111111", message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ARoleWithCloudWatchButNotDescribeEvents_ServesTheSignals_AndPutsThePreconditionInAnEventsNote()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            await InsertRunAsync(connection, ct, CollectorRuntimePrecondition.DegradedStatus, "The role is not authorized to perform rds:DescribeEvents. Nothing was read.");
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                @"INSERT INTO collect.pg_instance_metrics
                      (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
                  VALUES ($1, $2, $3, $4, $5, 'solo', 'FreeLocalStorage', 1000, 'bytes')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-3)));

            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));

            Assert.False(answer.TryGetProperty("status", out _));
            Assert.Equal("FreeLocalStorage", Assert.Single(answer.GetProperty("instance_signals").EnumerateArray()).GetProperty("metric").GetString());
            Assert.Contains("rds:DescribeEvents", answer.GetProperty("events_note").GetString(), StringComparison.Ordinal);
            Assert.Equal(CollectorRuntimePrecondition.StatusWord, answer.GetProperty("events_status").GetString());

            /* With the refused run gone and no other, the signals are served and nobody watched the events (#13135). */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
            var unwatched = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("unavailable", unwatched.GetProperty("events_status").GetString());
            Assert.Contains("did not run in this range", unwatched.GetProperty("events_note").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#13135: with an event in the range, the notes of the two empty lists say whether their collectors watched it.
    /// The purged range ended before the 30 days both tables are kept and inside the 60 days of the run history.</summary>
    [Theory]
    [InlineData(null, 0, 0, "did not run in this range")]
    [InlineData("ERROR", 0, 0, "no run succeeded")]
    [InlineData("SUCCESS", 5, 40, "its rows are no longer stored")]
    [InlineData("SUCCESS", 0, 0, null)]
    public async Task EmptySignalsAndCluster_SayWhetherTheRangeWasWatched(string? status, int rowsCollected, int endedDaysAgo, string? sentence)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var end = DateTime.UtcNow.AddDays(-endedDaysAgo);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres', created_date = $2 WHERE server_id = $1",
                ServerId, DarlingMcpTestData.Naive(end.AddDays(-3)));
            await InsertEventAsync(connection, ct, minutesAgo: (endedDaysAgo * 24 * 60) + 60, "failover", "A failover completed");
            foreach (var collector in new[] { "pg_instance_metrics", "pg_instance_cluster" })
            {
                for (var minutesAgo = 5; status is not null && minutesAgo < 24 * 60; minutesAgo += 15)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
                          VALUES ($1, $2, $3, $4, $5, $6, $7)",
                        CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(end.AddMinutes(-minutesAgo)), status, rowsCollected);
                }
            }

            var asOf = endedDaysAgo == 0 ? null : end.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, as_of: asOf, cancellationToken: ct));

            Assert.Equal(["failover"], Kinds(answer));
            Assert.Equal(JsonValueKind.Null, answer.GetProperty("events_status").ValueKind);
            foreach (var key in new[] { "signals_note", "cluster_note", "pending_note" })
            {
                var note = answer.GetProperty(key).GetString()!;
                Assert.Contains(sentence ?? "stored in the window", note, StringComparison.Ordinal);
                Assert.Equal(sentence is null, note.Contains("stored in the window", StringComparison.Ordinal));
            }
        });
    }

    /// <summary>#13135: with no list stored, a watched and quiet event list does not speak for the two lists nobody watched. The one short answer is left
    /// for a range all three collectors watched.</summary>
    [Fact]
    public async Task WithNothingStored_TheListsNobodyWatchedSayIt_AndTheEventsKeepTheirQuietAnswer()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres', created_date = $2 WHERE server_id = $1",
                ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-3)));
            await InsertWatchedDayAsync(connection, ct, Collector);

            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.All(new[] { "signals_note", "cluster_note", "pending_note" }, key =>
                Assert.Contains("did not run in this range", answer.TryGetProperty(key, out var note) ? note.GetString() : answer.ToString(), StringComparison.Ordinal));
            Assert.Empty(Kinds(answer));
            Assert.Equal(JsonValueKind.Null, answer.GetProperty("events_status").ValueKind);

            await InsertWatchedDayAsync(connection, ct, "pg_instance_metrics", "pg_instance_cluster");
            var watched = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("empty", watched.GetProperty("status").GetString());
            Assert.Equal(watched.GetProperty("message").GetString(), answer.GetProperty("events_note").GetString());
        });
    }

    /// <summary>A SUCCESS run every 15 minutes over the last day, for each collector.</summary>
    private static async Task InsertWatchedDayAsync(NpgsqlConnection connection, CancellationToken ct, params string[] collectors)
    {
        foreach (var collector in collectors)
        {
            for (var minutesAgo = 5; minutesAgo < 24 * 60; minutesAgo += 15)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
                      VALUES ($1, $2, $3, $4, $5, 'SUCCESS', 0)",
                    CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-minutesAgo)));
            }
        }
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private static string[] Kinds(JsonElement answer) =>
        answer.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("event_kind").GetString()!).ToArray();

    private static Task InsertEventAsync(NpgsqlConnection connection, CancellationToken ct, int minutesAgo, string kind, string message) =>
        DarlingMcpTestData.ExecAsync(
            connection, ct,
            @"INSERT INTO collect.pg_instance_events
                  (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
              VALUES ($1, $2, $3, $4, $5, 'db-instance', 'solo', $6, 'test', $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow), ServerId, ServerName,
            DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-minutesAgo)), kind, message);

    /// <summary>#13524: runs 40 and 10 days ago leave a time that AWS no longer had, and the rows of the range do not show it.</summary>
    [Fact]
    public async Task RowsOverAStopLongerThanAwsKeepsEvents_NameTheTimeThatWasNeverRead()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await InsertRunAtAsync(connection, ct, now.AddDays(-40));
            await InsertRunAtAsync(connection, ct, now.AddDays(-10));
            await InsertEventAsync(connection, ct, minutesAgo: 41 * 1440, "restart", "restarted");

            var asOf = now.AddDays(-37).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 5 * 24, as_of: asOf, cancellationToken: ct));

            Assert.Single(answer.GetProperty("events").EnumerateArray());
            var note = answer.GetProperty("events_note").GetString();
            Assert.Contains(WatchedRange.DefaultTime(now.AddDays(-40)), note, StringComparison.Ordinal);
            Assert.Contains(WatchedRange.DefaultTime(now.AddDays(-10) - CollectorWatchRules.MaxCatchup(Collector)!.Value), note, StringComparison.Ordinal);

            /* A range inside the stop, whose own run was refused, names the lost time and the grant. */
            await InsertRunAtAsync(connection, ct, now.AddDays(-29), CollectorRuntimePrecondition.DegradedStatus, "The role is not authorized to perform rds:DescribeEvents. Nothing was read.");
            var insideAsOf = now.AddDays(-28).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            var inside = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 48, as_of: insideAsOf, cancellationToken: ct));
            Assert.Equal(CollectorRuntimePrecondition.StatusWord, inside.GetProperty("status").GetString());
            Assert.StartsWith(note!, inside.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Contains("rds:DescribeEvents", inside.GetProperty("message").GetString(), StringComparison.Ordinal);
            /* The web page shows the message only when the answer has no structured reason. */
            Assert.False(inside.TryGetProperty("hints", out _));
        });
    }

    /// <summary>#13524: the oldest run left in an Azure server's log, 30 days ago, is not its first one, because an event was stored before it. It caught up as far as a
    /// run looks back, and never further than a day before the oldest stored event.</summary>
    [Fact]
    public async Task TheFirstAzureRunAfterAStop_StartsTheEventsWhereItCaughtUpFrom()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var run = now.AddDays(-30);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET engine_kind = 'azure-postgres', created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(now.AddDays(-90)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled, azure_resource_id) VALUES ($1, $2, 'events.example.com', TRUE, $3)",
                ServerId, ServerName, "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/group/providers/Microsoft.DBforPostgreSQL/flexibleServers/events");
            await InsertRunAtAsync(connection, ct, run);
            await StoreAsync(storedAt: now.AddDays(-65), minutesAgo: 65 * 1440);
            await StoreAsync(storedAt: run, minutesAgo: 35 * 1440);

            var empty = await AskAsync(fromDaysAgo: 46, toDaysAgo: 42);
            Assert.Empty(empty.GetProperty("events").EnumerateArray());
            var start = empty.GetProperty("effective_start").GetDateTime().ToUniversalTime();
            Assert.InRange((run - CollectorWatchRules.MaxCatchup(Collector)!.Value - start).TotalMinutes, -1, 1);

            /* The five quiet days before the event were read. */
            var quiet = await AskAsync(fromDaysAgo: 40, toDaysAgo: 34);
            Assert.Single(quiet.GetProperty("events").EnumerateArray());
            Assert.False(quiet.GetProperty("window_truncated").GetBoolean());

            /* With the oldest event stored three days before the run, nothing shows a read from more than a day before that. */
            await DarlingMcpTestData.MoveRowsAsync(connection, ct, "collect.pg_instance_events",
                $"collection_time = {DarlingMcpTestData.Literal(run.AddDays(-3))}, event_time = {DarlingMcpTestData.Literal(run.AddDays(-3))}",
                $"server_id = {ServerId} AND collection_time < {DarlingMcpTestData.Literal(run.AddDays(-1))}");
            var look = await CloudEventsFirstLook.ReadAsync(postgres, ServerId, Collector, isAws: false, commandTimeoutSeconds: 30, ct);
            Assert.InRange((run.AddDays(-4) - look!.Value.ReachedUtc).TotalMinutes, -1, 1);

            async Task StoreAsync(DateTime storedAt, int minutesAgo)
            {
                await InsertEventAsync(connection, ct, minutesAgo, "restart", "restarted");
                await DarlingMcpTestData.MoveRowsAsync(connection, ct, "collect.pg_instance_events",
                    $"collection_time = {DarlingMcpTestData.Literal(storedAt)}",
                    $"server_id = {ServerId} AND collection_time > {DarlingMcpTestData.Literal(now.AddDays(-1))}");
            }

            async Task<JsonElement> AskAsync(int fromDaysAgo, int toDaysAgo) => Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(
                postgres, ServerName, hours_back: (fromDaysAgo - toDaysAgo) * 24,
                as_of: now.AddDays(-toDaysAgo).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture), cancellationToken: ct));
        });
    }

    [Fact]
    public async Task AStockTargetCheck_ReadsOnlyTheLastTwoDaysOfTheLog_ARunFiveDaysOldDoesNotMakeItAnRdsTarget()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);

            /* The only run on record is five days old, outside the floor the check reads: the target answers as not collected, and the text
               does not claim the collector never ran. */
            await InsertRunAtAsync(connection, ct, DateTime.UtcNow.AddDays(-5));
            var old = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("not_collected", old.GetProperty("status").GetString());
            Assert.Contains("in the last two days", old.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Contains("pg_instance_events", PerformanceMonitor.Common.ShortText.FirstSentence(old.GetProperty("message").GetString()!), StringComparison.Ordinal);

            /* A run a few minutes old is inside the floor: an RDS target with nothing stored answers empty. */
            await InsertRunAtAsync(connection, ct, DateTime.UtcNow.AddMinutes(-5));
            await InsertWatchedDayAsync(connection, ct, "pg_instance_metrics", "pg_instance_cluster");
            var recent = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("empty", recent.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task AStockTargetCheck_FollowsAsOf_ARunFiveDaysOldIsInsideTheTwoDaysBeforeAnAsOfFourDaysAgo()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);

            /* The only run on record is five days old. Read as of four days ago it is one day before the anchor, inside the two-day floor
               measured back from as_of, so the RDS target is not answered as not collected (the last run is a day before the anchor, so the read says unavailable). A floor taken from the clock (two days before now) leaves that run
               outside and answers not_collected (#12056). */
            await InsertRunAtAsync(connection, ct, DateTime.UtcNow.AddDays(-5));
            var asOf = DateTime.UtcNow.AddDays(-4).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            var anchored = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, as_of: asOf, cancellationToken: ct));
            Assert.NotEqual("not_collected", anchored.GetProperty("status").GetString());
        });
    }

    /// <summary>#13303, #13314: the page's reply for a new server. The first read asks AWS for all it keeps and Azure for a day, so the events start before the first run.
    /// An earlier version asked AWS for a day too, so the longer look counts only when the first stored events show it. The watched-range rule agrees.</summary>
    [Theory]
    [InlineData("aurora-postgres", 14 * 24 - 1, 8)]
    [InlineData("aurora-postgres", 24, 0)]
    [InlineData("azure-postgres", 24, 0)]
    public async Task ANewServersEvents_StartBeforeTheFirstRun_InTheWebReply(string engineKind, int hoursBefore, int windowEndDaysAgo)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var firstRun = DateTime.UtcNow.AddHours(-1);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET engine_kind = $3, created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(firstRun), engineKind);
            await InsertRunAtAsync(connection, ct, firstRun);
            await InsertEventAsync(connection, ct, minutesAgo: (windowEndDaysAgo * 24 + 10) * 60, "restart", "The instance restarted");

            await DarlingMcpTestData.MoveRowsAsync(connection, ct, "collect.pg_instance_events",
                $"collection_time = {DarlingMcpTestData.Literal(firstRun)}", $"server_id = {ServerId}");

            /* A window is a week at most, so the one that holds a start two weeks back ends in the past. */
            var asOf = windowEndDaysAgo == 0 ? null
                : DateTime.UtcNow.AddDays(-windowEndDaysAgo).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            var tool = await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 168, as_of: asOf, cancellationToken: ct);
            var web = Parse(await PerformanceMonitor.Darling.Service.WebDataStartNote.AddAsync(postgres, "get_pg_instance_events", ServerName, 168, asOf, tool, null, ct));
            Assert.Equal(["restart"], Kinds(web));
            var start = web.GetProperty("data_start_utc").GetDateTime().ToUniversalTime();
            Assert.InRange((firstRun.AddHours(-hoursBefore) - start).TotalMinutes, -1, 1);

            /* A later run starts a day before the newest stored event, so an older event from it does not show how far the first run asked. */
            await InsertEventAsync(connection, ct, minutesAgo: 40 * 60, "restart", "The instance restarted earlier");
            var end = asOf is null ? DateTime.UtcNow : DateTime.UtcNow.AddDays(-windowEndDaysAgo);
            var events = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, Collector, end.AddDays(-7), end, cancellationToken: ct);
            Assert.Equal(WatchKind.PartlyWatched, events.Kind);
            Assert.InRange((firstRun.AddHours(-hoursBefore) - events.FromUtc!.Value).TotalMinutes, -1, 1);

            /* A collector whose first run reads nothing from before itself is watched from that run on, and not at all before the server was added. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collection_log SET collector_name = 'pg_instance_cluster' WHERE server_id = $1", ServerId);
            var cluster = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, "pg_instance_cluster", end.AddDays(-7), end, cancellationToken: ct);
            if (asOf is null)
            {
                Assert.InRange((firstRun - cluster.FromUtc!.Value).TotalMinutes, -1, 1);
            }
            else
            {
                Assert.Equal(WatchKind.NotWatched, cluster.Kind);
            }
        });
    }

    /// <summary>#13314: the short reply of a quiet server does not name its provider. AWS was asked for the whole window, so the page gives no later start.</summary>
    [Fact]
    public async Task AQuietRdsServersShortReply_HasNoStart_WhenTheFirstReadReachedBehindTheWindow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET engine_kind = 'aurora-postgres', created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(now.AddDays(-6)));
            /* The other two collectors ran through the five days. The events were refused until an hour ago. */
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
                SELECT $1 + row_number() OVER (), $2, $3, c.name, $4 - make_interval(mins => m.ago),
                    CASE WHEN c.name = $5 AND m.ago > 60 THEN 'PERMISSIONS' ELSE 'SUCCESS' END,
                    CASE WHEN c.name = $5 AND m.ago > 60 THEN 'rds:DescribeEvents is missing' END
                FROM unnest(ARRAY[$5, 'pg_instance_metrics', 'pg_instance_cluster']) AS c(name)
                CROSS JOIN generate_series(1, 5 * 24 * 60 + 61, 15) AS m(ago)
                """, CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now), Collector);

            var tool = await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 5 * 24, cancellationToken: ct);
            var web = Parse(await PerformanceMonitor.Darling.Service.WebDataStartNote.AddAsync(postgres, "get_pg_instance_events", ServerName, 5 * 24, null, tool, null, ct));
            Assert.Equal("empty", web.GetProperty("status").GetString());
            Assert.False(web.TryGetProperty("events", out _));
            Assert.False(web.TryGetProperty("data_start_utc", out _), web.ToString());
            using var reply = System.Text.Json.JsonDocument.Parse(tool);
            var hints = reply.RootElement.GetProperty("hints");
            Assert.Equal("all_clear", hints.GetProperty("window_state").GetString());
            Assert.InRange((hints.GetProperty("effective_start").GetDateTime().ToUniversalTime() - now.AddDays(-5)).TotalMinutes, -1, 1);
        });
    }

    /// <summary>#13314: an earlier version asked for a day and found nothing. The run five days later that stored an old event asked for two weeks
    /// before itself, so nothing older than that was looked at.</summary>
    [Fact]
    public async Task AnOldEventStoredDaysAfterTheFirstRun_ShowsTheLookOfItsOwnRun_NotOfTheFirst()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET engine_kind = 'aurora-postgres', created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(now.AddDays(-5)));
            await InsertRunAtAsync(connection, ct, now.AddDays(-5));
            await InsertRunAtAsync(connection, ct, now);
            await InsertEventAsync(connection, ct, minutesAgo: 7 * 24 * 60, "failover", "A failover completed");
            var asked = now.AddDays(-14).AddHours(1);

            var before = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, Collector, asked.AddDays(-4), asked.AddHours(-2), cancellationToken: ct);
            Assert.Equal(WatchKind.NotWatched, before.Kind);

            var over = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, Collector, asked.AddDays(-1), asked.AddDays(5), cancellationToken: ct);
            Assert.Equal(WatchKind.PartlyWatched, over.Kind);
            Assert.InRange((asked - over.FromUtc!.Value).TotalMinutes, -1, 1);
        });
    }

    /// <summary>#13326: a window with refused runs gives the Viewer's verdict in both shapes of the reply, and says what the provider answered for the part that no
    /// read reached. A first read of AWS asks for two weeks and one of Azure for a day.</summary>
    [Theory]
    [InlineData("aurora-postgres", 48, 24, true, false, WatchKind.AllClear)]
    [InlineData("aurora-postgres", 13 * 24, 48, true, false, WatchKind.PartlyWatched)]
    [InlineData("aurora-postgres", 16 * 24, 24, true, false, WatchKind.EveryRunFailed)]
    [InlineData("aurora-postgres", 48, 24, true, true, WatchKind.AllClear)]
    [InlineData("aurora-postgres", 48, 24, false, false, WatchKind.EveryRunFailed)]
    [InlineData("azure-postgres", 2, 12, true, false, WatchKind.AllClear)]
    [InlineData("azure-postgres", 12, 24, true, false, WatchKind.PartlyWatched)]
    [InlineData("azure-postgres", 48, 24, true, false, WatchKind.EveryRunFailed)]
    public async Task AWindowWithRefusedRuns_IsJudgedByTheReadThatCameLater(
        string engineKind, int endHoursAgo, int hours, bool readLater, bool oneGoodRunInside, WatchKind expected)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            const string Reason = "Grant the read right to the role.";
            var now = DateTime.UtcNow;
            var end = DarlingMcpTestData.TruncateToSeconds(now.AddHours(-endHoursAgo));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET engine_kind = $2, created_date = $3 WHERE server_id = $1", ServerId, engineKind, DarlingMcpTestData.Naive(now.AddDays(-20)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled, azure_resource_id) VALUES ($1, $2, 'events.example.com', TRUE, $3)",
                ServerId, ServerName, "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/group/providers/Microsoft.DBforPostgreSQL/flexibleServers/events");
            /* The server answers its other collectors all the time. */
            await InsertRunsAsync("pg_database_stats", "SUCCESS", null);
            await InsertRunsAsync(Collector, "PERMISSIONS", Reason);
            if (oneGoodRunInside)
            {
                await InsertRunAtAsync(connection, ct, end.AddHours(-hours / 2));
            }

            if (readLater)
            {
                await InsertRunAtAsync(connection, ct, now);
            }

            var verdict = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, Collector, end.AddHours(-hours), end, cancellationToken: ct);
            Assert.Equal(expected, verdict.Kind);
            await AssertAnswerAsync();

            await InsertRunsAsync("pg_instance_metrics", "SUCCESS", null);
            await InsertRunsAsync("pg_instance_cluster", "SUCCESS", null);
            await AssertAnswerAsync();

            Task InsertRunsAsync(string collector, string status, string? message) => DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected, error_message)
                SELECT $1 + row_number() OVER (), $2, $3, $4, $5 - make_interval(mins => m.ago), $6, 0, NULLIF($7, '')
                FROM generate_series(15, 19 * 24 * 60, 15) AS m(ago)
                """, CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(now), status, message ?? "");

            async Task AssertAnswerAsync()
            {
                var answer = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(
                    postgres, ServerName, hours, as_of: end.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture), cancellationToken: ct));
                var full = answer.TryGetProperty("events_status", out var eventsStatus);
                var word = full ? eventsStatus.GetString() ?? "empty" : answer.GetProperty("status").GetString();
                var text = answer.GetProperty(full ? "events_note" : "message").GetString() ?? "";
                Assert.Equal(expected == WatchKind.EveryRunFailed ? "precondition" : "empty", word);
                Assert.Equal(expected != WatchKind.AllClear, text.Contains(Reason, StringComparison.Ordinal));
                Assert.Equal(expected == WatchKind.PartlyWatched, text.Contains(verdict.Sentence ?? "no sentence", StringComparison.Ordinal));
            }
        });
    }

    [Fact]
    public async Task AFailedRunAfterAStoredEvent_IsNamedBesideTheEvent()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            await InsertRunAtAsync(connection, ct, DateTime.UtcNow.AddMinutes(-40));
            await InsertEventAsync(connection, ct, 45, "failover", "A failover is complete.");
            var before = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal(JsonValueKind.Null, before.GetProperty("failed_run_note").ValueKind);

            await InsertRunAsync(connection, ct, CollectorRuntimePrecondition.DegradedStatus, "The role is not authorized to perform rds:DescribeEvents.");
            var after = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            Assert.Equal(1, after.GetProperty("events_returned").GetInt32());
            Assert.Contains("rds:DescribeEvents", after.GetProperty("failed_run_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ARefusedCpuRead_IsThePrecondition()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events read test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            await InsertRunAsync(connection, ct, CollectorRuntimePrecondition.DegradedStatus, "The role is not authorized to perform pi:GetResourceMetrics.");
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.collection_log SET collector_name = 'pg_cpu_utilization' WHERE server_id = $1", ServerId);

            var answer = Parse(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, ServerName, cancellationToken: ct));

            Assert.Equal(CollectorRuntimePrecondition.StatusWord, answer.GetProperty("status").GetString());
            Assert.Contains("pi:GetResourceMetrics", answer.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }

    private static Task InsertRunAtAsync(NpgsqlConnection connection, CancellationToken ct, DateTime atUtc, string status = "SUCCESS", string? errorMessage = null) =>
        DarlingMcpTestData.ExecAsync(
            connection, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
              VALUES ($1, $2, $3, $4, $5, $6, $7)",
            CollectionIdGenerator.Next(), ServerId, ServerName, Collector, DarlingMcpTestData.Naive(atUtc), status, errorMessage);

    private static Task InsertRunAsync(NpgsqlConnection connection, CancellationToken ct, string status, string? errorMessage) =>
        DarlingMcpTestData.ExecAsync(
            connection, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
              VALUES ($1, $2, $3, $4, $5, $6, $7)",
            CollectionIdGenerator.Next(), ServerId, ServerName, Collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), status, errorMessage);

    private static async Task WithStoreAsync(
        string cs, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(postgres, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_events WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_metrics WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.config_monitored_servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}
