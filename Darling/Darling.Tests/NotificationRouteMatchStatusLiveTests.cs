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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database, so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #12401: <c>get_notification_routes</c> says, on each exact-metric route, whether its metric can ever match. Against a live store with a
/// family route, an exact route whose metric a family names, one whose metric only the alert log carries, and one nobody raises.
/// </summary>
public sealed class NotificationRouteMatchStatusLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AnExactMetricRoute_IsInTheTaxonomy_SeenInHistoryWithItsTime_OrCarriedByNoAlert_AndAFamilyRouteHasNoStatus()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the route match status live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = AgentIdentityLiveTests.PoolOfOne(scratch.ConnectionString);

        /* A scoped route makes the read ask for the server names as well (#14252). */
        await ExecAsync(source, @"
INSERT INTO config.config_monitored_servers (server_id, name, host, auth, is_enabled, engine) VALUES (1, 'route-scope', 'route-scope-host', 'integrated', TRUE, 'sqlserver');
INSERT INTO config.config_notification_routes (metric_match, slack_url, scope_server_id) VALUES ('Deadlocks', 'sealed', 1)", ct);

        foreach (var match in new[] { "performance", "High CPU", "Raised By A Script", "Nobody Raises This" })
        {
            await ExecAsync(source, $"INSERT INTO config.config_notification_routes (metric_match, slack_url) VALUES ('{match}', 'sealed')", ct);
        }

        /* The script's metric is in the log twice (the newest wins) and in another case: the router compares names without regard to case.
           A metric no route names is in the log too and must not matter. */
        await ExecAsync(source, @"
INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value) VALUES
  ('2026-07-01 10:00:00', 1, 'a', 'Raised By A Script', 1, 1),
  ('2026-07-02 11:30:15', 1, 'a', 'raised by a script', 1, 1),
  ('2026-07-03 09:00:00', 1, 'a', 'Something Else Entirely', 1, 1)", ct);

        var reply = JsonDocument.Parse(await DarlingMcpAlertTools.GetNotificationRoutes(source, ct)).RootElement;
        var routes = reply.GetProperty("routes").EnumerateArray().ToDictionary(r => r.GetProperty("metric_match").GetString()!);

        Assert.True(reply.GetProperty("match_status_read").GetBoolean());
        Assert.Equal("route-scope", routes["Deadlocks"].GetProperty("scope_server_name").GetString());
        Assert.Equal(JsonValueKind.Null, routes["performance"].GetProperty("match_status").ValueKind);
        Assert.Equal(JsonValueKind.Null, routes["performance"].GetProperty("last_seen_utc").ValueKind);
        Assert.Equal("in_taxonomy", routes["High CPU"].GetProperty("match_status").GetString());
        Assert.Equal(JsonValueKind.Null, routes["High CPU"].GetProperty("last_seen_utc").ValueKind);
        Assert.Equal("seen_in_history", routes["Raised By A Script"].GetProperty("match_status").GetString());
        Assert.Equal("2026-07-02T11:30:15.0000000Z", routes["Raised By A Script"].GetProperty("last_seen_utc").GetString());
        Assert.Equal("no_alert_carries", routes["Nobody Raises This"].GetProperty("match_status").GetString());
        Assert.Equal(JsonValueKind.Null, routes["Nobody Raises This"].GetProperty("last_seen_utc").ValueKind);
    }

    /* #12401 review: a failed read of the custom rules fails neither the route list nor a Custom: route into no_alert_carries. The rules
       table is renamed away in this test's own store so the read errors; the history read still works, so the exact route no family
       names keeps its status and only match_status_read goes false. */
    [Fact]
    public async Task ACustomRuleReadThatFails_StillAnswersTheRoutes_WithNoStatusOnACustomRoute_AndMatchStatusReadFalse()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the route match status live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        foreach (var match in new[] { "Custom:1", "Nobody Raises This" })
        {
            await ExecAsync(source, $"INSERT INTO config.config_notification_routes (metric_match, slack_url) VALUES ('{match}', 'sealed')", ct);
        }

        await ExecAsync(source, "ALTER TABLE config.custom_alert_rules RENAME TO custom_alert_rules_unreadable", ct);

        var reply = JsonDocument.Parse(await DarlingMcpAlertTools.GetNotificationRoutes(source, ct)).RootElement;
        var routes = reply.GetProperty("routes").EnumerateArray().ToDictionary(r => r.GetProperty("metric_match").GetString()!);

        Assert.False(reply.GetProperty("match_status_read").GetBoolean());
        Assert.Equal(JsonValueKind.Null, routes["Custom:1"].GetProperty("match_status").ValueKind);
        Assert.Equal(JsonValueKind.Null, routes["Custom:1"].GetProperty("last_seen_utc").ValueKind);
        Assert.Equal("no_alert_carries", routes["Nobody Raises This"].GetProperty("match_status").GetString());
    }

    /* #12401 review: a failed history read hands MatchStatus no lookup. A metric no family names then has no status, never a wrong
       no_alert_carries. A name a family does carry keeps in_taxonomy, which needs no history. */
    [Fact]
    public void AFailedHistoryRead_GivesAnUnknownExactMetricNoStatus_NotNoAlertCarries()
    {
        Assert.Equal((null, null), NotificationRouteKinds.MatchStatus("Nobody Raises This", null, lite: false, lastSeenUtc: null));
        Assert.Equal(("in_taxonomy", null), NotificationRouteKinds.MatchStatus("High CPU", null, lite: false, lastSeenUtc: null));
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
