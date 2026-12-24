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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database and is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #12001: a route whose exact name no alert can carry is still saved, and the answer says so in one sentence. A name an alert can
/// carry never gets the sentence: a census metric (in any case), a recovery, a family, <c>*</c>, an analysis match, an external
/// source's name and the <c>Custom:&lt;id&gt;</c> name of a stored rule.
/// </summary>
public sealed class RouteUnknownMatchNoteTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public void ANameNoAlertCarries_GetsTheSentence_AndEveryNameThatCanMatchDoesNot()
    {
        var note = NotificationRouteKinds.UnknownMetricNote("  zzz-nothing ");
        Assert.NotNull(note);
        Assert.Contains("'zzz-nothing'", note, StringComparison.Ordinal);

        foreach (var matches in new[]
        {
            "High CPU", "high cpu", "Server Restored", "performance", "Performance", "*", "Analysis: *", "Analysis: Missing index",
            "External:billing:disk-full", InvestigationTriggerKinds.ChangeWatchMetric, "change watch",
        })
        {
            Assert.Null(NotificationRouteKinds.UnknownMetricNote(matches));
        }

        /* A custom rule's alerts are named Custom:<id>: only a rule in the store has the name, and the rule's own name never matches. */
        var stored = new[] { CustomAlertEvaluator.MetricNameFor(42) };
        Assert.Null(NotificationRouteKinds.UnknownMetricNote("Custom:42", stored));
        Assert.NotNull(NotificationRouteKinds.UnknownMetricNote("Custom:43", stored));
        Assert.NotNull(NotificationRouteKinds.UnknownMetricNote("Disk watch", stored));

        /* Lite has no custom rules and never opens a change watch: its sentence leaves the rule words out, and Change Watch matches nothing there. */
        var lite = NotificationRouteKinds.UnknownMetricNote("Custom:42", null, lite: true);
        Assert.NotNull(lite);
        Assert.DoesNotContain("custom alert rule", lite, StringComparison.OrdinalIgnoreCase);
        Assert.NotNull(NotificationRouteKinds.UnknownMetricNote(InvestigationTriggerKinds.ChangeWatchMetric, null, lite: true));
        Assert.Null(NotificationRouteKinds.UnknownMetricNote("High CPU", null, lite: true));
    }

    [Fact]
    public async Task CreateAndUpdate_SaveAnUnknownName_AndSayItMatchesNothing_ButStaySilentForAKnownName()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to run the route note check.");
        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var bodySucceeded = false;
        long customId;
        try
        {
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                /* The route functions are made by the owner, as the managed batch does. */
                await using var functions = new NpgsqlCommand(DarlingManagedRoles.BuildNotificationRouteFunctionsSql("config"), connection);
                await functions.ExecuteNonQueryAsync(ct);
                await using var rule = new NpgsqlCommand("INSERT INTO config.custom_alert_rules (name, definition) VALUES ('Disk watch', '{}'::jsonb) RETURNING id", connection);
                customId = Convert.ToInt64(await rule.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var typo = JsonDocument.Parse(await DarlingMcpAlertTools.CreateNotificationRoute(source, "zzz-nothing", cancellationToken: ct)).RootElement;
            Assert.Equal("created", typo.GetProperty("status").GetString());
            Assert.Contains("'zzz-nothing'", typo.GetProperty("note").GetString(), StringComparison.Ordinal);
            Assert.Contains("matches nothing", typo.GetProperty("note").GetString(), StringComparison.Ordinal);

            var known = JsonDocument.Parse(await DarlingMcpAlertTools.CreateNotificationRoute(source, "high cpu", cancellationToken: ct)).RootElement;
            Assert.Equal("created", known.GetProperty("status").GetString());
            Assert.DoesNotContain("matches nothing", known.GetProperty("note").GetString(), StringComparison.Ordinal);
            var knownId = known.GetProperty("route").GetProperty("route_id").GetInt32();

            var renamed = JsonDocument.Parse(await DarlingMcpAlertTools.UpdateNotificationRoute(source, knownId, metric_match: "Blocking Detectd", cancellationToken: ct)).RootElement;
            Assert.Equal("updated", renamed.GetProperty("status").GetString());
            Assert.Contains("'Blocking Detectd'", renamed.GetProperty("note").GetString(), StringComparison.Ordinal);

            var elsewhere = JsonDocument.Parse(await DarlingMcpAlertTools.UpdateNotificationRoute(source, knownId, enabled: false, cancellationToken: ct)).RootElement;
            Assert.Equal("updated", elsewhere.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, elsewhere.GetProperty("note").ValueKind);

            /* A Custom:<id> match is known when the stored rule has the id, and unknown otherwise. */
            var storedRule = JsonDocument.Parse(await DarlingMcpAlertTools.CreateNotificationRoute(source, CustomAlertEvaluator.MetricNameFor(customId), cancellationToken: ct)).RootElement;
            Assert.Equal("created", storedRule.GetProperty("status").GetString());
            Assert.DoesNotContain("matches nothing", storedRule.GetProperty("note").GetString(), StringComparison.Ordinal);
            var strayRule = JsonDocument.Parse(await DarlingMcpAlertTools.CreateNotificationRoute(source, CustomAlertEvaluator.MetricNameFor(customId + 1000), cancellationToken: ct)).RootElement;
            Assert.Equal("created", strayRule.GetProperty("status").GetString());
            Assert.Contains("matches nothing", strayRule.GetProperty("note").GetString(), StringComparison.Ordinal);

            /* A rules read that fails is no note, never a failed write: the route is created all the same. */
            await using (var owner = new NpgsqlConnection(scratch.ConnectionString))
            {
                await owner.OpenAsync(ct);
                await using var drop = new NpgsqlCommand("DROP TABLE config.custom_alert_rules CASCADE", owner);
                await drop.ExecuteNonQueryAsync(ct);
            }

            var blind = JsonDocument.Parse(await DarlingMcpAlertTools.CreateNotificationRoute(source, "Custom:7", cancellationToken: ct)).RootElement;
            Assert.Equal("created", blind.GetProperty("status").GetString());
            Assert.DoesNotContain("matches nothing", blind.GetProperty("note").GetString(), StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
