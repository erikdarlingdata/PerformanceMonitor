/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6928 (V229): the viewer's part of the route severity filter. The store-version probe maps the new column to 229, the list names
/// the filter in words, and a route's choice round-trips through the viewer's insert, update and sealed save. A store below V229 has no
/// column, so the list still opens and every route reads as Both.
/// </summary>
/* #1776 own-store: its one live fact mints its own scratch database through ScratchPostgres and touches nothing on the shared
   one, so it is not serialized against the live-postgres collection. */
public sealed class ViewerNotificationRouteSeveritiesTests
{
    [Theory]
    [InlineData("both", "Both")]
    [InlineData("critical", "Critical only")]
    [InlineData("warning", "Warning only")]
    [InlineData("CRITICAL", "Critical only")]
    [InlineData("", "Both")]
    [InlineData("something-new", "Both")]
    public void TheGridWords_NameTheFilter_AndAnUnknownWordReadsAsBoth(string stored, string expected) =>
        Assert.Equal(expected, new NotificationRouteRow { Severities = stored }.SeveritiesDisplay);

    [Fact]
    public void ANewRoute_DefaultsToBoth_AndTheCloneAndTheDraftKeepTheChoice()
    {
        Assert.Equal(NotificationRouteKinds.SeveritiesBoth, new NotificationRouteRow().Severities);
        var row = new NotificationRouteRow { MetricMatch = "performance", SmtpRecipients = "a@example.invalid", Severities = "critical" };
        Assert.Equal("critical", row.Clone().Severities);
        Assert.Equal("critical", row.ToDraft().Severities);
        Assert.Null(ViewerDataService.ValidateNotificationRoute(row));
        Assert.NotNull(ViewerDataService.ValidateNotificationRoute(new NotificationRouteRow { MetricMatch = "performance", SmtpRecipients = "a@example.invalid", Severities = "major" }));
    }

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task Live_TheSeverityRoundTripsThroughTheViewer()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the viewer's route severity round trip.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var key = PasswordPrivateKey.Generate();
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await ExecAsync(connection, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING", ct);
            await ExecAsync(connection, "INSERT INTO config.config_notification (id) VALUES (1) ON CONFLICT (id) DO NOTHING", ct);

            await using (var viewer = new ViewerDataService(scratch.ConnectionString))
            {
                var inserted = await viewer.InsertNotificationRouteAsync(
                    new NotificationRouteRow { MetricMatch = "performance", SmtpRecipients = "a@example.invalid", Severities = "critical" }, ct);
                var plain = await viewer.InsertNotificationRouteAsync(
                    new NotificationRouteRow { MetricMatch = "reports", SmtpRecipients = "b@example.invalid" }, ct);
                var sealedId = await viewer.SaveNotificationRouteSealedAsync(
                    new NotificationRouteRow { MetricMatch = "agent-jobs", SlackUrl = "https://hooks.example.invalid/w", Severities = "warning" },
                    null, new NotificationRow(), new ViewerPasswordSealer(key.PublicKey), null, ct);

                var read = await viewer.GetNotificationRoutesAsync(ct);
                Assert.Equal("critical", read.Single(r => r.RouteId == inserted).Severities);
                Assert.Equal("both", read.Single(r => r.RouteId == plain).Severities);
                Assert.Equal("warning", read.Single(r => r.RouteId == sealedId).Severities);
                Assert.Equal("Critical only", read.Single(r => r.RouteId == inserted).SeveritiesDisplay);

                var edited = read.Single(r => r.RouteId == inserted).Clone();
                edited.Severities = "warning";
                await viewer.UpdateNotificationRouteAsync(edited, ct);
                Assert.Equal("warning", (await viewer.GetNotificationRoutesAsync(ct)).Single(r => r.RouteId == inserted).Severities);

                await Assert.ThrowsAsync<ArgumentException>(() => viewer.InsertNotificationRouteAsync(
                    new NotificationRouteRow { MetricMatch = "performance", SmtpRecipients = "c@example.invalid", Severities = "major" }, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
