// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */

/// <summary>#14633: a digest rule holds an external alert, recorded through the real deliverer.</summary>
public sealed class ExternalAlertDigestRuleLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ADigestRule_HoldsAnExternalAlert_AndTheNextOneAfterTheRulePagesAsARise()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the external alert digest rule's live fact.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var succeeded = false;
        try
        {
            await RunAsync(scratch.ConnectionString, ct);
            succeeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, succeeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task RunAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(connectionString);

        using var endpoint = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.TeamsUrl = endpoint.Url;
        var settings = new DarlingAlertSettings(config);
        var history = new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
        var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
        var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);

        var rule = new MuteRule { Action = MuteRuleActions.Digest, ExternalSource = "nagios", Reason = "known noise" };
        var ruleOn = true;
        var mutedByRule = false;
        AlertOutcome? last = null;
        var drain = new ExternalAlertDrain(
            new ExternalAlertStore(dataSource, 30),
            () => true,
            (outcome, token) =>
            {
                last = outcome;
                return deliverer.DeliverAndReportAsync(outcome, token);
            },
            (_, _, _, _, _, _) => Task.FromResult(AlertChannelOutcome.NotAttempted),
            history,
            _ => mutedByRule,
            _ => null,
            "test:1",
            NullLogger.Instance,
            digestWindowReason: context => ruleOn && rule.MatchesDigestAt(context, DateTime.UtcNow) ? rule.DigestHoldReason() : null);

        await ScalarAsync("INSERT INTO config.external_alert_source (source_name, role_name) VALUES ('nagios', 'role_nagios')");

        var held = await SubmitAsync();
        await drain.RunPassAsync(ct);
        Assert.Empty(endpoint.Bodies);
        Assert.Equal("digest|false|false", await NewestRowAsync());
        Assert.Equal("delivered", await StatusAsync(held));
        Assert.Equal(0, (await drain.RunPassAsync(ct)).Claimed);
        Assert.Null(await ScalarAsync("SELECT fired_severity FROM config.external_alert_state WHERE alert_key = 'disk'"));

        /* A mute rule wins over the digest rule. */
        mutedByRule = true;
        var other = await SubmitAsync("other");
        await drain.RunPassAsync(ct);
        Assert.Empty(endpoint.Bodies);
        Assert.Equal("muted", await StatusAsync(other));
        mutedByRule = false;

        /* Nobody was told of the held Critical, so the next one is still a rise and pages. */
        ruleOn = false;
        var paged = await SubmitAsync();
        await drain.RunPassAsync(ct);
        Assert.True(last!.Context!.EscalationBypassesCooldown);
        Assert.Single(endpoint.Bodies);
        Assert.Equal("delivered", await StatusAsync(paged));

        async Task<string?> ScalarAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            var value = await command.ExecuteScalarAsync(ct);
            return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
        }

        async Task<long> SubmitAsync(string key = "disk") => Convert.ToInt64(await ScalarAsync(
            "INSERT INTO config.external_alert_pending (source_id, kind, alert_key, severity, title, expires_at)"
            + $" SELECT source_id, 'fire', '{key}', 'critical', 'a title', now() + interval '15 minutes'"
            + " FROM config.external_alert_source WHERE source_name = 'nagios' RETURNING pending_id"), CultureInfo.InvariantCulture);

        Task<string?> StatusAsync(long id) =>
            ScalarAsync($"SELECT status FROM config.external_alert_pending WHERE pending_id = {id}");

        Task<string?> NewestRowAsync() => ScalarAsync(
            "SELECT concat_ws('|', notification_type, alert_sent::text, muted::text) FROM config.config_alert_log ORDER BY alert_time DESC LIMIT 1");
    }
}
