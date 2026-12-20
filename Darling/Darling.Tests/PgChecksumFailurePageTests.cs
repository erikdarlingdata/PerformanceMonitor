/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

public class PgChecksumFailurePageTests
{
    /// <summary>
    /// #12203: the finding of the checksum-failure fact goes through the real routing gate and the analysis notification service at the shipped
    /// settings (notify bar 1.5, uncorroborated route digest). A server whose counter moved pages on its own, because the storage returned a damaged
    /// page. A database with no failures scores 0 and sends nothing.
    /// </summary>
    [Theory]
    [InlineData(3.0, 1)]
    [InlineData(0.0, 0)]
    public async Task AChecksumFailureFinding_PagesAtDefaultSettings_OnlyWhenPagesFailed(double failures, int expectedPages)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.ChecksumFailures,
            Value = failures,
            ServerId = 1,
        };
        var severity = PgTargetScorer.ScoreBase(fact);

        AnalysisFinding Finding() => new()
        {
            ServerId = 1, ServerName = "PG01", Category = "pg_database", StoryPath = "PG_CHECKSUM_FAILURES", StoryPathHash = "checksum0000001",
            IncidentId = string.Empty, Severity = severity, Confidence = 0.2, FactCount = 1, RootFactKey = PgTargetFactKeys.ChecksumFailures, RootFactValue = failures,
            TimeRangeStart = new DateTime(2026, 12, 19, 1, 0, 0, DateTimeKind.Utc), TimeRangeEnd = new DateTime(2026, 12, 19, 2, 0, 0, DateTimeKind.Utc),
        };

        using var endpoint = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.GenericUrl = endpoint.Url;
        var settings = new DarlingAlertSettings(config);
        var sender = new DarlingFindingAlertSender(
            settings, new DiscardingHistoryStore(),
            new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, new DiscardingHistoryStore()),
            NullLogger.Instance);
        var notifier = new AnalysisNotificationService(sender, settings, f => f.ServerId.ToString(), NullLogger<AnalysisNotificationService>.Instance);
        await notifier.NotifyAsync([Finding()]);
        await notifier.FlushPendingAsync();

        Assert.Equal(expectedPages, endpoint.Bodies.Count);

        /* The routing decision the write path stores and the one the notifier makes agree. */
        var expectedRoute = expectedPages == 1 ? FindingRoute.Page : FindingRoute.Digest;
        Assert.Equal(expectedRoute, FindingRouting.Classify(Finding(), FindingRoute.Digest, 1.5).Route);
        Assert.Equal(expectedRoute, FindingRouting.ClassifyPersisted(PgTargetFactKeys.ChecksumFailures, 0.2, 1, FindingRoute.Digest, severity, 1.5, null).Route);
    }
}
