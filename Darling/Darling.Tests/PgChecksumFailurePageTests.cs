/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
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

    /// <summary>
    /// #12203: a damaged page in the server log is the same signal as a failed checksum, so a lone corruption-log fact pages at the shipped
    /// settings too. It scores its band (1.5, the notify bar), and a fact scored under the band stays in the digest.
    /// </summary>
    [Theory]
    [InlineData(3.0, 1)]
    [InlineData(0.0, 0)]
    public async Task ACorruptionLogFinding_PagesAtDefaultSettings_OnlyWhenErrorsWereLogged(double events, int expectedPages)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.CorruptionLogEvents,
            Value = events,
            ServerId = 1,
        };
        var severity = PgTargetScorer.ScoreBase(fact);

        AnalysisFinding Finding() => new()
        {
            ServerId = 1, ServerName = "PG01", Category = "pg_database", StoryPath = "PG_CORRUPTION_LOG_EVENTS", StoryPathHash = "corruptlog00001",
            IncidentId = string.Empty, Severity = severity, Confidence = 0.2, FactCount = 1, RootFactKey = PgTargetFactKeys.CorruptionLogEvents, RootFactValue = events,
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

        var expectedRoute = expectedPages == 1 ? FindingRoute.Page : FindingRoute.Digest;
        Assert.Equal(expectedRoute, FindingRouting.Classify(Finding(), FindingRoute.Digest, 1.5).Route);
        Assert.Equal(expectedRoute, FindingRouting.ClassifyPersisted(PgTargetFactKeys.CorruptionLogEvents, 0.2, 1, FindingRoute.Digest, severity, 1.5, null).Route);
    }

    private static Fact ScoredCorruptionFact(string key, string? database)
    {
        var fact = new Fact { Source = PgTargetSources.DatabaseSource, Key = key, Value = 3.0, ServerId = 1, DatabaseName = database };
        fact.BaseSeverity = fact.Severity = PgTargetScorer.ScoreBase(fact);
        return fact;
    }

    /// <summary>Runs the facts through the real story build, the incident clustering and the notifier at the shipped settings,
    /// and returns how many incidents the clustering made and how many pages left the notifier.</summary>
    private static async Task<(int Incidents, int Pages)> IncidentsAndPagesAsync(List<Fact> facts)
    {
        var engine = new InferenceEngine(new PgTargetRelationshipGraph());
        var stories = engine.BuildStories(facts);
        var incidents = engine.ClusterIntoIncidents(stories, facts);
        IncidentId.StampClusters("PG01", incidents);

        var findings = stories.Select(s => new AnalysisFinding
        {
            ServerId = 1, ServerName = "PG01", Category = "pg_database", StoryPath = s.StoryPath, StoryPathHash = s.StoryPathHash,
            IncidentId = s.IncidentId, Severity = s.Severity, Confidence = s.Confidence, FactCount = s.FactCount,
            RootFactKey = s.RootFactKey, RootFactValue = s.RootFactValue, DatabaseName = s.DatabaseName,
            TimeRangeStart = new DateTime(2026, 12, 19, 1, 0, 0, DateTimeKind.Utc), TimeRangeEnd = new DateTime(2026, 12, 19, 2, 0, 0, DateTimeKind.Utc),
        }).ToList();

        using var endpoint = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.GenericUrl = endpoint.Url;
        var settings = new DarlingAlertSettings(config);
        var sender = new DarlingFindingAlertSender(
            settings, new DiscardingHistoryStore(),
            new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, new DiscardingHistoryStore()),
            NullLogger.Instance);
        var notifier = new AnalysisNotificationService(sender, settings, f => f.ServerId.ToString(), NullLogger<AnalysisNotificationService>.Instance);
        await notifier.NotifyAsync(findings);
        await notifier.FlushPendingAsync();

        return (incidents.Count, endpoint.Bodies.Count);
    }

    /// <summary>
    /// #12203: one damaged page fires both the checksum fact and the corruption-log fact (a checksum failure also writes an XX001 error to the
    /// server log). The two facts run through the real story build, the incident clustering and the notifier at the shipped settings, and the
    /// operator gets ONE page, whichever fact is processed first. Before the graph edge they were two incidents and two pages. The database
    /// cases: the same name (any case) joins, and a fact with no database (shared catalogs, or log lines the collector could not attach to
    /// one) is server-scoped and joins too.
    /// </summary>
    [Theory]
    [InlineData(true, null, null)]
    [InlineData(false, null, null)]
    [InlineData(true, "orders", "orders")]
    [InlineData(false, "orders", "orders")]
    [InlineData(true, "orders", "ORDERS")]
    [InlineData(true, "orders", null)]
    [InlineData(false, null, "orders")]
    public async Task ABothFactsOnOneServer_AreOneIncident_AndPageOnce(bool checksumFirst, string? checksumDatabase, string? logDatabase)
    {
        var checksum = ScoredCorruptionFact(PgTargetFactKeys.ChecksumFailures, checksumDatabase);
        var log = ScoredCorruptionFact(PgTargetFactKeys.CorruptionLogEvents, logDatabase);
        List<Fact> facts = checksumFirst ? [checksum, log] : [log, checksum];

        var (incidents, pages) = await IncidentsAndPagesAsync(facts);

        Assert.Equal(1, incidents);
        Assert.Equal(1, pages);
    }

    /// <summary>
    /// #12203 review: damage counted for database A and a corruption error logged for database B are two pages, not one. Before the edge
    /// compared the database, the checksum-first order (the one the collector emits) walked from the checksum fact onto the log fact and made
    /// one story, so the second database's damage rode on the first one's page.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABothFactsInDifferentDatabases_AreTwoIncidents_AndPageTwice(bool checksumFirst)
    {
        var checksum = ScoredCorruptionFact(PgTargetFactKeys.ChecksumFailures, "orders");
        var log = ScoredCorruptionFact(PgTargetFactKeys.CorruptionLogEvents, "billing");
        List<Fact> facts = checksumFirst ? [checksum, log] : [log, checksum];

        var (incidents, pages) = await IncidentsAndPagesAsync(facts);

        Assert.Equal(2, incidents);
        Assert.Equal(2, pages);
    }

    /// <summary>
    /// #12203 review: the corruption arm is checked ahead of the recurrence rule, so corruption that repeats on a weekly schedule still pages
    /// instead of going to the digest.
    /// </summary>
    [Theory]
    [InlineData("PG_CHECKSUM_FAILURES")]
    [InlineData("PG_CORRUPTION_LOG_EVENTS")]
    public void ACorruptionFindingCarryingTheRecurrenceLabel_StillPages(string rootFactKey)
    {
        Assert.Equal(FindingRoute.Page,
            FindingRouting.Classify(rootFactKey, 1, 0, 0, FindingRoute.Digest, 1.5, 1.5, recurringWeeks: 3).Route);
    }

    /// <summary>
    /// #12203: the page is gated on the score. A corruption-log finding scored under 1.5 stays in the digest, and so does a checksum finding.
    /// </summary>
    [Theory]
    [InlineData("PG_CORRUPTION_LOG_EVENTS", 1.4)]
    [InlineData("PG_CHECKSUM_FAILURES", 1.4)]
    public void ALoneCorruptionFindingScoredUnderItsBand_StaysInTheDigest(string rootFactKey, double severity)
    {
        var finding = new AnalysisFinding
        {
            ServerId = 1, ServerName = "PG01", Category = "pg_database", StoryPath = rootFactKey, StoryPathHash = "lowscore0000001",
            IncidentId = string.Empty, Severity = severity, Confidence = 0.2, FactCount = 1, RootFactKey = rootFactKey, RootFactValue = 1,
            TimeRangeStart = new DateTime(2026, 12, 19, 1, 0, 0, DateTimeKind.Utc), TimeRangeEnd = new DateTime(2026, 12, 19, 2, 0, 0, DateTimeKind.Utc),
        };

        Assert.Equal(FindingRoute.Digest, FindingRouting.Classify(finding, FindingRoute.Digest, 1.5).Route);
        Assert.Equal(FindingRoute.Digest, FindingRouting.ClassifyPersisted(rootFactKey, 0.2, 1, FindingRoute.Digest, severity, 1.5, null).Route);
    }
}
