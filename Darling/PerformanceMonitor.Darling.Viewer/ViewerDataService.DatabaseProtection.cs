/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// What the Database Protection tab reads for one server (#6873), the same answer as <c>get_database_protection</c>.
/// <see cref="Status"/> is <c>ok</c> or <c>overdue</c> with a capture, else <c>not_collected</c>, <c>precondition</c> or
/// <c>unavailable</c>, with <see cref="Message"/>. <see cref="Databases"/> are banded by <see cref="DatabaseProtectionBands"/>.
/// </summary>
public sealed record ViewerDatabaseProtectionRead(
    string Status,
    string? Message,
    DateTime? CapturedAt,
    IReadOnlyList<(DatabaseProtectionFact Fact, DatabaseProtectionBand Band)> Databases,
    DatabaseProtectionSummary? Summary)
{
    /// <summary>The one line the tab shows where <see cref="Message"/> is too long for it; the message is then the tooltip.</summary>
    public string? ShortMessage { get; init; }

    public const string Ok = "ok";
    public const string Overdue = "overdue";
    public const string NotCollected = "not_collected";
    public const string Precondition = "precondition";
    public const string Unavailable = "unavailable";

    /// <summary>A capture exists, so there are databases and a summary to show.</summary>
    public bool HasCapture => Summary is not null;
}

public sealed partial class ViewerDataService
{
    /// <summary>The window of captures the tab reads for the newest one, as <c>get_database_protection</c> defaults to.</summary>
    public const int DatabaseProtectionHoursBack = 24;

    /// <summary>
    /// One server's last full backup, log backup and CHECKDB per database, banded, for the <paramref name="hoursBack"/> hours
    /// ending at <paramref name="windowEndUtc"/>. With no capture the status order is <c>not_collected</c>, <c>precondition</c>, <c>unavailable</c>.
    /// </summary>
    public async Task<ViewerDatabaseProtectionRead> ReadDatabaseProtectionAsync(
        DarlingServer server, DateTime windowEndUtc, int hoursBack = DatabaseProtectionHoursBack, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(server);
        var read = await DarlingDatabaseProtectionReader.ReadAsync(
            _dataSource, server.ServerId, windowEndUtc.AddHours(-hoursBack), windowEndUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        if (read.HasCapture)
        {
            var capturedAt = DateTime.SpecifyKind(read.NewestCapture!.Value, DateTimeKind.Utc);
            /* #7611: each database against its own ages (database override, server override, global value), the resolution the alerts and the tool use. */
            var resolver = await DatabaseProtectionThresholdSettings.ReadAsync(
                _dataSource, server.ServerId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
            var banded = read.Databases
                .Select(d => (Fact: d, Band: DatabaseProtectionBands.Evaluate(d, capturedAt, resolver.For(d.DatabaseName))))
                .ToList();
            var summary = DatabaseProtectionBands.Summarize(banded);
            return new ViewerDatabaseProtectionRead(
                summary.OverdueDatabases > 0 ? ViewerDatabaseProtectionRead.Overdue : ViewerDatabaseProtectionRead.Ok,
                null, capturedAt, banded, summary);
        }

        var engineGap = ViewerServerTab.EngineGapNote(server.DisplayName, server.EngineEdition, server.EngineKind, "database_protection", awsRdsKind: AwsRdsKind.None);
        if (engineGap is not null)
        {
            return new ViewerDatabaseProtectionRead(ViewerDatabaseProtectionRead.NotCollected, engineGap, null, [], null);
        }

        var (text, _) = await ViewerServerTab.ReadEngineGapStateAsync(
            (serverId, collector) => GetCollectorLastRunAsync(serverId, collector, cancellationToken), null,
            server.ServerId, server.DisplayName, server.EngineEdition, server.EngineKind, "database_protection", 0,
            (serverId, collector) => GetLatestCollectorOutcomeAsync(serverId, collector, (windowEndUtc.AddHours(-hoursBack), windowEndUtc), cancellationToken), awsRdsKind: AwsRdsKind.None,
            () => GetServiceStartedAsync(cancellationToken), isCloudSql: server.IsCloudSql, pastRange: WatchedRange.EndsInThePast(windowEndUtc, DateTime.UtcNow));
        if (!string.IsNullOrEmpty(text))
        {
            /* #12900: a server with no collection at all stays unavailable, as on the web. */
            var status = text == ViewerServerTab.NothingCollectedNote(server.DisplayName) ? ViewerDatabaseProtectionRead.Unavailable : ViewerDatabaseProtectionRead.Precondition;
            return new ViewerDatabaseProtectionRead(status, text, null, [], null);
        }

        return new ViewerDatabaseProtectionRead(
            ViewerDatabaseProtectionRead.Unavailable,
            string.Create(CultureInfo.InvariantCulture,
                $"No database protection capture in the {hoursBack}-hour window ending {DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Utc):o}. The database_protection collector has not run in it."),
            null, [], null)
        { ShortMessage = "No database protection data was collected in this window." };
    }
}
