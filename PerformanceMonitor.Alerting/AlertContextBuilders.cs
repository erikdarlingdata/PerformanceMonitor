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
using System.Text;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The pure alert-context builders and helpers both apps' alert engines call, so rendered detail and #1140 dedup
/// fingerprints agree. The Dashboard's async blocking and deadlock builders stay app-side (rendering diverged).
/// </summary>
public static class AlertContextBuilders
{
    /// <summary>
    /// Keys an alert that fires once per subject (a database, a plan, a wait type), so each subject has its own cooldown and
    /// PagerDuty incident (#13544). The key hashes the exact subject because <see cref="AlertFingerprint.ForKey"/> lowercases
    /// it, and two databases can differ by case only. No involved objects: they would add a line to every card.
    /// </summary>
    public static void KeyBySubject(AlertContext context, string fingerprintServer, string metricName, string subject)
    {
        context.Incidents = new List<AlertIncident>
        {
            AlertFingerprint.ForKey(fingerprintServer, metricName, AlertFingerprint.Hash(subject))!,
        };
        context.IncidentOnlyKeysAlert = true;
    }

    /// <summary>
    /// The blocking-alert context from the store's blocked-process rows (see
    /// <see cref="IAlertReadAdapter.GetRecentBlockedProcessReportsAsync"/>). Excluded databases drop their rows,
    /// no-database rows pass. Null when nothing renders.
    /// </summary>
    /// <param name="decorateIncidents">
    /// #2216: optional hook on the grouped incidents, applied before rendering because the renderer projects them into
    /// detail items in the same pass (see <see cref="IncidentOccurrenceAccumulator"/>).
    /// </param>
    public static AlertContext? BuildBlockingContext(
        string serverName, IReadOnlyList<BlockedProcessAlertRow>? events, IReadOnlyList<string> excludedDatabases,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null)
    {
        if (events == null || events.Count == 0) return null;

        var filtered = BlockingWaitRows(events, excludedDatabases);
        if (filtered.Count == 0) return null;

        var groups = GroupBlocking(serverName, filtered);

        const int maxGroups = 10;
        var shown = groups.Take(maxGroups).ToList();

        var context = new AlertContext();
        foreach (var g in shown)
        {
            var item = new AlertDetailItem
            {
                Heading = g.OccurrenceCount > 1 ? $"Blocking chain (x{g.OccurrenceCount})" : "Blocking chain",
                Fields = new(),
                OwnerDedupKey = g.Incident.DedupKey /* #10433 */
            };
            if (!string.IsNullOrEmpty(g.Database))
                item.Fields.Add(("Database", g.Database));
            if (!string.IsNullOrEmpty(g.BlockedQuery))
                item.Fields.Add(("Blocked Query", TruncateStatement(g.BlockedQuery)));
            if (!string.IsNullOrEmpty(g.BlockingQuery))
                item.Fields.Add(("Blocking Query", TruncateStatement(g.BlockingQuery)));
            if (g.BlockerState is not null)
                item.Fields.Add((BlockingIncidentGrouper.BlockerStateLabel, g.BlockerState));
            if (g.BlockerCount is { } blockers)
                item.Fields.Add((BlockingIncidentGrouper.BlockersLabel, blockers.ToString(CultureInfo.InvariantCulture)));
            if (g.WaitType is not null)
                item.Fields.Add((BlockingIncidentGrouper.WaitTypeLabel, g.WaitType));
            item.Fields.Add(("Wait Range", g.Incident.WaitRange ?? g.MaxWaitMs.ToString()));
            context.Details.Add(item);
        }

        /* Surface the true total instead of silently dropping (gotqn's report). */
        if (groups.Count > maxGroups)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = $"+{groups.Count - maxGroups} more distinct blocking {(groups.Count - maxGroups == 1 ? "incident" : "incidents")}",
                Fields = new()
            });
        }

        /* For the one card of an unfiltered Summary send: the report of the first incident shown that has one, so it matches
           a sample on the card. A card for a subset of the incidents attaches the incident's own (#3330). */
        var firstXml = AlertIncidentAttachment.ForIncidents(shown.Select(g => g.Incident).ToList())?.Xml
            ?? filtered.FirstOrDefault(e => e.HasReportXml)?.BlockedProcessReportXml;
        if (!string.IsNullOrEmpty(firstXml))
        {
            context.AttachmentXml = firstXml;
            context.AttachmentFileName = AlertIncidentAttachment.BlockedProcessReportFileName;
        }

        context.MuteEventsOutsideIncidents = groups.Skip(maxGroups).SelectMany(g => g.Incident.MuteEvents ?? Array.Empty<AlertMuteEvent>()).ToList();
        AlertIncidentRenderer.Apply(context, Decorate(shown.Select(g => g.Incident).ToList(), decorateIncidents));

        return context.Details.Count == 0 ? null : context;
    }

    /// <summary>One mute-check event per row of <see cref="BlockingWaitRows"/> (#12626), with the statements unjudged and whole.</summary>
    public static IReadOnlyList<AlertMuteEvent> BlockingMuteEvents(
        IReadOnlyList<BlockedProcessAlertRow>? events, IReadOnlyList<string> excludedDatabases) =>
        events == null
            ? Array.Empty<AlertMuteEvent>()
            : BlockingWaitRows(events, excludedDatabases)
                .Select(e => new AlertMuteEvent(e.DatabaseName, new[] { e.BlockedSqlText, e.BlockingSqlText }))
                .ToList();

    /// <summary>One mute-check event per deadlock the alert counts (#12626), its databases as the card writes them.</summary>
    public static IReadOnlyList<AlertMuteEvent> DeadlockMuteEvents(
        IReadOnlyList<DeadlockAlertRow>? deadlocks, IReadOnlyList<string> excludedDatabases) =>
        deadlocks == null
            ? Array.Empty<AlertMuteEvent>()
            : ParseDeadlocks(FilterDeadlocks(deadlocks, excludedDatabases))
                .Select(p => DeadlockMuteEvent(p.Databases, p.Row))
                .ToList();

    private static AlertMuteEvent DeadlockMuteEvent(IReadOnlyList<string> databases, DeadlockAlertRow row) =>
        new(databases.Count > 0 ? string.Join(", ", databases) : null, new[] { row.VictimSqlText });

    /// <summary>
    /// The deadlock-alert context. Deadlocks whose processes all ran in excluded databases drop
    /// (<see cref="IsDeadlockExcluded"/>). The first graph XML is attached. Null when nothing survives.
    /// <para>Each fingerprint incident is self-contained (#2108, #2109). Standalone "Deadlock Victim" items are only
    /// for deadlocks with no parseable objects.</para>
    /// </summary>
    /// <param name="decorateIncidents">
    /// #2216: see <see cref="BuildBlockingContext"/>. Applied before the per-incident render loop.
    /// </param>
    public static AlertContext? BuildDeadlockContext(
        string serverName, IReadOnlyList<DeadlockAlertRow>? deadlocks, IReadOnlyList<string> excludedDatabases,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null)
    {
        if (deadlocks == null || deadlocks.Count == 0) return null;

        var filtered = FilterDeadlocks(deadlocks, excludedDatabases);
        if (filtered.Count == 0) return null;

        var context = new AlertContext();
        /* The alert-level attachment, for the ONE card an unfiltered Summary send produces — see the same
           note in BuildBlockingContext. Each incident carries its own graph too (#3330, in
           GroupParsedDeadlocks). */
        var firstGraph = filtered.FirstOrDefault(d => d.HasDeadlockXml)?.DeadlockGraphXml;
        if (!string.IsNullOrEmpty(firstGraph))
        {
            context.AttachmentXml = firstGraph;
            context.AttachmentFileName = AlertIncidentAttachment.DeadlockGraphFileName;
        }

        /* One parse pass per deadlock: the fingerprint's object set and the discrete Database fact's
           database set (#2109) both come off the graph. */
        var parsed = ParseDeadlocks(filtered);

        /* Deadlocks the fingerprint cannot see (no parseable objects) would vanish entirely under the
           incident-only rendering, so they keep the standalone victim item — the #1140 rule that "the
           builder still displays them", now scoped to exactly the events that need it. */
        const int maxVictims = 3;
        var victims = parsed.Where(p => p.Objects.Count == 0).ToList();
        context.MuteEventsOutsideIncidents = victims.Select(p => DeadlockMuteEvent(p.Databases, p.Row)).ToList();
        foreach (var p in victims.Take(maxVictims))
        {
            var item = new AlertDetailItem
            {
                Heading = "Deadlock Victim",
                Fields = new()
            };

            if (p.Databases.Count > 0)
                item.Fields.Add(("Database", string.Join(", ", p.Databases)));
            if (!string.IsNullOrEmpty(p.Row.VictimSqlText))
                item.Fields.Add(("Victim SQL", TruncateStatement(p.Row.VictimSqlText)));
            if (!string.IsNullOrEmpty(p.Row.ProcessSummary))
                item.Fields.Add(("Processes", p.Row.ProcessSummary));
            /* #3442: the same per-party facts the fingerprinted item carries. Both render paths take
               them from the one parse in ParseDeadlocks, because the two lists disagreeing on what a
               deadlock's parties were is the #2108 defect in a narrower place. */
            foreach (var party in p.Parties)
                item.Fields.Add(party);

            context.Details.Add(item);
        }

        if (victims.Count > maxVictims)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = $"+{victims.Count - maxVictims} more deadlock {(victims.Count - maxVictims == 1 ? "victim" : "victims")}",
                Fields = new()
            });
        }

        /* #1140: fingerprint each deadlock by its sorted involved-object set, across ALL deadlocks in
           the window, grouped so recurrences over the same objects collapse to one incident with a
           count. Each incident renders self-contained (#2108): heading + its representative's forensic
           fields + the dedup metadata, one item per incident. */
        var groups = GroupParsedDeadlocks(serverName, parsed);
        var incidents = Decorate(groups.Select(g => g.Incident).ToList(), decorateIncidents);
        if (incidents.Count > 0)
        {
            context.Incidents = new List<AlertIncident>(incidents);
            for (int n = 0; n < incidents.Count; n++)
            {
                var heading = incidents.Count == 1 ? "Deadlock" : $"Deadlock {n + 1} of {incidents.Count}";
                context.Details.Add(AlertIncidentRenderer.BuildItem(incidents[n], heading, includeDetailFields: true));
            }
        }

        return context;
    }

    /// <summary>
    /// #2216: the fingerprinted incidents for a set of blocked-process rows, using the same <c>FilterBlocking</c> and
    /// <c>GroupBlocking</c> as <see cref="BuildBlockingContext"/> so the engine's fingerprint-keyed occurrence state cannot
    /// drift from the rendering path. Uncapped: a fingerprint outside the rendered top 10 still has a live incident, and
    /// dropping it would reset its total.
    /// </summary>
    public static IReadOnlyList<AlertIncident> BlockingIncidents(
        string serverName, IReadOnlyList<BlockedProcessAlertRow>? events, IReadOnlyList<string> excludedDatabases)
    {
        if (events == null || events.Count == 0) return Array.Empty<AlertIncident>();

        var filtered = BlockingWaitRows(events, excludedDatabases);
        if (filtered.Count == 0) return Array.Empty<AlertIncident>();

        return GroupBlocking(serverName, filtered).Select(g => g.Incident).ToList();
    }

    /// <summary>
    /// #2216: the deadlock twin of <see cref="BlockingIncidents"/> — same grouping
    /// <see cref="BuildDeadlockContext"/> uses, for the same reason.
    /// </summary>
    public static IReadOnlyList<AlertIncident> DeadlockIncidents(
        string serverName, IReadOnlyList<DeadlockAlertRow>? deadlocks, IReadOnlyList<string> excludedDatabases)
    {
        if (deadlocks == null || deadlocks.Count == 0) return Array.Empty<AlertIncident>();

        var filtered = FilterDeadlocks(deadlocks, excludedDatabases);
        if (filtered.Count == 0) return Array.Empty<AlertIncident>();

        return GroupDeadlocks(serverName, filtered).Select(g => g.Incident).ToList();
    }

    /// <summary>
    /// #2362: observation lists for fingerprinted alerts, like <see cref="BlockingIncidents"/>. Uncapped on purpose:
    /// observing only the rendered subset would reset the total of anything outside it (#2216).
    /// </summary>
    public static IReadOnlyList<AlertIncident> LongRunningQueryIncidents(
        string serverName, IReadOnlyList<LongRunningQueryInfo>? queries)
    {
        if (queries is null || queries.Count == 0) return Array.Empty<AlertIncident>();

        /* #1140: dedup key = query_hash (stable across literals/plans). Null hash -> no incident.
           #5711: an all-zero hash is "the engine did not say" (BACKUP, DBCC and some maintenance requests carry
           0x0000000000000000), not a query, and keyed on as-is it folded every such request in one database into
           one incident. The original rule extends to it: a query whose hash is unknown (NULL, empty or all-zero,
           QueryHashIdentity.IsUnknown) emits no incident, whatever its text. A known hash keys exactly as before. */
        return queries
            .Select(q => LongRunningQueryIncident(serverName, q))
            .Where(i => i is not null).Select(i => i!).ToList();
    }

    /// <summary>#10433: one session's incident, or null when its hash is unknown. The list above and the card's session
    /// item (<see cref="AlertDetailItem.OwnerDedupKey"/>) both read it, so the item and its incident cannot disagree.</summary>
    private static AlertIncident? LongRunningQueryIncident(string serverName, LongRunningQueryInfo q) =>
        QueryHashIdentity.IsUnknown(q.QueryHash)
            ? null
            : AlertFingerprint.ForKey(serverName, AlertFingerprint.Query, q.QueryHash!,
                string.IsNullOrEmpty(q.DatabaseName) ? Array.Empty<string>() : new[] { q.DatabaseName },
                database: q.DatabaseName)
                .WithDetail(
                    LongRunningQueryMuteEvent(q),
                    ("Database", q.DatabaseName),
                    ("Query", string.IsNullOrEmpty(q.QueryText) ? null : TruncateStatement(q.QueryText)));

    private static AlertMuteEvent LongRunningQueryMuteEvent(LongRunningQueryInfo q) => new(q.DatabaseName, new[] { q.QueryText }, q.WaitType);

    /// <summary>What the mute rules are asked about this incident, and the facts that a per-event row shows and the mute form reads
    /// back. They are no part of the dedup key, and a summary card leaves them out. An empty value adds no field.</summary>
    private static AlertIncident? WithDetail(
        this AlertIncident? incident, AlertMuteEvent muteEvent, params (string Label, string? Value)[] facts)
    {
        var fields = facts.Where(f => !string.IsNullOrWhiteSpace(f.Value)).Select(f => new AlertIncidentField(f.Label, f.Value!)).ToList();
        return incident is null
            ? null
            : incident with { DetailFields = fields.Count == 0 ? incident.DetailFields : fields, MuteEvents = new[] { muteEvent } };
    }

    /// <inheritdoc cref="LongRunningQueryIncidents"/>
    public static IReadOnlyList<AlertIncident> VolumeFreeSpaceIncidents(
        string serverName, IReadOnlyList<VolumeFreeSpaceInfo>? volumes)
    {
        if (volumes is null || volumes.Count == 0) return Array.Empty<AlertIncident>();

        /* #1140: dedup key per volume (the drive/mount point). */
        return volumes
            .Select(v => VolumeFreeSpaceIncident(serverName, v))
            .Where(i => i is not null).Select(i => i!).ToList();
    }

    private static AlertIncident? VolumeFreeSpaceIncident(string serverName, VolumeFreeSpaceInfo v) =>
        AlertFingerprint.ForKey(serverName, AlertFingerprint.Disk, v.MountPoint, new[] { v.MountPoint });

    /// <inheritdoc cref="LongRunningQueryIncidents"/>
    public static IReadOnlyList<AlertIncident> PvsPressureIncidents(
        string serverName, IReadOnlyList<PvsPressureInfo>? databases)
    {
        if (databases is null || databases.Count == 0) return Array.Empty<AlertIncident>();

        return databases
            .Select(d => PvsPressureIncident(serverName, d))
            .Where(i => i is not null).Select(i => i!).ToList();
    }

    private static AlertIncident? PvsPressureIncident(string serverName, PvsPressureInfo d) =>
        AlertFingerprint.ForKey(serverName, AlertFingerprint.Database, d.DatabaseName, new[] { d.DatabaseName },
            database: d.DatabaseName)
            .WithDetail(new AlertMuteEvent(d.DatabaseName), ("Database", d.DatabaseName));

    /// <inheritdoc cref="LongRunningQueryIncidents"/>
    public static IReadOnlyList<AlertIncident> AnomalousJobIncidents(
        string serverName, IReadOnlyList<AnomalousJobInfo>? jobs)
    {
        if (jobs is null || jobs.Count == 0) return Array.Empty<AlertIncident>();

        /* #1140: dedup key per job (job name, scoped to the instance via serverName). */
        return jobs
            .Select(j => JobIncident(serverName, j.JobName))
            .Where(i => i is not null).Select(i => i!).ToList();
    }

    /// <summary>The per-job incident both job cards key on (job name, scoped to the instance via serverName).</summary>
    private static AlertIncident? JobIncident(string serverName, string jobName) =>
        AlertFingerprint.ForKey(serverName, AlertFingerprint.Job, jobName, new[] { jobName })
            .WithDetail(new AlertMuteEvent(JobName: jobName), ("Job Name", jobName));

    /// <inheritdoc cref="LongRunningQueryIncidents"/>
    public static IReadOnlyList<AlertIncident> FailedJobIncidents(
        string serverName, IReadOnlyList<FailedJobInfo>? jobs)
    {
        if (jobs is null || jobs.Count == 0) return Array.Empty<AlertIncident>();

        return jobs
            .Select(j => JobIncident(serverName, j.JobName))
            .Where(i => i is not null).Select(i => i!).ToList();
    }

    /// <summary>
    /// #2349: the file-growth observation list. Uncapped for the reason in #2362. Fingerprinted on the file, not the database:
    /// a log file that runs away while its data files sit still is a different incident from its neighbours.
    /// </summary>
    public static IReadOnlyList<AlertIncident> FileGrowthIncidents(
        string serverName, IReadOnlyList<DatabaseFileGrowthInfo>? files)
    {
        if (files is null || files.Count == 0) return Array.Empty<AlertIncident>();

        return files
            .Select(f => FileGrowthIncident(serverName, f))
            .Where(i => i is not null).Select(i => i!).ToList();
    }

    private static AlertIncident? FileGrowthIncident(string serverName, DatabaseFileGrowthInfo f) =>
        AlertFingerprint.ForKey(
            serverName, AlertFingerprint.Disk, $"{f.DatabaseName}|{f.FileName}",
            new[] { $"{f.DatabaseName}.{f.FileName}" },
            database: f.DatabaseName)
            .WithDetail(new AlertMuteEvent(f.DatabaseName), ("Database", f.DatabaseName));

    /// <summary>
    /// The unit phrase every surface that shows the file-growth rise threshold uses (#3539 A8c): both Settings windows, the
    /// alert body's threshold line and the card. A census test holds each of them to it.
    /// </summary>
    public const string FileGrowthRiseUnit = "MB/hr";

    /// <summary>
    /// The rise bar in MB over <paramref name="minutes"/>, for a threshold in MB per HOUR (#3539). The gate passes
    /// <see cref="FileGrowthWindow.BarMinutes"/>, which is at least the lookback: right after startup the measured span is
    /// minutes, so one autogrowth would read as a huge rate and fire.
    /// </summary>
    public static double FileGrowthRiseBarMb(int riseMbPerHour, double minutes) =>
        /* Product first, one division: the product of two whole numbers is exact in a double for any value the knobs'
           clamps allow (the write bound is int.MaxValue on the rate, and a double multiplies it without overflow), and
           dividing once keeps "rate × 60 / 60" equal to the rate to the last bit on the shipped lookback. */
        riseMbPerHour * Math.Max(1, minutes) / 60.0;

    /// <summary>
    /// #2349: the files breaching either gate, worst first. Both gates are applied here so the render path, the observation path
    /// and the decision agree on which files are involved. The rise gate compares the growth between two sizes against
    /// <see cref="FileGrowthRiseBarMb"/> (#3539 A8c). Ordered by share of the volume the file occupies, the number closest to a
    /// <c>Volume Free Space</c> page.
    /// </summary>
    public static List<DatabaseFileGrowthInfo> GetBreachedFiles(
        IReadOnlyList<DatabaseFileGrowthInfo>? files, int riseMbPerHour, int volumePercent, int lookbackMinutes) =>
        GetBreachedFiles(files, _ => (riseMbPerHour, volumePercent), lookbackMinutes);

    /// <summary>#5910: <see cref="GetBreachedFiles(IReadOnlyList{DatabaseFileGrowthInfo}, int, int, int)"/> with each
    /// file held to its own database's rise and level bars, which the engine resolves through
    /// <see cref="IAlertThresholdOverrides"/>. The lookback stays one per server: it shapes the read.</summary>
    public static List<DatabaseFileGrowthInfo> GetBreachedFiles(
        IReadOnlyList<DatabaseFileGrowthInfo>? files,
        Func<DatabaseFileGrowthInfo, (int RiseMbPerHour, int VolumePercent)> barsFor,
        int lookbackMinutes)
    {
        if (files is null || files.Count == 0) return new List<DatabaseFileGrowthInfo>();

        var breached = files
            .Where(f =>
            {
                var (riseMbPerHour, volumePercent) = barsFor(f);
                return BreachesRiseGate(f, riseMbPerHour, lookbackMinutes) || BreachesLevelGate(f, volumePercent);
            })
            .OrderByDescending(f => f.VolumePercent)
            .ThenByDescending(f => f.GrowthMb)
            .ToList();

        return breached;
    }

    /// <summary>The RISE gate on its own: grew at least <see cref="FileGrowthRiseBarMb"/> (#3539 A8c) over
    /// <see cref="FileGrowthWindow.BarMinutes"/>. Zero disables it. Split out of <see cref="GetBreachedFiles"/> (#3636) because the engine's once-per-observation
    /// guard applies to this gate only.</summary>
    public static bool BreachesRiseGate(DatabaseFileGrowthInfo f, int riseMbPerHour, int lookbackMinutes) =>
        riseMbPerHour > 0 && f.GrowthMb >= FileGrowthRiseBarMb(riseMbPerHour, FileGrowthWindow.BarMinutes(f, lookbackMinutes));

    /// <summary>The LEVEL gate on its own: the file is at least <paramref name="volumePercent"/> of its volume.
    /// Zero disables it; a file with no volume stats (Azure SQL DB) is never level-gated. A standing level that
    /// re-fires on the cooldown by design — the #3636 guard never consults it.</summary>
    public static bool BreachesLevelGate(DatabaseFileGrowthInfo f, int volumePercent) =>
        volumePercent > 0 && f.VolumeTotalMb > 0 && f.VolumePercent >= volumePercent;

    /// <summary>#2349: the alert card. Renders the top few by the same order <see cref="GetBreachedFiles"/>
    /// produced, and names the fields an operator needs to act without opening the Viewer — including
    /// <c>is_percent_growth</c>, which surfaces a percent-autogrowth misconfiguration for free.</summary>
    public static AlertContext? BuildFileGrowthContext(
        string serverName, List<DatabaseFileGrowthInfo> files,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null)
    {
        if (files.Count == 0) return null;

        var context = new AlertContext();
        var shown = files.GetRange(0, Math.Min(5, files.Count));
        /* #7068: the card lists five, but every breached file was announced by this fire. The standing-state seed after
           a restart reads this list, so file six of eight is not announced again. */
        context.FileGrowthFiles = files.ConvertAll(f => new AlertFileIdentity(f.DatabaseName, f.FileName));
        foreach (var f in shown)
        {
            var fields = new List<(string, string)>
            {
                /* #2109: the database as a discrete fact, not only in the heading. */
                ("Database", f.DatabaseName),
                ("File", f.FileName),
                ("Physical Name", f.PhysicalName),
                ("Size", $"{f.TotalSizeGb:F1} GB"),
                /* The rate here is over the MEASURED span (what the samples actually show); the threshold line
                   on the alert says what bar it was held to and over what window. Same unit phrase as the
                   threshold, so the two numbers read as comparable (#3539 A8c). */
                ("Growth", $"{f.GrowthGb:F1} GB in {f.GrowthWindowMinutes:F0} min ({f.GrowthMbPerHour:F0} {FileGrowthRiseUnit})"),
                ("Volume", string.IsNullOrEmpty(f.VolumeMountPoint) ? "(unknown)" : f.VolumeMountPoint),
                ("Volume Free", f.VolumeFreeMb is double freeMb ? $"{freeMb / 1024.0:F1} GB" : "n/a"),
                ("File % of Volume", f.VolumeTotalMb is double volTotal && volTotal > 0 ? $"{f.VolumePercent:F0}%" : "n/a"),
                /* A percent autogrowth on a large file is its own finding: each growth is bigger than the last,
                   which is exactly how a file gets away from someone. WS3 knows about the pattern and does not
                   alert on it. */
                ("Autogrowth", f.IsPercentGrowth
                    ? $"{f.GrowthPct:F0}% (percent growth)"
                    : f.AutoGrowthMb is double mb ? $"{mb:F0} MB" : "(unknown)"),
            };

            if (f.MaxSizeMb is double max)
            {
                fields.Add(("Max Size", max < 0 ? "Unlimited" : $"{max / 1024.0:F1} GB"));
            }

            context.Details.Add(new AlertDetailItem
            {
                OwnerDedupKey = FileGrowthIncident(serverName, f)?.DedupKey, /* #10433 */
                Heading = $"{f.DatabaseName}.{f.FileName}: {f.TotalSizeGb:F1} GB ({(f.VolumeTotalMb is double headTotal && headTotal > 0 ? $"{f.VolumePercent:F0}% of {(string.IsNullOrEmpty(f.VolumeMountPoint) ? "(unknown)" : f.VolumeMountPoint)}" : "volume unknown")})",
                Fields = fields
            });
        }

        context.MuteEventsOutsideIncidents = files.Skip(shown.Count).Select(f => new AlertMuteEvent(f.DatabaseName)).ToList();
        AlertIncidentRenderer.Apply(context, Decorate(FileGrowthIncidents(serverName, shown).ToList(), decorateIncidents));
        return context;
    }

    /// <summary>
    /// #5644: the blocking events an alert is made of, so its value and detail agree. One row per wait
    /// and blocker (<see cref="BlockingWaits"/>): <see cref="BlockingWaitCount"/> counts the waits. XE reports preferred over DMV snapshots in each session scope. XE presence is judged before the
    /// excluded-database filter, so XE reports only in excluded databases give an empty set, not a DMV fallback.
    /// </summary>
    public static IReadOnlyList<BlockedProcessAlertRow> BlockingWaitRows(
        IReadOnlyList<BlockedProcessAlertRow>? events, IReadOnlyList<string> excludedDatabases)
    {
        if (events == null || events.Count == 0) return Array.Empty<BlockedProcessAlertRow>();

        /* #6645: a parallel query's self-wait report (the same non-zero spid on both sides) is not a blocking
           report, so a window whose XE reports are all self-waits has no XE reports and falls back to the DMV
           waits, as the SQL read surfaces do (BlockingWaits.NotSelfWaitSql). Spid 0 is a report that named no
           session and still counts. */
        var scopesWithXeReports = events
            .Where(r => r.Source == BlockedProcessAlertRow.XeReportSource && !(r.BlockedSpid == r.BlockingSpid && r.BlockedSpid != 0))
            .Select(r => r.SessionScope)
            .ToHashSet(StringComparer.Ordinal);

        var waits = BlockingWaits.Collapse(
            FilterBlocking(events, excludedDatabases),
            WaitPartition,
            r => r.BlockedSpid,
            r => r.BlockingSpid,
            r => r.EventTime,
            r => r.WaitTimeMs,
            BlockingWaits.WaitGrouping.PerBlocker);

        /* XE-or-DMV is decided on the UNFILTERED rows, as Lite's overview and the fleet tile do: if blocked-process
           reports exist at all, they are the source, and when every one sits in an excluded database the answer
           is empty. Deciding after the filter would fall back to the DMV snapshots there and fire an alert the
           excluded-database rule means to suppress. */
        return waits
            .Where(r => r.Source == BlockedProcessAlertRow.XeReportSource || !scopesWithXeReports.Contains(r.SessionScope))
            .ToList();
    }

    /// <summary>#14445: the alert's value for the rows of <see cref="BlockingWaitRows"/>. A session counts once per wait, whatever its number
    /// of blockers. The incident counts use the same <see cref="BlockingIncidentGrouper.CountWaits"/>.</summary>
    public static int BlockingWaitCount(IReadOnlyList<BlockedProcessAlertRow> waitRows) =>
        BlockingIncidentGrouper.CountWaits(waitRows.Select(ToBlockedEvent).ToList());

    private static string WaitPartition(BlockedProcessAlertRow row) => (row.Source ?? "") + '\u001f' + row.SessionScope;

    /* Excluded databases drop their rows; rows with no database always pass. Shared by the render path and
       #2216's observation path so the two can never disagree about which rows exist. */
    private static IReadOnlyList<BlockedProcessAlertRow> FilterBlocking(
        IReadOnlyList<BlockedProcessAlertRow> events, IReadOnlyList<string> excludedDatabases)
    {
        if (excludedDatabases is not { Count: > 0 })
        {
            return events;
        }

        return events
            .Where(e => string.IsNullOrEmpty(e.DatabaseName) ||
                !PerformanceMonitor.Common.DatabaseNamePattern.MatchesAny(excludedDatabases, e.DatabaseName))
            .ToList();
    }

    /* A deadlock whose processes ALL ran in excluded databases is dropped. Shared, as above. */
    private static IReadOnlyList<DeadlockAlertRow> FilterDeadlocks(
        IReadOnlyList<DeadlockAlertRow> deadlocks, IReadOnlyList<string> excludedDatabases)
    {
        if (excludedDatabases is not { Count: > 0 })
        {
            return deadlocks;
        }

        return deadlocks.Where(d => !IsDeadlockExcluded(d, excludedDatabases)).ToList();
    }

    /* #1140/#1141: collapse samples of the same chain into one group (true occurrence count + wait range)
       instead of listing it once per sample, and attach the dedup fingerprint. Identity is the resolved
       contentious object (collected server-side, §5.3), falling back to database + literal-stripped query
       pair only when the object did not resolve. */
    private static List<BlockingIncidentGrouper.BlockingGroup> GroupBlocking(
        string serverName, IReadOnlyList<BlockedProcessAlertRow> filtered) =>
        BlockingIncidentGrouper.Group(
            serverName,
            filtered.Select(ToBlockedEvent),
            /* #5320: the card's statement cut judges the whole statement first. Identity reads the raw text,
               so a withheld statement does not change which incident a sample belongs to. */
            statement => TruncateStatement(statement));

    private static BlockingIncidentGrouper.BlockedEvent ToBlockedEvent(BlockedProcessAlertRow e) => new(
        e.DatabaseName, e.ContentiousObject, e.BlockedSqlText, e.BlockingSqlText, e.WaitTimeMs, e.LockMode,
        /* #3330: the row's own report travels with it, so the group can attach the one belonging to
           its own fingerprint. A DMV-snapshot row has no report. */
        e.HasReportXml
            ? new AlertIncidentAttachment(e.BlockedProcessReportXml, AlertIncidentAttachment.BlockedProcessReportFileName)
            : null,
        e.BlockerForCard(),
        new BlockingIncidentGrouper.WaitKey(WaitPartition(e), e.BlockedSpid, e.BlockingSpid, e.EventTime));

    /* The graph parse, shared by the render path and #2216's observation path. The fingerprint's object
       set, the #2109 Database fact and #3442's per-party facts all come off the same pass, so parsing once
       per deadlock is the point. */
    private static List<(DeadlockAlertRow Row, IReadOnlyList<string> Objects, IReadOnlyList<string> Databases,
        IReadOnlyList<(string Label, string Value)> Parties)>
        ParseDeadlocks(IReadOnlyList<DeadlockAlertRow> filtered) =>
        filtered
            .Select(d => (Row: d,
                Objects: DeadlockObjectExtractor.FromGraphXml(d.DeadlockGraphXml),
                Databases: DeadlockObjectExtractor.DatabasesFromGraphXml(d.DeadlockGraphXml),
                Parties: d.PartyFacts))
            .ToList();

    /* #1140: fingerprint each deadlock by its sorted involved-object set, across ALL deadlocks in the window,
       grouped so recurrences over the same objects collapse to one incident with a count. */
    private static List<DeadlockIncidentGrouper.DeadlockGroup> GroupParsedDeadlocks(
        string serverName,
        List<(DeadlockAlertRow Row, IReadOnlyList<string> Objects, IReadOnlyList<string> Databases,
            IReadOnlyList<(string Label, string Value)> Parties)> parsed) =>
        DeadlockIncidentGrouper.Group(
            serverName,
            parsed.Select(p => new DeadlockIncidentGrouper.DeadlockEvent(
                p.Objects,
                DeadlockDetailFields(p.Databases, p.Row.VictimSqlText, p.Row.ProcessSummary, p.Parties),
                /* #3330: the deadlock's own graph travels with it, so each incident attaches the graph for
                   the deadlock its card actually describes. */
                p.Row.HasDeadlockXml
                    ? new AlertIncidentAttachment(
                        p.Row.DeadlockGraphXml, AlertIncidentAttachment.DeadlockGraphFileName)
                    : null,
                DeadlockMuteEvent(p.Databases, p.Row))));

    private static List<DeadlockIncidentGrouper.DeadlockGroup> GroupDeadlocks(
        string serverName, IReadOnlyList<DeadlockAlertRow> filtered) =>
        GroupParsedDeadlocks(serverName, ParseDeadlocks(filtered));

    /* #2216: runs the caller's incident decorator, with the no-decorator and no-incident cases short-
       circuited. A decorator that returned a different NUMBER of incidents would silently change what the
       alert renders — dropped incidents, or a "+N more" trailer that no longer matches the items below it —
       so a mismatched result is discarded in favour of the originals. The accumulator's contract is
       same-order-same-count; this makes a breach of it inert rather than invisible. */
    private static IReadOnlyList<AlertIncident> Decorate(
        List<AlertIncident> incidents,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorate)
    {
        if (decorate is null || incidents.Count == 0)
        {
            return incidents;
        }

        var decorated = decorate(incidents);
        return decorated is not null && decorated.Count == incidents.Count ? decorated : incidents;
    }

    /* #1141/#2109: forensic detail carried on a deadlock incident — the representative event's
       databases, victim SQL, process summary, and #3442's per-party facts. Since #2108 these render on
       the incident's own summary item too, not just per-event cards.

       The parties are appended AFTER the three existing facts rather than interleaved with them. Every
       consumer that re-reads this body by label takes the FIRST line matching a prefix it knows —
       AlertMuteContext.PopulateFromDetailText's Database / Victim SQL pre-fill most directly — so a new
       fact ahead of one of those would change which value a consumer resolves without changing any
       consumer. Behind them, it cannot. */
    private static List<AlertIncidentField>? DeadlockDetailFields(
        IReadOnlyList<string> databases, string? victimSql, string? processes,
        IReadOnlyList<(string Label, string Value)> parties)
    {
        var f = new List<AlertIncidentField>();
        if (databases.Count > 0) f.Add(new AlertIncidentField("Database", string.Join(", ", databases)));
        if (!string.IsNullOrWhiteSpace(victimSql)) f.Add(new AlertIncidentField("Victim SQL", TruncateStatement(victimSql!)));
        if (!string.IsNullOrWhiteSpace(processes)) f.Add(new AlertIncidentField("Processes", processes!));
        foreach (var (label, value) in parties) f.Add(new AlertIncidentField(label, value));
        return f.Count > 0 ? f : null;
    }

    /// <summary>
    /// True when every process in the deadlock graph ran in an excluded database (case-insensitive on <c>currentdbname</c>).
    /// Unparseable or database-less graphs are never excluded. Public because the alert loop's count filter uses it too.
    /// </summary>
    public static bool IsDeadlockExcluded(DeadlockAlertRow row, IReadOnlyList<string> excludedDatabases)
    {
        return row.IsInExcluded(excludedDatabases);
    }
    public static AlertContext? BuildPoisonWaitContext(List<PoisonWaitDelta> triggeredWaits)
    {
        if (triggeredWaits.Count == 0) return null;

        var context = new AlertContext();
        foreach (var w in triggeredWaits)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = w.WaitType,
                Fields = new()
                {
                    ("Avg ms/wait", $"{w.AvgMsPerWait:F1}"),
                    ("Delta wait ms", $"{w.DeltaMs:N0}"),
                    ("Delta tasks", $"{w.DeltaTasks:N0}")
                }
            });
        }
        return context;
    }

    /// <summary>Requests shown on a Runnable Queue card (#5641): the same render budget as the Long-Running Query
    /// card, so one card never lists more sessions than the other.</summary>
    public const int RunnableQueueRequestDisplayCap = LongRunningQueryDisplayCap;

    /// <summary>How far back the CPU samples on the engine's snapshot reach, in minutes: Lite's
    /// <c>LocalDataService.AlertCpuSampleLookback</c> and Darling's <c>DarlingWorker.RecentCpuLookback</c>, both 15. The
    /// Runnable Queue card's CPU window never claims more (a test pins the three to each other).</summary>
    public const int RunnableQueueCpuSampleLookbackMinutes = 15;

    /// <summary>
    /// The Runnable Queue card's CPU item (#5641), from samples in <c>[nowUtc - windowMinutes, nowUtc]</c>. With no
    /// sample it falls back to the newest reading and says so in the heading. Null when there is no CPU reading.
    /// <para>The window is clamped to <see cref="RunnableQueueCpuSampleLookbackMinutes"/>, the lookback the stores
    /// read, so the heading never claims more than the data holds (#5709).</para>
    /// </summary>
    public static AlertDetailItem? BuildRunnableQueueCpuItem(
        IReadOnlyList<AlertCpuSample>? recentSamples,
        double? latestSqlCpuPercent,
        double? latestTotalCpuPercent,
        DateTime nowUtc,
        int windowMinutes)
    {
        windowMinutes = Math.Min(windowMinutes, RunnableQueueCpuSampleLookbackMinutes);
        var floor = nowUtc - TimeSpan.FromMinutes(windowMinutes);
        var inWindow = (recentSamples ?? Array.Empty<AlertCpuSample>())
            .Where(s => s.SampleTimeUtc >= floor && s.SampleTimeUtc <= nowUtc)
            .ToList();

        var sql = inWindow.Where(s => s.SqlCpuPercent.HasValue).Select(s => s.SqlCpuPercent!.Value).ToList();
        var total = inWindow.Where(s => s.TotalCpuPercent.HasValue).Select(s => s.TotalCpuPercent!.Value).ToList();

        if (sql.Count > 0 || total.Count > 0)
        {
            var fields = new List<(string Label, string Value)>();
            if (sql.Count > 0)
            {
                fields.Add(("SQL Server CPU", string.Create(CultureInfo.InvariantCulture,
                    $"{sql.Average():F0}% average, {sql.Max():F0}% peak")));
            }
            if (total.Count > 0)
            {
                fields.Add(("Total CPU", string.Create(CultureInfo.InvariantCulture,
                    $"{total.Average():F0}% average, {total.Max():F0}% peak")));
            }
            fields.Add(("CPU samples", string.Create(CultureInfo.InvariantCulture, $"{inWindow.Count}")));
            return new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"CPU over the last {windowMinutes} minutes"),
                Fields = fields
            };
        }

        if (latestSqlCpuPercent.HasValue || latestTotalCpuPercent.HasValue)
        {
            var fields = new List<(string Label, string Value)>();
            if (latestSqlCpuPercent.HasValue)
            {
                fields.Add(("SQL Server CPU", string.Create(CultureInfo.InvariantCulture, $"{latestSqlCpuPercent.Value:F0}%")));
            }
            if (latestTotalCpuPercent.HasValue)
            {
                fields.Add(("Total CPU", string.Create(CultureInfo.InvariantCulture, $"{latestTotalCpuPercent.Value:F0}%")));
            }
            return new AlertDetailItem { Heading = "CPU (newest sample, none in the window)", Fields = fields };
        }

        return null;
    }

    /// <summary>
    /// The Client Timeouts card's detail items (#5640, #5714). When the covered span kept no samples, the lists are the
    /// lookback's and database and application lines are labelled "Recent ..." so mute dialogs pre-fill nothing stale.
    /// </summary>
    public static IReadOnlyList<AlertDetailItem> BuildClientTimeoutItems(
        AttentionEvaluator.Finding finding, AttentionWindow window)
    {
        var items = new List<AlertDetailItem>();

        /* 1. The reading: the exact rate and count, the span, and (only when the mute proportion changed the count) the estimate line. */
        var reading = new AlertDetailItem { Heading = "Client timeouts", Fields = new() };
        reading.Fields.Add(("Rate", string.Create(CultureInfo.InvariantCulture, $"{finding.TotalCount / finding.CoveredMinutes:N1} per minute")));
        reading.Fields.Add(("Count", string.Create(CultureInfo.InvariantCulture, $"{finding.TotalCount:N0} exact, from the session's event counter")));
        reading.Fields.Add(("Minutes Covered", string.Create(CultureInfo.InvariantCulture, $"{finding.CoveredMinutes:N0} ({finding.RunCount} collector run{(finding.RunCount == 1 ? "" : "s")})")));
        if (finding.Estimated)
        {
            reading.Fields.Add(("Estimate", string.Create(CultureInfo.InvariantCulture,
                $"estimated from {finding.SampledEvents:N0} sampled events: {finding.JudgedCount / finding.CoveredMinutes:N1} per minute is not muted")));
        }

        if (finding.ExcludedSamples > 0)
        {
            reading.Fields.Add(("Excluded", string.Create(CultureInfo.InvariantCulture,
                $"{finding.ExcludedSamples:N0} of {finding.SampledEvents:N0} sampled events came from {AttentionEvaluator.ExcludedToolNames(finding.ExcludedSsmsSamples > 0, finding.ExcludedVsCodeSamples > 0)} cancelling their own metadata queries; they are left out of the rate judged")));
        }

        if (finding.ShortSamples > 0)
        {
            reading.Fields.Add(($"Under {AttentionWindowSql.MinInterruptDurationText}", string.Create(CultureInfo.InvariantCulture,
                $"{finding.ShortSamples:N0} of {finding.SampledEvents:N0} sampled events lasted under {AttentionWindowSql.MinInterruptDurationText} (too short to be a client timeout); they are left out of the rate judged")));
        }

        if (finding.MatchedCalls > 0)
        {
            reading.Fields.Add(("Matched calls", string.Create(CultureInfo.InvariantCulture,
                $"{finding.MatchedCalls:N0} of {finding.SampledEvents:N0} sampled events lasted under {AttentionWindowSql.MinInterruptDurationText} but each matched a call the client cancelled while it ran; they count as client timeouts. The attention event times the cancel, not the command, so its length is not the timeout's length")));
        }

        if (finding.AzdataMetadataSamples > 0)
        {
            reading.Fields.Add(("Azure Data Studio", string.Create(CultureInfo.InvariantCulture,
                $"{finding.AzdataMetadataSamples:N0} of {finding.SampledEvents:N0} sampled events were Azure Data Studio metadata queries; they are left out of the rate judged")));
        }

        if (finding.DbatoolsMetadataSamples > 0)
        {
            reading.Fields.Add(("dbatools", string.Create(CultureInfo.InvariantCulture,
                $"{finding.DbatoolsMetadataSamples:N0} of {finding.SampledEvents:N0} sampled events were dbatools SMO metadata reads; they are left out of the rate judged")));
        }

        if (finding.Bars is not null)
        {
            reading.Fields.Add(("Bar", AttentionEvaluator.BarSentence(finding)));
        }

        items.Add(reading);

        /* 2. The top statements (the statement filter judges each sample text before it is cut), the sampled events a statement
           appears in, not the count of timeouts. */
        var lookback = window.TopsFromLookback;
        var lookbackNote = string.Create(CultureInfo.InvariantCulture, $" in the last {AttentionEvaluator.ReadLookbackMinutes} minutes");
        var rank = 0;
        foreach (var statement in window.TopStatements.Take(AttentionTopListCap))
        {
            rank++;
            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Top statement {rank}: {statement.Samples:N0} sampled event{(statement.Samples == 1 ? "" : "s")}{(lookback ? lookbackNote : "")}"),
                Fields = new() { ("Fingerprint", statement.Name) },
            };
            if (!string.IsNullOrEmpty(statement.SampleText))
            {
                item.Fields.Add(("Statement", TruncateStatement(statement.SampleText)));
            }

            items.Add(item);
        }

        /* 3. The top pair, then databases and client applications, the top first. The mute dialogs pre-fill from the first item with a
           "Database" or "Client Application" line (AlertMuteContext.PopulateFromDetailText), and a rule is judged per pair, so the
           pair comes before the lists. A lookback list wears "Recent ..." labels, which the pre-fill ignores, and has no pair. */
        if (!lookback && AttentionEvaluator.TopJudgedPair(window, finding.NewestRunTime) is { } pair)
        {
            var item = new AlertDetailItem { Heading = AlertMuteContext.TopPairHeading, Fields = new() };
            if (!string.IsNullOrEmpty(pair.DatabaseName))
            {
                item.Fields.Add(("Database", pair.DatabaseName));
            }

            if (!string.IsNullOrEmpty(pair.ClientAppName))
            {
                item.Fields.Add(("Client Application", pair.ClientAppName));
            }

            item.Fields.Add(("Sampled Events", pair.Samples.ToString("N0", CultureInfo.InvariantCulture)));
            items.Add(item);
        }

        AddTopList(items, lookback ? $"Top databases (sampled events{lookbackNote})" : "Top databases (sampled events)",
            lookback ? "Recent Database" : "Database", window.TopDatabases);
        AddTopList(items, lookback ? $"Top client applications (sampled events{lookbackNote})" : "Top client applications (sampled events)",
            lookback ? "Recent Client Application" : "Client Application", window.TopApplications);

        /* 4. #6553: the client hosts, so the card says WHO was timing out without a second read. Every line wears the same label,
           "Client Host": the dataDetail masker classes a field by its label, and a numbered label ("Client Host 2") is not a host
           to it. The mute dialogs read no host, so this list pre-fills nothing. */
        AddTopHostList(items, lookback ? $"Top client hosts (sampled events{lookbackNote})" : "Top client hosts (sampled events)", window.Hosts);
        return items;
    }

    /// <summary>How many statements, databases and applications the Client Timeouts card lists.</summary>
    public const int AttentionTopListCap = 5;

    private static void AddTopHostList(List<AlertDetailItem> items, string heading, IReadOnlyList<AttentionTopItem> hosts)
    {
        if (hosts.Count == 0)
        {
            return;
        }

        var item = new AlertDetailItem { Heading = heading, Fields = new() };
        for (var i = 0; i < Math.Min(hosts.Count, AttentionTopListCap); i++)
        {
            item.Fields.Add(("Client Host", hosts[i].Name));
            item.Fields.Add(("Sampled Events", hosts[i].Samples.ToString("N0", CultureInfo.InvariantCulture)));
        }

        items.Add(item);
    }

    private static void AddTopList(List<AlertDetailItem> items, string heading, string label, IReadOnlyList<AttentionTopItem> top)
    {
        if (top.Count == 0)
        {
            return;
        }

        var item = new AlertDetailItem { Heading = heading, Fields = new() };
        for (var i = 0; i < Math.Min(top.Count, AttentionTopListCap); i++)
        {
            item.Fields.Add((i == 0 ? label : $"{label} {i + 1}", top[i].Name));
            item.Fields.Add(("Sampled Events", top[i].Samples.ToString("N0", CultureInfo.InvariantCulture)));
        }

        items.Add(item);
    }

    /// <summary>
    /// The Runnable Queue card's top requests (#5641), by CPU then elapsed time. Takes an unfiltered, threshold-zero
    /// <c>GetLongRunningQueriesAsync</c> read. <paramref name="readHitCap"/> means the read filled its page, so the
    /// omitted count is a floor ("at least N more").
    /// </summary>
    public static IReadOnlyList<AlertDetailItem> BuildRunnableQueueRequestItems(IReadOnlyList<LongRunningQueryInfo> sessions, bool readHitCap = false)
    {
        if (sessions.Count == 0) return Array.Empty<AlertDetailItem>();

        var ranked = sessions
            .OrderByDescending(q => q.CpuTimeMs)
            .ThenByDescending(q => q.ElapsedSeconds)
            .ThenBy(q => q.SessionId)
            .ToList();
        var items = new List<AlertDetailItem>();
        foreach (var q in ranked.Take(RunnableQueueRequestDisplayCap))
        {
            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"Top request: session #{q.SessionId} - {q.CpuTimeMs:N0} ms CPU"),
                Fields = new()
            };
            if (!string.IsNullOrEmpty(q.DatabaseName))
                item.Fields.Add(("Database", q.DatabaseName));
            if (!string.IsNullOrEmpty(q.ProgramName))
                item.Fields.Add(("Program", q.ProgramName));
            if (!string.IsNullOrEmpty(q.QueryText))
                item.Fields.Add(("Query", TruncateStatement(q.QueryText)));
            item.Fields.Add(("Elapsed", JobDuration.Format(q.ElapsedSeconds)));
            item.Fields.Add(("CPU Time", $"{q.CpuTimeMs:N0} ms"));
            item.Fields.Add(("Reads", $"{q.Reads:N0}"));
            item.Fields.Add(("Writes", $"{q.Writes:N0}"));
            if (!string.IsNullOrEmpty(q.WaitType))
                item.Fields.Add(("Wait Type", q.WaitType));
            if (q.BlockingSessionId.HasValue && q.BlockingSessionId.Value > 0)
                item.Fields.Add(("Blocked By", $"Session #{q.BlockingSessionId.Value}"));
            items.Add(item);
        }

        if (ranked.Count > RunnableQueueRequestDisplayCap)
        {
            items.Add(new AlertDetailItem
            {
                Heading = "More requests",
                Fields = new()
                {
                    ("Not shown", string.Create(CultureInfo.InvariantCulture,
                        $"{(readHitCap ? "at least " : "")}{ranked.Count - RunnableQueueRequestDisplayCap} more {(ranked.Count - RunnableQueueRequestDisplayCap == 1 ? "request" : "requests")} in the newest query snapshot"))
                }
            });
        }
        return items;
    }

    /// <summary>
    /// The Long-Running Query card's render budget: sessions shown per card. A display cap, not an observation cap (#2362). Two
    /// call sites share it: <see cref="BuildLongRunningQueryContext"/> renders this many, and the engine resolves Agent-job names
    /// (#3497) for the same subset.
    /// </summary>
    public const int LongRunningQueryDisplayCap = 3;

    /// <summary>
    /// <paramref name="agentJobNames"/> (#3497) only annotates, never suppresses. Null means no job resolution was
    /// attempted. A non-null map lacking a session's key (msdb denied, lookup failed, job deleted) renders the
    /// unresolved form with the raw job id.
    /// </summary>
    public static AlertContext? BuildLongRunningQueryContext(
        string serverName, List<LongRunningQueryInfo> queries,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null,
        IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>? agentJobNames = null)
    {
        if (queries.Count == 0) return null;

        var context = new AlertContext();
        var shown = queries.GetRange(0, Math.Min(LongRunningQueryDisplayCap, queries.Count));
        foreach (var q in shown)
        {
            var item = new AlertDetailItem
            {
                Heading = $"Session #{q.SessionId}: {q.ElapsedSeconds / 60}m {q.ElapsedSeconds % 60}s",
                Fields = new(),
                /* #10433: the session belongs to its query's incident, so a card that holds the incident back (still
                   inside its cooldown) drops this block with it. Null for an unknown hash: no incident, never held. */
                OwnerDedupKey = LongRunningQueryIncident(serverName, q)?.DedupKey,
                ElapsedSeconds = q.ElapsedSeconds /* #10433: the delivered headline reads it off the delivered items */
            };

            if (!string.IsNullOrEmpty(q.DatabaseName))
                item.Fields.Add(("Database", q.DatabaseName));
            if (!string.IsNullOrEmpty(q.ProgramName))
                item.Fields.Add(("Program", q.ProgramName));
            /* #3497: directly under Program, so the raw form and the resolved name read as one fact.
               Fields never enter AlertFingerprint.ForKey — the dedup key hashes (server, type,
               query_hash) only — so the annotation is fingerprint-inert by construction: a card that
               re-fires with a different elapsed or a freshly resolved name folds into the same
               incident it always did. Pinned in the owning suites rather than merely stated. */
            if (agentJobNames is not null && AgentJobStepQuery.TryParseProgramName(q.ProgramName, out var jobKey))
            {
                item.Fields.Add(("Running under Agent job",
                    agentJobNames.TryGetValue(jobKey, out var jobNames)
                        ? jobNames.StepName is { Length: > 0 }
                            ? $"{jobNames.JobName}, step {jobKey.StepId} ({jobNames.StepName})"
                            : $"{jobNames.JobName}, step {jobKey.StepId}"
                        : $"(name unresolved) Job 0x{AgentJobStepQuery.ToProgramNameHex(jobKey.JobId)}, step {jobKey.StepId}"));
            }
            if (!string.IsNullOrEmpty(q.QueryText))
                item.Fields.Add(("Query", TruncateStatement(q.QueryText)));
            item.Fields.Add(("CPU Time", $"{q.CpuTimeMs:N0} ms"));
            item.Fields.Add(("Reads", $"{q.Reads:N0}"));
            item.Fields.Add(("Writes", $"{q.Writes:N0}"));
            if (!string.IsNullOrEmpty(q.WaitType))
                item.Fields.Add(("Wait Type", q.WaitType));
            if (q.BlockingSessionId.HasValue && q.BlockingSessionId.Value > 0)
                item.Fields.Add(("Blocked By", $"Session #{q.BlockingSessionId.Value}"));

            context.Details.Add(item);
        }

        /* #10433: the headline counts every session over threshold, which includes the ones a held-back incident
           owns. When the delivery filter drops some session blocks it asks for the headline over the blocks it kept. */
        context.CurrentValueForDelivery = LongRunningQueryDeliveredValue(queries.Count);

        context.MuteEventsOutsideIncidents = queries.Where((q, i) => i >= shown.Count || QueryHashIdentity.IsUnknown(q.QueryHash))
            .Select(LongRunningQueryMuteEvent).ToList();
        /* #1140: dedup key = query_hash (stable across literals/plans). Null hash -> no incident. */
        AlertIncidentRenderer.Apply(context, Decorate(LongRunningQueryIncidents(serverName, shown).ToList(), decorateIncidents));
        return context;
    }

    /// <summary>The card's current value when every session over threshold is on it: <c>2 queries, longest 66m</c>.
    /// The engine and the delivery filter's <see cref="AlertContext.CurrentValueForDelivery"/> read one spelling (#10433).</summary>
    public static string FormatLongRunningQueryValue(int count, long longestMinutes) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{count} {(count == 1 ? "query" : "queries")}, longest {longestMinutes}m");

    /// <summary>#10433: the <see cref="AlertContext.CurrentValueForDelivery"/> of a Long-Running Query card, given the
    /// count of every session over threshold. It counts the delivered items that carry
    /// <see cref="AlertDetailItem.ElapsedSeconds"/> and takes the longest from them. It matches no item by identity, so it
    /// still counts a session the statement filter copied to rewrite. Null when no session is delivered.</summary>
    public static Func<IReadOnlyCollection<AlertDetailItem>, string?> LongRunningQueryDeliveredValue(int overThreshold) =>
        delivered =>
        {
            var count = 0;
            long longestSeconds = 0;
            foreach (var item in delivered)
            {
                if (item.ElapsedSeconds is not { } elapsedSeconds) continue;
                count++;
                if (elapsedSeconds > longestSeconds) longestSeconds = elapsedSeconds;
            }

            return count == 0 ? null : FormatLongRunningQueryDeliveredValue(count, overThreshold, longestSeconds / 60);
        };

    /// <summary>#10433: the value when some sessions are held back: <c>1 query on this card (2 running over threshold),
    /// longest 35m</c>. It counts the session blocks the card carries, not fresh incidents (a session with no query hash has no
    /// incident and is always kept), and the longest is taken from those blocks.</summary>
    public static string FormatLongRunningQueryDeliveredValue(int delivered, int overThreshold, long longestMinutes) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{delivered} {(delivered == 1 ? "query" : "queries")} on this card ({overThreshold} running over threshold), longest {longestMinutes}m");

    /// <summary>The <c>Excluded Count</c> label on the Long-Running Query card's knob item (#3653 A5, Q5) — the
    /// one field a reader of the card or of <c>get_alert_history</c>'s <c>context_json</c> looks up to see the
    /// opt-out knob working. A constant so the engine, the tests and any reader spell it once.</summary>
    public const string LongRunningQueryExcludedCountLabel = "Excluded Count";

    /// <summary>The knob item's per-arm split (#3653 A5, Q5 addendum): sessions the <c>program_name</c> PREFIX arm
    /// removed. A session matching both arms is counted here and not under the login arm, so the two labels sum
    /// to <see cref="LongRunningQueryExcludedCountLabel"/>.</summary>
    public const string LongRunningQueryExcludedByProgramPrefixLabel = "Excluded By Program Prefix";

    /// <summary>The knob item's per-arm split: sessions the exact <c>login_name</c> arm removed and the program
    /// arm did not.</summary>
    public const string LongRunningQueryExcludedByLoginLabel = "Excluded By Login";

    /// <summary>
    /// The Long-Running Query card's opt-out knob item (#3653): sessions <see cref="LongRunningQueryExclusions"/>
    /// removed, split by arm. Counts are sessions, and one matching both arms counts under the program prefix.
    /// </summary>
    /// <param name="exclusions">The knob as the engine applied it (normalised).</param>
    /// <param name="excludedByProgramPrefix">Sessions the program-prefix arm removed, including ones also matching a login.</param>
    /// <param name="excludedByLogin">Sessions only the login arm removed.</param>
    public static AlertDetailItem BuildLongRunningQueryExclusionItem(LongRunningQueryExclusions exclusions, int excludedByProgramPrefix, int excludedByLogin)
    {
        if (exclusions is null) throw new ArgumentNullException(nameof(exclusions));

        var excludedCount = excludedByProgramPrefix + excludedByLogin;
        var fields = new List<(string Label, string Value)>
        {
            (LongRunningQueryExcludedCountLabel, excludedCount.ToString(CultureInfo.InvariantCulture)),
            (LongRunningQueryExcludedByProgramPrefixLabel, excludedByProgramPrefix.ToString(CultureInfo.InvariantCulture)),
            (LongRunningQueryExcludedByLoginLabel, excludedByLogin.ToString(CultureInfo.InvariantCulture))
        };
        if (exclusions.ProgramNamePrefixes.Count > 0)
        {
            fields.Add(("Excluded Program Prefixes", string.Join(", ", exclusions.ProgramNamePrefixes)));
        }

        if (exclusions.Logins.Count > 0)
        {
            fields.Add(("Excluded Logins", string.Join(", ", exclusions.Logins)));
        }

        return new AlertDetailItem
        {
            Heading = excludedCount == 1
                ? "1 session over the threshold was excluded by the opt-out knob"
                : $"{excludedCount} sessions over the threshold were excluded by the opt-out knob",
            Fields = fields
        };
    }

    /// <summary>The <c>Excluded By Database</c> label on the Long-Running Query card's excluded-databases item
    /// (#3742) — the one field a reader of the card or of <c>get_alert_history</c>'s <c>context_json</c> looks up
    /// to see how many over-threshold sessions the shared <c>excludedDatabases</c> list removed ahead of the page.
    /// A constant so the engine, the tests and any reader spell it once, beside the knob's three.</summary>
    public const string LongRunningQueryExcludedByDatabaseLabel = "Excluded By Database";

    /// <summary>
    /// The Long-Running Query card's excluded-databases item (#3742): sessions the shared <c>excludedDatabases</c> list
    /// removed ahead of the row cap that no knob arm had removed, so the two items' counts add up.
    /// <para>Shown so an alert left short or empty by this list says so. Annotation only, the fire is already decided.</para>
    /// </summary>
    /// <param name="excludedDatabases">The shared list as the operator typed it.</param>
    /// <param name="excludedByDatabase">Sessions the database list removed and neither knob arm did.</param>
    public static AlertDetailItem BuildLongRunningQueryExcludedDatabasesItem(IReadOnlyList<string> excludedDatabases, int excludedByDatabase)
    {
        if (excludedDatabases is null) throw new ArgumentNullException(nameof(excludedDatabases));

        var fields = new List<(string Label, string Value)>
        {
            (LongRunningQueryExcludedByDatabaseLabel, excludedByDatabase.ToString(CultureInfo.InvariantCulture)),
            ("Excluded Databases", string.Join(", ", excludedDatabases))
        };

        return new AlertDetailItem
        {
            Heading = excludedByDatabase == 1
                ? "1 session over the threshold was in an excluded database"
                : $"{excludedByDatabase} sessions over the threshold were in excluded databases",
            Fields = fields
        };
    }

    /* ---------------- High CPU: the active-maintenance annotation (#3495) ---------------- */

    /// <summary>
    /// How many maintenance sessions the High CPU card names before stating an omission, the same budget as the Long-Running
    /// Query card (<see cref="BuildLongRunningQueryContext"/>). Sessions past the cap are counted on a stated-omission line
    /// (#3494).
    /// </summary>
    public const int ActiveMaintenanceMaxLines = 3;

    /// <summary>
    /// The statement heads that read as system maintenance on a CPU card (#3495's BACKUP DATABASE / RESTORE, plus ALTER INDEX,
    /// whose online rebuild burns CPU like backup compression). Matched against the trimmed head of the statement text,
    /// case-insensitively, and not as contains-anywhere: a head match can miss a statement buried mid-batch, which costs only the
    /// annotation, while a contains match could name maintenance where none runs (a literal mentioning BACKUP DATABASE).
    /// </summary>
    public static readonly IReadOnlyList<string> MaintenanceStatementHeads = new[]
    {
        "BACKUP DATABASE",
        "BACKUP LOG",
        "RESTORE DATABASE",
        "RESTORE LOG",
        "ALTER INDEX"
    };

    /// <summary>
    /// The matched maintenance head for one session's statement text, normalized to the canonical
    /// uppercase spelling for the card line — or null when the session is not a maintenance shape.
    /// </summary>
    public static string? TryGetMaintenanceStatementHead(string? queryText)
    {
        if (string.IsNullOrWhiteSpace(queryText)) return null;

        var head = queryText.TrimStart();
        foreach (var candidate in MaintenanceStatementHeads)
        {
            if (head.StartsWith(candidate, StringComparison.OrdinalIgnoreCase))
                return candidate;
        }

        return null;
    }

    /// <summary>
    /// #3495: one line per system maintenance session for the High CPU card, capped at
    /// <see cref="ActiveMaintenanceMaxLines"/>. Annotation only: down-tiering CPU alerts during backups would blind the
    /// case where the overlap matters. Returns "" with no maintenance session, leaving the card unchanged.
    /// </summary>
    public static string BuildActiveMaintenanceDetail(IReadOnlyList<LongRunningQueryInfo> activeSessions)
    {
        if (activeSessions.Count == 0) return "";

        var sb = new StringBuilder();
        int named = 0;
        int omitted = 0;
        foreach (var session in activeSessions)
        {
            var head = TryGetMaintenanceStatementHead(session.QueryText);
            if (head is null) continue;

            if (named == ActiveMaintenanceMaxLines)
            {
                omitted++;
                continue;
            }

            named++;
            sb.Append("\n  Active maintenance: ").Append(head);
            if (!string.IsNullOrEmpty(session.ProgramName))
                sb.Append(" (").Append(session.ProgramName).Append(')');
            sb.Append(", ").Append(JobDuration.Format(session.ElapsedSeconds)).Append(" elapsed");
            if (!string.IsNullOrEmpty(session.WaitType))
                sb.Append(", ").Append(session.WaitType);
        }

        /* The #3494 discipline: whole lines that fit, then a stated omission — never a silent cut. */
        if (omitted > 0)
            sb.Append("\n  Active maintenance: ").Append(omitted).Append(omitted == 1 ? " more maintenance session not shown" : " more maintenance sessions not shown");

        return sb.ToString();
    }

    /// <summary>How many volumes or databases a Volume Free Space or Version Store (PVS) card lists.</summary>
    public const int CapacityCardItems = 5;

    private const string VolumeHeadingEnd = "% Free";
    private const string SizeUnknownHeadingEnd = " GB Free";
    private const string FreeSpaceLabel = "Free Space";
    private const string GigabytesEnd = " GB";
    private const string PvsHeadingEnd = "% of database";

    /// <summary>True when the card listed as many volumes or databases as it can, so more may have been breached. The
    /// per-incident items a card also carries are not counted.</summary>
    public static bool CapacityCardWasFull(IReadOnlyList<string> headings) =>
        headings.Count(h => h.EndsWith(VolumeHeadingEnd, StringComparison.Ordinal) || h.EndsWith(PvsHeadingEnd, StringComparison.Ordinal)
                || h.EndsWith(SizeUnknownHeadingEnd, StringComparison.Ordinal))
            >= CapacityCardItems;

    /// <summary>The percent a capacity card's heading shows for <paramref name="name"/> (<c>"E:\: 6% Free"</c>,
    /// <c>"sales: PVS 40% of database"</c>).</summary>
    public static bool TryReadHeadingPercent(IReadOnlyList<string> headings, string name, out double percent)
    {
        percent = 0;
        var lead = name + ": ";
        foreach (var heading in headings)
        {
            if (!heading.StartsWith(lead, StringComparison.Ordinal) || heading.EndsWith(SizeUnknownHeadingEnd, StringComparison.Ordinal))
            {
                continue;
            }

            var digits = new string(heading.Skip(lead.Length).SkipWhile(c => !char.IsDigit(c)).TakeWhile(char.IsDigit).ToArray());
            return double.TryParse(digits, NumberStyles.Integer, CultureInfo.InvariantCulture, out percent);
        }

        return false;
    }

    /// <summary>The free GB that a Volume Free Space card shows for <paramref name="mountPoint"/>, rounded to a tenth.</summary>
    public static bool TryReadFreeGb(
        IReadOnlyList<(string Heading, IReadOnlyList<FieldDto> Fields)> details, string mountPoint, out double freeGb)
    {
        freeGb = 0;
        var value = details.Where(d => d.Heading.StartsWith(mountPoint + ": ", StringComparison.Ordinal))
            .SelectMany(d => d.Fields).FirstOrDefault(f => f.Label == FreeSpaceLabel)?.Value;
        return value is not null && value.EndsWith(GigabytesEnd, StringComparison.Ordinal)
            && double.TryParse(value[..^GigabytesEnd.Length], NumberStyles.Float, CultureInfo.CurrentCulture, out freeGb);
    }

    /* Written and read in the current culture, like the other GB fields of the card. */
    private static string FreeSpaceText(VolumeFreeSpaceInfo volume) => $"{volume.FreeGb:F1}{GigabytesEnd}";

    /// <summary>The volumes a Volume Free Space card lists, from its headings.</summary>
    public static IEnumerable<string> ReadHeadingVolumes(IReadOnlyList<string> headings) =>
        headings
            .Where(h => h.EndsWith(VolumeHeadingEnd, StringComparison.Ordinal) || h.EndsWith(SizeUnknownHeadingEnd, StringComparison.Ordinal))
            .Select(h => h.LastIndexOf(": ", StringComparison.Ordinal) is var end and > 0 ? h[..end] : h);

    /// <summary>The databases that a Version Store (PVS) card lists.</summary>
    public static IEnumerable<string> ReadHeadingDatabases(IReadOnlyList<string> headings) =>
        headings
            .Where(h => h.EndsWith(PvsHeadingEnd, StringComparison.Ordinal) && h.LastIndexOf(": PVS ", StringComparison.Ordinal) > 0)
            .Select(h => h[..h.LastIndexOf(": PVS ", StringComparison.Ordinal)]);

    /* Returns the volumes whose free space is under the configured % or GB threshold (a 0 threshold
       disables that dimension), worst (lowest free %) first, so the alert names the tightest volume.
       #13309: a drive without a known size has no percent, so it goes before the first volume with more free GB. */
    public static List<VolumeFreeSpaceInfo> GetBreachedVolumes(List<VolumeFreeSpaceInfo> volumes, double thresholdPercent, double thresholdGb)
    {
        double pct = thresholdPercent;
        double gb = thresholdGb;
        var low = volumes.Where(v => (pct > 0 && v.FreePercent < pct) || (gb > 0 && v.FreeGb < gb)).ToList();
        var breached = low.Where(v => !v.SizeUnknown).OrderBy(v => v.FreePercent).ToList();
        foreach (var drive in low.Where(v => v.SizeUnknown).OrderBy(v => v.FreeGb))
        {
            var before = breached.FindIndex(v => v.FreeGb > drive.FreeGb);
            breached.Insert(before < 0 ? breached.Count : before, drive);
        }

        return breached;
    }

    public static string FormatLowDiskThreshold(double thresholdPercent, double thresholdGb)
    {
        var parts = new List<string>();
        if (thresholdPercent > 0) parts.Add($"{thresholdPercent}%");
        if (thresholdGb > 0) parts.Add($"{thresholdGb} GB");
        return parts.Count > 0 ? string.Join(" / ", parts) : "—";
    }

    public static AlertContext? BuildVolumeFreeSpaceContext(
        string serverName, List<VolumeFreeSpaceInfo> volumes,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null)
    {
        if (volumes.Count == 0) return null;

        var context = new AlertContext();
        var shown = volumes.GetRange(0, Math.Min(CapacityCardItems, volumes.Count));
        foreach (var v in shown)
        {
            context.Details.Add(new AlertDetailItem
            {
                OwnerDedupKey = VolumeFreeSpaceIncident(serverName, v)?.DedupKey, /* #10433 */
                Heading = v.SizeUnknown
                    ? string.Create(CultureInfo.InvariantCulture, $"{v.MountPoint}: {v.FreeGb:F1}{SizeUnknownHeadingEnd}")
                    : $"{v.MountPoint}: {v.FreePercent:F0}{VolumeHeadingEnd}",
                Fields = v.SizeUnknown ? new() { (FreeSpaceLabel, FreeSpaceText(v)) } : new()
                {
                    (FreeSpaceLabel, FreeSpaceText(v)),
                    ("Total Size", $"{v.TotalMb / 1024.0:F1} GB"),
                    ("Used", $"{(v.TotalMb - v.FreeMb) / 1024.0:F1} GB")
                }
            });
        }

        /* #1140: dedup key per volume (the drive/mount point). */
        AlertIncidentRenderer.Apply(context, Decorate(VolumeFreeSpaceIncidents(serverName, shown).ToList(), decorateIncidents));
        return context;
    }

    /* Returns the ADR databases whose PVS breaches BOTH gates (#1984) — percent of database at/over
       the threshold AND size at/over the floor (a 0 floor removes that qualifier) — worst (highest
       PVS %) first, so the alert names the most-consumed database. AND, not the volume pair's OR:
       percent is the trigger and the floor only keeps small databases from paging anyone. #5910: the engine
       resolves each database's own pair through IAlertThresholdOverrides. A percent of 0 never breaches. */
    public static List<PvsPressureInfo> GetBreachedPvsDatabases(
        List<PvsPressureInfo> databases, Func<PvsPressureInfo, (double ThresholdPercent, double FloorGb)> barsFor)
    {
        return databases
            .Where(d =>
            {
                var (thresholdPercent, floorGb) = barsFor(d);
                return thresholdPercent > 0
                    && d.PvsPercent >= thresholdPercent
                    && (floorGb <= 0 || d.PvsGb >= floorGb);
            })
            .OrderByDescending(d => d.PvsPercent)
            .ToList();
    }

    public static string FormatPvsThreshold(double thresholdPercent, double floorGb)
    {
        return floorGb > 0
            ? $"{thresholdPercent}% of database and ≥ {floorGb} GB"
            : $"{thresholdPercent}% of database";
    }

    public static AlertContext? BuildPvsPressureContext(
        string serverName, List<PvsPressureInfo> databases,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null)
    {
        if (databases.Count == 0) return null;

        var context = new AlertContext();
        var shown = databases.GetRange(0, Math.Min(CapacityCardItems, databases.Count));
        foreach (var d in shown)
        {
            var fields = new List<(string, string)>
            {
                /* #2109: the database as a discrete fact, not only in the heading — downstream
                   automation routes on the fact name, and headings are display prose. */
                ("Database", d.DatabaseName),
                ("PVS Size (off-row)", $"{d.PvsGb:F1} GB"),
                ("Database Data Size", $"{d.DatabaseDataSizeMb / 1024.0:F1} GB"),
                ("Aborted Transactions", d.CurrentAbortedTransactionCount.ToString()),
                /* MS's shape for "cleanup is ongoing": a cleaner start time with no end time. */
                ("Aborted Cleanup", d.AbortedCleanupOngoing ? "Ongoing" : "Idle")
            };
            /* The input to MS's "old aborted transaction is preventing cleanup" read — shown as the
               gap itself, never a verdict (the same reasoning as the FinOps grids). */
            if (d.AbortedTransactionLag is long lag)
            {
                fields.Add(("Aborted/Active Lag", lag.ToString()));
            }
            context.Details.Add(new AlertDetailItem
            {
                OwnerDedupKey = PvsPressureIncident(serverName, d)?.DedupKey, /* #10433 */
                Heading = $"{d.DatabaseName}: PVS {d.PvsPercent:F0}{PvsHeadingEnd}",
                Fields = fields
            });
        }

        context.MuteEventsOutsideIncidents = databases.Skip(shown.Count).Select(d => new AlertMuteEvent(d.DatabaseName)).ToList();
        AlertIncidentRenderer.Apply(context, Decorate(PvsPressureIncidents(serverName, shown).ToList(), decorateIncidents));
        return context;
    }

    /// <summary>The headline of the TempDB Growth Won't Fit alert (#8882): the largest shortfall, and how many more volumes are short.</summary>
    public static string TempDbGrowthFitMessage(TempDbGrowthFitResult result) => TempDbGrowthFit.Describe(result);

    /// <summary>
    /// The TempDB Growth Won't Fit context (#8882): one item per volume that cannot take the next growth, naming the volume, the files, the
    /// MB needed and the MB free, then one item with the count of files that cannot grow at all.
    /// </summary>
    public static AlertContext? BuildTempDbGrowthFitContext(TempDbGrowthFitResult result)
    {
        if (result is null) throw new ArgumentNullException(nameof(result));

        var context = new AlertContext();
        foreach (var shortfall in result.Shortfalls)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = $"{shortfall.Volume}: next {(shortfall.IsLog ? "log" : "data file")} growth needs {shortfall.NeededMb:F0} MB, {shortfall.FreeMb:F0} MB free",
                Fields = new()
                {
                    ("Volume", shortfall.Volume),
                    ("Files", string.Join(", ", shortfall.FileNames)),
                    ("Growth Needed", $"{shortfall.NeededMb:F0} MB"),
                    ("Volume Free", $"{shortfall.FreeMb:F0} MB"),
                    ("Short By", $"{shortfall.ShortByMb:F0} MB")
                }
            });
        }

        var cannotGrow = BuildTempDbCannotGrowItem(result, onlyWhenNoDataFileCanGrow: false);
        if (cannotGrow is not null)
        {
            context.Details.Add(cannotGrow);
        }

        return context;
    }

    /// <summary>
    /// The count of tempdb files that cannot grow (growth off, or at the ceiling), and "no data file can grow" when that is true
    /// of every data file (#8882). Null when there is nothing to say: no such file, or, with
    /// <paramref name="onlyWhenNoDataFileCanGrow"/>, when a data file can still grow.
    /// </summary>
    public static AlertDetailItem? BuildTempDbCannotGrowItem(TempDbGrowthFitResult result, bool onlyWhenNoDataFileCanGrow)
    {
        if (result is null) throw new ArgumentNullException(nameof(result));

        if (result.FilesUnableToGrow.Count == 0 || (onlyWhenNoDataFileCanGrow && !result.NoDataFileCanGrow))
        {
            return null;
        }

        var fields = new List<(string, string)>
        {
            ("Files That Cannot Grow", $"{result.FilesUnableToGrow.Count} of {result.FileCount}"),
            ("Names", string.Join(", ", result.FilesUnableToGrow))
        };
        if (result.NoDataFileCanGrow)
        {
            fields.Insert(0, ("No Data File Can Grow", $"All {result.DataFileCount} data files are at their ceiling or have growth turned off"));
        }

        return new AlertDetailItem
        {
            Heading = result.NoDataFileCanGrow
                ? $"tempdb: no data file can grow ({result.FilesUnableToGrow.Count} of {result.FileCount} files cannot grow)"
                : $"tempdb: {result.FilesUnableToGrow.Count} of {result.FileCount} files cannot grow",
            Fields = fields
        };
    }

    public static AlertContext? BuildTempDbSpaceContext(TempDbSpaceInfo tempDb)
    {
        var context = new AlertContext();
        context.Details.Add(new AlertDetailItem
        {
            Heading = $"tempdb: {tempDb.ReservedPercent:F0}% Reserved",
            Fields = new()
            {
                ("Total Reserved", $"{tempDb.TotalReservedMb:F0} MB"),
                ("Unallocated", $"{tempDb.UnallocatedMb:F0} MB"),
                /* #2515: the percentage above is against the CEILING where there is one and against the
                   current allocation where there is not, and Total Reserved + Unallocated only ever shows
                   the allocation — so without this the reader cannot tell which denominator produced the
                   number they are being paged about. Three states, reported as three different words:
                   a cap, no cap at all, and a snapshot taken before the ceiling was collected. */
                ("Max Size", tempDb.MaxSizeMb switch
                {
                    > 0 => $"{tempDb.MaxSizeMb:F0} MB",
                    < 0 => "Unlimited",
                    _ => "Unknown"
                }),
                ("User Objects", $"{tempDb.UserObjectReservedMb:F0} MB"),
                ("Internal Objects", $"{tempDb.InternalObjectReservedMb:F0} MB"),
                ("Version Store", $"{tempDb.VersionStoreReservedMb:F0} MB"),
                ("Top Consumer", tempDb.TopConsumerSessionId > 0
                    ? $"Session #{tempDb.TopConsumerSessionId} ({tempDb.TopConsumerMb:F0} MB)"
                    : "None")
            }
        });
        return context;
    }

    /// <summary>The TempDB Log Space alert's one-line message (#8881): the used percent, the truncation holdup reason and the holder
    /// (session, login, program, transaction age and log bytes) when the collector captured one.</summary>
    public static string TempDbLogSpaceMessage(TempDbSpaceInfo tempDb, DateTime now)
    {
        var used = tempDb.LogUsedPercent ?? 0;
        var sb = new System.Text.StringBuilder();
        sb.Append(System.Globalization.CultureInfo.InvariantCulture, $"tempdb log at {used:F0}% of its size");
        if (tempDb.LogUsedMb is { } usedMb && tempDb.LogTotalMb is { } totalMb)
        {
            sb.Append(System.Globalization.CultureInfo.InvariantCulture, $" ({usedMb:F0} of {totalMb:F0} MB)");
        }

        sb.Append(", holdup reason ").Append(string.IsNullOrWhiteSpace(tempDb.LogTruncationHoldupReason) ? "unknown" : tempDb.LogTruncationHoldupReason);
        if (tempDb.HolderSessionId is { } session)
        {
            sb.Append(System.Globalization.CultureInfo.InvariantCulture, $", held by session {session}");
            sb.Append(", login ").Append(string.IsNullOrWhiteSpace(tempDb.HolderLoginName) ? "unknown" : tempDb.HolderLoginName);
            sb.Append(", program ").Append(string.IsNullOrWhiteSpace(tempDb.HolderProgramName) ? "unknown" : tempDb.HolderProgramName);
            if (TempDbHolderAge(tempDb, now) is { } age)
            {
                sb.Append(", transaction open ").Append(FormatHolderAge(age));
            }

            if (tempDb.HolderLogBytesUsed is { } bytesUsed)
            {
                sb.Append(System.Globalization.CultureInfo.InvariantCulture, $", {bytesUsed / 1048576.0:F0} MB of log used");
            }

            if (tempDb.HolderLogBytesReserved is { } bytesReserved)
            {
                sb.Append(System.Globalization.CultureInfo.InvariantCulture, $", {bytesReserved / 1048576.0:F0} MB reserved");
            }
        }
        else if (tempDb.HolderBeginTimeUtc is not null || tempDb.HolderLogBytesUsed is not null)
        {
            /* The collector keeps the oldest open tempdb transaction even when no session owns it, so a begin time or log bytes without a session
               id is a real holder: a system or orphaned transaction. Saying "none captured" for it would be false. */
            sb.Append(", the oldest open tempdb transaction has no session (a system or orphaned transaction)");
            if (TempDbHolderAge(tempDb, now) is { } age)
            {
                sb.Append(", open ").Append(FormatHolderAge(age));
            }

            if (tempDb.HolderLogBytesUsed is { } bytesUsed)
            {
                sb.Append(System.Globalization.CultureInfo.InvariantCulture, $", {bytesUsed / 1048576.0:F0} MB of log used");
            }
        }
        else if (HolderWasNotRead(tempDb))
        {
            sb.Append(", ").Append(TempDbLogHolderLine.NotReadBelowBarText);
        }
        else if (tempDb.HolderLoginName is null)
        {
            sb.Append(", no holding transaction captured");
        }

        return sb.ToString();
    }

    /// <summary>True when the snapshot's log is under the percent the collector starts reading the holder at, so an empty holder means
    /// "not read" and not "none found". An alert bar set below that percent fires in this range (#8881).</summary>
    private static bool HolderWasNotRead(TempDbSpaceInfo tempDb) =>
        (tempDb.LogUsedPercent ?? 0) < TempDbLogHolderLine.MinLogUsedPercent;

    /// <summary>How long the holder's transaction has been open at <paramref name="now"/>, or null when the snapshot has no begin time.
    /// Never negative: a clock that reads a moment behind the server's would otherwise print a negative age.</summary>
    public static TimeSpan? TempDbHolderAge(TempDbSpaceInfo tempDb, DateTime now) =>
        tempDb.HolderBeginTimeUtc is { } begin ? (now > begin ? now - begin : TimeSpan.Zero) : null;

    private static string FormatHolderAge(TimeSpan age) =>
        age.TotalHours >= 1
            ? System.FormattableString.Invariant($"{(int)age.TotalHours} h {age.Minutes} min")
            : age.TotalMinutes >= 1
                ? System.FormattableString.Invariant($"{(int)age.TotalMinutes} min {age.Seconds} s")
                : System.FormattableString.Invariant($"{(int)age.TotalSeconds} s");

    /// <summary>The TempDB Log Space alert's detail card (#8881): the log's size and use, why it cannot truncate, and the holder.</summary>
    public static AlertContext? BuildTempDbLogSpaceContext(TempDbSpaceInfo tempDb, DateTime now)
    {
        var context = new AlertContext();
        var fields = new List<(string, string)>
        {
            ("Log Used", tempDb.LogUsedMb is { } u && tempDb.LogTotalMb is { } t ? System.FormattableString.Invariant($"{u:F0} of {t:F0} MB") : "Unknown"),
            ("Log Reuse Wait", string.IsNullOrWhiteSpace(tempDb.LogReuseWaitDesc) ? "Unknown" : tempDb.LogReuseWaitDesc),
            ("Truncation Holdup", string.IsNullOrWhiteSpace(tempDb.LogTruncationHoldupReason) ? "Unknown" : tempDb.LogTruncationHoldupReason),
        };
        if (tempDb.HolderSessionId is { } session)
        {
            fields.Add(("Holder Session", System.FormattableString.Invariant($"#{session}")));
            fields.Add(("Holder Login", string.IsNullOrWhiteSpace(tempDb.HolderLoginName) ? "Unknown" : tempDb.HolderLoginName));
            fields.Add(("Holder Program", string.IsNullOrWhiteSpace(tempDb.HolderProgramName) ? "Unknown" : tempDb.HolderProgramName));
            if (TempDbHolderAge(tempDb, now) is { } age)
            {
                fields.Add(("Transaction Age", FormatHolderAge(age)));
            }

            if (tempDb.HolderLogBytesUsed is { } bytesUsed)
            {
                fields.Add(("Holder Log Used", System.FormattableString.Invariant($"{bytesUsed / 1048576.0:F0} MB")));
            }

            if (tempDb.HolderLogBytesReserved is { } bytesReserved)
            {
                fields.Add(("Holder Log Reserved", System.FormattableString.Invariant($"{bytesReserved / 1048576.0:F0} MB")));
            }
        }
        else if (tempDb.HolderBeginTimeUtc is not null || tempDb.HolderLogBytesUsed is not null)
        {
            fields.Add(("Holder", "Oldest open tempdb transaction has no session (a system or orphaned transaction)"));
            if (TempDbHolderAge(tempDb, now) is { } age)
            {
                fields.Add(("Transaction Age", FormatHolderAge(age)));
            }

            if (tempDb.HolderLogBytesUsed is { } bytesUsed)
            {
                fields.Add(("Holder Log Used", System.FormattableString.Invariant($"{bytesUsed / 1048576.0:F0} MB")));
            }
        }
        else if (HolderWasNotRead(tempDb))
        {
            fields.Add(("Holder", "Not read: " + TempDbLogHolderLine.NotReadBelowBarText));
        }
        else
        {
            fields.Add(("Holder", "None captured"));
        }

        context.Details.Add(new AlertDetailItem
        {
            Heading = System.FormattableString.Invariant($"tempdb log at {tempDb.LogUsedPercent ?? 0:F0}% of its size"),
            Fields = fields
        });
        return context;
    }

    /// <summary>The <c>Fired By</c> label on the Blocking Wait Time gate item (#3653 A5) — the one field a
    /// renderer or an MCP reader of <c>get_alert_history</c>'s <c>context_json</c> looks up to learn which arm
    /// admitted the delivery. A constant so the engine, the tests and any reader spell it once.</summary>
    public const string BlockingWaitFiredByLabel = "Fired By";

    /// <summary>
    /// The Blocking Wait Time fire's gate item (#3653): the arm that admitted the delivery and its numbers.
    /// <para><c>Fired By</c> carries the machine token because <c>get_alert_history</c> passes it to tools.</para>
    /// </summary>
    /// <param name="current">The fresh snapshot the fire was judged on.</param>
    /// <param name="thresholdSeconds">The configured <c>BlockingWaitSecondsThreshold</c>.</param>
    /// <param name="firedBy">The arm token, see the engine's <c>BlockingWaitFiredBy*</c> members.</param>
    public static AlertDetailItem BuildBlockingWaitGateItem(CurrentBlockingWaitResult current, int thresholdSeconds, string firedBy)
    {
        if (current is null) throw new ArgumentNullException(nameof(current));

        return new AlertDetailItem
        {
            Heading = $"Blocking Wait Time: {current.TotalWaitSeconds:F0}s across {current.BlockedSessionCount} blocked {(current.BlockedSessionCount == 1 ? "session" : "sessions")}",
            Fields = new()
            {
                (BlockingWaitFiredByLabel, firedBy),
                ("Total Blocked Wait", $"{current.TotalWaitSeconds:F0}s"),
                ("Threshold", $"{thresholdSeconds}s"),
                ("Single-Snapshot Bar", $"{thresholdSeconds * AlertEngine.BlockingWaitSingleSnapshotMultiplier}s ({AlertEngine.BlockingWaitSingleSnapshotMultiplier}× threshold; below it, {AlertEngine.BlockingWaitBreachSamples} consecutive collections)"),
                /* The snapshot's collection_time is stored naive-UTC (both adapters compare it against
                   DateTime.UtcNow for freshness), so it renders through the UTC marker — #3422's rule that
                   every timestamp an alert body carries declares its clock. */
                ("Snapshot", AlertTimestamp.Utc(current.SnapshotTime))
            }
        };
    }

    public static AlertContext? BuildAnomalousJobContext(
        string serverName, List<AnomalousJobInfo> jobs,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null)
    {
        if (jobs.Count == 0) return null;

        var context = new AlertContext();
        var shown = jobs.GetRange(0, Math.Min(3, jobs.Count));
        foreach (var j in shown)
        {
            context.Details.Add(new AlertDetailItem
            {
                OwnerDedupKey = JobIncident(serverName, j.JobName)?.DedupKey, /* #10433 */
                Heading = j.JobName,
                Fields = new()
                {
                    ("Current Duration", JobDuration.Format(j.CurrentDurationSeconds)),
                    ("Avg Duration", JobDuration.Format(j.AvgDurationSeconds)),
                    ("P95 Duration", JobDuration.Format(j.P95DurationSeconds)),
                    ("% of Average", j.PercentOfAverage.HasValue ? $"{j.PercentOfAverage:F0}%" : "N/A"),
                    /* The run start is the monitored server's own clock; the alert time beside it, and
                       "Incident Since" below it, are UTC. Rendered through AlertTimestamp so the value
                       states which. */
                    ("Started", AlertTimestamp.ForServerInstant(j.StartTime, j.UtcOffsetMinutes))
                }
            });
        }

        /* #1140: dedup key per job (job name, scoped to the instance via serverName). Every job has an incident, also those with no detail
           above, because Per-event mode sends and counts incidents only. */
        AlertIncidentRenderer.Apply(context, Decorate(AnomalousJobIncidents(serverName, jobs).ToList(), decorateIncidents));
        return context;
    }

    /// <summary>
    /// The failed-Agent-job context: one item per failure in the lookback window, capped.
    /// </summary>
    /// <param name="windowEndUtc">
    /// When the window was read (UTC). With <paramref name="lookbackMinutes"/> it forms the
    /// <see cref="FailureWindowHeading"/> item. Null omits it.
    /// <para>The engine narrows the list to failures ending after its watermark (#10162). Ties at the same second are
    /// not told apart.</para>
    /// </param>
    /// <param name="lookbackMinutes">The window length in minutes, as configured.</param>
    public static AlertContext? BuildFailedJobContext(
        string serverName, List<FailedJobInfo> jobs,
        Func<IReadOnlyList<AlertIncident>, IReadOnlyList<AlertIncident>>? decorateIncidents = null,
        DateTime? windowEndUtc = null, int lookbackMinutes = 0)
    {
        if (jobs.Count == 0) return null;

        var context = new AlertContext();
        var shown = jobs.GetRange(0, Math.Min(5, jobs.Count));
        foreach (var j in shown)
        {
            var item = new AlertDetailItem { Heading = j.JobName, Fields = new(), OwnerDedupKey = JobIncident(serverName, j.JobName)?.DedupKey /* #10433 */ };
            item.Fields.Add(("Job", j.JobName));
            /* #8972: RunDateTime is when the run STARTED. "Failed At" is the start plus the run's duration, so it
               is stated only when the duration is known; without one the start is labelled as what it is. */
            if (j.FailedAtFormatted is string failedAt)
            {
                item.Fields.Add(("Started", j.RunDateTimeFormatted));
                item.Fields.Add(("Failed At", failedAt));
            }
            else
            {
                item.Fields.Add(("Run Started", j.RunDateTimeFormatted));
            }
            if (j.StepId > 0 && !string.IsNullOrEmpty(j.StepName))
                item.Fields.Add(("Step", $"{j.StepId}: {j.StepName}"));
            if (!string.IsNullOrEmpty(j.Message))
                item.Fields.Add(("Message", TruncateText(j.Message, 300)));
            context.Details.Add(item);
        }

        if (windowEndUtc is DateTime endUtc && lookbackMinutes > 0)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = FailureWindowHeading,
                Fields = new()
                {
                    (FailureWindowFromLabel, AlertTimestamp.Utc(endUtc.AddMinutes(-lookbackMinutes))),
                    (FailureWindowToLabel, AlertTimestamp.Utc(endUtc))
                }
            });
        }

        /* #1140: dedup key per job (job name, scoped to the instance via serverName) — mirrors
           BuildAnomalousJobContext so two distinct failed jobs are distinct incidents under the
           #1154 per-fingerprint cooldown instead of coalescing on the metric key. */
        context.MuteEventsOutsideIncidents = jobs.Skip(shown.Count).Select(j => new AlertMuteEvent(JobName: j.JobName)).ToList();
        AlertIncidentRenderer.Apply(context, Decorate(FailedJobIncidents(serverName, shown).ToList(), decorateIncidents));
        return context;
    }

    /// <summary>Heading of the failed-job body's window item. Declared, not spelled inline, because a
    /// heading is what a reader keys on and the tests assert it.</summary>
    public const string FailureWindowHeading = "Failure Window";

    /// <summary>Label of the window's start fact. A fact name is a consumer API — see
    /// <see cref="AlertIncidentRenderer"/>.</summary>
    public const string FailureWindowFromLabel = "From";

    /// <summary>Label of the window's end fact.</summary>
    public const string FailureWindowToLabel = "To";

    /// <summary>
    /// Flattens an <see cref="AlertContext"/> into the plain-text detail block persisted in alert history and rendered in
    /// plain-text notification bodies. Null when there is nothing to render.
    /// <para>The implementation is <see cref="AlertDetailText.Flatten"/> in the Notifications project, which compares against
    /// this exact text and cannot reference this project.</para>
    /// </summary>
    public static string? ContextToDetailText(AlertContext? context) =>
        AlertDetailText.Flatten(context);

    /// <summary>
    /// Collapses newlines to spaces, trims, and truncates to <paramref name="maxLength"/> with a trailing ellipsis. A cut that
    /// would end on the high half of a surrogate pair ends one character earlier, so the preview never carries a lone surrogate
    /// (#11625).
    /// </summary>
    public static string TruncateText(string text, int maxLength = 300)
    {
        if (string.IsNullOrEmpty(text)) return "";
        text = text.Replace('\r', ' ').Replace('\n', ' ').Trim();
        if (text.Length <= maxLength) return text;
        var cut = maxLength > 0 && char.IsHighSurrogate(text[maxLength - 1]) ? maxLength - 1 : maxLength;
        return text.Substring(0, cut) + "...";
    }

    /// <summary>
    /// <see cref="TruncateText"/> for statement text (#5320): the statement is judged whole by <see cref="SensitiveStatements.Text"/>
    /// and then cut, because a judge that sees a cut statement misses naming text (a <c>CREATE LOGIN</c> head, a
    /// <c>PASSWORD =</c> keyword) past the cut. A withheld statement reads as <see cref="SensitiveStatements.PlaceholderText"/>.
    /// </summary>
    public static string TruncateStatement(string text, int maxLength = 300)
    {
        var judged = SensitiveStatements.Text(text) ?? "";
        return TruncateText(judged, maxLength);
    }

    /// <summary>The length a Wait Pile-up card cuts each sample statement to: three of them share one detail item.</summary>
    public const int WaitPileupStatementLength = 150;

    /// <summary>
    /// The Wait Pile-up card's item for one firing wait type (#10153): the counts from the window read, then, when the requests
    /// read succeeded and still found requests on the wait, the longest elapsed time and the top statements, databases, logins and
    /// programs of the snapshot collection matched to the newest judged run. Statements go through <see cref="TruncateStatement"/>.
    /// </summary>
    public static AlertDetailItem BuildWaitPileupItem(WaitPileupEvaluator.Finding finding, WaitPileupEvaluator.Detail? detail)
    {
        var item = new AlertDetailItem
        {
            Heading = finding.WaitType,
            Fields = new()
            {
                ("Wait Type", finding.WaitType),
                ("Active requests", string.Create(CultureInfo.InvariantCulture,
                    $"{finding.NewestRequests:N0} now, at least {finding.FewestRequests:N0} in each of the last {finding.RunCount} collections ({finding.SpanMinutes} min)")),
                ("Severity", finding.Severity == AlertSeverityLevel.Critical ? "CRITICAL" : "WARNING"),
            }
        };

        if (detail is null)
        {
            return item;
        }

        item.Fields.Add(("Longest elapsed", JobDuration.Format(detail.LongestElapsedMs / 1000)));
        for (var i = 0; i < detail.TopStatements.Count; i++)
        {
            var (name, count, sampleText) = detail.TopStatements[i];
            var text = string.IsNullOrWhiteSpace(sampleText) ? name : TruncateStatement(sampleText, WaitPileupStatementLength);
            item.Fields.Add((string.Create(CultureInfo.InvariantCulture, $"Statement {i + 1}"),
                string.Create(CultureInfo.InvariantCulture, $"{count:N0} request{(count == 1 ? "" : "s")}: {text}")));
        }

        static string List(IReadOnlyList<(string Name, int Count)> top) =>
            string.Join(", ", top.Select(t => string.Create(CultureInfo.InvariantCulture, $"{t.Name} ({t.Count:N0})")));

        if (detail.TopDatabases.Count > 0)
            item.Fields.Add(("Databases", List(detail.TopDatabases)));
        if (detail.TopLogins.Count > 0)
            item.Fields.Add(("Logins", List(detail.TopLogins)));
        if (detail.TopPrograms.Count > 0)
            item.Fields.Add(("Programs", List(detail.TopPrograms)));
        return item;
    }
}
