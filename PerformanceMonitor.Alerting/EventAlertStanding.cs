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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>What one collector last read on a server (#13784).</summary>
/// <param name="Collector">The collector's name in the collection log.</param>
/// <param name="NewestRun">The start of its newest successful run (naive UTC), or null when none ended since the process started.</param>
/// <param name="CadenceMinutes">Its effective interval on this server.</param>
/// <param name="DatabaseReads">Each database its last pass listed and when it was last read (null: not yet), or null for a collector
/// that reads the server in one statement.</param>
/// <param name="EarlierDatabaseReads">The read before the one in <paramref name="DatabaseReads"/>, null for a database with none known (#13667).</param>
public sealed record CollectorReads(
    string Collector, DateTime? NewestRun, int CadenceMinutes, IReadOnlyDictionary<string, DateTime?>? DatabaseReads = null,
    IReadOnlyDictionary<string, DateTime?>? EarlierDatabaseReads = null)
{
    /// <summary>The adapters' answer for one server, from <see cref="SnapshotPassReach"/>.</summary>
    public static IReadOnlyList<CollectorReads> Of(int serverId, IReadOnlyList<string> collectors, Func<int, string, int> cadenceMinutes) =>
        collectors.Select(name =>
        {
            var reach = SnapshotPassReach.For(name);
            var reads = reach?.LastTwoReads(serverId);
            return new CollectorReads(name, reach?.NewestRead(serverId), cadenceMinutes(serverId, name), reads?.Newest, reads?.Before);
        }).ToList();
}

/// <summary>The events of an open alert that came from one place (#13784).</summary>
/// <param name="Databases">The databases they are in. Empty when the event names none.</param>
/// <param name="Count">How many the alert counted at its last check over the bar.</param>
/// <param name="Newest">The stamp of the newest one, compared only with the same source's earlier stamp.</param>
/// <param name="SeenAt">When the check had counted them (naive UTC). A run that starts after this has read past the newest one.</param>
/// <param name="WorstWaitMs">The longest wait among them, for blocking.</param>
/// <param name="ClientApp">The client application, for client timeouts.</param>
/// <param name="FromSnapshot">True for blocking that only the blocking snapshot saw.</param>
/// <param name="QuietSince">Since when it has no event while others keep the alert open, so its limit does not start again with theirs.</param>
/// <param name="Unknown">True for the events of an alert that was open at a restart: where they came from is not saved.</param>
public sealed record AlertEventSource(
    IReadOnlyList<string> Databases, long Count, DateTime Newest, DateTime SeenAt, long WorstWaitMs = 0, string? ClientApp = null, bool FromSnapshot = false,
    DateTime? QuietSince = null, bool Unknown = false)
{
    internal string Identity => string.Join('\u001f', Databases.Append(ClientApp ?? "").Append(FromSnapshot ? "snapshot" : Unknown ? "unknown" : "")).ToUpperInvariant();

    /// <summary>The excluded-databases rule of the blocking and deadlock counts: every named database is excluded.</summary>
    internal bool IsIn(IReadOnlyList<string> excludedDatabases) =>
        Databases.Count > 0 && Databases.All(d => DatabaseNamePattern.MatchesAny(excludedDatabases, d));

    /// <summary>An event that only the blocking snapshot saw needs a later run of the snapshot. Any of the alert's collectors answers for the others.</summary>
    internal bool IsAnsweredBy(CollectorReads reads) => !FromSnapshot || reads.Collector == EventAlertStanding.BlockingSnapshotCollector;

    /// <summary>
    /// Each read that this source needs: a database, and the collectors of which one must have read it. Unknown events can be in any database
    /// and from any collector, so they need every listed database, and the snapshot where it is one of the collectors.
    /// </summary>
    internal IEnumerable<(string Database, IReadOnlyList<CollectorReads> Readers)> Needs(
        IReadOnlyList<CollectorReads> reads, bool readsEachDatabase, Func<string, bool>? isExcluded)
    {
        if (!Unknown)
        {
            var readers = reads.Where(IsAnsweredBy).ToList();
            return (Databases.Count == 0 ? [""] : Databases).Select(d => (d, (IReadOnlyList<CollectorReads>)readers));
        }

        return reads
            .Where(r => readsEachDatabase || reads.Count == 1 || r.Collector == EventAlertStanding.BlockingSnapshotCollector)
            .Select(r => ("", (IReadOnlyList<CollectorReads>)[r]))
            .Concat(reads.SelectMany(r => (r.DatabaseReads?.Keys ?? []).Where(d => isExcluded?.Invoke(d) != true)
                .Select(d => (d, (IReadOnlyList<CollectorReads>)[r]))));
    }
}

/// <summary>
/// Whether an open Blocking, Blocking Wait Time, Deadlock or Client Timeouts alert may clear on a quiet reading (#13784). A collector that
/// stopped or missed a database stores no event either, so the clear needs a successful read after the last event the alert counted.
/// </summary>
public static class EventAlertStanding
{
    /// <summary>The shortest time a clear waits for such a read, in minutes. Two intervals of the collector when that is longer.</summary>
    public const int StaleIncidentMinutes = RunnableQueueEvaluator.StaleIncidentMinutes;

    /// <summary>The collector that samples the blocking there is now.</summary>
    public const string BlockingSnapshotCollector = "dmv_blocking_snapshot";

    /// <summary>The result of <see cref="Judge"/>.</summary>
    /// <param name="StaysOpen">A source was not read since its last event and the limit is not reached.</param>
    /// <param name="Reason">Why the alert resolves unread, or null when every source was read.</param>
    public sealed record Verdict(bool StaysOpen, string? Reason);

    /// <summary>
    /// The sources of an open alert after a check over the bar. A source with no event in this check keeps its last one and is quiet from
    /// <paramref name="quietFrom"/> on.
    /// </summary>
    public static IReadOnlyList<AlertEventSource> Merge(IReadOnlyList<AlertEventSource>? before, IEnumerable<AlertEventSource> seen, DateTime quietFrom)
    {
        ArgumentNullException.ThrowIfNull(seen);
        var merged = (before ?? []).ToDictionary(s => s.Identity, s => s with { QuietSince = s.QuietSince ?? quietFrom }, StringComparer.Ordinal);
        foreach (var source in seen)
        {
            /* The same events, or fewer, were seen first at the earlier check. */
            merged[source.Identity] = merged.TryGetValue(source.Identity, out var last) && source.Newest <= last.Newest && source.Count <= last.Count
                ? source with { SeenAt = last.SeenAt }
                : source;
        }

        return merged.Values.ToList();
    }

    /// <summary>
    /// True when the count of the last check over the bar, or that of one quiet source by itself, reaches <paramref name="threshold"/>. Quiet
    /// sources do not add up: their events were not all in the window at once.
    /// </summary>
    public static bool ReachesBar(IReadOnlyList<AlertEventSource> sources, int threshold)
    {
        ArgumentNullException.ThrowIfNull(sources);
        return sources.Where(s => s.QuietSince is null).Sum(s => s.Count) >= threshold
            || sources.Any(s => s.QuietSince is not null && s.Count >= threshold);
    }

    /// <summary>
    /// True when a successful run read <paramref name="database"/> after <paramref name="time"/>. A collector that lists the database answers
    /// for it alone. For any other database one run of any of the collectors is a read of the server.
    /// </summary>
    public static bool ReadAfter(IReadOnlyList<CollectorReads> reads, string database, DateTime time)
    {
        ArgumentNullException.ThrowIfNull(reads);
        var listing = reads.Where(r => r.DatabaseReads?.ContainsKey(database) == true).ToList();
        return listing.Any(r => r.DatabaseReads![database] > time)
            || (listing.Count == 0 && reads.Any(r => r.NewestRun > time));
    }

    /// <summary>
    /// True when no run read <paramref name="database"/> after <paramref name="time"/>, the run of <paramref name="snapshot"/> not counted.
    /// False when that is not known: the last run did not list the database, or the reads before it are gone (#13667). With
    /// <paramref name="restored"/> the database was unread when this process started, so a read that is not known did not happen.
    /// </summary>
    public static bool NotReadSince(CollectorReads reads, string database, DateTime time, DateTime? snapshot, bool restored = false)
    {
        ArgumentNullException.ThrowIfNull(reads);
        if (reads.DatabaseReads?.GetValueOrDefault(database) is not { } newest)
        {
            return restored && reads.DatabaseReads?.ContainsKey(database) != false;
        }

        var earlier = reads.EarlierDatabaseReads?.GetValueOrDefault(database);
        return newest <= time || (newest == snapshot && (earlier <= time || (restored && earlier is null)));
    }

    /// <summary>
    /// Judges a clear that is due since <paramref name="dueSince"/>. <paramref name="subject"/> names the events in the reason. The last two
    /// are for unknown events: an Azure SQL Database server, which is read database by database, and the databases that do not count.
    /// </summary>
    public static Verdict Judge(
        IReadOnlyList<AlertEventSource> sources, IReadOnlyList<CollectorReads> reads, DateTime dueSince, DateTime now, string subject,
        bool readsEachDatabase = false, Func<string, bool>? isExcluded = null)
    {
        ArgumentNullException.ThrowIfNull(sources);
        ArgumentNullException.ThrowIfNull(reads);
        var unread = sources
            .SelectMany(s => s.Needs(reads, readsEachDatabase, isExcluded).Select(n => (Source: s, n.Database, n.Readers)))
            .Where(u => !ReadAfter(u.Readers, u.Database, u.Source.SeenAt))
            .ToList();
        if (unread.Count == 0)
        {
            return new Verdict(false, null);
        }

        reads = reads.Where(r => unread.Any(u => u.Readers.Contains(r))).ToList();
        var limit = Math.Max(StaleIncidentMinutes, 2 * reads.Select(r => r.CadenceMinutes).DefaultIfEmpty(0).Max());
        if (unread.Any(u => now - (u.Source.QuietSince < dueSince ? u.Source.QuietSince.Value : dueSince) < TimeSpan.FromMinutes(limit)))
        {
            return new Verdict(true, null);
        }

        /* Databases are to blame only when a run went past one of them. Otherwise the collector itself stands still. */
        var listed = unread.Where(u => u.Readers.Any(r => r.DatabaseReads?.ContainsKey(u.Database) == true)).ToList();
        var passedBy = listed.Any(u => u.Readers.Any(r => r.DatabaseReads?.ContainsKey(u.Database) == true && r.NewestRun > u.Source.SeenAt));
        var missed = (passedBy ? listed : [])
            .Select(u => u.Database)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(d => d, StringComparer.OrdinalIgnoreCase)
            .ToList();
        if (missed.Count == 0)
        {
            var newestUnread = unread.Max(u => u.Source.SeenAt);
            var stopped = reads.Where(r => !(r.NewestRun > newestUnread)).ToList();
            var collectors = string.Join(" or ", (stopped.Count > 0 ? stopped : reads).Select(r => r.Collector));
            return new Verdict(false, string.Create(CultureInfo.InvariantCulture,
                $"no successful {collectors} run for {limit} minutes, so the {subject} could not be re-checked (the collector may be disabled, slow or failing)"));
        }

        var more = missed.Count - WaitPileupEvaluator.DetailTopCount;
        var names = string.Join(", ", missed.Take(WaitPileupEvaluator.DetailTopCount))
            + (more > 0 ? string.Create(CultureInfo.InvariantCulture, $" and {more} more") : "");
        return new Verdict(false, string.Create(CultureInfo.InvariantCulture,
            $"the {string.Join(" and ", reads.Where(r => r.DatabaseReads is not null).Select(r => r.Collector))} runs did not read {names} for {limit} minutes, so the {subject} there could not be re-checked"));
    }
}
