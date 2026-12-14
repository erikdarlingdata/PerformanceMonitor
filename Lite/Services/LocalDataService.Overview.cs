/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows.Media;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Gets a summary of server health for the overview dashboard.
    /// </summary>
    /// <param name="registeredAtUtc">When the server was added (<see cref="Models.ServerConnection.RegisteredAtUtc"/>),
    /// or null when the caller has none. Required rather than defaulted (#3967): it is what tells a server whose
    /// history has aged out of the archive from one that has never collected, and a caller that kept the old
    /// call would compile and band the first as the second.</param>
    public async Task<ServerSummaryItem?> GetServerSummaryAsync(int serverId, string displayName, DateTime? registeredAtUtc)
    {
        /* #10946: the 1-hour blocking and deadlock counts read a table's hot rows alone when its Parquet archive holds nothing in
           that hour, and the archive view otherwise. Archival moves only rows older than its cutoff (7 days,
           ArchiveService.HotDataDays) out of the hot table, so the last hour is hot at every normal pass. It is not at every
           moment: the 512 MB archive-and-reset moves every hot row to Parquet, and the last hour's events stay archive-only until
           the collectors read them again. So the hot table is not assumed to hold the hour. The archive's own span for the
           column each count filters on is what says so (the #7256 form: cached per archive view generation, no file opened on a
           hit), and a span that is unknown or reaches into the hour keeps the view, as does a generation that moves after it is
           read (ArchiveReadPlan.Apply). The plan is taken with no lock held, before the connection opens. */
        var oneHourAgo = DateTime.UtcNow.AddHours(-1);
        var plan = await PlanArchiveReadAsync(
            System.Threading.CancellationToken.None,
            new ArchiveWindow("blocked_process_reports", "event_time", oneHourAgo),
            new ArchiveWindow("dmv_blocking_snapshots", "event_time", oneHourAgo),
            new ArchiveWindow("deadlocks", "deadlock_time", oneHourAgo));

        using var connection = await OpenConnectionAsync();

        double? cpuPercent = null;
        double? otherProcessCpuPercent = null;
        DateTime? cpuSampleTime = null;
        DateTime? cpuSampleTimeUtc = null;
        DateTime? cpuCollectionTime = null;
        double? memoryMb = null;
        DateTime? memoryCollectionTime = null;
        int blockingCount = 0;
        int deadlockCount = 0;
        DateTime? lastCollection = null;

        /* Latest CPU — read both SQL Server CPU and other-process CPU so the UI can surface
           total non-idle CPU alongside the SQL-only number.

           #3744: both stamps. sample_time is the monitored server's LOCAL wall clock (the chart's frame and
           this ordering's key); sample_time_utc is the same instant in UTC on every row written since v63
           (#3730) and NULL before. The alert gate's identity is the twin where the row has one, resolved at
           the snapshot (MainWindow.AlertEngine) exactly as Darling resolves its own read. The ORDER BY stays
           on the local stamp on purpose: every row has it, and ordering on the twin or a COALESCE of the two
           would compare a pre-rung local stamp against a post-rung UTC one and, east of UTC, sort a stale
           pre-rung row as newest for one offset's worth of hours after the upgrade.

           #3895: hot table first, then the archive view — see NewestFirstRelations. */
        foreach (var relation in NewestFirstRelations("cpu_utilization_stats"))
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time, collection_time, sample_time_utc
FROM " + relation + @"
WHERE server_id = $1
ORDER BY sample_time DESC
LIMIT 1";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            using var reader = await cmd.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                cpuPercent = reader.IsDBNull(0) ? null : ToDouble(reader.GetValue(0));
                otherProcessCpuPercent = reader.IsDBNull(1) ? null : ToDouble(reader.GetValue(1));
                /* #3282: sample_time stays under its own name, the CPU persistence gate's observation identity: it
                   must be the instant of the CPU reading these percentages came from, on the monitored server's
                   local clock. */
                cpuSampleTime = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
                /* #3541 A10: the store's UTC clock for the same row — the stamp get_server_summary publishes
                   as cpu_captured_at. sample_time above is the monitored server's local wall clock and the
                   gate's identity; collection_time is the instant the monitor stored it, comparable with every
                   other captured_at on the MCP surface. */
                cpuCollectionTime = reader.IsDBNull(3) ? null : reader.GetDateTime(3);
                /* #7527: lastCollection is freshness display and list_servers stamps it UTC, so its CPU fallback is
                   collection_time, the store's UTC clock, not the server-local sample_time (off by the server's UTC
                   offset). The collection_log read below overwrites it whenever that table has a row. */
                lastCollection = cpuCollectionTime;
                /* #3744: the UTC twin, NULL on a pre-v63 row. Kept beside the local stamp rather than folded
                   into it so the summary says which clock each value is in; the alert snapshot does the
                   folding (twin ?? local) where the gate's identity is built. */
                cpuSampleTimeUtc = reader.IsDBNull(4) ? null : reader.GetDateTime(4);
                break;
            }
        }

        /* #7196: the SHOWN CPU figure is bounded by age, the alert gate's input is not. A cpu_utilization collector
           that stopped (or an unreachable server) leaves its last reading as the newest row for as long as retention
           keeps it, and the card and get_server_summary showed that reading as current. The reading's own
           collection_time is judged against the larger of CpuFreshnessFloor and twice the interval the collector is
           scheduled at on this server, so a collector an operator set to every 30 minutes is not read as stopped
           between samples. CpuPercent and the sample stamps keep the raw reading: MainWindow.AlertEngine feeds the
           alert gate from them, and Darling left its alert-gate reads alone too. */
        var cpuIsStale = cpuCollectionTime is { } cpuCollected
            && DateTime.UtcNow - cpuCollected > CpuFreshnessBound(serverId);

        /* Latest SQL Memory — hot table first (#3895). */
        foreach (var relation in NewestFirstRelations("memory_stats"))
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT total_server_memory_mb, collection_time
FROM " + relation + @"
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            using var reader = await cmd.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                memoryMb = reader.IsDBNull(0) ? null : ToDouble(reader.GetValue(0));
                memoryCollectionTime = reader.GetDateTime(1);
                break;
            }
        }

        /* An Azure SQL Database master registration also covers databases monitored as their own targets: their
           blocking and deadlocks show on their own cards, so master's card skips them (the list analysis uses).
           A null or empty list leaves today's SQL untouched. */
        var separate = AnalysisService.ResolveSeparatelyMonitoredDatabases(serverId);

        /* Blocking count in last hour - uses XE blocked process reports */
        using (var cmd = connection.CreateCommand())
        {
            /* Prefer the blocked-process-report; fall back to the always-on DMV snapshot (AWS RDS).
               #5644 W1: both sides count WAITS, not report rows (BlockingWaits.WaitsCteSql, the definition the
               alert engine, the analysis fact and Darling's fleet tile share): SQL Server writes a report for a
               still-blocked session every threshold seconds, so one one-minute wait counted about eleven times. */
            cmd.CommandText = plan.Apply(@"
WITH " + BlockingWaits.WaitsCteSql(
                BlockingWaits.SqlDialect.DuckDb, "xe_waits",
                @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2" + SeparatelyMonitoredScope.BprFilter(separate, 3)) + @" AS ev") + "," + BlockingWaits.WaitsCteSql(
                BlockingWaits.SqlDialect.DuckDb, "dmv_waits",
                @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM v_dmv_blocking_snapshots WHERE server_id = $1 AND event_time >= $2" + SeparatelyMonitoredScope.BprFilter(separate, 3)) + @"
SELECT COALESCE(NULLIF(
    (SELECT COUNT(*) FROM xe_waits), 0),
    (SELECT COUNT(*) FROM dmv_waits))");
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = oneHourAgo });
            SeparatelyMonitoredScope.AddParameters(cmd, separate);
            var result = await cmd.ExecuteScalarAsync();
            blockingCount = result != null ? Convert.ToInt32(result) : 0;
        }

        /* Deadlock count in last hour */
        if (separate is { Count: > 0 })
        {
            /* One row per stored identity, minus deadlocks wholly inside the separately monitored databases. */
            var now = DateTime.UtcNow;
            deadlockCount = (int)await SeparatelyMonitoredScope.CountDeadlocksAsync(
                connection, serverId, now.AddHours(-1), now.AddDays(1), inclusiveEnd: true, separate, System.Threading.CancellationToken.None);
        }
        else
        {
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = plan.Apply(@"
SELECT " + StoredEventCopies.DeadlockDistinctCount + @"
FROM v_deadlocks AS dl
WHERE server_id = $1 AND deadlock_time >= $2");
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = oneHourAgo });
                var result = await cmd.ExecuteScalarAsync();
                deadlockCount = result != null ? Convert.ToInt32(result) : 0;
            }
        }

        /* Last collection time from collection_log — hot table first (#3895). A miss on both leaves the CPU
           row's collection_time (UTC) above in place. #5643: the loop's skipped-slots row is not a
           collection, so it cannot make a stalled server read fresh. #8304: only a SUCCESS row is a collection
           that reached the server. Every attempt writes a row, ERROR and PERMISSIONS included, so a server Lite
           cannot reach writes one per collector per cycle, and a read over every row moved this stamp, and the
           freshness band under it, forward on each failed attempt. The filter is the one
           GetLastSuccessfulCollectionAsync applies for the server list, so the card and the list agree; both read
           CollectionRunSql.SuccessfulCollectorRun, the fragment Darling's card, sidebar dot, list_servers and
           get_server_summary read too (#8464). */
        foreach (var relation in NewestFirstRelations("collection_log"))
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT MAX(collection_time)
FROM " + relation + $@"
WHERE server_id = $1
AND   {CollectionRunSql.SuccessfulCollectorRun}";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            var result = await cmd.ExecuteScalarAsync();
            if (result != null && result != DBNull.Value)
            {
                lastCollection = Convert.ToDateTime(result);
                break;
            }
        }

        /* #8464: the second fact the band needs when there is no successful collection: whether any collector has run against the
           server at all. One with failed rows and no SUCCESS row is Offline; one with no row is awaiting its first collection. */
        var attempted = lastCollection.HasValue || await HasAnyCollectorRowAsync(connection, serverId);

        var summary = new ServerSummaryItem
        {
            DisplayName = displayName,
            ServerId = serverId,
            CpuPercent = cpuPercent,
            OtherProcessCpuPercent = otherProcessCpuPercent,
            CpuSampleTime = cpuSampleTime,
            CpuSampleTimeUtc = cpuSampleTimeUtc,
            CpuCollectionTime = cpuCollectionTime,
            CpuIsStale = cpuIsStale,
            MemoryMb = memoryMb,
            MemoryCollectionTime = memoryCollectionTime,
            BlockingCount = blockingCount,
            DeadlockCount = deadlockCount,
            LastCollectionTime = lastCollection
        };

        /* Band the collection's freshness HERE and not at the Overview loader, because this is the one
           place a ServerSummaryItem is built: the two MCP reads call this method too, and a band only the
           Overview applied would be a fact that depended on which caller asked. The clock is handed in
           rather than read inside the band, so the classification stays a pure function of
           (last collection, now) — the shape the viewer's ApplyFreshness already has. The registration rides
           in with the caller for #3967, so every caller's card bands a dark-past-retention server alike. */
        summary.ApplyCollectionFreshness(DateTime.UtcNow, registeredAtUtc, attempted);
        return summary;
    }

    /// <summary>
    /// The least age (#7196) at which the newest SQL Server CPU reading stops showing on the Overview card and in
    /// get_server_summary: <see cref="CollectorScheduleDefaults.CpuReadingFreshnessFloorMinutes"/>, the one value Darling reads too.
    /// </summary>
    internal static readonly TimeSpan CpuFreshnessFloor = TimeSpan.FromMinutes(CollectorScheduleDefaults.CpuReadingFreshnessFloorMinutes);

    /// <summary>
    /// How old the newest CPU reading may be and still show (#7196): the larger of <see cref="CpuFreshnessFloor"/> and
    /// twice the interval <c>cpu_utilization</c> is scheduled at on this server, read the way the scheduler reads it
    /// (<see cref="CollectorFrequencyMinutes"/>, the per-server schedule else the global one, else the shipped
    /// default). The twin of Darling's <c>CpuReadingFreshnessSql.Cutoff</c>.
    ///
    /// <para>#9139: when <c>cpu_utilization</c> is switched off for the server (<see cref="CollectorEnabled"/>), no newer
    /// reading is coming, so the bound is the floor alone and the last reading does not stay current for twice its
    /// last interval. A collector the schedule cannot answer for is read as enabled.</para>
    /// </summary>
    internal TimeSpan CpuFreshnessBound(int serverId)
    {
        const string collector = "cpu_utilization";
        if (CollectorEnabled?.Invoke(serverId, collector) == false)
        {
            return CpuFreshnessFloor;
        }

        var scheduled = CollectorFrequencyMinutes?.Invoke(serverId, collector);
        var minutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            CollectorScheduleDefaults.ResolveFrequencyMinutes(collector, scheduled, fleetOverride: null));
        var twice = TimeSpan.FromMinutes(2.0 * minutes);
        return twice > CpuFreshnessFloor ? twice : CpuFreshnessFloor;
    }

    /// <summary>
    /// Where a newest-row read looks, in order (#3895): the hot table, then the <c>v_</c> view that unions it
    /// with every archived parquet file. The Lite twin of Darling's per-server <c>LIMIT 1</c> fleet probes.
    ///
    /// <para><b>Why the hot table can answer alone.</b> <c>ArchiveService</c> moves only rows OLDER than its
    /// cutoff out of the hot table, so whenever the hot table holds a row for a server, that server's newest
    /// row is among the hot rows and the archive cannot outrank it. The view read it replaced scanned every
    /// archived month on every Overview refresh for a value the hot table already held: on a store holding
    /// June-to-September archives it cost 5-28 ms per read against about 1 ms hot, three reads per server.
    /// The view stays the fallback, so a server with nothing hot — one that stopped reporting before the last
    /// archive cycle, or any server just after the emergency reset — still reads its newest archived row,
    /// exactly as before.</para>
    /// </summary>
    private static string[] NewestFirstRelations(string table) => new[] { table, "v_" + table };

    /// <summary>
    /// #7167: when the server with this storage id was added (<see cref="Models.ServerConnection.RegisteredAtUtc"/>), or null for an unknown
    /// one. The MCP host wires it from the server list. It is what tells a server that has never once succeeded since before the log's
    /// retention horizon (offline) from one just added (not yet collected) when <see cref="GetLastSuccessfulCollectionAsync"/> finds nothing.
    /// Null, as on a hand-built service, keeps every no-success server on the never-collected reading.
    /// </summary>
    internal Func<int, DateTime?>? RegisteredAtUtcLookup { get; set; }

    /// <summary>
    /// #7167: what the server with this storage id is called (its display name), or null for an unknown one. Wired with
    /// <see cref="RegisteredAtUtcLookup"/>; the offline answer names the server with it, as Darling's does. Null keeps "This server".
    /// </summary>
    internal Func<int, string?>? ServerDisplayNameLookup { get; set; }

    /// <summary>
    /// #7167: when this server's newest SUCCESSFUL collector run landed (<c>collection_log.status = 'SUCCESS'</c>, the status Collection
    /// Health counts as a run that reached the server), or null when the store holds none. A server Lite cannot reach logs ERROR,
    /// PERMISSIONS, SKIPPED or CANCELLED rows every cycle while nothing is being read, so this read leaves them out, as the card's
    /// Last Collect read in <see cref="GetServerSummaryAsync"/> does (#8304). The loop's skipped-slots row is not a collector run (#5643).
    /// </summary>
    public async Task<DateTime?> GetLastSuccessfulCollectionAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        foreach (var relation in NewestFirstRelations("collection_log"))
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT MAX(collection_time)
FROM " + relation + $@"
WHERE server_id = $1
AND   {CollectionRunSql.SuccessfulCollectorRun}";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            var result = await cmd.ExecuteScalarAsync();
            if (result != null && result != DBNull.Value)
            {
                return Convert.ToDateTime(result);
            }
        }

        return null;
    }

    /// <summary>
    /// #8464: whether any collector has run against the server, a failed attempt included: the fact that, beside a null
    /// <see cref="GetLastSuccessfulCollectionAsync"/>, tells a server the collectors reach and are refused by (Offline) from one no
    /// collector has reached yet (awaiting its first collection). The loop's skipped-slots row is not a collector run and does not count.
    /// Reads the live table first and then the archive, and stops at the first row found.
    /// </summary>
    public async Task<bool> HasAnyCollectorRowAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        return await HasAnyCollectorRowAsync(connection, serverId);
    }

    /// <summary>The probe over a connection the caller already holds, so a reader that has the store's read lock in hand (the Overview
    /// card's summary) never asks for a second one.</summary>
    private static async Task<bool> HasAnyCollectorRowAsync(LockedConnection connection, int serverId)
    {
        foreach (var relation in NewestFirstRelations("collection_log"))
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT 1
FROM " + relation + $@"
WHERE server_id = $1
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
LIMIT 1";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            var result = await cmd.ExecuteScalarAsync();
            if (result != null && result != DBNull.Value)
            {
                return true;
            }
        }

        return false;
    }
}

/// <summary>One tag pill on an Overview card (#2020 2b-i): the tag name plus the brushes to render it,
/// resolved once from the stored colour via <see cref="TagColorBrushes"/> (neutral when the tag has no
/// colour). The Lite twin of the viewer's ServerTagPill; the constant light label reads in either theme.</summary>
public sealed class ServerTagPill
{
    public ServerTagPill(string name, string? colour, System.Collections.Generic.IReadOnlyList<string>? ancestorNames = null)
    {
        Name = name;
        Fill = TagColorBrushes.Fill(colour);
        AncestorNames = ancestorNames ?? System.Array.Empty<string>();
    }

    public string Name { get; }

    /// <summary>The names of the tags above this one, nearest first (#7984). The Overview search matches them, so a
    /// server tagged HOSTS under PROD &gt; BULK is found by "BULK"; the pill itself shows only <see cref="Name"/>.</summary>
    public System.Collections.Generic.IReadOnlyList<string> AncestorNames { get; }

    /// <summary>The pills for one card: its assigned tags that exist, ordered by name so a card is stable, each
    /// carrying the names of the tags above it for the search (#7984). The pill shows only its own tag's name.</summary>
    public static System.Collections.Generic.IReadOnlyList<ServerTagPill> ForServer(
        System.Collections.Generic.IReadOnlyList<ServerTag> tags, System.Collections.Generic.IEnumerable<int> assignedTagIds)
    {
        System.ArgumentNullException.ThrowIfNull(tags);
        System.ArgumentNullException.ThrowIfNull(assignedTagIds);

        var tagById = tags.ToDictionary(t => t.Id);
        var nodes = tags.Select(t => new PerformanceMonitor.Common.Tags.TagTreeNode(t.Id, t.Name, t.ParentId)).ToList();
        return assignedTagIds
            .Select(id => tagById.TryGetValue(id, out var tag) ? tag : null)
            .Where(t => t is not null)
            .OrderBy(t => t!.Name, System.StringComparer.OrdinalIgnoreCase)
            .Select(t => new ServerTagPill(
                t!.Name, t!.Colour,
                PerformanceMonitor.Common.Tags.TagTreeRules.Ancestors(nodes, t!.Id).Select(a => a.Name).ToList()))
            .ToList();
    }

    public System.Windows.Media.Brush Fill { get; }

    public System.Windows.Media.Brush TextBrush => TagColorBrushes.PillText;
}

/// <summary>
/// The Overview card's status-line state, as a VALUE rather than a rendered string. The word on the card
/// (<see cref="ServerSummaryItem.StatusDisplay"/>), the colour it is painted
/// (<see cref="ServerSummaryItem.StatusBrush"/>), the card's border
/// (<see cref="ServerSummaryItem.CardBorderBrush"/>), the "--" the Blocking and Deadlocks rows read on a dark server
/// (<see cref="ServerSummaryItem.IsOffline"/>) and the first line of its tooltip
/// (<see cref="ServerSummaryItem.StatusTooltip"/>) are all renderings OF THIS — the
/// (<c>IsOnline</c>, <c>HasCollectorErrors</c>) pair is read by <see cref="ServerCardStatusRules.Classify"/>
/// and nowhere else in Lite, so no two of them can land on different answers for the same server — including
/// the sidebar row's dot, which carried its own copy of this ladder until #2458 and could therefore disagree
/// with the card about a server both of them were showing. The Darling viewer's twin exists
/// because two review passes on #2429 each found a flag combination where two independent readings disagreed;
/// the word and the colour here already carried their own copy of the ladder, and the tooltip would have been
/// a third.
///
/// <para>Review on #2451 found the fifth: <c>CardBorderBrush</c> read <c>IsOffline</c> and
/// <c>HasCollectorErrors</c> raw, agreeing with the status word by coincidence rather than by construction.
/// It disagreed on one pair already — an unchecked card carrying a collector-error marker drew the amber
/// "collectors failing" border while its word read "Unknown". The Overview loader only sets that marker when
/// the connection check SUCCEEDED, so the pair is unreached in practice, which is exactly the argument for
/// making it unrepresentable rather than leaving it to a caller to keep avoiding.</para>
///
/// <para><b>The amber state is NOT the viewer's.</b> The viewer derives its status from collection freshness
/// and calls this member <c>Stale</c>; Lite's <c>IsOnline</c> comes from a live connection check and
/// <c>HasCollectorErrors</c> from <c>ErroringCollectors > 0</c> — collectors that are actually failing. Same
/// amber, same word "Warning", different cause. That is precisely why the tooltip has to say which one it is
/// rather than leaving the reader to infer it from a colour.</para>
/// </summary>
public enum ServerCardStatus
{
    /// <summary>The last connection check succeeded and no collector is erroring.</summary>
    Online,

    /// <summary>Connected, but one or more collectors have consecutive errors — the card's amber "Warning".
    /// Nothing to do with the metric rows, which is the whole reason it needs explaining.</summary>
    CollectorErrors,

    /// <summary>The last connection check failed — the card's red border and Offline word, with "--" on its Blocking and Deadlocks rows.</summary>
    Offline,

    /// <summary>The server has not been connection-checked yet (<c>IsOnline</c> is null): a card built before
    /// the first check completed, not a dead server. Its word is "Connecting": the collectors run before the first check
    /// finishes, so the card's rows are already green while this state lasts, and a verdict word would contradict them.</summary>
    Unknown,

    /// <summary>Data collection is turned off for this server (#9084). Lite sends it no background query, so it has no live
    /// connection answer, and the last one it had is not shown. Its word is "Disabled", the same word the server list uses for
    /// the setting.</summary>
    Disabled,
}

/// <summary>
/// The ladder itself, in ONE function, plus the two renderings every surface shares. #2451 collapsed the
/// Overview card's word, colour, border, greyed rows and tooltip onto <see cref="ServerCardStatus"/>; #2458 found
/// the sidebar row's dot (<c>ServerConnection.DotStatus</c>) deriving the same four words from its own copy of
/// the same flag pair, on a different type, on a different surface — so the sidebar and the card could say
/// different things about one server and nothing would notice. They now read this.
///
/// <para><b>The word is a CONNECTION word on both surfaces, and that is deliberate.</b> #2457 kept collection
/// freshness out of it — freshness bands its own row on the card, in its own vocabulary — because #2429 found
/// the Darling viewer rendering one amber word for a stale collection AND for a metric breach with nothing
/// telling them apart, which is the card @ehaar wrote in about in #2422. So nothing here takes a freshness
/// argument, and it must not grow one: a green dot means the last connection check succeeded and says nothing
/// about whether anything is being collected. <see cref="Headline"/> is where the reader is told that.</para>
/// </summary>
public static class ServerCardStatusRules
{
    /// <summary>The (<c>IsOnline</c>, <c>HasCollectorErrors</c>) pair, resolved. The only reader of that pair
    /// in Lite — which is an assertion in <c>LiteOverviewCardExplainsItselfTests</c> rather than a claim in
    /// prose, because the prose version came to overstate what was true and had to be caught by review on
    /// #2451.</summary>
    public static ServerCardStatus Classify(bool? isOnline, bool hasCollectorErrors, bool isEnabled = true) => !isEnabled
        ? ServerCardStatus.Disabled
        : isOnline switch
        {
            true when hasCollectorErrors => ServerCardStatus.CollectorErrors,
            true => ServerCardStatus.Online,
            false => ServerCardStatus.Offline,
            _ => ServerCardStatus.Unknown
        };

    /// <summary>The four words. They are also the DataTrigger values the sidebar keys its dot colour off in
    /// <c>Lite/MainWindow.xaml</c>, so a fifth word added here would silently fall through to the muted
    /// default dot rather than fail anything.</summary>
    public static string Word(this ServerCardStatus status) => status switch
    {
        ServerCardStatus.CollectorErrors => "Warning",
        ServerCardStatus.Online => "Online",
        ServerCardStatus.Offline => "Offline",
        ServerCardStatus.Disabled => ServerHealthClassifier.DisabledServerStatus,
        _ => "Connecting"
    };

    /// <summary>What the word means, in words — the first line of whichever tooltip renders it. Every arm names
    /// the connection check or the collectors explicitly, because the complaint in #2422 was precisely that a
    /// word and a colour left the reader guessing which axis they were about.</summary>
    public static string Headline(this ServerCardStatus status) => status switch
    {
        ServerCardStatus.CollectorErrors => "Warning: one or more collectors are failing on this server",
        ServerCardStatus.Online => "Online: the last connection check succeeded",
        ServerCardStatus.Offline => "Offline: the last connection check failed",
        ServerCardStatus.Disabled => "Disabled: data collection is off for this server, so Lite sends it no queries",
        _ => "Connecting: the first connection check has not finished yet",
    };
}

public class ServerSummaryItem
{
    public string DisplayName { get; set; } = "";

    /// <summary>What a screen reader announces for an Overview card item: the server's name, not the type name.</summary>
    public override string ToString() => DisplayName;

    public string ServerName { get; set; } = "";
    public int ServerId { get; set; }

    /// <summary>
    /// True when this card is <paramref name="server"/>'s card. The card was loaded under the server's storage
    /// server id (<see cref="RemoteCollectorService.GetServerId"/>), and that id is what identifies the server.
    /// The host name does not: several monitored databases on one Azure SQL Database server share one
    /// <see cref="ServerName"/> and differ only in database, so a name match picks the first of them for every card.
    /// </summary>
    internal bool IsCardFor(ServerConnection server) =>
        ServerId == RemoteCollectorService.GetServerId(server);

    /// <summary>The server in <paramref name="servers"/> this card belongs to, or null. What a double-click on the
    /// card opens.</summary>
    internal ServerConnection? FindServer(IEnumerable<ServerConnection> servers) =>
        servers.FirstOrDefault(IsCardFor);

    /// <summary>
    /// Sets the silenced bell on every card that belongs to <paramref name="server"/> and on no other. Returns true
    /// when at least one card actually changed, so a quiet poll does not rebind the Overview.
    /// </summary>
    internal static bool StampSilenced(IEnumerable<ServerSummaryItem> cards, ServerConnection server, bool silenced)
    {
        var changed = false;
        foreach (var card in cards)
        {
            if (card.IsCardFor(server) && card.IsSilenced != silenced)
            {
                card.IsSilenced = silenced;
                changed = true;
            }
        }

        return changed;
    }

    public bool? IsOnline { get; set; }

    /// <summary>While the connection check says this server is down, the sentence naming since when and the last connect error
    /// (#7590), from <see cref="ServerConnectionStatus.UnreachableReason"/>; null otherwise. The Offline card's tooltip quotes it.</summary>
    public string? UnreachableReason { get; set; }

    /// <summary>True when a whole-server alert silence is active for this server (#2031) — drives the card's
    /// muted-bell, mirroring the sidebar row. Stamped by the Overview loader and the silence-indicator
    /// refresh; the card rebinds on a real flip.</summary>
    public bool IsSilenced { get; set; }

    /// <summary>The server's tags as coloured pills, empty when it has none. Stamped by the Overview loader
    /// from the loaded tag list, so it survives a re-sort (which reuses these item instances).</summary>
    public System.Collections.Generic.IReadOnlyList<ServerTagPill> TagPills { get; set; } =
        System.Array.Empty<ServerTagPill>();
    /// <summary>True when the server is reachable but one or more collectors have consecutive errors.</summary>
    public bool HasCollectorErrors { get; set; }
    /// <summary>SQL Server scheduler ProcessUtilization from sys.dm_os_ring_buffers. NULL on Azure SQL DB.</summary>
    public double? CpuPercent { get; set; }
    /// <summary>Non-SQL-Server CPU on the host (computed as 100 - SystemIdle - ProcessUtilization). NULL on Azure SQL DB.</summary>
    public double? OtherProcessCpuPercent { get; set; }

    /// <summary>
    /// The <c>sample_time</c> of the CPU reading <see cref="CpuPercent"/> came from (#3282) — the monitored
    /// server's LOCAL wall clock, and the shared engine's persistence-gate observation identity on a row that
    /// has no <see cref="CpuSampleTimeUtc"/> (#3744). NOT display data. Distinct from
    /// <see cref="LastCollectionTime"/>, which is the newest collection of anything and is what the
    /// freshness band is computed from.
    /// </summary>
    public DateTime? CpuSampleTime { get; set; }

    /// <summary>
    /// The same sample's instant in UTC — the row's <c>sample_time_utc</c> twin (Lite v63, #3730), null on a
    /// row written before that rung. Where present it is the gate's observation identity in place of
    /// <see cref="CpuSampleTime"/> (#3744); <c>MainWindow.AlertEngine</c> folds the pair as <c>twin ?? local</c>
    /// when it builds the snapshot, the same rule Darling's <c>ReadLatestCpuAsync</c> applies, so both SKUs hand
    /// the shared gate the same identity for the same row. Two properties rather than one pre-folded value so
    /// this summary never holds a timestamp without saying which clock it is in.
    /// </summary>
    public DateTime? CpuSampleTimeUtc { get; set; }

    /// <summary>The store's <c>collection_time</c> for the CPU row <see cref="CpuPercent"/> came from (#3541
    /// A10) — the stamp get_server_summary publishes as <c>cpu_captured_at</c>. UTC, comparable with every other
    /// captured_at; <see cref="CpuSampleTime"/> is the monitored server's local clock and the gate's identity.</summary>
    public DateTime? CpuCollectionTime { get; set; }

    /// <summary>True when the newest CPU reading is older than the freshness bound (#7196, see
    /// <c>LocalDataService.CpuFreshnessBound</c>). Only the SHOWN figures honour it: <see cref="CpuPercent"/>,
    /// <see cref="TotalCpuPercent"/> and the sample stamps keep the raw reading because the alert gate is fed from
    /// them.</summary>
    public bool CpuIsStale { get; set; }

    /// <summary>The SQL Server CPU figure get_server_summary publishes: null when the reading is stale (#7196).</summary>
    public double? ShownCpuPercent => CpuIsStale ? null : CpuPercent;

    /// <summary>The instant of the CPU reading get_server_summary publishes: null with the figure when it is stale (#7196).</summary>
    public DateTime? ShownCpuCollectionTime => CpuIsStale ? null : CpuCollectionTime;

    /// <summary>The CPU value the card colour and the CPU sort use: <see cref="CpuPercentForAlert"/>, or null when
    /// the reading is stale (#7196). The alert engine reads the raw properties, not this.</summary>
    public double? ShownCpuPercentForAlert => CpuIsStale ? null : CpuPercentForAlert;

    /// <summary>The store's <c>collection_time</c> for the memory row <see cref="MemoryMb"/> came from (#3541
    /// A10) — get_server_summary's <c>memory_captured_at</c>.</summary>
    public DateTime? MemoryCollectionTime { get; set; }
    /// <summary>Total non-idle CPU on the host = sql_server + other_process. Tracks closer to OS user+system counters.
    /// Null when other-process CPU is unknown (SQL Server on Linux before 2025 CU1, #7682): a missing figure is not
    /// zero, so the total is not known either, and <see cref="CpuPercentForAlert"/> falls back to the SQL figure.</summary>
    public double? TotalCpuPercent =>
        CpuPercent.HasValue && OtherProcessCpuPercent.HasValue ? CpuPercent.Value + OtherProcessCpuPercent.Value : null;
    /// <summary>The CPU value the alert evaluator and headline display use. Driven by App.AlertCpuMode.</summary>
    public double? CpuPercentForAlert =>
        App.AlertCpuMode == CpuAlertMode.Total ? (TotalCpuPercent ?? CpuPercent) : CpuPercent;
    public double? MemoryMb { get; set; }
    public int BlockingCount { get; set; }
    public int DeadlockCount { get; set; }
    public DateTime? LastCollectionTime { get; set; }

    /// <summary>
    /// Headline CPU display. Shows total non-idle CPU prominently with the SQL-only number alongside,
    /// e.g. "64% (SQL 60%)". Falls back to a single number when only one value is available.
    /// </summary>
    public string CpuDisplay
    {
        get
        {
            if (ShowsNoLiveFigures || CpuIsStale || !CpuPercent.HasValue) return "--";
            return CpuFigure;
        }
    }

    /// <summary>The CPU reading in the headline's words, with no gate on it: "64% (SQL 60%)", or "SQL CPU 60%" when the host
    /// total is unknown (#7682: SQL Server on Linux before 2025 CU1 cannot report host CPU, so the figure is the SQL Server's own
    /// and says so). <see cref="CpuDisplay"/> shows it only for a reading the card can stand behind; <see cref="StatusReason"/>
    /// quotes it for an offline card too, because the reason is the card's own account of the numbers it holds and the tooltip
    /// decides whether to show them (#8465).</summary>
    private string CpuFigure =>
        !OtherProcessCpuPercent.HasValue ? $"SQL CPU {CpuPercent:F0}%" : $"{TotalCpuPercent:F0}% (SQL {CpuPercent:F0}%)";
    /// <summary>#8162: the CPU row's detail column, the host's other-process share ("Other: 5%"). Empty when the CPU figure is not shown
    /// (stale, or never measured) or the server cannot report the other-process figure (#7682). #8465: an offline card's row says
    /// when the server was last collected instead (<see cref="StaleDetail"/>), the Darling card's rule.</summary>
    public string CpuDetail =>
        ShowsNoLiveFigures ? StaleDetail
        : CpuIsStale || !CpuPercent.HasValue || !OtherProcessCpuPercent.HasValue ? "" : $"Other: {OtherProcessCpuPercent:F0}%";

    /* #8465: an offline card shows no measurement at all. Its memory figure is from before the server went dark, and a calm
       "32.0 GB" under a red Offline reads as live health, so Memory reads "--" as CPU, Blocking and Deadlocks do: the Darling
       card's rule. The figure stays on the item, because the alert engine reads it. */
    public string MemoryDisplay => MemoryMb.HasValue && !ShowsNoLiveFigures ? $"{MemoryMb / 1024.0:F1} GB" : "--";

    /// <summary>#8465: the detail an offline card's CPU row carries in place of a reading, in the Darling card's words: when the
    /// server was last collected ("last collected 3d ago", <see cref="MinutesAgoText"/>), or "no recent collection" when nothing
    /// was. A server whose newest collection is past the offline mark has no current value, only the last one collected.</summary>
    public string StaleDetail =>
        LastCollectionTime.HasValue
            ? "last collected " + MinutesAgoText.Format(Math.Max(0, (int)(DateTime.UtcNow - LastCollectionTime.Value).TotalMinutes))
            : "no recent collection";
    /* #8304: an offline card has no hour counts to show. Its stored counts are from before the server went dark, and a green
       "0" under a red Offline reads as a healthy server, so Blocking and Deadlocks read "--" in the card's unknown grey, as
       CPU does for a reading it cannot show. The counts themselves stay on the item: the alert engine reads them. */
    public string BlockingDisplay => ShowsNoLiveFigures ? "--" : BlockingCount > 0 ? BlockingCount.ToString() : "0";
    public string DeadlockDisplay => ShowsNoLiveFigures ? "--" : DeadlockCount > 0 ? DeadlockCount.ToString() : "0";

    /// <summary>
    /// How old the newest collection_log row for this server is, banded by the SHARED
    /// <see cref="ServerHealthClassifier.ClassifyFreshness"/> — the same Fresh / Stale / Offline /
    /// NeverCollected ladder the Darling viewer bands, off the same <see cref="ServerHealthThresholds"/>
    /// numbers, so the two SKUs cannot drift on when a collection has gone quiet (#2452).
    ///
    /// <para>NULL means nobody classified it. <see cref="ApplyCollectionFreshness"/> always produces a band
    /// and every ServerSummaryItem the app builds goes through it, so null is unreachable in the shipped
    /// app; a hand-built item can still produce one, which is why it is a named "not classified" rather
    /// than a fall-through onto a band that would be a guess. It renders as the card's existing unknown
    /// grey with no band word — exactly what this row rendered before it had a band.</para>
    /// </summary>
    public ServerFreshness? CollectionFreshness { get; set; }

    /// <summary>
    /// Stamp <see cref="CollectionFreshness"/> from this card's own <see cref="LastCollectionTime"/>. Pure
    /// over (last collection, registration, now): the instants are UTC (the DuckDB store is naive UTC and
    /// <paramref name="nowUtc"/> is <see cref="DateTime.UtcNow"/>), so the subtraction inside the classifier
    /// is a true elapsed time regardless of Kind. Stamped rather than computed on read so the band cannot
    /// change between the row's brush binding and the tooltip that explains it.
    ///
    /// <para>#3967: the newest-collection read has no window, but the archive's retention bounds what it can
    /// see (<see cref="RetentionService.OldestRetainedInstant"/>), so a server whose whole history has aged out
    /// comes back null. Added before that instant, it bands Offline; added after it, or with no registration,
    /// it keeps the ladder's never-collected reading. The same rule the Darling viewer and fleet card apply.</para>
    /// </summary>
    public void ApplyCollectionFreshness(DateTime nowUtc, DateTime? registeredAtUtc, bool attempted = false)
    {
        var oldestRetained = RetentionService.OldestRetainedInstant(nowUtc);
        CollectionFreshness = ServerHealthClassifier.ClassifyFreshness(LastCollectionTime, registeredAtUtc, oldestRetained, nowUtc, attempted);
        HistoryAgedOut = registeredAtUtc is { } registered && registered < oldestRetained;
    }

    /// <summary>#3967, #8464: the server was added before the archive's oldest retained instant, so with no collection to show it
    /// collected before everything the archive keeps. Words the empty Last Collect; the band is a separate question.</summary>
    public bool HistoryAgedOut { get; private set; }

    /// <summary>
    /// The clock of the server this card is for, stamped by the overview refresh: the server's own collected clock,
    /// else its open tab's, else the machine's (<see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/>),
    /// the chain Alert History and Job History use. <see cref="LastCollectionDisplay"/> converts on it in Server
    /// mode, so the card reads the same wall clock as that server's alert and job rows. Null on a hand-built item,
    /// which then takes the machine's clock (#8645), never the active server tab's.
    /// </summary>
    public ServerClock? Clock { get; set; }

    /// <summary>
    /// The Last Collect time as the card words it: <paramref name="lastCollectionUtc"/> (naive UTC) in the selected
    /// "Show timestamps in" mode on <paramref name="clock"/> (the same zone choice as the Alert History and Job History
    /// rows), as "HH:mm:ss" when that wall time falls on today's date in the same zone, and with its date
    /// ("yyyy-MM-dd HH:mm:ss") otherwise, so a collection from nine days ago does not read as one from this morning. In Server
    /// Time each card is on its own server's clock, so the text ends with that clock's offset, "12:30:15 (UTC-08:00)"
    /// (<see cref="ServerTimeHelper.WithServerZoneLabel"/>).
    /// </summary>
    internal static string FormatLastCollect(DateTime lastCollectionUtc, TimeDisplayMode mode, ServerClock? clock, DateTime nowUtc)
    {
        var onClock = clock ?? ServerTimeHelper.ClockForServer(null, null); /* #8645: never the last-opened server tab's clock */
        var zone = ServerTimeHelper.DisplayZoneFor(mode, onClock);
        var isToday = DisplayZone.ToDisplay(lastCollectionUtc, zone).Date == DisplayZone.ToDisplay(nowUtc, zone).Date;
        var text = ServerTimeHelper.FormatInstant(lastCollectionUtc, zone, isToday ? "HH:mm:ss" : "yyyy-MM-dd HH:mm:ss");
        return ServerTimeHelper.WithServerZoneLabel(text, mode, onClock, lastCollectionUtc);
    }

    /// <summary>
    /// The Last Collect row. Names its band in words when the collection is not current, because a colour
    /// alone is what this row already had against it: it was a bare "HH:mm:ss" in the plain foreground
    /// brush, so a timestamp from four hours ago looked exactly like one from four seconds ago and nothing
    /// on the card asked anyone to read it (#2452).
    /// </summary>
    public string LastCollectionDisplay
    {
        get
        {
            /* #3967, #8464: with nothing to show, "None retained" only for a server added before the archive's oldest retained
               instant: it collected before everything the archive keeps. Every other such card reads "Never", whatever its band. */
            if (!LastCollectionTime.HasValue)
                return HistoryAgedOut && CardStatus != ServerCardStatus.Disabled ? "None retained (stopped)" : "Never";

            var stamp = ZoneLabelText.KeepWhole(FormatLastCollect(LastCollectionTime.Value, ServerTimeHelper.CurrentDisplayMode, Clock, DateTime.UtcNow));
            /* #9094: a Disabled card shows the stored time bare. Collection is off on purpose, so no stale or stopped word. */
            if (CardStatus == ServerCardStatus.Disabled)
                return stamp;

            return CollectionFreshness switch
            {
                ServerFreshness.Stale => $"{stamp} (stale)",
                ServerFreshness.Offline => $"{stamp} (stopped)",
                _ => stamp,
            };
        }
    }

    /// <summary>
    /// The Last Collect row's band brush — the row's own palette, alongside CPU / Blocking / Deadlocks,
    /// rather than the neutral foreground it used to be painted in. NeverCollected is amber, never red: a
    /// server that has not been collected yet is queued, not dead, and red there sent a 24-server field
    /// report chasing a phantom scheduler bug on the viewer side (see
    /// <see cref="ServerFreshness.NeverCollected"/>). An unclassified band gets the card's unknown grey.
    /// </summary>
    public SolidColorBrush LastCollectionBrush => MakeBrush(CardStatus == ServerCardStatus.Disabled ? "#888888" : CollectionFreshness switch
    {
        ServerFreshness.Fresh => "#81C784",
        ServerFreshness.Stale => "#FFB74D",
        ServerFreshness.Offline => "#E57373",
        ServerFreshness.NeverCollected => "#FFB74D",
        _ => "#888888",
    });

    /// <summary>
    /// What the Last Collect row's band MEANS, for the tooltip that row carries.
    ///
    /// <para>The second sentence is the point of the wording rather than padding. #2429 found the Darling
    /// viewer says the same word — "Warning" — for a stale collection and for a metric breach, with nothing
    /// on the card telling them apart; that was the card @ehaar wrote in about (#2422). So Lite says which
    /// axis it is about, in words, on the row the band is on. It is deliberately NOT folded into the status
    /// word: see the note on <see cref="CardStatus"/>.</para>
    ///
    /// <para>The thresholds are read from <see cref="ServerHealthThresholds"/> rather than typed, so the
    /// sentence cannot come to disagree with the band it is explaining.</para>
    /// </summary>
    public string? CollectionFreshnessTooltip => CardStatus == ServerCardStatus.Disabled
        ? "Data collection is off for this server, so Last Collect is the last collection before it was turned off, if there was one."
        : CollectionFreshness switch
    {
        ServerFreshness.Fresh =>
            $"Collection is current: something landed within the last {Minutes(ServerHealthThresholds.StaleThreshold)}.",
        ServerFreshness.Stale =>
            $"Collection is stale: nothing has landed for over {Minutes(ServerHealthThresholds.StaleThreshold)}.\n" +
            "This is about collection stopping, not about the server's metrics: the connection check can " +
            "still be passing and no collector reporting an error.",
        ServerFreshness.Offline =>
            $"Collection has stopped: nothing has landed for over {Minutes(ServerHealthThresholds.OfflineThreshold)}.\n" +
            "This is about collection stopping, not about the server's metrics: the connection check can " +
            "still be passing and no collector reporting an error.",
        ServerFreshness.NeverCollected =>
            "No collection has ever landed for this server.\n" +
            "This is about collection, not about the server's metrics.",
        _ => null,
    };

    /// <summary>Renders a threshold as "2 minutes" / "15 minutes" so the tooltip quotes the shared numbers
    /// instead of restating them.</summary>
    private static string Minutes(TimeSpan span) =>
        $"{span.TotalMinutes:0.#} minute{(Math.Abs(span.TotalMinutes - 1) < 0.001 ? "" : "s")}";

    /* Connection status. The (IsOnline, HasCollectorErrors) pair is resolved by ServerCardStatusRules.Classify
       and nowhere else in Lite — the sidebar row's dot carried its own copy until #2458 — and the word, the
       colour and the tooltip's first line all render the result. See ServerCardStatus.

       Collection freshness is deliberately NOT one of the states here, and that is option 2 in #2452 being
       turned down. This word is a CONNECTION word: IsOnline comes from ServerManager.GetConnectionStatus, a
       live check that succeeds whether or not anything is being collected, and CollectorErrors already means
       one specific thing. Folding freshness in would make one amber word mean two unrelated failures, which
       is the conflation #2429 spent four review rounds untangling on the viewer and the reason #2422 was
       written. Freshness is a third axis: it bands its own row, and the tooltip names it there. */
    public ServerCardStatus CardStatus => ServerCardStatusRules.Classify(IsOnline, HasCollectorErrors, IsEnabled);

    /// <summary>False when data collection is turned off for this server (#9084). Lite runs no connection check on it, so the
    /// card says "Disabled" rather than the last live answer.</summary>
    public bool IsEnabled { get; set; } = true;

    public string StatusDisplay => CardStatus.Word();
    public SolidColorBrush StatusBrush => MakeBrush(CardStatus switch
    {
        ServerCardStatus.CollectorErrors => "#FFD54F",  // amber — connected but collectors failing
        ServerCardStatus.Online => "#81C784",
        ServerCardStatus.Offline => "#E57373",
        _ => "#888888"
    });
    public bool IsOffline => CardStatus == ServerCardStatus.Offline;

    /// <summary>#9094: true when nothing on the card is a current reading, so the measurement rows read "--" with the unknown grey
    /// dot. An Offline server's figures are from before it went dark; a Disabled server (#9084) is not queried at all, so its
    /// figures are from before collection was turned off, and a calm "0" with a green dot under the word Disabled read as live
    /// health. Read off <see cref="CardStatus"/>, the one discriminant every rendering uses, never off the raw flags.</summary>
    public bool ShowsNoLiveFigures => CardStatus is ServerCardStatus.Offline or ServerCardStatus.Disabled;

    /* ── Per-row concern gates ───────────────────────────────────────────────────────────────────────
       Each metric row's "this is not green" test, evaluated ONCE. The row's own brush reads it and so does
       StatusReason, which is what makes the tooltip incapable of naming a metric whose row is green — or of
       staying silent about one that is not. A tooltip built from an independent severity calculation would
       lose exactly that property, and the one place it would disagree is a card the reader is staring at.

       Note the gates follow the ROW, not the card border: the CPU row goes amber at 50 while the border only
       escalates at 80. The reason names rows, so it uses the row's threshold. */
    private bool CpuIsElevated => ShownCpuPercentForAlert >= 50;
    private bool CpuIsCritical => ShownCpuPercentForAlert >= 80;
    private bool BlockingIsElevated => BlockingCount > 0;
    private bool DeadlocksAreElevated => DeadlockCount > 0;

    /// <summary>The Last Collect row's gate — stale, stopped, or never started (#2452). Public because the
    /// card border reads it too; the other three are private only because nothing outside needed them. Like
    /// them it is the row's OWN "not green" test, so the border, the row brush and the tooltip cannot come
    /// to disagree about whether this card's collection is in trouble.</summary>
    public bool CollectionIsNotFresh =>
        CardStatus != ServerCardStatus.Disabled && /* #9094: collection is off on purpose, so "not fresh" is no fault to flag */
        CollectionFreshness is ServerFreshness.Stale or ServerFreshness.Offline or ServerFreshness.NeverCollected;

    /* Color coding. A CPU row with no shown figure (stale, #7196, or never measured) is the card's unknown grey, the one
       StatusBrush's fallback uses, never the Healthy green (#3635): Darling bands the same case Unknown. #8465: an offline card's
       CPU row reads "--" too, and takes the same grey whatever its last reading was, as Blocking and Deadlocks do. The reading
       stays inside CpuFreshnessBound for at least fifteen minutes after a server goes dark, so without this arm the "--" and its
       dot were painted in the colour of a figure the card no longer shows. */
    public SolidColorBrush CpuBrush => ShowsNoLiveFigures ? MakeBrush("#888888") : MakeBrush(CpuIsCritical ? "#E57373" : CpuIsElevated ? "#FFB74D" : ShownCpuPercentForAlert is null ? "#888888" : "#81C784");
    /* #8304: on a dark server the Blocking and Deadlocks rows read "--", so their dots take the same unknown grey as a CPU row
       with no shown figure; the gates below are read only for a reachable server, by the brush and the reason alike. */
    public SolidColorBrush BlockingBrush => ShowsNoLiveFigures ? MakeBrush("#888888") : MakeBrush(BlockingIsElevated ? "#FFB74D" : "#81C784");
    public SolidColorBrush DeadlockBrush => ShowsNoLiveFigures ? MakeBrush("#888888") : MakeBrush(DeadlocksAreElevated ? "#E57373" : "#81C784");
    /* The border ranks the same states the status word names, so it reads the SAME discriminant rather than
       the flags behind it — see ServerCardStatus for the pair the raw reads disagreed on. The precedence is
       unchanged: a dark server first, then the metric rows worst-first, then failing collectors. */
    public SolidColorBrush CardBorderBrush
    {
        get
        {
            /* #9094: nothing on a Disabled card is current, so no band applies: not the metric bands (they read figures the card shows
               as "--") and not the amber collection-silence arm (collection is off on purpose). */
            var band =
        CardStatus == ServerCardStatus.Disabled ? null :
        CardStatus == ServerCardStatus.Offline ? "#E57373" :
        DeadlocksAreElevated ? "#E57373" :
        BlockingIsElevated ? "#FFB74D" :
        CpuIsCritical ? "#FFB74D" :
        CardStatus == ServerCardStatus.CollectorErrors ? "#FFD54F" :   // amber border when collectors are failing
        /* Collector errors and collector SILENCE are the same class of fault — the monitoring of this server
           is not working — so they get the same amber, on their own arm rather than folded into the one
           above. Two named causes reading one colour is the honest shape here, and it keeps #2451's pin on
           the CollectorErrors arm reading the discriminant it was written to pin.

           Silence is the harder of the two to notice, which is the whole of #2452: nothing on this card
           moved when a server went quiet. It stays amber even for a STOPPED collection, because the red
           border belongs to a dark server and a red border under a green "Online" word would be the loudest
           contradiction on the card; the row underneath carries the severity in its own colour and its own
           word. */
        CollectionIsNotFresh ? "#FFD54F" :
        null;

            /* #8221: a healthy card (and one with no verdict yet) gets the current theme's quiet card border, not a colour. The old
               fixed #2a2d35 was a Dark hex shown in every theme: near-black on Light and Cool Breeze. Colour stays for the bands above. */
            return band is null ? ThemeNeutralBorderBrush() : MakeBrush(band);
        }
    }

    /// <summary>The current theme's card border (the CardBorderBrush resource), as a frozen copy. The Dark value when there is no
    /// running application to ask, as in a unit test.</summary>
    private static SolidColorBrush ThemeNeutralBorderBrush()
    {
        if (System.Windows.Application.Current?.TryFindResource("CardBorderBrush") is SolidColorBrush themed)
        {
            var copy = new SolidColorBrush(themed.Color);
            copy.Freeze();
            return copy;
        }

        return MakeBrush("#3A3D45");
    }

    /* ── The card explains itself (#2437 / #2422) ────────────────────────────────────────────────────
       Reported against the Darling viewer and fixed there in #2429; Lite's card had the identical bare
       status binding. A reader saw a word and a colour and had to scan the metric rows guessing which one
       the card meant — once per card, on every card.

       Lite's version has one more thing to say than the viewer's, because Lite's status word is a CONNECTION
       word, not a health band: a card with 96% CPU and two deadlocks still says "Online" in green while its
       border is red, and a card saying "Warning" in amber is reporting failing COLLECTORS and nothing about
       the metrics at all. Fusing the two into one clause would reproduce the ambiguity in prose, so the
       tooltip keeps them on separate lines: what the status word means, then what the rows say. */

    /// <summary>What the status word means, in words — the tooltip's first line. Renders
    /// <see cref="CardStatus"/>, the same discriminant <see cref="StatusDisplay"/> renders, so a tooltip that
    /// hangs off a word can never contradict it — and since #2458 it is the SAME sentence the sidebar dot
    /// shows for that state, so a reader moving between the two surfaces meets one vocabulary.</summary>
    private string StatusHeadline => CardStatus.Headline();

    /// <summary>
    /// The metric rows that are not green, in the card's OWN display strings — "CPU 96% (SQL 90%), Deadlocks 2".
    /// Assembled from the displays rather than from the underlying numbers so the sentence and the rows cannot
    /// render differently, and gated on the same predicates the row brushes use so it cannot name a different
    /// set of rows than the ones that are coloured. Empty when every row is green.
    ///
    /// <para>Memory is absent deliberately: the Memory row carries no severity brush on this card, so there is
    /// no band to report. Inventing a threshold here would be the one thing this property exists to prevent —
    /// a tooltip asserting something the rows underneath it do not.</para>
    ///
    /// <para>Last Collect joined the list when it gained a band (#2452), and it goes FIRST. It is the row
    /// that says whether the other four can be believed at all: a card whose collection stopped four hours
    /// ago is showing four-hour-old CPU, and reading "CPU 4%" before learning that is the wrong order to
    /// meet the two facts in. It quotes <see cref="LastCollectionDisplay"/> verbatim, like every other part
    /// here, so the clause and the row cannot render different things — and because that display already
    /// carries the band word, the clause says which axis it is about without borrowing a metric's
    /// vocabulary.</para>
    /// </summary>
    public string StatusReason
    {
        get
        {
            var parts = new List<string>();

            if (CollectionIsNotFresh)
            {
                parts.Add("Last collect " + LastCollectionDisplay);
            }

            if (CpuIsElevated)
            {
                /* #7682: "SQL CPU 12%" already names the metric, so it takes no second "CPU" in front. #8465: the figure itself,
                   not CpuDisplay, which reads "--" on an offline card: the reason keeps the pre-blackout number and the tooltip
                   leaves it out. */
                parts.Add(CpuFigure.StartsWith("SQL CPU", StringComparison.Ordinal) ? CpuFigure : "CPU " + CpuFigure);
            }

            /* #8304: a dark server's Blocking and Deadlocks rows read "--", so the reason names neither; it quotes the rows as they read. */
            if (!ShowsNoLiveFigures)
            {
                if (BlockingIsElevated)
                {
                    parts.Add("Blocking " + BlockingDisplay);
                }

                if (DeadlocksAreElevated)
                {
                    parts.Add("Deadlocks " + DeadlockDisplay);
                }
            }

            return string.Join(", ", parts);
        }
    }

    /// <summary>
    /// The Overview card's status tooltip (#2437, answering #2422 on Lite's surface): what the status word
    /// means, what the metric rows say, and what to do next.
    ///
    /// <para>The metric line is omitted on an Offline card. Its Blocking and Deadlocks rows read "--" (#8304)
    /// precisely because the numbers behind them are the last ones collected before the server went dark, so
    /// demanding attention for them would contradict the card while the reader is looking at it.</para>
    /// </summary>
    public string StatusTooltip
    {
        get
        {
            var lines = new List<string> { StatusHeadline };

            if (CardStatus == ServerCardStatus.Offline && UnreachableReason is { Length: > 0 } unreachable)
            {
                lines.Add(unreachable);
            }

            if (CardStatus is not (ServerCardStatus.Offline or ServerCardStatus.Disabled))
            {
                var reason = StatusReason;
                lines.Add(reason.Length > 0
                    ? "Needs attention: " + reason
                    : "Every metric on this card is inside its threshold");
            }

            lines.Add(CardTooltipAction);

            return string.Join("\n", lines);
        }
    }

    /// <summary>The line every card tooltip ends on — the gesture the card actually supports.
    /// <c>OverviewCard_MouseLeftButtonDown</c> acts only on <c>ClickCount == 2</c>, so naming a single click
    /// would be naming a no-op. The viewer's card tooltip ends on this same sentence, so a reader moving
    /// between the two apps is told the same thing in the same words.</summary>
    private const string CardTooltipAction = "Double-click the card to open this server's tab";

    /* #8221: the band colours are the Dark theme's pale tones, which are 1.4:1 to 2.5:1 on a Light or Cool Breeze card ("Online" and the
       CPU value read pale green on white). On those themes each band takes the theme's own status colour (4.5:1 or better on the card,
       #3609), so a card follows the theme it is drawn in. The cards are bound again on a theme change (MainWindow). */
    private static SolidColorBrush MakeBrush(string hex)
    {
        if (ThemedBandBrush.ForLightTheme(hex) is { } themedBrush)
        {
            return themedBrush;
        }

        var color = (Color)ColorConverter.ConvertFromString(hex);
        var brush = new SolidColorBrush(color);
        brush.Freeze();
        return brush;
    }
    public bool HasAlerts => BlockingCount > 0 || DeadlockCount > 0;
}
