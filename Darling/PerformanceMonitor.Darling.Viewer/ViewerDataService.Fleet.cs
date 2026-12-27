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
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Media;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The fleet-wide roll-up. Every server shares one store, so one cross-server aggregate totals the fleet.
/// <para>Blocking per server takes the XE count when it has any XE row this window, else the DMV count
/// (<c>ServerSummaryBlockingSql</c>), so the total matches the card counts.</para>
/// <para>Health bands, failures and worst-N (<see cref="FleetRollup.Build"/>) reduce in C# over the Overview's
/// <see cref="ServerSummaryItem"/> list (#1426). Pass the cards' one-hour window.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// The gaps in one server's SQL Server Agent alert setup (#6874) for its Overview card, read from the newest capture inside
    /// <see cref="DarlingAgentAlertReader.FreshCaptureWindow"/> through the reader and <see cref="AgentAlertStatus.Evaluate"/> the Agent Alerts
    /// tab and web fleet card use. A lagging feed shows no gaps, because Collection Stopped owns it.
    /// </summary>
    public async Task<IReadOnlyList<AgentAlertGap>> GetAgentAlertGapsAsync(int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var read = await DarlingAgentAlertReader.ReadAsync(
            _dataSource, serverId, nowUtc - DarlingAgentAlertReader.FreshCaptureWindow, nowUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        if (!read.HasCapture)
        {
            return Array.Empty<AgentAlertGap>();
        }

        /* #11361: the gaps the Severe Error alert covers are not gaps, by the one resolver every surface uses. */
        var covered = await SevereErrorCoverage.IsCoveredAsync(
            _dataSource, serverId, nowUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return AgentAlertStatus.Evaluate(read.Alerts, covered).Gaps;
    }

    /// <summary>
    /// #11968: <see cref="GetAgentAlertGapsAsync"/> for every id in <paramref name="serverIds"/> from one capture read and one coverage read over every server,
    /// each answer the per-server one. A server with no capture inside the window has no gaps and makes no claim.
    /// </summary>
    internal async Task<Dictionary<int, IReadOnlyList<AgentAlertGap>>> GetAgentAlertGapsFleetAsync(
        IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var reads = await DarlingAgentAlertReader.ReadFleetAsync(
            _dataSource, serverIds, nowUtc - DarlingAgentAlertReader.FreshCaptureWindow, nowUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        var gaps = serverIds.Distinct().ToDictionary(id => id, _ => (IReadOnlyList<AgentAlertGap>)Array.Empty<AgentAlertGap>());
        if (reads.Count == 0)
        {
            return gaps;
        }

        /* #11361: the one resolver every surface uses, asked once for every server. It judges each server by its own registry row and the mute rules, as
           the per-server ask does, so a server's answer does not depend on the others asked. */
        var covered = await SevereErrorCoverage.ReadCoveredServerIdsAsync(
            _dataSource, nowUtc, null, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        foreach (var (serverId, read) in reads.Where(r => r.Value.HasCapture))
        {
            gaps[serverId] = AgentAlertStatus.Evaluate(read.Alerts, covered.Contains(serverId)).Gaps;
        }

        return gaps;
    }

    /// <summary>
    /// The overdue full backups, log backups and CHECKDBs of one server for the fleet card's chip (#6873): the value ("3 overdue") and the
    /// facts in words, both null when nothing is overdue. The judgment is <see cref="DatabaseProtectionBands.OverdueFacts"/>, shared with the
    /// alerts, the web card and <c>get_database_protection</c>, over the newest capture inside <see cref="DatabaseProtectionBands.CaptureFreshness"/>.
    /// A store older than V223 has no table, which gives no chip.
    /// </summary>
    internal async Task<(string? Value, string? Detail, int Count)> GetDatabaseProtectionChipAsync(
        int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        try
        {
            var read = await DarlingDatabaseProtectionReader.ReadAsync(
                _dataSource, serverId, nowUtc - DatabaseProtectionBands.CaptureFreshness, nowUtc, cancellationToken: cancellationToken);
            if (read.NewestCapture is null)
            {
                return (null, null, 0);
            }

            /* #7611: each database against its own ages, as the alerts and the tool judge it. */
            var resolver = await DatabaseProtectionThresholdSettings.ReadAsync(
                _dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
            return ProtectionChipOf(read.Databases, read.NewestCapture.Value, resolver);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return (null, null, 0);
        }
    }

    /// <summary>The chip one server's capture gives under its resolver: the one judgment both the per-server read and the fleet read (#11968) end in.</summary>
    internal static (string? Value, string? Detail, int Count) ProtectionChipOf(
        IReadOnlyList<DatabaseProtectionFact> databases, DateTime newestCapture, DatabaseProtectionThresholdResolver resolver)
    {
        var overdue = DatabaseProtectionBands.OverdueFacts(databases, DateTime.SpecifyKind(newestCapture, DateTimeKind.Utc), resolver.ForDatabase);
        return overdue.Count == 0
            ? (null, null, 0)
            : (DatabaseProtectionBands.ChipValue(overdue), DatabaseProtectionBands.ChipDetail(overdue), overdue.Count);
    }

    /// <summary>
    /// Cross-server fleet totals. Blocking applies the XE-preferred, DMV-fallback rule per server before summing.
    /// <c>total_deadlocks</c> is the SQL Server graph count plus PostgreSQL positive counter differences (#3539): never
    /// <c>SUM(deadlocks)</c>, a lifetime counter. $1 start, $2 end, $3 <see cref="EventWindowFloor"/> of $1 (naive UTC).
    /// <para>The PostgreSQL arm <c>LAG</c>s only pairs whose counter moved (#5526, <c>DarlingFleetReader.FleetPgDeadlockSql</c>).</para>
    /// <para>$3 bounds the event-table scans on the partition column (#3895). The PostgreSQL arm needs no floor.</para>
    /// </summary>
    /* #5644 W1: the blocking total sums WAITS (BlockingWaits.WaitsCteSql), not report rows, as the service's fleet
       tile does, so the viewer and the web UI show the same number. */
    public static readonly string FleetTotalsSql = @"
WITH " + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "xe_waits",
        @"SELECT server_id, blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM v_blocked_process_reports
    WHERE event_time > $1
    AND   event_time <= $2
    AND   collection_time >= $3", new[] { "server_id" }) + "," + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "dmv_waits",
        @"SELECT server_id, blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM v_dmv_blocking_snapshots
    WHERE event_time > $1
    AND   event_time <= $2
    AND   collection_time >= $3", new[] { "server_id" }) + @"
SELECT
    (
        SELECT COALESCE(SUM(CASE WHEN per_server.xe_count > 0 THEN per_server.xe_count ELSE per_server.dmv_count END), 0)
        FROM
        (
            SELECT
                COALESCE(xe.server_id, dmv.server_id) AS server_id,
                COALESCE(xe.cnt, 0) AS xe_count,
                COALESCE(dmv.cnt, 0) AS dmv_count
            FROM
            (
                SELECT server_id, COUNT(*) AS cnt
                FROM xe_waits
                GROUP BY server_id
            ) AS xe
            FULL OUTER JOIN
            (
                SELECT server_id, COUNT(*) AS cnt
                FROM dmv_waits
                GROUP BY server_id
            ) AS dmv ON xe.server_id = dmv.server_id
        ) AS per_server
    )
    /* #7654: a PostgreSQL target adds the captures that saw blocking, the count its Fleet card shows (the service's fleet total adds
       the same). A server with no capture in the window adds nothing. collection_log is windowed on collection_time alone, like the
       pg_database_stats arm below. A SQL Server has no pg_blocking row, so it adds 0 here. */
    +
    (
        SELECT COUNT(*)
        FROM collection_log AS l
        WHERE " + DarlingPgBlockingReader.PgBlockingCaptureFilter + @"
        AND   l.rows_collected > 0
        AND   l.collection_time > $1
        AND   l.collection_time <= $2
    ) AS total_blocking_events,
    (
        SELECT COUNT(*)
        FROM v_deadlocks
        WHERE deadlock_time > $1
        AND   deadlock_time <= $2
        AND   collection_time >= $3
    )
    +
    (
        SELECT COALESCE(SUM(per_server.cnt), 0)
        FROM
        (
            SELECT
                server_id,
                array_agg(database_name) FILTER (WHERE database_name IS NOT NULL) AS ordered_names,
                coalesce(bool_or(database_name IS NULL), false) AS ordered_null_name
            FROM
            (
                SELECT
                    server_id,
                    database_name
                FROM pg_database_stats
                WHERE collection_time >= $1
                AND   collection_time <= $2
                GROUP BY server_id, database_name
                HAVING min(deadlocks) <> max(deadlocks)
            ) AS moved
            GROUP BY server_id
        ) AS s
        CROSS JOIN LATERAL
        (
            SELECT COALESCE(SUM(GREATEST(sampled.raw_delta, 0)), 0) AS cnt
            FROM
            (
                SELECT CASE WHEN NOT " + PostmasterRestart.OtherNodeByStatsResetSql + @" THEN deadlocks - LAG(deadlocks) OVER series END AS raw_delta
                FROM pg_database_stats
                WHERE server_id = s.server_id
                AND   collection_time >= $1
                AND   collection_time <= $2
                AND   (database_name = ANY (s.ordered_names) OR (s.ordered_null_name AND database_name IS NULL))
                WINDOW series AS (PARTITION BY database_name ORDER BY collection_time)
            ) AS sampled
        ) AS per_server
    ) AS total_deadlocks";

    /// <summary>
    /// Reads the fleet's cross-server blocking and deadlock totals over the window. Bounds are sent Kind=Unspecified (the naive-UTC store convention).
    /// </summary>
    public async Task<FleetTotals> GetFleetTotalsAsync(DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(FleetTotalsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });

        FleetTotals totals;
        await using (var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken)))
        {
            totals = await reader.ReadAsync(cancellationToken)
                ? new FleetTotals
                {
                    TotalBlockingEvents = reader.IsDBNull(0) ? 0 : Convert.ToInt64(reader.GetValue(0)),
                    TotalDeadlocks = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                }
                : new FleetTotals();
        }

        /* An Azure master's per-server card skips the events of databases monitored on their own, so the
           fleet total takes the same events out of the master's share (unscoped minus scoped, per master):
           each event is counted once, on the server that monitors its database. */
        var overcount = await ReadFleetMasterOvercountAsync(startUtc, endUtc, cancellationToken);
        totals.TotalBlockingEvents = Math.Max(0, totals.TotalBlockingEvents - overcount.Blocking);
        totals.TotalDeadlocks = Math.Max(0, totals.TotalDeadlocks - overcount.Deadlocks);
        return totals;
    }
}

/// <summary>The cross-server fleet totals over a window — pure SQL aggregates keyed by <c>server_id</c>.</summary>
public sealed class FleetTotals
{
    /// <summary>Blocking events across the whole fleet this window (per-server XE→DMV fallback, then summed).</summary>
    public long TotalBlockingEvents { get; set; }

    /// <summary>Deadlocks across the whole fleet this window.</summary>
    public long TotalDeadlocks { get; set; }
}

/// <summary>
/// One entry in the fleet's worst-first "Needs attention" ranking: a problem server with its band, a short reason built from the card's
/// metric displays, and its composite score. Clicking it opens that server's tab (the caller maps <see cref="ServerId"/> to the sidebar
/// server). The brushes reuse the card's severity palette.
/// </summary>
public sealed class FleetRankedServer
{
    private static readonly SolidColorBrush s_criticalBrush = MakeBrush("#E57373");
    private static readonly SolidColorBrush s_warningBrush = MakeBrush("#FFD54F");
    private static readonly SolidColorBrush s_healthyBrush = MakeBrush("#81C784");
    private static readonly SolidColorBrush s_offlineBrush = MakeBrush("#E57373"); // offline is red on every surface (#12805)

    public int ServerId { get; init; }
    public string DisplayName { get; init; } = "";

    /// <summary>What a screen reader announces for a Needs Attention row: UI Automation names a list row by its item's text, and the
    /// default text is the type name ("PerformanceMonitor.Darling.Viewer.FleetRankedServer").</summary>
    public override string ToString() => DisplayName;

    /// <summary>What a screen reader announces for the row (#6138): the server and why it needs attention, since the painted row
    /// reads as a dot, a band word, a name and a reason that a reader would otherwise say as unrelated pieces.</summary>
    public string AutomationName => string.IsNullOrWhiteSpace(Reason)
        ? DisplayName + ", needs attention"
        : DisplayName + ", needs attention: " + Reason;

    public FleetHealthBand Band { get; init; }

    /// <summary>The composite worst-first ordering score (band rank + severity magnitude + incident tiebreak).</summary>
    public long Score { get; init; }

    /// <summary>A short "why it needs attention" line, e.g. "CPU 97%, Blocking 6" or "Offline — no recent collection".</summary>
    public string Reason { get; init; } = "";

    /// <summary>#7729: true for a server listed only for a tile no band reads (an Identity capacity warning, an Agent alerts gap, an overdue backup or
    /// CHECKDB), whose band is Healthy. The row says "Attention" in the Warning colour and not "Healthy" in green. <see cref="Band"/> stays what the
    /// metrics say, and the fleet's band counts do not read this.</summary>
    public bool HasAdvisoryTile { get; init; }

    private bool ShowsAttention => HasAdvisoryTile && Band == FleetHealthBand.Healthy;

    public string BandLabel => ShowsAttention ? "Attention" : ServerHealthClassifier.BandLabel(Band);

    /// <summary>The band's dot / label brush — the card's severity palette (offline = the Unknown grey).</summary>
    public SolidColorBrush BandBrush => ShowsAttention ? s_warningBrush : Band switch
    {
        FleetHealthBand.Critical => s_criticalBrush,
        FleetHealthBand.Warning => s_warningBrush,
        FleetHealthBand.Offline => s_offlineBrush,
        _ => s_healthyBrush,
    };

    private static SolidColorBrush MakeBrush(string hex)
    {
        var brush = new SolidColorBrush((Color)ColorConverter.ConvertFromString(hex));
        brush.Freeze();
        return brush;
    }
}

/// <summary>
/// The fleet roll-up view-model above the Overview's cards: health counts by band, the cross-server blocking and deadlock totals,
/// servers with collection failures, and the worst-first ranking. <see cref="Build"/> takes the <see cref="ServerSummaryItem"/> list
/// the Overview loads plus the <see cref="FleetTotals"/> read, reusing #1426's card banding.
/// </summary>
public sealed class FleetRollup
{
    /// <summary>The one sentence every viewer surface uses for an offline server: the Overview card, the server tab's
    /// header and the Recommendations tab (#6135).</summary>
    public const string OfflineNote = "Offline: no recent collection";

    /// <summary>
    /// The default depth of the worst-first ranking. Small on purpose (#2424): it renders in the roll-up panel docked above the
    /// Overview, which does not scroll, so a list that grew with the fleet would push the cards off screen. The overflow goes to the
    /// needs-attention card filter over the scrolling grid.
    /// </summary>
    public const int DefaultWorstCount = 5;

    /// <summary>An empty fleet (no servers registered) — every count zero, no ranking.</summary>
    public static readonly FleetRollup Empty = new();

    public int TotalServers { get; init; }
    public int HealthyCount { get; init; }
    public int WarningCount { get; init; }
    public int CriticalCount { get; init; }
    public int OfflineCount { get; init; }

    /// <summary>
    /// Enabled servers whose per-server summary read did not complete this cycle (#2753): <c>TotalServers</c> minus the summaries loaded.
    /// Separate from <see cref="ServersWithCollectionFailures"/>, which covers only a LOADED summary's failing collectors. A server with
    /// no summary cannot be banded, so it must not be counted as healthy because it is absent from the problem list.
    /// </summary>
    public int UnknownCount { get; init; }

    /// <summary>Servers whose 7-day collection banding flags at least one FAILING collector (card reuse).</summary>
    public int ServersWithCollectionFailures { get; init; }

    /// <summary>Fleet-wide blocking events this window (from the cross-server SQL total).</summary>
    public long TotalBlockingEvents { get; init; }

    /// <summary>#7616 / #3631: the unit(s) <see cref="TotalBlockingEvents"/> adds up, for the tile's tooltip. It sums SQL Server blocked waits and
    /// PostgreSQL blocking captures, so a fleet with both engines names both. Null when no server has a card.</summary>
    public string? TotalBlockingDetail { get; init; }

    /// <summary>Fleet-wide deadlocks this window (from the cross-server SQL total).</summary>
    public long TotalDeadlocks { get; init; }

    /// <summary>True when this roll-up was built with no totals: the cross-server totals read failed this refresh and no
    /// Overview search narrowed the panel to the cards' own sums. <see cref="TotalBlockingEvents"/> and
    /// <see cref="TotalDeadlocks"/> are then 0 by default, not by measurement, and the tiles say so instead of showing them.</summary>
    public bool TotalsUnavailable { get; init; }

    /// <summary>#12948: whether the blocking total is above 0 or any card has a measured blocking count. If not, its 0 shows as "--".</summary>
    public bool TotalBlockingMeasured { get; init; }

    /// <summary>#12948: <see cref="TotalBlockingMeasured"/> for the deadlock total.</summary>
    public bool TotalDeadlocksMeasured { get; init; }

    /// <summary>#12948: how many of <see cref="TotalServers"/> have a measured blocking count.</summary>
    public int BlockingServersMeasured { get; init; }

    /// <summary>#12948: how many of <see cref="TotalServers"/> have a measured deadlock count.</summary>
    public int DeadlockServersMeasured { get; init; }

    /// <summary>The blocking tile's tooltip: how many servers were measured when not all were, then the unit(s) of the total.</summary>
    public string? TotalBlockingTooltip =>
        ReachNote("blocking", TotalBlockingMeasured, BlockingServersMeasured, TotalsUnavailable || TotalBlockingMeasured ? TotalBlockingDetail : null);

    /// <summary>The deadlock tile's tooltip: how many servers were measured when not all were, then the coverage note.</summary>
    public string? TotalDeadlocksTooltip =>
        ReachNote("deadlock", TotalDeadlocksMeasured, DeadlockServersMeasured, DeadlockCoverageTooltip);

    /// <summary>#12948: the sentence is true for a stopped collector and for a failed read. The web tile says the same words.</summary>
    private string? ReachNote(string kind, bool measured, int servers, string? note)
    {
        var reach = TotalsUnavailable ? null
            : !measured ? $"No server has a measured {kind} count for this window."
            : servers > 0 && servers < TotalServers ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{servers} of {TotalServers} servers measured.")
            : null;
        return reach is null ? note : note is null ? reach : reach + " " + note;
    }

    /// <summary>The blocking tile's text: the count, "--" when no server's was measured, or "unavailable" when the totals read failed.</summary>
    public string TotalBlockingText => TotalsUnavailable
        ? "Blocking events: unavailable"
        : "Blocking events: " + (TotalBlockingMeasured ? TotalBlockingEvents.ToString(System.Globalization.CultureInfo.InvariantCulture) : "--");

    /// <summary>The deadlock tile's text: the count, "--" when no server's was measured, or "unavailable" when the totals read failed.</summary>
    public string TotalDeadlocksText => TotalsUnavailable
        ? "Deadlocks: unavailable"
        : "Deadlocks: " + (TotalDeadlocksMeasured ? TotalDeadlocks.ToString(System.Globalization.CultureInfo.InvariantCulture) : "--");

    /// <summary>
    /// How many servers <see cref="TotalDeadlocks"/> read a deadlock source for, with causes (#3029), shared with
    /// <c>get_fleet_overview</c> via <see cref="FleetDeadlockCoverage"/>.
    /// <para>The four causes need not add up to <see cref="FleetDeadlockCoverage.ServersTotal"/> (the enabled fleet):
    /// the shortfall is <see cref="UnknownCount"/>.</para>
    /// </summary>
    public FleetDeadlockCoverage DeadlockCoverage { get; init; } = new();

    /// <summary>The worst-first problem servers (band != Healthy), capped at the requested depth.</summary>
    public IReadOnlyList<FleetRankedServer> WorstServers { get; init; } = Array.Empty<FleetRankedServer>();

    /// <summary>
    /// Problem servers beyond the capped ranking, shown as the "+N more need attention" link into the needs-attention card filter (#2424).
    /// The ranking stays short (<see cref="DefaultWorstCount"/>), so this number is why the filter exists.
    /// </summary>
    public int AdditionalProblemCount { get; init; }

    /// <summary>Any server needs attention (band != Healthy) — drives the ranking list vs the all-clear line.
    /// Deliberately NOT widened to include <see cref="UnknownCount"/>: the ranking is a list of specific
    /// servers to click into, and an unknown-status server cannot be ranked or clicked into, only counted.
    /// See <see cref="IsAllClear"/> for the property that gates the all-clear text.</summary>
    public bool HasProblems => WorstServers.Count > 0;

    /// <summary>
    /// True only when EVERY registered server is accounted for and known-healthy: no ranked problems and no unknown status (#2753).
    /// Otherwise "All N servers healthy" would claim health for servers with no summary this cycle.
    /// </summary>
    public bool IsAllClear => !HasProblems && UnknownCount == 0;

    /// <summary>#8115: how many of <see cref="AdditionalProblemCount"/> are Healthy-banded servers listed for a tile no band reads
    /// (<see cref="FleetRankedServer.HasAdvisoryTile"/>). The band counts leave them under <see cref="HealthyCount"/>, so the overflow
    /// line says how many of its servers are of that kind.</summary>
    public int AdditionalAdvisoryCount { get; init; }

    /// <summary>"+N more need attention (K healthy with advisories)" when the ranking overflows its cap, else empty.</summary>
    public string AdditionalProblemText => FleetAttentionText.MoreText(AdditionalProblemCount, AdditionalAdvisoryCount);

    /// <summary>"N server(s) didn't report this cycle" when some registered server has no summary this
    /// cycle, else empty — the only place that gap is stated in words rather than silently absorbed into
    /// either the healthy or the problem counts.</summary>
    public string UnknownStatusText => UnknownCount switch
    {
        0 => "",
        1 => "1 server didn't report this cycle",
        _ => $"{UnknownCount} servers didn't report this cycle",
    };

    /// <summary>The all-clear affirmation shown when nothing needs attention. Content assumes the caller
    /// only renders this when <see cref="IsAllClear"/> is true — see that property's remarks.</summary>
    public string AllHealthyText => TotalServers == 1
        ? "All 1 enabled server healthy"
        : $"All {TotalServers} enabled servers healthy";

    /// <summary>The enabled fleet size when this roll-up counts only the servers the Overview search leaves
    /// (<see cref="OverviewCardView.BuildRollup"/>); null when it counts the whole enabled fleet.</summary>
    public int? FilteredOfTotal { get; internal set; }

    /// <summary>"Monitoring N enabled servers" subtitle for the fleet header; "Monitoring N of M enabled servers"
    /// while the Overview search narrows it to N of the M enabled. The count is the enabled fleet, the servers the
    /// Overview builds cards for, while the sidebar's "Servers: N" counts every registered server, so each line here
    /// that states the count names the one it counts.</summary>
    public string MonitoringText => FilteredOfTotal.HasValue
        ? FilteredOfTotal.Value == 1
            ? $"Monitoring {TotalServers} of 1 enabled server"
            : $"Monitoring {TotalServers} of {FilteredOfTotal.Value} enabled servers"
        : TotalServers == 1
            ? "Monitoring 1 enabled server"
            : $"Monitoring {TotalServers} enabled servers";

    /// <summary>"N server(s)" for the collection-failures total line.</summary>
    public string CollectionFailuresText => ServersWithCollectionFailures == 1
        ? "1 server"
        : $"{ServersWithCollectionFailures} servers";

    /* ─────────────────────── the deadlock total's coverage (#3029) ─────────────────────── */

    /// <summary>
    /// What <see cref="TotalDeadlocks"/> is assembled from, and so why it needs a denominator at all. The
    /// leading sentence of <see cref="DeadlockCoverageTooltip"/>.
    /// </summary>
    public const string DeadlockSourceNote =
        "Deadlocks come from each engine's own instrument - the SQL Server extended-event capture, and on "
        + "PostgreSQL the server's deadlock counter differenced over the window - so a server whose "
        + "collector is not running contributes nothing to this total whatever that server's deadlocks do.";

    /// <summary>
    /// Keeps the two figures from reading as one measurement, the desktop wording of <see cref="FleetDeadlockCoverage.WindowNote"/>.
    /// <para>The windows differ on purpose: <see cref="TotalDeadlocks"/> counts the last hour, while the health bands behind
    /// coverage are defined in days.</para>
    /// </summary>
    public const string DeadlockCoverageWindowNote =
        "Coverage bands each server's deadlock reader over the fixed trailing seven days of collection "
        + "health - whether the reader works at all, which is a durable fact - while the deadlock total "
        + "counts only the last hour. The two windows differ deliberately, and this coverage figure "
        + "therefore makes no claim about what was read in the last hour.";

    /// <summary>How the PostgreSQL arm was counted, appended after its count (#3539). These servers are in the total, but a counter
    /// difference has no graph to show. It names no tab, because the deadlock grid is reached through that target's own server tab.
    ///
    /// <para>Every cause is a verb-free noun phrase so one form reads correctly after "1 server:" and "4 servers:".</para></summary>
    public const string DeadlockPostgresCause =
        "PostgreSQL targets, counted from the server's own deadlock counter rather than from captured "
        + "deadlock graphs - the parsed deadlocks are on that target's own server tab.";

    /// <summary>What to do about the silent arm, appended after its count.</summary>
    public const string DeadlockCollectorSilentCause =
        "no current deadlock collection - the collector has stopped being invoked, or has never run; the "
        + "server's Collection Health tab shows which.";

    /// <summary>What to do about the denied arm, appended after its count.</summary>
    public const string DeadlockCollectorDeniedCause =
        "every deadlock-collector attempt refused for permissions - needs a grant.";

    /// <summary>
    /// The arm the service's fleet reader has no equivalent of: a registered server whose per-server summary read did not complete this
    /// cycle (<see cref="UnknownCount"/>). Nothing was read for it, so it is uncovered. It is not folded into
    /// <see cref="DeadlockCollectorSilentCause"/>, which sends the reader to a collector, while this is the viewer's own read failing.
    /// </summary>
    public const string DeadlockUnreportedCause =
        "no summary this cycle, so whether the deadlock collection works could not be classified either "
        + "way.";

    /// <summary>Whether there is a fleet for the coverage figure to qualify. False only on an empty fleet,
    /// where the whole roll-up panel is collapsed anyway — never as a way of hiding a complete reading.</summary>
    public bool HasDeadlockCoverage => DeadlockCoverage.ServersTotal > 0;

    /// <summary>
    /// True when <see cref="TotalDeadlocks"/> did not read every enabled server. The coverage line's colour tracks coverage, not the
    /// deadlock count's severity, so full coverage beside a large count is not painted as part of the alarm.
    /// </summary>
    public bool DeadlockCoverageIsPartial => TotalsUnavailable || DeadlockCoverage.ServersRead < DeadlockCoverage.ServersTotal;

    /// <summary>
    /// The coverage beside the deadlock total, in the row's "Label: value" shape, shown whenever there is a fleet, including at full coverage.
    /// Otherwise its absence would be the signal, and "zero, whole fleet measured" would look the same as "zero, from a build that reports
    /// no coverage". It carries its own subject because the row is a <see cref="System.Windows.Controls.WrapPanel"/> of independently
    /// labelled phrases, and an unlabelled one could wrap under a different figure.
    /// </summary>
    public string DeadlockCoverageText
    {
        get
        {
            var total = DeadlockCoverage.ServersTotal;
            var noun = total == 1 ? "enabled server" : "enabled servers";

            /* The deadlock total beside this line is the fleet-totals read's answer. When that read failed there is no total for
               the coverage to qualify, and "read all N servers" would vouch for a number nothing read. */
            if (TotalsUnavailable)
            {
                return "Deadlock coverage: unavailable (the fleet totals read failed)";
            }

            return DeadlockCoverage.ServersRead >= total
                ? $"Deadlock coverage: read all {total} {noun}"
                : $"Deadlock coverage: read {DeadlockCoverage.ServersRead} of {total} {noun}";
        }
    }

    /// <summary>
    /// The hover detail behind <see cref="DeadlockCoverageText"/>: what the total is built from, only the causes that apply, and the
    /// two windows named against their figures. Derived, like <see cref="ServerSummaryItem.DeadlockSource"/>, so the numbers and the
    /// sentence cannot disagree.
    /// </summary>
    public string DeadlockCoverageTooltip
    {
        get
        {
            var note = new StringBuilder(DeadlockSourceNote)
                .Append(' ')
                .Append(DeadlockCoverageWindowNote);

            Cause(note, DeadlockCoverage.PostgresServers, DeadlockPostgresCause);
            Cause(note, DeadlockCoverage.ServersCollectorSilent, DeadlockCollectorSilentCause);
            Cause(note, DeadlockCoverage.ServersCollectorDenied, DeadlockCollectorDeniedCause);

            /* The viewer-only arm, last because it is about this cycle's read rather than about a target. */
            Cause(note, UnknownCount, DeadlockUnreportedCause);

            return note.ToString();
        }
    }

    /// <summary>
    /// One cause, appended only when it applies, as "N server(s): what it is". The one place a count becomes words, and no cause
    /// string inflects, so N = 1 needs no second form.
    /// </summary>
    private static void Cause(StringBuilder note, int count, string cause)
    {
        if (count <= 0)
        {
            return;
        }

        note.Append(' ').Append(count).Append(count == 1 ? " server: " : " servers: ").Append(cause);
    }

    /// <summary>
    /// Rolls the Overview cards up into the fleet view-model (card banding, #1426). Blocking and deadlock totals come from
    /// <paramref name="totals"/>. <paramref name="worstCount"/> caps "Needs attention".
    /// <para>The caller must pass <paramref name="totalServerCount"/>, the ENABLED fleet size: <paramref name="summaries"/>
    /// holds only the reads that succeeded (#2753). It defaults to their count for full sets.</para>
    /// </summary>
    public static FleetRollup Build(IReadOnlyList<ServerSummaryItem> summaries, FleetTotals? totals, int worstCount = DefaultWorstCount, int? totalServerCount = null)
    {
        var registeredTotal = totalServerCount ?? summaries.Count;
        var unknown = Math.Max(0, registeredTotal - summaries.Count);

        /* Reduced ONCE, above the early return, so the two exits cannot disagree about whether the deadlock
           total carries a denominator — a coverage object left at its default on one path would report every
           server uncovered on an empty fleet and nothing at all on a populated one. */
        var deadlockCoverage = ReduceDeadlockCoverage(summaries, registeredTotal);

        if (summaries.Count == 0)
        {
            return new FleetRollup
            {
                TotalServers = registeredTotal,
                UnknownCount = unknown,
                TotalBlockingEvents = totals?.TotalBlockingEvents ?? 0,
                TotalBlockingDetail = ServerHealthClassifier.BlockingTotalUnitsDetail(summaries.Any(s => !s.IsPostgres), summaries.Any(s => s.IsPostgres)),
                TotalDeadlocks = totals?.TotalDeadlocks ?? 0,
                TotalBlockingMeasured = totals?.TotalBlockingEvents > 0,
                TotalDeadlocksMeasured = totals?.TotalDeadlocks > 0,
                TotalsUnavailable = totals is null,
                DeadlockCoverage = deadlockCoverage,
            };
        }

        var healthy = 0;
        var warning = 0;
        var critical = 0;
        var offline = 0;
        var failures = 0;

        foreach (var s in summaries)
        {
            switch (ClassifyBand(s))
            {
                case FleetHealthBand.Offline: offline++; break;
                case FleetHealthBand.Critical: critical++; break;
                case FleetHealthBand.Warning: warning++; break;
                default: healthy++; break;
            }

            /* Servers with collection failures — the card's own FAILING count (which reuses
               CollectorHealthRow.HealthStatus), not a re-derived SQL band. */
            if (s.FailedCollectorCount > 0)
            {
                failures++;
            }
        }

        /* Worst-first ranking: problem servers only (band != Healthy), highest composite score first,
           name as the stable tiebreak. The composite score keeps offline > critical > warning and, within
           a band, ranks by how many metrics are bad — see FleetHealthScore. */
        var problems = summaries
            .Where(s => ClassifyBand(s) != FleetHealthBand.Healthy || s.HasAdvisoryTile)
            .OrderByDescending(FleetHealthScore)
            .ThenBy(s => s.DisplayName, StringComparer.OrdinalIgnoreCase)
            .ToList();

        var worst = problems
            .Take(worstCount)
            .Select(s => new FleetRankedServer
            {
                ServerId = s.ServerId,
                DisplayName = s.DisplayName,
                Band = ClassifyBand(s),
                HasAdvisoryTile = s.HasAdvisoryTile,
                Score = FleetHealthScore(s),
                Reason = BuildReason(s),
            })
            .ToList();

        return new FleetRollup
        {
            TotalServers = registeredTotal,
            UnknownCount = unknown,
            HealthyCount = healthy,
            WarningCount = warning,
            CriticalCount = critical,
            OfflineCount = offline,
            ServersWithCollectionFailures = failures,
            TotalBlockingEvents = totals?.TotalBlockingEvents ?? 0,
            TotalBlockingDetail = ServerHealthClassifier.BlockingTotalUnitsDetail(summaries.Any(s => !s.IsPostgres), summaries.Any(s => s.IsPostgres)),
            TotalDeadlocks = totals?.TotalDeadlocks ?? 0,
            TotalBlockingMeasured = totals?.TotalBlockingEvents > 0 || summaries.Any(s => s.BlockingCountForBand.HasValue),
            BlockingServersMeasured = summaries.Count(s => s.BlockingCountForBand.HasValue),
            TotalDeadlocksMeasured = totals?.TotalDeadlocks > 0 || summaries.Any(s => s.DeadlockCountForBand.HasValue),
            DeadlockServersMeasured = summaries.Count(s => s.DeadlockCountForBand.HasValue),
            TotalsUnavailable = totals is null,
            DeadlockCoverage = deadlockCoverage,
            WorstServers = worst,
            AdditionalProblemCount = Math.Max(0, problems.Count - worst.Count),
            AdditionalAdvisoryCount = problems.Skip(worst.Count).Count(s => ClassifyBand(s) == FleetHealthBand.Healthy && s.HasAdvisoryTile),
        };
    }

    /// <summary>
    /// Deadlock-source coverage, reduced from the same cards as the other counts (#3029). <paramref name="registeredTotal"/>
    /// is the denominator, not the summaries' count.
    /// <para>Only arms <see cref="FleetDeadlockCoverage.IsCovered"/> names count as read, so a new source kind cannot inflate
    /// it. PostgreSQL is tallied on its own (#3539). A server with no summary is <see cref="UnknownCount"/>
    /// (<see cref="UnknownStatusText"/>, <see cref="DeadlockUnreportedCause"/>).</para>
    /// </summary>
    public static FleetDeadlockCoverage ReduceDeadlockCoverage(IReadOnlyList<ServerSummaryItem> summaries, int registeredTotal)
    {
        ArgumentNullException.ThrowIfNull(summaries);

        var read = 0;
        var postgres = 0;
        var silent = 0;
        var denied = 0;

        foreach (var s in summaries)
        {
            if (FleetDeadlockCoverage.IsCovered(s.DeadlockSource))
            {
                read++;
            }

            switch (s.DeadlockSource)
            {
                case FleetDeadlockSource.Read: break;
                case FleetDeadlockSource.PostgresTarget: postgres++; break;
                case FleetDeadlockSource.CollectorDenied: denied++; break;
                default: silent++; break;
            }
        }

        return new FleetDeadlockCoverage
        {
            ServersRead = read,
            ServersTotal = registeredTotal,
            PostgresServers = postgres,
            ServersCollectorSilent = silent,
            ServersCollectorDenied = denied,
        };
    }

    /// <summary>
    /// Collapses a card's health to one fleet band with #1426's banding, mirroring <see cref="ServerSummaryItem.CardBorderBrush"/>:
    /// offline collection is Offline, else the worst metric band (<see cref="ServerSummaryItem.OverallMetricSeverity"/>) maps Critical and
    /// Warning, a stale collection (<see cref="ServerSummaryItem.CollectionStale"/>) is Warning, otherwise Healthy.
    /// </summary>
    public static FleetHealthBand ClassifyBand(ServerSummaryItem s) =>
        ServerHealthClassifier.ClassifyBand(
            s.IsOnline,
            /* Via the card's discriminant, not the raw flag. The shared classifier honours an awaiting marker
               whatever IsOnline says, so an online card carrying a stray marker banded Warning while the card
               said "Online" and had nothing to report — a third reading of the same pair. See ServerCollectionStatus. */
            s.CardStatus == ServerCollectionStatus.AwaitingFirstCollection,
            s.CollectionStale,
            s.OverallMetricSeverity);

    /// <summary>
    /// The worst-first ordering score, <see cref="ServerHealthClassifier.FleetHealthScore"/> over the card's raw metrics: band rank
    /// dominates (Offline &gt; Critical &gt; Warning &gt; Healthy) in steps of 1000, then the count of Critical and Warning metrics,
    /// then the blocking and deadlock incident count as a tiebreak.
    /// </summary>
    public static long FleetHealthScore(ServerSummaryItem s) =>
        ServerHealthClassifier.FleetHealthScore(ClassifyBand(s), s.ToHealthMetrics());

    /// <summary>
    /// A short reason for the ranking, built from the card's own metric displays so it matches the card. Offline states say so, otherwise
    /// it names the Warning or Critical metrics (CPU, Blocking, Deadlocks, Memory, Threads, Collectors), plus a stale-collection note.
    /// </summary>
    public static string BuildReason(ServerSummaryItem s)
    {
        /* Keyed on the card's own status discriminant rather than on the flags behind it. Reading
           AwaitingFirstCollection independently of IsOnline is what let an online card claim it was awaiting
           its first collection — see ServerCollectionStatus. */
        if (s.CardStatus == ServerCollectionStatus.Offline)
        {
            /* #7590: the service's own connect failed, so the reason is that and its error, not an age. */
            return s.ConnectDownSince.HasValue
                ? ServerHealthClassifier.UnreachableReason(s.ConnectDownSince.Value, s.LastConnectError)
                : OfflineNote;
        }

        if (s.CardStatus == ServerCollectionStatus.AwaitingFirstCollection)
        {
            /* The word itself, not a copy of it — this line held the fourth spelling of the phrase, in the
               fourth file, which is exactly the shape the #2473 pin now forbids. */
            return s.CardStatus.Word();
        }

        var parts = new List<string>();

        if (s.CpuSeverity >= HealthSeverity.Warning)
        {
            /* #3281: the figure that DECIDED, through the clause the service's own reason line uses. This
               card's CpuDisplay renders "100% (ACU 87%)" — true, and it leads with the
               percent-of-allocated reading under a "CPU" label, which is the attribution the band exists
               to stop a reader making. The fixed-capacity arm keeps the fuller display, which carries the
               per-process split. */
            parts.Add(
                FleetCpuProvenance.CapacityBandClause(s.AcuUtilizationPercent, s.CpuSource)
                ?? (s.CpuDisplay.StartsWith("SQL CPU", StringComparison.Ordinal) ? s.CpuDisplay : $"CPU {s.CpuDisplay}"));
        }
        if (s.ThreadsSeverity >= HealthSeverity.Warning)
        {
            parts.Add($"Threads {s.ThreadsDisplay}");
        }
        if (s.MemorySeverity >= HealthSeverity.Warning && s.HasMemoryPressure)
        {
            parts.Add($"Memory: {s.MemoryDetail}");
        }
        if (s.BlockingSeverity >= HealthSeverity.Warning && (s.IsPostgres ? s.PgBlockingCapturesWithBlocking : s.BlockingCount) > 0)
        {
            /* #7444: the arm that fired the band (the longest block, the peak snapshot or the rate), through the
               helper the service's fleet card uses, so the two surfaces read alike. #3539 A3: an unrateable window
               with no wait fired prints the count alone. */
            parts.Add(ServerHealthClassifier.BlockingReason(s.ToHealthMetrics()));
        }
        if (s.DeadlockSeverity >= HealthSeverity.Warning && s.DeadlockCount > 0)
        {
            /* #3368: the RATE is what banded, so the reason names it — the same wording the service's
               fleet card uses, so the two surfaces read alike. An unrateable window prints the count
               alone, which is exactly what the band had to go on. */
            parts.Add(s.DeadlockRatePerHour.HasValue
                ? $"Deadlocks {s.DeadlockCount} ({DailyHealthBandCalculator.RatePerHourText(s.DeadlockRatePerHour.Value)}/hr)"
                : $"Deadlocks {s.DeadlockCount}");
        }
        if (s.CollectorSeverity >= HealthSeverity.Warning)
        {
            /* #3539 A8d: the share grades the band, so the denominator is named when there is one. */
            parts.Add(s.CollectorCount > 0
                ? $"{s.FailedCollectorCount} of {s.CollectorCount} collectors failing"
                : $"{s.FailedCollectorCount} collector{(s.FailedCollectorCount == 1 ? "" : "s")} failing");
        }
        if (s.CollectionStale)
        {
            parts.Add("collection stale");
        }
        if (s.IdentityCapacity is { ColumnsAtBar: > 0 } identity)
        {
            /* #7561: a critical identity tile bands the card and a warning one only lists it. Either way the reason names it, in the service's words
               (ServerHealthClassifier.IdentityCapacityReason), so a Healthy server in Needs attention says why. */
            parts.Add(ServerHealthClassifier.IdentityCapacityReason(identity.ColumnsAtBar, identity.CriticalColumns, identity.ExhaustedColumns));
        }

        if (s.DatabaseStateReason is { Length: > 0 } databaseStateReason)
        {
            /* #7647: in the service's words (DarlingDatabaseStateDeviations.Reason). */
            parts.Add(databaseStateReason);
        }

        if (s.AgReplicaReason is { Length: > 0 } agReplicaReason)
        {
            /* #10161: in the service's words (FleetAgReplicaProblems.Reason). */
            parts.Add(agReplicaReason);
        }

        if (s.AgentAlertGaps.Count > 0)
        {
            parts.Add($"Agent alerts {s.AgentAlertGaps.Count} gap{(s.AgentAlertGaps.Count == 1 ? "" : "s")}");
        }

        if (s.HasDatabaseProtectionOverdue)
        {
            parts.Add(ServerHealthClassifier.ProtectionReason(s.DatabaseProtectionOverdueCount));
        }

        if (s.MetricCount > 0 && s.MeasuredMetricCount == 0)
        {
            /* #3539 A6: the card banded Warning through OverallMetricSeverity's nothing-measured arm, and no
               per-metric clause above can fire when every band is Unknown — without this the ranking and the
               tooltip would fall to UnspecifiedReason against a card that CAN say why. The service's
               DarlingFleetReader.BuildReason spells it identically. */
            parts.Add(NoMetricMeasuredReason);
        }

        return parts.Count > 0 ? string.Join(", ", parts) : UnspecifiedReason;
    }

    /// <summary>The reason clause for a card on which no metric was measured (#3539 A6). The same words as
    /// the service's fleet-card reason, kept as a constant so <see cref="BandHeadline"/> can recognise the
    /// case it already covers.</summary>
    public const string NoMetricMeasuredReason = "no metric measured yet";

    /// <summary>
    /// What <see cref="BuildReason"/> answers when it can name nothing: a card banded away from Healthy by a severity whose display the
    /// reason does not cover. It reads fine in the ranking, but on a card it reads as an unexplained demand, so the tooltip degrades to
    /// the band label instead of repeating it.
    /// </summary>
    public const string UnspecifiedReason = "Needs attention";

    /// <summary>The line every card tooltip ends on. The sidebar alert badge's tooltip has the same shape —
    /// the breakdown, then how to act on it — so the Overview card is not the surface that explains itself
    /// least; this one names the gesture the card actually supports.</summary>
    private const string CardTooltipAction = "Double-click the card to open this server's tab";

    /// <summary>
    /// The Overview card's status tooltip (#2422): the card's band, why it is in that band, and what to do next. The reason is
    /// <see cref="BuildReason"/>'s output verbatim, the sentence the Needs Attention ranking shows, so it cannot disagree with the
    /// six metric rows the reader is looking at.
    /// </summary>
    public static string BuildStatusTooltip(ServerSummaryItem s)
    {
        ArgumentNullException.ThrowIfNull(s);

        return Headline(s) + "\n" + CardTooltipAction;
    }

    /// <summary>
    /// The tooltip's first line: the card's state in its status line's words, plus the reason when there is one. It switches on
    /// <see cref="ServerSummaryItem.CardStatus"/>, the discriminant <see cref="ServerSummaryItem.StatusDisplay"/> renders, so the
    /// tooltip cannot contradict the word it hangs off.
    /// </summary>
    private static string Headline(ServerSummaryItem s)
    {
        var band = ClassifyBand(s);

        return s.CardStatus switch
        {
            /* Offline and never-reached come back from BuildReason as whole sentences that already name the
               state — the same sentence the status word shows — so a band label in front would only say
               "Offline" twice. */
            ServerCollectionStatus.Offline or ServerCollectionStatus.AwaitingFirstCollection => BuildReason(s),

            /* "Unknown" is the one status word with no band behind it: ClassifyBand goes straight to the
               metrics and, on a clean card, answers Healthy. The word wins, and the metrics are appended when
               they have something to add — not knowing whether a server is reporting is no reason to withhold
               the CPU number that WAS collected. */
            ServerCollectionStatus.Unknown => WithReason(UnknownStatus, "; ", s),

            /* Online and stale: the band is the headline. A healthy card gets an all-clear rather than
               BuildReason's "Needs attention" fallback, which is written for a ranking that only ever holds
               problem servers and on a grid showing EVERY server would say the opposite of the truth. */
            _ => BandHeadline(band, s),
        };
    }

    /// <summary>
    /// The band label, qualified by measured-metric coverage when the band folded over unmeasured metrics (#3528). The fold skips Unknown,
    /// so a server with five of six metrics Unknown still bands Healthy, and "every metric is inside its threshold" would be false.
    /// The qualifier is the web fleet card's ("1 of 6 measured", only when measured &lt; total).
    /// </summary>
    private static string BandHeadline(FleetHealthBand band, ServerSummaryItem s)
    {
        var coverage = MeasuredCoveragePhrase(s);

        if (band == FleetHealthBand.Healthy)
        {
            /* The all-clear's "every metric" claim is earned only at full coverage — at partial coverage
               the coverage IS the headline's second half, because the claim it replaces is false. */
            return coverage.Length == 0
                ? "Healthy: every metric on this card is inside its threshold"
                : "Healthy: " + coverage;
        }

        /* The guarded reason-append stays WithReason's (one copy — its own doc says why); the qualifier
           rides after whatever it produced: beside a named reason as a second " · " phrase (the web status
           line's list separator), else straight after the bare label. At ZERO measured the reason already
           says "no metric measured yet" (#3539 A6), and "· 0 of 6 measured" after it would restate the
           same fact in different words, so the qualifier stands down there and only there. */
        var label = ServerHealthClassifier.BandLabel(band);
        var headline = WithReason(label, ": ", s);
        if (coverage.Length == 0 || s.MeasuredMetricCount == 0)
        {
            return headline;
        }

        return headline.Equals(label, StringComparison.Ordinal)
            ? label + ": " + coverage
            : headline + ", " + coverage;
    }

    /// <summary>"N of M measured" when the card banded over unmeasured metrics, else "" — the web fleet
    /// card's wording and gate (<c>metric_count &gt; 0 &amp;&amp; measured_metric_count &lt;
    /// metric_count</c>), over the card's own counts.</summary>
    private static string MeasuredCoveragePhrase(ServerSummaryItem s) =>
        s.MetricCount > 0 && s.MeasuredMetricCount < s.MetricCount
            ? $"{s.MeasuredMetricCount} of {s.MetricCount} measured"
            : "";

    /// <summary>
    /// A headline plus what the card can name, or the headline alone when it can name nothing. A card can sit outside Healthy with
    /// nothing to say (a Blocking band raised by a long max-wait while the reason wants a non-zero event count), and appending
    /// unguarded gives "Warning - Needs attention". Every arm that appends a reason goes through here.
    /// </summary>
    private static string WithReason(string headline, string separator, ServerSummaryItem s)
    {
        var reason = BuildReason(s);

        return reason == UnspecifiedReason ? headline : headline + separator + reason;
    }

    /// <summary>The words behind StatusDisplay's "Unknown" — a card whose freshness was never classified.</summary>
    private const string UnknownStatus = "Unknown: no collection status for this server";

    /// <summary>
    /// The problem servers among the Overview's cards (band != Healthy), in the caller's order so the grid's sort survives. It is the
    /// predicate <see cref="Build"/> uses for the ranking and <see cref="AdditionalProblemCount"/>, so "+52 more" lands on 52 cards.
    /// </summary>
    public static List<ServerSummaryItem> NeedsAttention(IEnumerable<ServerSummaryItem> summaries)
    {
        ArgumentNullException.ThrowIfNull(summaries);

        /* #7561: the same predicate as the web page's Needs attention filter: a band away from Healthy, or a Healthy server with a tile no band reads. */
        return summaries.Where(s => ClassifyBand(s) != FleetHealthBand.Healthy || s.HasAdvisoryTile).ToList();
    }

    /// <summary>
    /// The count shown beside the filter toggle while it is on. The active filter carries its own arithmetic, including the all-clear
    /// case, which is otherwise an empty grid with nothing saying why.
    /// </summary>
    public static string AttentionFilterCountText(int shown, int total, int healthyWithAdvisories = 0)
    {
        if (shown > 0)
        {
            /* #8115: the Healthy tile keeps a server listed for an advisory tile, so the count says how many of its servers are that kind,
               in the web fleet page's words. */
            return $"showing {shown} of {total}" + FleetAttentionText.AdvisorySplit(healthyWithAdvisories);
        }

        /* Nothing left to show. On a populated fleet that is the honest all-clear; with no cards at all it
           must not report that zero servers are healthy, which is the sort of line that gets screenshotted. */
        return total switch
        {
            <= 0 => "no servers to filter",
            1 => "the 1 server monitored is healthy",
            _ => $"all {total} servers are healthy",
        };
    }
}
