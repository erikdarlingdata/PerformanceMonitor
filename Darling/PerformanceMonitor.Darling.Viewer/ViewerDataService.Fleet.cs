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
/// The Fleet-wide NOC roll-up — the signature capability Darling's single central store enables that
/// NEITHER the Dashboard nor Lite can do. Each of those monitors one server per PerformanceMonitor
/// database, so they physically cannot rank or total servers against each other in SQL; Darling keys
/// every server's rows by <c>server_id</c> in ONE Postgres store, so a single cross-server GROUP-BY /
/// aggregate rolls the whole fleet up at once.
///
/// <para>This roll-up is deliberately split across two mechanisms so it can REUSE the per-server surface
/// rather than re-derive it:</para>
/// <list type="bullet">
/// <item><b>Fleet totals</b> (<see cref="GetFleetTotalsAsync"/> / <see cref="FleetTotalsSql"/>) are a
/// genuine single cross-server aggregate over the collector views — total blocking events and total
/// deadlocks in the window. Blocking honors the SAME per-server XE→DMV fallback the Overview cards use
/// (<c>ServerSummaryBlockingSql</c>): it counts per <c>server_id</c> from each source, takes the XE count
/// when a server has any XE row this window else its DMV count, then SUMs across the fleet — so the fleet
/// total reconciles with the sum of the per-server card counts. These are pure COUNT metrics with no C#
/// banding, so they belong in SQL.</item>
/// <item><b>Health-band counts, servers-with-collection-failures, and the worst-N ranking</b>
/// (<see cref="FleetRollup.Build"/>) are a pure C# reduction over the <see cref="ServerSummaryItem"/>
/// list the Overview already loads. They REUSE #1426's card banding verbatim: a server's fleet band comes
/// from <see cref="ServerSummaryItem.OverallMetricSeverity"/> + its freshness status (which themselves
/// reuse every per-metric band, including <see cref="CollectorHealthRow.HealthStatus"/> via the card's
/// FailedCollectorCount). Reproducing that six-metric composite in SQL would be inventing a parallel
/// banding, so the classification stays where the banding lives — in C#, over the already-read cards.</item>
/// </list>
///
/// <para>The totals read is windowed (parameterized, naive-UTC per the store convention). The Overview tab
/// has no per-tab toolbar; the caller passes the SAME one-hour window the per-server cards use, so the
/// fleet totals and the cards describe the same span.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// The gaps in one server's SQL Server Agent alert setup (#6874) for its Overview card. It reads the newest capture inside
    /// <see cref="DarlingAgentAlertReader.FreshCaptureWindow"/> through the same reader and <see cref="AgentAlertStatus.Evaluate"/> as
    /// the Agent Alerts tab and the web fleet card, so a lagging feed shows no gaps and makes no claim (Collection Stopped owns it).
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
    /// facts in words, both null when nothing is overdue. The judgment is <see cref="DatabaseProtectionBands.OverdueFacts"/>, the one the
    /// alerts, the web card and <c>get_database_protection</c> use, over the newest capture inside <see cref="DatabaseProtectionBands.CaptureFreshness"/>.
    /// A store older than V223 has no table: that is no chip, not an error on the card.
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
    /// The cross-server fleet totals over a window — the read only Darling's central store can serve.
    /// <c>total_blocking_events</c> respects the Overview card's XE-preferred / DMV-fallback rule PER
    /// server before summing: each source is counted per <c>server_id</c> (a GROUP BY), a FULL OUTER JOIN
    /// lines the two sources up per server, and each server contributes its XE count when it has any XE row
    /// this window else its DMV count (Lite's <c>COALESCE(NULLIF(xe,0), dmv)</c>, applied per server) — so
    /// an AWS RDS server with only DMV snapshots still counts and a server with XE reports is never
    /// double-counted. <c>total_deadlocks</c> is the SQL Server graph COUNT plus the PostgreSQL counter
    /// differences (#3539): the second branch is the SAME <c>LAG</c>-per-<c>(server_id, database_name)</c>
    /// shape the per-server card read (<c>ServerSummaryPgDeadlockSql</c>) and the service's fleet reader
    /// use — positive differences only, so a statistics reset drops its interval rather than subtracting a
    /// lifetime — so the fleet total reconciles with the sum of the card counts on both engines. Never a
    /// <c>SUM(deadlocks)</c>: the column is a lifetime counter repeated in every sample. $1 window start,
    /// $2 window end, $3 the <see cref="EventWindowFloor"/> for $1 (all naive UTC).
    ///
    /// <para>The PostgreSQL arm orders only the pairs that moved (#5526): the service's
    /// <c>DarlingFleetReader.FleetPgDeadlockSql</c> carries the reasoning and the measurement, and this is the
    /// same shape keeping only the total. On a store with 50 PostgreSQL targets one <c>LAG</c> window over every
    /// server's rows took 6.7 to 6.8 s for 7 days and this form 0.64 to 0.80 s; the one caller here asks for the
    /// last hour. A <c>(server_id, database_name)</c> pair whose
    /// counter never takes two different values inside the window adds nothing to the sum of positive
    /// differences: every difference between two present samples is 0, and one touching a NULL is NULL. So one
    /// unordered aggregate keeps only the pairs with <c>min(deadlocks) &lt;&gt; max(deadlocks)</c> (a NULL
    /// counter does not change that: <c>min</c> and <c>max</c> skip NULLs, and a column that is NULL throughout
    /// has neither) and the ordered <c>LAG</c> runs one server at a time over those pairs only. Unlike the
    /// service's read, this one needs no "a counter in every row" half of the rule, because it returns only
    /// the total, not the number of differences taken. The totals are unchanged: the same <c>LAG</c> per
    /// database series, the same first-row NULL, the same clamp at zero.</para>
    ///
    /// <para>$3 bounds the three event-table scans on the partition column (#3895), the bound the service's
    /// fleet reader carries on the same counts: bounded on <c>event_time</c> alone they open every retained
    /// chunk to count the last hour — 69.8 ms on DARLING01, 1.1 ms with it. The PostgreSQL arm is already
    /// windowed on <c>collection_time</c> and needs no floor.</para>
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
                SELECT deadlocks - LAG(deadlocks) OVER (PARTITION BY database_name ORDER BY collection_time) AS raw_delta
                FROM pg_database_stats
                WHERE server_id = s.server_id
                AND   collection_time >= $1
                AND   collection_time <= $2
                AND   (database_name = ANY (s.ordered_names) OR (s.ordered_null_name AND database_name IS NULL))
            ) AS sampled
        ) AS per_server
    ) AS total_deadlocks";

    /// <summary>
    /// Reads the fleet's cross-server blocking + deadlock totals over the window. The single query that
    /// neither the Dashboard nor Lite can run (each sees one server's database). Window bounds are sent
    /// Kind=Unspecified (the naive-UTC store convention).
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
/// One entry in the fleet's worst-first "Needs attention" ranking — a problem server with its band, a
/// short human reason (built from the card's own metric displays), and its composite score. Clicking the
/// entry opens that server's tab (the caller maps <see cref="ServerId"/> back to the sidebar server and
/// calls MainWindow's OpenServerTab). Every display is a pure format of the underlying
/// <see cref="ServerSummaryItem"/>; the brushes reuse the card's severity palette.
/// </summary>
public sealed class FleetRankedServer
{
    private static readonly SolidColorBrush s_criticalBrush = MakeBrush("#E57373");
    private static readonly SolidColorBrush s_warningBrush = MakeBrush("#FFD54F");
    private static readonly SolidColorBrush s_healthyBrush = MakeBrush("#81C784");
    private static readonly SolidColorBrush s_offlineBrush = MakeBrush("#888888");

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
/// The fleet-wide roll-up view-model rendered above the Overview's per-server cards: the fleet health
/// summary (total servers + counts by band), the fleet totals (cross-server blocking / deadlock sums +
/// servers with collection failures), and the worst-first "Needs attention" ranking. Built by
/// <see cref="Build"/> from the same <see cref="ServerSummaryItem"/> list the Overview loads plus the
/// <see cref="FleetTotals"/> SQL read — REUSING #1426's card banding for every band decision.
/// </summary>
public sealed class FleetRollup
{
    /// <summary>The one sentence every viewer surface uses for an offline server: the Overview card, the server tab's
    /// header and the Recommendations tab (#6135).</summary>
    public const string OfflineNote = "Offline: no recent collection";

    /// <summary>
    /// The default depth of the worst-first ranking (the "Needs attention" list caps at this).
    ///
    /// <para>Deliberately small, and deliberately unchanged by #2424 even though a 57-server fleet can leave
    /// 52 servers behind it. The ranking renders inside the fleet roll-up panel, which is docked to the top
    /// of the Overview and does NOT scroll — only the card grid beneath it does. A list that grew with the
    /// fleet would therefore push the cards it is pointing at off the screen, and it would stop being a
    /// triage shortlist ("look at these first") and become a second, worse copy of the grid without the
    /// metrics. The overflow is answered by giving it somewhere to go instead — the needs-attention card
    /// filter, over the grid that scrolls and carries the six metric rows.</para>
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
    /// Enabled servers whose per-server summary read did NOT complete this cycle (#2753 review finding)
    /// — <c>TotalServers</c> minus however many summaries actually loaded. Deliberately tracked separately
    /// from <see cref="ServersWithCollectionFailures"/>, which only reflects a LOADED summary's own FAILING
    /// collectors: a server that failed to load this cycle has no summary to ask, so it cannot be banded
    /// Healthy/Warning/Critical/Offline at all — it is neither known-healthy nor known-problem, and must
    /// not be silently counted as the former just because it is absent from the "problem" list.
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

    /// <summary>The blocking tile's text: the count, or "unavailable" when the totals read failed.</summary>
    public string TotalBlockingText => TotalsUnavailable
        ? "Blocking events: unavailable"
        : "Blocking events: " + TotalBlockingEvents.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>The deadlock tile's text: the count, or "unavailable" when the totals read failed.</summary>
    public string TotalDeadlocksText => TotalsUnavailable
        ? "Deadlocks: unavailable"
        : "Deadlocks: " + TotalDeadlocks.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// How much of the fleet <see cref="TotalDeadlocks"/> actually read a deadlock source for, with the
    /// causes named (#3029) — the shared <see cref="FleetDeadlockCoverage"/>, so this panel and the
    /// service's <c>get_fleet_overview</c> report the same denominator against the same total rather than
    /// two surfaces each having an opinion.
    ///
    /// <para><see cref="FleetDeadlockCoverage.ServersTotal"/> is <see cref="TotalServers"/>, the ENABLED
    /// fleet — the servers the Overview builds cards for, which is every enabled server in the store and not
    /// just the ones whose card loaded this cycle. So its four causes need not add up to it: the shortfall
    /// is <see cref="UnknownCount"/>, the servers this cycle has no summary to classify, and that gap has
    /// its own line already (<see cref="UnknownStatusText"/>) rather than being attributed to a cause it
    /// was not measured to have.</para>
    /// </summary>
    public FleetDeadlockCoverage DeadlockCoverage { get; init; } = new();

    /// <summary>The worst-first problem servers (band != Healthy), capped at the requested depth.</summary>
    public IReadOnlyList<FleetRankedServer> WorstServers { get; init; } = Array.Empty<FleetRankedServer>();

    /// <summary>
    /// Problem servers beyond the capped ranking. Surfaced as the "+N more need attention" affordance,
    /// which is a LINK into the needs-attention card filter rather than a dead count (#2424): the ranking
    /// deliberately stays short (see <see cref="DefaultWorstCount"/>), so this number is the whole reason
    /// the filter exists.
    /// </summary>
    public int AdditionalProblemCount { get; init; }

    /// <summary>Any server needs attention (band != Healthy) — drives the ranking list vs the all-clear line.
    /// Deliberately NOT widened to include <see cref="UnknownCount"/>: the ranking is a list of specific
    /// servers to click into, and an unknown-status server cannot be ranked or clicked into, only counted.
    /// See <see cref="IsAllClear"/> for the property that gates the all-clear text.</summary>
    public bool HasProblems => WorstServers.Count > 0;

    /// <summary>
    /// True only when EVERY registered server is accounted for AND known-healthy — no ranked problems and
    /// no server whose status this cycle is simply unknown. #2753 review: before this, the all-clear text
    /// could read "All N servers healthy" while some of those N had no summary this cycle at all, which is
    /// an affirmative false claim, not an absent one — worse than the original undercount bug.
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
    /// The sentence that keeps the two figures from being read as one measurement — the desktop wording of
    /// the same disclaimer the service's <see cref="FleetDeadlockCoverage.WindowNote"/> carries for an API
    /// reader.
    ///
    /// <para><b>The two windows genuinely diverge and that is the point of saying so.</b>
    /// <see cref="TotalDeadlocks"/> is counted over the last hour, the same window the cards use; coverage
    /// is banded over the FIXED trailing seven days of collection health, because whether a reader works is
    /// a durable fact and the banding thresholds are themselves defined in DAYS — an hour-wide health
    /// window could not produce a band at all. A note claiming both were read in the same window would be
    /// this issue's own defect one level up: a surface asserting a scope it did not measure.</para>
    /// </summary>
    public const string DeadlockCoverageWindowNote =
        "Coverage bands each server's deadlock reader over the fixed trailing seven days of collection "
        + "health - whether the reader works at all, which is a durable fact - while the deadlock total "
        + "counts only the last hour. The two windows differ deliberately, and this coverage figure "
        + "therefore makes no claim about what was read in the last hour.";

    /// <summary>How the PostgreSQL arm was counted, appended after its count (#3539). Not an uncovered
    /// cause — these servers ARE in the total — but a reader is owed the instrument: a counter difference
    /// has no graph to show, and that target's own server tab is where the parsed deadlocks are. Names no
    /// tab by name, because a PostgreSQL target's deadlock grid is reached through that server's own tab
    /// rather than from here.
    ///
    /// <para>Every cause here is a VERB-FREE noun phrase, so one form reads correctly after both "1 server:"
    /// and "4 servers:" — an "N are ..." shape needs a second string the moment N is one, and the surface
    /// that forgets it prints "1 are PostgreSQL targets".</para></summary>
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
    /// The arm the service's fleet reader has no equivalent of: a registered server whose per-server
    /// summary read did not complete this cycle (<see cref="UnknownCount"/>). It is uncovered for the same
    /// reason a null band is — nothing was read FOR IT, so counting it as read is how a coverage figure
    /// becomes another number nobody can trust — but it is deliberately NOT folded into
    /// <see cref="DeadlockCollectorSilentCause"/>: that one sends the reader to a collector, and this one is
    /// the viewer's own read having failed, which is a different thing to go and look at.
    /// </summary>
    public const string DeadlockUnreportedCause =
        "no summary this cycle, so whether the deadlock collection works could not be classified either "
        + "way.";

    /// <summary>Whether there is a fleet for the coverage figure to qualify. False only on an empty fleet,
    /// where the whole roll-up panel is collapsed anyway — never as a way of hiding a complete reading.</summary>
    public bool HasDeadlockCoverage => DeadlockCoverage.ServersTotal > 0;

    /// <summary>
    /// True when <see cref="TotalDeadlocks"/> did not read every enabled server — the flag the coverage
    /// line's colour tracks. It tracks COVERAGE rather than the deadlock count's own severity: "read all 12
    /// enabled servers" beside a large count is good news about a bad number and must not be painted as part
    /// of the alarm.
    /// </summary>
    public bool DeadlockCoverageIsPartial => TotalsUnavailable || DeadlockCoverage.ServersRead < DeadlockCoverage.ServersTotal;

    /// <summary>
    /// The coverage beside the deadlock total, in the "Label: value" shape the rest of that row already
    /// uses. Rendered whenever there is a fleet, INCLUDING at full coverage.
    ///
    /// <para><b>Always, rather than only when short.</b> A line that appeared only on partial coverage would
    /// make its ABSENCE the load-bearing signal, which a reader has to already know the rule to read, and it
    /// would leave "zero, whole fleet measured" looking identical to "zero, from a build that reports no
    /// coverage at all" — the same defect one step out. Present unconditionally, it says which one this is.
    /// The web fleet page's tile made the same call for the same reason.</para>
    ///
    /// <para>It carries its own subject rather than reading as a bare "read 0 of 12 servers": the row it
    /// sits in is a <see cref="System.Windows.Controls.WrapPanel"/> of independently-labelled phrases, so an
    /// unlabelled one could wrap onto the next line under a different figure and read as qualifying that.</para>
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
    /// The hover detail behind <see cref="DeadlockCoverageText"/>: what the total is built from, only the
    /// causes that actually apply, and the two windows named against the figures they belong to.
    ///
    /// <para>DERIVED rather than assigned, for the reason
    /// <see cref="ServerSummaryItem.DeadlockSource"/> is: a settable string is one that can be omitted, or
    /// can drift from the counts it describes. Computed, the numbers and the sentence cannot disagree.</para>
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
    /// One cause, appended only when it applies, as "N server(s): what it is" — so a reader is not handed
    /// four actions when one is called for.
    ///
    /// <para>The ONE place a count becomes words here, which is what keeps the four arms from disagreeing
    /// about the noun. Nothing in the cause strings inflects, so this needs no second form for N = 1.</para>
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
    /// Rolls the per-server Overview cards up into the fleet view-model. The band counts,
    /// servers-with-failures, and worst-first ranking reduce the <paramref name="summaries"/> using #1426's
    /// card banding (no new bands); the blocking / deadlock totals come from the cross-server
    /// <paramref name="totals"/> SQL read. <paramref name="worstCount"/> caps the "Needs attention" list.
    ///
    /// <para><paramref name="totalServerCount"/> is the ENABLED fleet size — the servers the Overview builds
    /// cards for — and is what <see cref="TotalServers"/> reports. It defaults to <paramref name="summaries"/>'
    /// own count for callers (tests, mainly) that only ever pass a fully-loaded set, but the real caller
    /// MUST pass the enabled count explicitly: <paramref name="summaries"/> is only the servers whose
    /// per-server summary read succeeded THIS cycle (#2753 — a transient per-server read failure silently
    /// drops that server from <paramref name="summaries"/>, so deriving the fleet total from its count made
    /// the Overview's "Total Servers" wobble cycle to cycle while the sidebar, sourced from the registry,
    /// never moved).</para>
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
            TotalsUnavailable = totals is null,
            DeadlockCoverage = deadlockCoverage,
            WorstServers = worst,
            AdditionalProblemCount = Math.Max(0, problems.Count - worst.Count),
            AdditionalAdvisoryCount = problems.Skip(worst.Count).Count(s => ClassifyBand(s) == FleetHealthBand.Healthy && s.HasAdvisoryTile),
        };
    }

    /// <summary>
    /// How much of the fleet <see cref="TotalDeadlocks"/> read a deadlock source for, reduced from the SAME
    /// cards every other count here comes from, so the coverage and the total it qualifies reconcile by
    /// construction rather than by two reads agreeing (#3029).
    ///
    /// <para><paramref name="registeredTotal"/> is the denominator, not <paramref name="summaries"/>' own
    /// count. The SQL total is a cross-server COUNT over the whole store, so the denominator is the whole
    /// enabled fleet the Overview reads; a denominator that shrank to whatever loaded this cycle would report
    /// a smaller fleet than exists, which is a new wrong number in place of the old one rather than a fix.</para>
    ///
    /// <para><b>Only the arms <see cref="FleetDeadlockCoverage.IsCovered"/> names count as read</b> — every
    /// other arm, INCLUDING an enum value a later build adds and this switch has never heard of, lands in
    /// the silent bucket. A new source kind that inflated the read count would restore exactly the defect
    /// this exists to fix, where one that lands in an uncovered bucket merely attributes a real gap
    /// imprecisely. The PostgreSQL arm is covered AND tallied on its own (#3539): the sub-count names the
    /// instrument, the read count names the coverage.</para>
    ///
    /// <para>The three uncovered-or-read causes therefore need not sum to <paramref name="registeredTotal"/>:
    /// an enabled server with no summary this cycle is classified by none of them, and that shortfall is
    /// <see cref="UnknownCount"/> — stated in its own words by <see cref="UnknownStatusText"/> and by
    /// <see cref="DeadlockUnreportedCause"/>, rather than attributed to a cause it was not measured to
    /// have.</para>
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
    /// Collapses a card's health to one fleet band — REUSING #1426's banding, mirroring
    /// <see cref="ServerSummaryItem.CardBorderBrush"/>: offline collection → Offline; else the card's
    /// worst metric band (<see cref="ServerSummaryItem.OverallMetricSeverity"/>) maps Critical → Critical,
    /// Warning → Warning, and a stale collection (<see cref="ServerSummaryItem.CollectionStale"/>) is
    /// Warning too; otherwise Healthy. No new thresholds are introduced here.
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
    /// The worst-first ordering score — the SHARED <see cref="ServerHealthClassifier.FleetHealthScore"/> over
    /// the card's raw metrics: band rank dominates (Offline &gt; Critical &gt; Warning &gt; Healthy) in steps
    /// of 1000; within a band, how many card metrics are Critical / Warning, then the blocking + deadlock
    /// incident count as a tiebreak.
    /// </summary>
    public static long FleetHealthScore(ServerSummaryItem s) =>
        ServerHealthClassifier.FleetHealthScore(ClassifyBand(s), s.ToHealthMetrics());

    /// <summary>
    /// A short human reason for the ranking, built from the card's OWN metric displays so it never drifts
    /// from what the card shows. Offline states say so; otherwise it names the metrics that are Warning or
    /// Critical (CPU / Blocking / Deadlocks / Memory / Threads / Collectors), plus a stale-collection note.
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
    /// What <see cref="BuildReason"/> answers when it can name nothing — a card banded away from Healthy by a
    /// severity whose display the reason does not cover. It reads fine in the ranking, where every row is a
    /// problem server, and reads as an unexplained demand on a card, so the tooltip degrades to the band label
    /// rather than repeating it. Named so the two sides cannot drift apart on the spelling.
    /// </summary>
    public const string UnspecifiedReason = "Needs attention";

    /// <summary>The line every card tooltip ends on. The sidebar alert badge's tooltip has the same shape —
    /// the breakdown, then how to act on it — so the Overview card is not the surface that explains itself
    /// least; this one names the gesture the card actually supports.</summary>
    private const string CardTooltipAction = "Double-click the card to open this server's tab";

    /// <summary>
    /// The Overview card's status tooltip (#2422): the band the card's border is painted from, WHY it is in
    /// that band, and what to do next. Reported as "the card says Warning and will not say why" — the reader
    /// had to scan six metric rows hunting for the amber one, once per card, on a 57-server fleet.
    ///
    /// <para>It is <see cref="BuildReason"/>'s output verbatim, the same sentence the Needs Attention ranking
    /// already shows for that exact server. Re-deriving it here instead would forfeit the one property
    /// BuildReason exists for: it is built from the card's OWN metric displays, so it cannot disagree with the
    /// six rows the reader is looking at while they are looking at them.</para>
    /// </summary>
    public static string BuildStatusTooltip(ServerSummaryItem s)
    {
        ArgumentNullException.ThrowIfNull(s);

        return Headline(s) + "\n" + CardTooltipAction;
    }

    /// <summary>
    /// The tooltip's first line: what this card's state IS, in the words the card's own status line uses,
    /// followed by the reason when there is one to give.
    ///
    /// <para>It switches on <see cref="ServerSummaryItem.CardStatus"/> — the SAME discriminant
    /// <see cref="ServerSummaryItem.StatusDisplay"/> renders — rather than re-reading the flags underneath it.
    /// A tooltip that hangs off a word and then contradicts it is the defect this change exists to remove, and
    /// two independent readings of the same two flags is precisely how it comes back.</para>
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
    /// The band label, qualified by measured-metric coverage when the band folded over unmeasured metrics
    /// (#3528). The fold behind the band SKIPS Unknown, so an online server with five of six metrics
    /// structurally Unknown still bands Healthy — and this headline claimed "every metric on this card is
    /// inside its threshold" for it, an affirmative statement about five readings that were never taken.
    /// The qualifier is the web fleet card's, wording and gate alike ("1 of 6 measured", only when measured
    /// &lt; total), so the two surfaces read alike; a fully-measured card is unchanged.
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
            : headline + " · " + coverage;
    }

    /// <summary>"N of M measured" when the card banded over unmeasured metrics, else "" — the web fleet
    /// card's wording and gate (<c>metric_count &gt; 0 &amp;&amp; measured_metric_count &lt;
    /// metric_count</c>), over the card's own counts.</summary>
    private static string MeasuredCoveragePhrase(ServerSummaryItem s) =>
        s.MetricCount > 0 && s.MeasuredMetricCount < s.MetricCount
            ? $"{s.MeasuredMetricCount} of {s.MetricCount} measured"
            : "";

    /// <summary>
    /// A headline plus what the card can actually name — or the headline alone when it can name nothing.
    ///
    /// <para>Every arm that appends a reason goes through here, because a card CAN sit outside Healthy with
    /// nothing to say: a Blocking band raised by a long max-wait while the reason's own gate wants a non-zero
    /// event count, for one. Appending unguarded produces "Warning — Needs attention", which tells the reader
    /// exactly what they already knew and is how the ranking-only fallback reaches a card at all. Two arms had
    /// their own copy of the append and only one of them was guarded, which is the same lesson as
    /// <see cref="ServerCollectionStatus"/> one level down.</para>
    /// </summary>
    private static string WithReason(string headline, string separator, ServerSummaryItem s)
    {
        var reason = BuildReason(s);

        return reason == UnspecifiedReason ? headline : headline + separator + reason;
    }

    /// <summary>The words behind StatusDisplay's "Unknown" — a card whose freshness was never classified.</summary>
    private const string UnknownStatus = "Unknown: no collection status for this server";

    /// <summary>
    /// The problem servers among the Overview's cards — band != Healthy — kept in the order the caller handed
    /// them in, so the grid's chosen sort survives the filter. This is the SAME predicate <see cref="Build"/>
    /// uses to decide who is in the ranking and who counts toward <see cref="AdditionalProblemCount"/>, which
    /// is what makes "+52 more need attention" land on exactly 52 cards rather than on a second opinion.
    /// </summary>
    public static List<ServerSummaryItem> NeedsAttention(IEnumerable<ServerSummaryItem> summaries)
    {
        ArgumentNullException.ThrowIfNull(summaries);

        /* #7561: the same predicate as the web page's Needs attention filter: a band away from Healthy, or a Healthy server with a tile no band reads. */
        return summaries.Where(s => ClassifyBand(s) != FleetHealthBand.Healthy || s.HasAdvisoryTile).ToList();
    }

    /// <summary>
    /// The count shown beside the filter toggle while it is on. A filtered grid that looks like an unfiltered
    /// one is a worse defect than the one the filter fixes, so the active state carries its own arithmetic —
    /// including the all-clear case, which is otherwise an empty grid with nothing saying why.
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
