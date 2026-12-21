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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Common.DeadlockGraphProcessParser;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's deadlock grid row. Alert-consumed members live on the shared <see cref="DeadlockAlertRow"/> base, which Lite's
/// <c>DeadlockRow</c> also derives from. Only the grid-fetch extras stay here.
/// </summary>
public sealed class ViewerDeadlockRow : DeadlockAlertRow
{
    public DateTime CollectionTime { get; set; }
    public DateTime? DeadlockTime { get; set; }

    /// <summary>
    /// The best-effort victim plan (deadlocks.victim_query_plan_xml, #1368 / V7), resolved at collection time from the victim's
    /// sql_handle when the host sets CapturePlanXml. Often NULL, always NULL under Lite. Threaded onto every
    /// <see cref="DeadlockProcessDetail"/> parsed from this row.
    /// </summary>
    public string? VictimQueryPlanXml { get; set; }
}

/// <summary>
/// One parsed process inside a deadlock graph, one row per process of each <see cref="ViewerDeadlockRow"/>'s graph XML. The
/// parsing is the shared <see cref="DeadlockProcessInfo"/> / <see cref="DeadlockGraphProcessParser"/> (Common). The viewer adds
/// machine-local display getters (<see cref="ViewerTimeHelper.ForDisplay"/>) and the "View Victim Plan" gate. The walk is
/// CPU-bound XML work, so callers run <see cref="ParseFromRows"/> off the UI thread.
/// </summary>
public sealed class DeadlockProcessDetail : DeadlockProcessInfo
{
    public bool HasVictimQueryPlan => !string.IsNullOrEmpty(VictimQueryPlanXml);

    /// <summary>
    /// Whether "View Victim Plan" is active for this row. The victim plan is one per-deadlock plan copied onto every process
    /// row, so the item requires the row to be the victim and to carry a plan.
    /// </summary>
    public bool CanViewVictimPlan => IsVictim && HasVictimQueryPlan;

    /// <summary><c>deadlocks.deadlock_time</c> is the XE <c>@timestamp</c>, so it is naive UTC and
    /// converts through <see cref="ViewerTimeHelper.ForDisplay"/>.</summary>
    public string DeadlockTimeLocal
        => DeadlockTime is { } t ? ViewerTimeHelper.FormatForDisplay(t, "yyyy-MM-dd HH:mm:ss") : "";
    public string VictimDisplay => IsVictim ? "Victim" : "";
    public string WaitTimeFormatted => WaitTime > 0 ? $"{WaitTime:N0} ms" : "";

    /// <summary>The graph's <c>lasttranstarted</c> attribute, parsed from <c>deadlock_graph_xml</c> at read time. SQL Server
    /// writes it in its own local clock, so it converts through <see cref="ViewerDataService.FormatServerClock"/>, the other
    /// frame from <see cref="DeadlockTimeLocal"/>. No <c>CollectorColumn</c> declares it, so the clock-frame census cannot reach
    /// this pair.</summary>
    public string LastTranStartedLocal => ViewerDataService.FormatServerClock(LastTranStarted);

    /// <summary>
    /// Parses <see cref="ViewerDeadlockRow"/>s into per-process detail rows via <see cref="DeadlockGraphProcessParser"/>, threading
    /// each row's best-effort victim plan (#1368 / V7) onto every process it produces.
    /// </summary>
    public static List<DeadlockProcessDetail> ParseFromRows(List<ViewerDeadlockRow> rows)
        => DeadlockGraphProcessParser.Parse<DeadlockProcessDetail>(
            rows.Select(r => new DeadlockGraphInput(r.DeadlockGraphXml, r.DeadlockTime, r.VictimSqlText, r.VictimQueryPlanXml))).ToList();
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Recent deadlock events for one server. Windows on the collection prefix, newest deadlock first, capped at 50. Carries the
    /// graph XML and the best-effort victim plan (#1368 / V7) so the grid needs no second fetch.
    ///
    /// <para>Reads the base <c>deadlocks</c> table, not <c>v_deadlocks</c>: Postgres pins <c>SELECT *</c> in a view to the
    /// columns present at creation (V4), and V8 only moves the view with <c>ALTER VIEW ... SET SCHEMA</c>, so an upgraded
    /// store's view lacks the V7 <c>victim_query_plan_xml</c> column. The column is Darling-only (Lite's DuckDB view has none).</para>
    /// $1 server_id, $2 window start, $3 window end (naive UTC), on <c>deadlock_time</c>. $4 is the
    /// <see cref="EventWindowFloor"/> for $2, with no upper bound so a late-collected deadlock inside the window still lists.
    /// </summary>
    public const string RecentDeadlocksSql = """
        SELECT
            collection_time,
            deadlock_time,
            victim_process_id,
            victim_sql_text,
            deadlock_graph_xml,
            victim_query_plan_xml
        FROM deadlocks
        WHERE server_id = $1
        AND   deadlock_time > $2
        AND   deadlock_time <= $3
        AND   collection_time >= $4
        ORDER BY deadlock_time DESC
        LIMIT 50
        """;

    /// <summary>The grid's row cap: the newest 50 deadlocks. <see cref="RecentDeadlocksSql"/>'s LIMIT is the same number.</summary>
    public const int DeadlocksRowCap = 50;

    /// <summary>
    /// Where this server's deadlocks coverage starts for the window (<see cref="DataWindowFloor"/>, #4966): the later of its
    /// first collection and the table's retention edge, or its first row in the window if that is earlier. The grid windows on
    /// <c>deadlock_time</c>, which can reach before the coverage, so the caller names the earlier of this and the earliest
    /// deadlock shown (<see cref="ViewerEventDataStart.Of"/>). Null when the window holds no row and no logged run, and when it
    /// lies wholly before the coverage.
    /// </summary>
    public Task<DateTime?> GetDeadlocksDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("deadlocks"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>The raw deadlock rows for the window; the grid parses them into per-process detail rows.</summary>
    public async Task<List<ViewerDeadlockRow>> GetRecentDeadlocksAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<ViewerDeadlockRow>();

        await using var command = _dataSource.CreateCommand(RecentDeadlocksSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ViewerDeadlockRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeadlockTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                VictimProcessId = reader.IsDBNull(2) ? "" : reader.GetString(2),
                VictimSqlText = reader.IsDBNull(3) ? "" : reader.GetString(3),
                DeadlockGraphXml = reader.IsDBNull(4) ? "" : reader.GetString(4),
                VictimQueryPlanXml = reader.IsDBNull(5) ? null : reader.GetString(5),
            });
        }

        return rows;
    }
}
