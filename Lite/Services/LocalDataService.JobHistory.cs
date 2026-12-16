/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Linq;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Retained SQL Agent job-run history for the fleet Job History tab (issue #1433). Reads the archive
    /// view <c>v_job_history</c> (hot DuckDB + parquet, deduped by the collector's instance_id watermark),
    /// windowing on <c>run_datetime</c> — the time the job actually RAN — so "last N hours/days" means jobs
    /// that ran in that window (a first-run backfill of a year of history does NOT flood a short window the
    /// way a collection_time filter would). Long-runtime is computed reader-side via a per-job window
    /// function (a step_id 0 outcome row exceeding 2x its job's average successful-outcome duration, floored
    /// at 60s so tiny jobs never flag), and each row carries its job's last successful outcome run.
    /// <para>
    /// run_datetime is the monitored server's LOCAL wall clock (decoded from run_date/run_time), and the grid
    /// still shows it as stored — the time SSMS shows for the run — rather than re-converted. The WINDOW is
    /// another matter (#4966): "the last N hours" is an exact UTC span, so it is worked out on THAT server's
    /// clock (<see cref="GetServerClockAsync"/>, as the Default Trace read does) and not on the host's: a server
    /// in another zone used to shift the window by the zone difference. Per server, the SQL pre-filters on the
    /// server-local start of the span, widened by an hour, and each row's run time is converted to UTC with the
    /// clock at the run's own date (<see cref="JobHistoryRow.RunDateTimeUtc"/>) and held to the exact span. With
    /// no <paramref name="serverId"/> the read aggregates ALL servers (the tab default), one clock read and one
    /// bounded read per server, merged newest first by the real instant of each run and cut to
    /// <paramref name="limit"/>; with one it scopes to that server (the Server filter combo). A server with no
    /// collected clock yet is windowed on its open tab's clock, then on the machine's own
    /// (<see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/>, <see cref="ReadJobHistoryClockAsync"/>), which is
    /// what this read did for every server before. The Darling viewer's twin converts through the same
    /// clock and shows the instant in its display zone.
    /// </para>
    /// </summary>
    public Task<List<JobHistoryRow>> GetJobHistoryAsync(int hoursBack = 24, int limit = 1000, int? serverId = null) =>
        GetJobHistoryAsync(DateTime.UtcNow.AddHours(-hoursBack), limit, serverId);

    /// <summary>
    /// <see cref="GetJobHistoryAsync(int, int, int?)"/> over a window that starts at <paramref name="windowStartUtc"/> (a UTC
    /// instant) and runs to now, for a caller that works the start out once and hands the same instant to the read and to the
    /// data-start probe (<see cref="GetJobHistoryDataStartAsync"/>, #4966): the tab's note is worded against the window the rows
    /// were read over, so the two must not each take their own <c>DateTime.UtcNow</c>.
    /// <paramref name="openTabClocks"/> is the clock of each open server tab by server id, taken by the tab layer on the UI thread
    /// (the open tabs are UI objects, so this service never reaches into them): a server with no collected clock yet is windowed
    /// on its open tab's clock when it has one, then the machine's, the chain the Alert History tab uses.
    /// </summary>
    public async Task<List<JobHistoryRow>> GetJobHistoryAsync(
        DateTime windowStartUtc, int limit, int? serverId, IReadOnlyDictionary<int, ServerClock>? openTabClocks = null,
        DateTime? windowEndUtc = null, int? runStatus = null, string? category = null) =>
        (await GetJobHistoryWithClocksCoreAsync(windowStartUtc, limit, serverId, openTabClocks, windowEndUtc, runStatus, category, shareCapPerServer: false)).Rows;

    /// <summary>#8133: when set, the tab's All Servers read (<see cref="GetJobHistoryWithClocksAsync"/>) guarantees each server with rows in
    /// the window its share of the row cap (<see cref="JobHistoryCap.PerServerShare"/>) before the newest runs of the rest, so one busy server
    /// cannot fill the page alone. The other read overloads, the MCP tool's among them, never share: they read the newest runs of the whole fleet.</summary>
    internal bool ShareJobHistoryCapPerServer { get; set; }

    /// <summary>
    /// <see cref="GetJobHistoryAsync(DateTime, int, int?, IReadOnlyDictionary{int, ServerClock}?, DateTime?)"/> that also returns the clock it
    /// windowed each server on, by server id (#4966). The tab words the note for one server from <c>Clocks[serverId]</c>, so the note
    /// and the read share one clock read and cannot disagree on a clock that changed between two reads.
    /// <para>
    /// <paramref name="runStatus"/> (a <c>sysjobhistory</c> code, 0 Failed to 3 Canceled) and <paramref name="category"/> (exact, ignoring
    /// case) are applied in the SQL, ahead of each server's row cap and of the merged cap (#5703). The cap keeps the newest runs of the
    /// whole fleet, so one busy server fills it with its latest runs; a filter applied to those rows afterwards never saw an older
    /// failure on a quieter server, and the All Servers grid lost runs the single-server grid showed. They do not reach
    /// <c>job_stats</c>: the long-running flag and the last success come from the job's successful outcomes, whatever the grid is
    /// filtered to.
    /// </para>
    /// </summary>
    internal Task<(List<JobHistoryRow> Rows, IReadOnlyDictionary<int, ServerClock> Clocks)> GetJobHistoryWithClocksAsync(
        DateTime windowStartUtc, int limit, int? serverId, IReadOnlyDictionary<int, ServerClock>? openTabClocks = null,
        DateTime? windowEndUtc = null, int? runStatus = null, string? category = null) =>
        GetJobHistoryWithClocksCoreAsync(windowStartUtc, limit, serverId, openTabClocks, windowEndUtc, runStatus, category, ShareJobHistoryCapPerServer);

    /// <summary>The read behind <see cref="GetJobHistoryWithClocksAsync"/>; <paramref name="shareCapPerServer"/> is the per-call form of
    /// <see cref="ShareJobHistoryCapPerServer"/>, so a caller that must never share passes false whatever the tab set.</summary>
    private async Task<(List<JobHistoryRow> Rows, IReadOnlyDictionary<int, ServerClock> Clocks)> GetJobHistoryWithClocksCoreAsync(
        DateTime windowStartUtc, int limit, int? serverId, IReadOnlyDictionary<int, ServerClock>? openTabClocks,
        DateTime? windowEndUtc, int? runStatus, string? category, bool shareCapPerServer)
    {
        var serverIds = serverId.HasValue
            ? new List<int> { serverId.Value }
            : await ReadJobHistoryServerIdsAsync(windowStartUtc);

        var rows = new List<JobHistoryRow>();
        var clocks = new Dictionary<int, ServerClock>();
        foreach (var id in serverIds)
        {
            var clock = await ReadJobHistoryClockAsync(id, openTabClocks is not null && openTabClocks.TryGetValue(id, out var tabClock) ? tabClock : null);
            clocks[id] = clock;
            rows.AddRange(await ReadJobHistoryForServerAsync(id, clock, windowStartUtc, limit, windowEndUtc, runStatus, category));
        }

        /* #8133: with the share, every server with rows in the window is guaranteed its share of the cap before the newest runs of the
           rest, so one busy server cannot fill the page alone and a fleet under the cap comes back whole. Each server is still read to
           the cap; without the share the page is the newest runs of the whole fleet. */
        return (shareCapPerServer && !serverId.HasValue
            ? ApplyJobHistoryShare(ApplyJobHistoryWindow(rows, windowStartUtc, int.MaxValue, windowEndUtc), limit)
            : ApplyJobHistoryWindow(rows, windowStartUtc, limit, windowEndUtc), clocks);
    }

    /// <summary>
    /// #8133: the fleet cut with a guaranteed minimum per server. <paramref name="windowed"/> is the window's rows in page order; each
    /// server's first <see cref="JobHistoryCap.PerServerShare"/> of them (the cap over the servers present) come first, then the rest in
    /// page order, and the page is the first <paramref name="limit"/> of that, so a fleet under the cap is returned whole.
    /// </summary>
    internal static List<JobHistoryRow> ApplyJobHistoryShare(List<JobHistoryRow> windowed, int limit)
    {
        var share = JobHistoryCap.PerServerShare(limit, windowed.Select(r => r.ServerId).Distinct().Count());
        var seen = new Dictionary<int, int>();
        var guaranteed = new List<JobHistoryRow>();
        var rest = new List<JobHistoryRow>();
        foreach (var row in windowed)
        {
            var rank = seen.GetValueOrDefault(row.ServerId) + 1;
            seen[row.ServerId] = rank;
            (rank <= share ? guaranteed : rest).Add(row);
        }

        /* The choice is share-first; the page itself stays in the window's newest-first order, the way the Darling read re-sorts its cut. */
        var chosen = new HashSet<JobHistoryRow>(guaranteed.Concat(rest).Take(Math.Max(limit, 0)), ReferenceEqualityComparer.Instance);
        return windowed.Where(chosen.Contains).ToList();
    }

    /// <summary>This machine's zone, the last clock in the Job History chain. A seam for the tests, which name a fixed zone so a
    /// fallback to UTC cannot pass on a host that happens to run in UTC; the product never sets it.</summary>
    internal TimeZoneInfo MachineZone { get; set; } = TimeZoneInfo.Local;

    /// <summary>
    /// Every server with a run at or after the earliest server-local instant any server's pre-filter can start at: the
    /// window's UTC start less 12 hours (the westernmost zone, UTC-12) and the hour the pre-filter widens by. A server
    /// whose own window starts later is found here too and its own read narrows it; the list is where the per-server
    /// reads and clock reads come from, so a server with no run that recent costs neither.
    /// </summary>
    private async Task<List<int>> ReadJobHistoryServerIdsAsync(DateTime windowStartUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT DISTINCT server_id
FROM v_job_history
WHERE run_datetime >= $1
ORDER BY server_id";
        command.Parameters.Add(new DuckDBParameter { Value = windowStartUtc.AddHours(-13) });

        var ids = new List<int>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            ids.Add((int)ToInt64(reader.GetValue(0)));

        return ids;
    }

    /// <summary>
    /// The Job History tab's known Server choices (#5703): the configured servers the job history collector runs on, by the name the
    /// grid's Server column speaks (the same <see cref="ServerConnection.DisplayNameWithIntent"/> the tab's display-name map holds),
    /// keyed by the server id the collector stores its rows under. The collector's own rule decides
    /// (<see cref="PerformanceMonitor.Collectors.JobHistoryCollector.CollectsOn"/>): a disabled server is not collected and an Azure SQL
    /// Database has no SQL Agent, so neither can have job history; Amazon RDS and Azure SQL Managed Instance run SQL Agent and stay. A
    /// server with runs in the window is still offered, from the rows. Lite monitors SQL Server only, so there is no engine kind.
    /// </summary>
    /// <param name="servers">The configured servers.</param>
    /// <param name="engineEditionOf">A server's engine edition (the live status, else the remembered one), or unknown (0).</param>
    internal static Dictionary<int, string> BuildJobHistoryChoiceMap(IEnumerable<ServerConnection> servers, Func<ServerConnection, int> engineEditionOf)
    {
        var map = new Dictionary<int, string>();
        foreach (var server in servers)
        {
            if (PerformanceMonitor.Collectors.JobHistoryCollector.CollectsOn(server.IsEnabled, null, engineEditionOf(server)))
            {
                map[RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server))] = server.DisplayNameWithIntent;
            }
        }

        return map;
    }

    /// <summary>
    /// Every distinct job category with a run in the window (#5703): the Job History tab's Category drop-down choices. A read of its
    /// own, with no row cap and no Status or Category filter, because the grid's read keeps the newest runs of the whole fleet and a
    /// busy server fills that cap, so a quieter server's categories would otherwise reach the drop-down only after a Status filter
    /// surfaced them. The bounds are the pre-filter's zone slack, the one <see cref="ReadJobHistoryServerIdsAsync"/> uses: the stored
    /// <c>run_datetime</c> is a server's wall clock, UTC-12 to UTC+14 from the UTC window, plus the hour the per-server read widens by.
    /// A category whose only run sits in that margin can be offered, which costs an empty grid and never a missing choice. With
    /// <paramref name="serverId"/> the read is that server's, so the drop-down is not offered a category only another server has (a pick
    /// that would give an empty grid); without it the read is fleet-wide.
    /// </summary>
    /// <param name="windowStartUtc">The window's start: the instant the grid's read takes.</param>
    /// <param name="windowEndUtc">The window's end for a range that ended in the past, else null.</param>
    /// <param name="serverId">The one server to read, or null for every server.</param>
    public async Task<List<string>> GetJobHistoryCategoriesAsync(DateTime windowStartUtc, DateTime? windowEndUtc = null, int? serverId = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var endClause = windowEndUtc.HasValue ? "\nAND   run_datetime <= $2" : string.Empty;
        var serverClause = serverId.HasValue ? $"\nAND   server_id = ${(windowEndUtc.HasValue ? 3 : 2)}" : string.Empty;
        command.CommandText = $@"
SELECT DISTINCT category_name
FROM v_job_history
WHERE run_datetime >= $1{endClause}{serverClause}
AND   category_name IS NOT NULL
AND   category_name <> ''
ORDER BY category_name";
        command.Parameters.Add(new DuckDBParameter { Value = windowStartUtc.AddHours(-13) });
        if (windowEndUtc is { } end)
        {
            command.Parameters.Add(new DuckDBParameter { Value = end.AddHours(15) });
        }

        if (serverId is { } server)
        {
            command.Parameters.Add(new DuckDBParameter { Value = server });
        }

        var categories = new List<string>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            categories.Add(reader.GetString(0));
        }

        return categories;
    }

    /// <summary>
    /// The clock one server's window is worked out on (#4966): its collected clock (<see cref="GetServerClockAsync"/>),
    /// else its open tab's (<paramref name="openTabClock"/>, which the tab layer hands in, since the open tabs are UI objects),
    /// else the machine's, the chain the Alert History tab uses
    /// (<see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/>). A clock read that fails leaves the server on
    /// the next clock in the chain rather than failing every server's runs, as <c>AlertsHistoryTab.ReadCollectedClocksAsync</c>
    /// does. The tab's note is worded on this same clock for a single server.
    /// </summary>
    internal async Task<ServerClock> ReadJobHistoryClockAsync(int serverId, ServerClock? openTabClock = null)
    {
        ServerClock? collected = null;
        try
        {
            collected = await GetServerClockAsync(serverId);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Debug("JobHistory", $"Server clock read failed for server {serverId}, its window takes its open tab's or the machine's clock: {ex.Message}");
        }

        return ServerTimeHelper.ClockForServer(collected, openTabClock, MachineZone, DateTime.UtcNow);
    }

    /// <summary>
    /// Where the job history's coverage starts for the window, over the servers in <paramref name="serverIds"/> (#4966): the
    /// earlier of the servers' own answers from the shared probe (<see cref="GetQueryWindowFloorAsync"/> over
    /// <see cref="QueryWindowRelation.JobHistory"/>: the later of a server's first collection and the table's retention edge, or its
    /// first row or run in the window if that is earlier). Job history is an event surface: the first collection copies the
    /// history msdb already holds, so a run's own time can sit long before the coverage this names, and the caller words the
    /// note from the earlier of this and the earliest run it shows (<c>ServerTab.EarlierOfFloorAndRowShown</c>).
    /// <para>The probe has no all-servers form, so with a null <paramref name="serverId"/> this reads the server set itself: the servers
    /// with a job row or a logged job_history run in the window (<see cref="JobHistoryViewerServersSql"/>). The work is
    /// bounded three ways: only those servers are asked (never every server the store has ever seen); they are asked one after another on the one probe connection, and the loop stops at the first server whose coverage
    /// reaches the window's start, because the earliest coverage cannot be later than that (<see cref="EarliestCoverageAsync"/>);
    /// and a window no longer than the 90-minute slack makes no call at all (the tab's guard, <c>ServerTab.ProbeWindowFloorOrNullAsync</c>).
    /// A probe that throws for any one server fails the whole answer, so the caller shows no note: a floor worked out from some of the
    /// servers could name a time later than the one a server it never reached covers.</para>
    /// </summary>
    /// <param name="serverId">The one server the tab shows, or null for All Servers.</param>
    /// <param name="startUtc">The window's start, the instant the read took (<see cref="GetJobHistoryAsync(DateTime, int, int?, IReadOnlyDictionary{int, ServerClock}?)"/>).</param>
    /// <param name="endUtc">The window's end.</param>
    public async Task<DateTime?> GetJobHistoryDataStartAsync(int? serverId, DateTime startUtc, DateTime endUtc)
    {
        IReadOnlyCollection<int> asked = serverId is int one ? [one] : await ReadJobHistoryViewerServerIdsAsync(startUtc, endUtc);
        return await EarliestCoverageAsync(asked, id => GetQueryWindowFloorAsync(QueryWindowRelation.JobHistory, id, startUtc, endUtc), startUtc);
    }

    /// <summary>The servers the All Servers note asks: those with a job row or a logged job_history run in [start, end], the rule the
    /// Darling viewer's probe counts a server by. Read here and not taken from the Server combo.</summary>
    private const string JobHistoryViewerServersSql = @"
SELECT DISTINCT server_id
FROM
(
    SELECT server_id FROM v_job_history WHERE collection_time >= $1 AND collection_time <= $2
    UNION
    SELECT server_id FROM v_collection_log WHERE collector_name = 'job_history' AND collection_time >= $1 AND collection_time <= $2
) AS u
ORDER BY server_id";

    private async Task<List<int>> ReadJobHistoryViewerServerIdsAsync(DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = JobHistoryViewerServersSql;
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });

        var ids = new List<int>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            ids.Add((int)ToInt64(reader.GetValue(0)));

        return ids;
    }

    /// <summary>
    /// The earliest answer of <paramref name="probe"/> over <paramref name="serverIds"/>: null when no server answers (a server
    /// with nothing in the window answers null), else the earliest instant any server's coverage starts at. Servers are asked in
    /// order, and the loop returns <paramref name="startUtc"/> at the first server that answers at or before it: that server
    /// covers the whole window, so no later one can name an earlier start, and the rest are not asked. A probe that throws
    /// propagates. <c>internal static</c> with the probe passed in, so the tests count the calls it makes.
    /// </summary>
    internal static async Task<DateTime?> EarliestCoverageAsync(IEnumerable<int> serverIds, Func<int, Task<DateTime?>> probe, DateTime startUtc)
    {
        DateTime? earliest = null;
        foreach (var id in serverIds)
        {
            if (await probe(id) is not DateTime floor)
            {
                continue;
            }

            if (floor <= startUtc)
            {
                return startUtc;
            }

            if (earliest is null || floor < earliest)
            {
                earliest = floor;
            }
        }

        return earliest;
    }

    /// <summary>
    /// The exact window, after the server-local to UTC conversion: keeps the runs at or after
    /// <paramref name="windowStartUtc"/> (each server's SQL pre-filter is widened by an hour, so a run just before the
    /// window can still be in the set), orders them newest first by their real instant (two servers' stored wall clocks
    /// are in different zones, so the raw order is not the order the runs happened in), and keeps the newest
    /// <paramref name="limit"/>. The server id is the last tie-break so the order is the same on every read. A
    /// <paramref name="windowEndUtc"/> (#5562) is exclusive and is applied in the SQL before each server's row cap
    /// (<see cref="ReadJobHistoryForServerAsync"/>); the check here is the exact one after the server-local to UTC conversion.
    /// </summary>
    internal static List<JobHistoryRow> ApplyJobHistoryWindow(List<JobHistoryRow> rows, DateTime windowStartUtc, int limit, DateTime? windowEndUtc = null)
    {
        return rows
            .Where(r => r.RunDateTimeUtc is { } runUtc && runUtc >= windowStartUtc && (windowEndUtc is not { } end || runUtc < end))
            .OrderByDescending(r => r.RunDateTimeUtc)
            .ThenByDescending(r => r.InstanceId)
            .ThenByDescending(r => r.ServerId)
            .Take(Math.Max(limit, 0))
            .ToList();
    }

    /// <summary>One server's runs: the newest <paramref name="limit"/> at or after the server-local start of the window,
    /// each with its run time converted to UTC through <paramref name="clock"/>. Not yet held to the exact window.</summary>
    private async Task<List<JobHistoryRow>> ReadJobHistoryForServerAsync(int serverId, ServerClock clock, DateTime windowStartUtc, int limit, DateTime? windowEndUtc, int? runStatus, string? category)
    {
        var readLimit = limit;
        var items = await ReadJobHistoryForServerOnceAsync(serverId, clock, windowStartUtc, readLimit, windowEndUtc, runStatus, category);
        if (windowEndUtc is not { } end || limit <= 0)
        {
            return items;
        }

        /* #5562: the SQL end bound is the server-local end widened by an hour (a daylight-saving change next to the end
           moves the stored wall clock by an hour against the instant), so runs in that margin can sit among the newest rows
           and displace runs inside the window from the cap. The margin runs are the newest ones: while the read came back
           full and holds fewer than <c>limit</c> runs inside the window, read again with room for the missing
           ones, so the cap lands on the window. A read that came back short has reached the oldest row, so it is complete. */
        while (items.Count >= readLimit)
        {
            var inside = items.Count(r => r.RunDateTimeUtc is { } runUtc && runUtc < end);
            if (inside >= limit)
            {
                break;
            }

            readLimit += limit - inside;
            items = await ReadJobHistoryForServerOnceAsync(serverId, clock, windowStartUtc, readLimit, windowEndUtc, runStatus, category);
        }

        return items;
    }

    private async Task<List<JobHistoryRow>> ReadJobHistoryForServerOnceAsync(int serverId, ServerClock clock, DateTime windowStartUtc, int limit, DateTime? windowEndUtc, int? runStatus, string? category)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* The server-local start of the exact UTC window: job_stats' lower bound, so the per-job average and last
           success cover the window the way they always have. base pre-filters an hour earlier, which covers a
           daylight-saving change inside the span; ApplyJobHistoryWindow drops what that lets in (#4966). */
        var statsStart = clock.ToServerLocal(windowStartUtc);
        var preFilterStart = statsStart.AddHours(-1);

        /* #5562 (R6): a window that ended before now has a real END bound, in the SQL and ahead of the row cap, so the cap
           counts the runs inside the window, not the newer ones after it. The bound is exclusive, on the server-local wall
           clock, widened an hour like the start; the exact instant check and the margin re-read are ReadJobHistoryForServerAsync's. */
        var endClause = windowEndUtc.HasValue ? "AND   run_datetime < $5" : string.Empty;

        /* #5703: Status and Category filter base (the rows the cap counts) and never job_stats. Their parameters follow the end bound's. */
        var nextParameter = windowEndUtc.HasValue ? 6 : 5;
        var statusClause = runStatus.HasValue ? $"AND   run_status = ${nextParameter++}" : string.Empty;
        var categoryClause = string.IsNullOrWhiteSpace(category) ? string.Empty : $"AND   lower(category_name) = lower(${nextParameter++})";

        /* #4229 (Darling parity): the per-job average/max used to run as a window function OVER every step
           row the window matched, forcing a full sort/aggregate of the whole set before ORDER BY/LIMIT could
           trim it. job_stats computes it once per (server_id, job_id) with a GROUP BY over just the step_id-0
           SUCCESS rows, filtered by the same window/server predicates as base; base's own ORDER BY/LIMIT then
           runs unencumbered by any aggregation, and the join attaches the per-job figures to only the rows
           that survive it. Row selection and values are unchanged — see
           ViewerDataService.JobHistory.cs's BuildJobHistorySql for the full argument, identical here. */
        command.CommandText = $@"
WITH job_stats AS (
    SELECT
        server_id,
        job_id,
        AVG(run_duration_seconds) AS avg_success_duration,
        MAX(run_datetime) AS last_success_run
    FROM v_job_history
    WHERE step_id = 0
    AND   run_status = 1
    AND   run_datetime >= $3
    {endClause}
    AND   server_id = $2
    GROUP BY server_id, job_id
),
base AS (
    SELECT
        collection_time,
        server_id,
        server_name,
        instance_id,
        job_id,
        job_name,
        job_enabled,
        category_name,
        step_id,
        step_name,
        run_status,
        run_status_desc,
        run_datetime,
        run_duration_seconds,
        retries_attempted,
        message
    FROM v_job_history
    WHERE run_datetime >= $1
    {endClause}
    {statusClause}
    {categoryClause}
    AND   server_id = $2
    ORDER BY run_datetime DESC, instance_id DESC
    LIMIT $4
)
SELECT
    base.collection_time,
    base.server_id,
    base.server_name,
    base.instance_id,
    base.job_id,
    base.job_name,
    base.job_enabled,
    base.category_name,
    base.step_id,
    base.step_name,
    base.run_status,
    base.run_status_desc,
    base.run_datetime,
    base.run_duration_seconds,
    base.retries_attempted,
    base.message,
    job_stats.last_success_run,
    CASE
        WHEN base.step_id = 0
        AND  job_stats.avg_success_duration IS NOT NULL
        AND  job_stats.avg_success_duration > 0
        AND  base.run_duration_seconds > job_stats.avg_success_duration * 2
        AND  base.run_duration_seconds > 60
        THEN TRUE
        ELSE FALSE
    END AS is_long_running
FROM base
LEFT JOIN job_stats
    ON  job_stats.server_id = base.server_id
    AND job_stats.job_id = base.job_id
ORDER BY base.run_datetime DESC, base.instance_id DESC";

        command.Parameters.Add(new DuckDBParameter { Value = preFilterStart });
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = statsStart });
        command.Parameters.Add(new DuckDBParameter { Value = limit });
        if (windowEndUtc.HasValue)
        {
            command.Parameters.Add(new DuckDBParameter { Value = clock.ToServerLocal(windowEndUtc.Value).AddHours(1) });
        }

        if (runStatus.HasValue)
        {
            command.Parameters.Add(new DuckDBParameter { Value = runStatus.Value });
        }

        if (!string.IsNullOrWhiteSpace(category))
        {
            command.Parameters.Add(new DuckDBParameter { Value = category });
        }

        var items = new List<JobHistoryRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* The stored wall clock stays as it is for the grid; the instant is the same time through the server's clock at
               the run's own date, so a run on the far side of a daylight-saving change is not an hour off (#4966). */
            DateTime? runDateTime = reader.IsDBNull(12) ? null : reader.GetDateTime(12);
            items.Add(new JobHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                ServerId = (int)ToInt64(reader.GetValue(1)),
                ServerName = reader.GetString(2),
                InstanceId = ToInt64(reader.GetValue(3)),
                JobId = reader.GetString(4),
                JobName = reader.GetString(5),
                JobEnabled = reader.GetBoolean(6),
                CategoryName = reader.IsDBNull(7) ? null : reader.GetString(7),
                StepId = (int)ToInt64(reader.GetValue(8)),
                StepName = reader.IsDBNull(9) ? null : reader.GetString(9),
                RunStatus = (int)ToInt64(reader.GetValue(10)),
                RunStatusDesc = reader.IsDBNull(11) ? null : reader.GetString(11),
                RunDateTime = runDateTime,
                RunDateTimeUtc = runDateTime.HasValue ? clock.ToUtc(runDateTime.Value) : null,
                RunDurationSeconds = ToInt64(reader.GetValue(13)),
                RetriesAttempted = (int)ToInt64(reader.GetValue(14)),
                Message = reader.IsDBNull(15) ? null : reader.GetString(15),
                LastSuccessfulRun = reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                IsLongRunning = !reader.IsDBNull(17) && reader.GetBoolean(17),
            });
        }

        return items;
    }

    /// <summary>
    /// The latest SQL Agent status snapshot per server (issue #1433 Phase 2) — Running/Stopped, startup
    /// type, and next scheduled run — read from <c>v_agent_status</c> (the newest row per server via a window
    /// function). The archive view, not the hot table: <c>ever_seen_running</c> asks about every stored row, and
    /// the hot table alone loses the rows that archival (after 7 days, or at the 512 MB reset) moved to Parquet,
    /// so a stopped Agent would read as one that never ran. With no <paramref name="serverId"/> it returns one
    /// row per server (the fleet header summary); with one it returns just that server's row (the
    /// Server-filtered header). The Job History tab shows this in its header; the "Agent Not Running" alert
    /// (Darling) reads the same data.
    /// </summary>
    public async Task<List<AgentStatusRow>> GetAgentStatusAsync(int? serverId = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var serverFilter = serverId.HasValue ? "WHERE server_id = $1" : string.Empty;

        /* collection_time comes back so the caller can refuse to present a stale reading as current, and
           ever_seen_running so it can tell "Agent is off right now" apart from "this server has never run
           Agent" — a container built without it, Express, a Linux-minimal image. Without those two columns a
           header can only say "Stopped", which is misleading on the second case and wrong on the first. */
        command.CommandText = $@"
SELECT
    server_id,
    server_name,
    agent_running,
    agent_status_desc,
    agent_startup_desc,
    next_scheduled_run,
    collection_time,
    ever_seen_running
FROM (
    SELECT
        server_id,
        server_name,
        agent_running,
        agent_status_desc,
        agent_startup_desc,
        next_scheduled_run,
        collection_time,
        MAX(CASE WHEN agent_running THEN 1 ELSE 0 END) OVER (PARTITION BY server_id) = 1 AS ever_seen_running,
        ROW_NUMBER() OVER (PARTITION BY server_id ORDER BY collection_time DESC) AS rn
    FROM v_agent_status
    {serverFilter}
) t
WHERE rn = 1
ORDER BY server_name";

        if (serverId.HasValue)
            command.Parameters.Add(new DuckDBParameter { Value = serverId.Value });

        var items = new List<AgentStatusRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new AgentStatusRow
            {
                ServerId = (int)ToInt64(reader.GetValue(0)),
                ServerName = reader.GetString(1),
                AgentRunning = reader.GetBoolean(2),
                AgentStatusDesc = reader.IsDBNull(3) ? null : reader.GetString(3),
                AgentStartupDesc = reader.IsDBNull(4) ? null : reader.GetString(4),
                NextScheduledRun = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                CollectionTime = reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                EverSeenRunning = !reader.IsDBNull(7) && reader.GetBoolean(7),
            });
        }

        return items;
    }
}

/// <summary>
/// One retained job-history row for the Job History tab — a single <c>sysjobhistory</c> row (a step or the
/// step_id 0 job-outcome). Display helpers mirror <see cref="RunningJobRow"/>'s duration/local-time
/// formatting; the boolean flags drive the grid's failure / long-runtime / retry color-coding.
/// </summary>
public class JobHistoryRow
{
    public DateTime CollectionTime { get; set; }
    public int ServerId { get; set; }
    public string ServerName { get; set; } = "";
    public long InstanceId { get; set; }
    public string JobId { get; set; } = "";
    public string JobName { get; set; } = "";
    public bool JobEnabled { get; set; }
    public string? CategoryName { get; set; }
    public int StepId { get; set; }
    public string? StepName { get; set; }
    public int RunStatus { get; set; }
    public string? RunStatusDesc { get; set; }
    /// <summary>The run's time as <c>sysjobhistory</c> stored it: the SERVER's own wall clock, which is what the grid shows.</summary>
    public DateTime? RunDateTime { get; set; }

    /// <summary><see cref="RunDateTime"/> as naive UTC (#4966): the stored wall clock through its server's clock at the run's own date.
    /// What the Job History window and its newest-first order use, so runs of servers in different zones compare by when
    /// they happened. Not shown in the grid, which keeps the server's wall clock. Null when the run has no time.</summary>
    public DateTime? RunDateTimeUtc { get; set; }

    public long RunDurationSeconds { get; set; }
    public int RetriesAttempted { get; set; }
    public string? Message { get; set; }
    public DateTime? LastSuccessfulRun { get; set; }
    public bool IsLongRunning { get; set; }

    /// <summary>The clock of this run's server, stamped by the Job History tab from the read's clocks (#6137); null on a row nothing
    /// stamped, which then reads as UTC wherever it must be converted.</summary>
    public ServerClock? Clock { get; set; }

    /// <summary>True when the list this row sits in holds runs of several servers (#6137), stamped by the Job History tab. Server time
    /// cannot apply across servers, so every row of such a list reads in this machine's time (<see cref="PerformanceMonitor.Ui.MultiServerTime"/>).</summary>
    public bool MixedServers { get; set; }

    /// <summary><see cref="LastSuccessfulRun"/> as naive UTC through <see cref="Clock"/>: what its column sorts on, so runs of servers in
    /// different zones order by when they happened (#6137).</summary>
    public DateTime? LastSuccessfulRunUtc => LastSuccessfulRun is { } t ? (Clock ?? ServerClock.Utc).ToUtc(t) : null;

    /// <summary>A server-clock time as the grid shows it (#6137): as-is (the time SSMS shows) in Server time for a list of one server,
    /// else the instant on the one clock the header names: UTC, or this machine's time (also for Server time over several servers).</summary>
    private string Shown(DateTime? serverWall, DateTime? utc)
    {
        if (serverWall is not { } wall)
        {
            return "";
        }

        var mode = PerformanceMonitor.Ui.MultiServerTime.EffectiveMode(ServerTimeHelper.CurrentDisplayMode, MixedServers);
        if (mode == PerformanceMonitor.Ui.TimeDisplayMode.ServerTime)
        {
            return wall.ToString("yyyy-MM-dd HH:mm:ss");
        }

        var instant = utc ?? (Clock ?? ServerClock.Utc).ToUtc(wall);
        var zone = mode == PerformanceMonitor.Ui.TimeDisplayMode.UTC ? TimeZoneInfo.Utc : TimeZoneInfo.Local;
        return PerformanceMonitor.Ui.DisplayZone.ToDisplay(instant, zone).ToString("yyyy-MM-dd HH:mm:ss");
    }

    /// <summary>run_datetime is the server's local wall clock; shown as-is (the time SSMS shows) for one server in Server time, and
    /// otherwise on the one clock the header names (#6137).</summary>
    public string RunTimeLocal => Shown(RunDateTime, RunDateTimeUtc);

    public string DurationFormatted => FormatDuration(RunDurationSeconds);

    public string StepDisplay => StepId == 0
        ? "(Job outcome)"
        : $"{StepId}: {StepName}";

    public string RetriesDisplay => RetriesAttempted > 0 ? RetriesAttempted.ToString() : "";

    public string JobEnabledDisplay => JobEnabled ? "Yes" : "No";

    public bool IsFailed => RunStatus == 0;
    public bool IsSucceeded => RunStatus == 1;
    public bool IsRetry => RunStatus == 2;
    public bool IsCanceled => RunStatus == 3;

    private static string FormatDuration(long seconds)
    {
        if (seconds < 60) return $"{seconds}s";
        if (seconds < 3600) return $"{seconds / 60}m {seconds % 60}s";
        return $"{seconds / 3600}h {(seconds % 3600) / 60}m";
    }
}

/// <summary>
/// The latest SQL Agent status snapshot for one server (issue #1433 Phase 2) — drives the Job History tab
/// header, and Darling's "Agent Not Running" alert reads the same collected data (Lite raises no such alert
/// itself). next_scheduled_run is the server's local wall clock (from
/// msdb), shown as-is like the job run times.
/// </summary>
public class AgentStatusRow
{
    public int ServerId { get; set; }
    public string ServerName { get; set; } = "";
    public bool AgentRunning { get; set; }
    public string? AgentStatusDesc { get; set; }
    public string? AgentStartupDesc { get; set; }
    public DateTime? NextScheduledRun { get; set; }

    /// <summary>When this snapshot was collected. Null only on a row that predates the column being read.</summary>
    public DateTime? CollectionTime { get; set; }

    /// <summary>Has SQL Agent been observed RUNNING on this server at any point in retained history? False for a
    /// target where Agent is off by design — a container built without it, Express, a Linux-minimal image.</summary>
    public bool EverSeenRunning { get; set; }

    /// <summary>A reading older than this is not presented as current. Mirrors the headless service's
    /// <c>StaleWindow</c>, so both surfaces refuse to judge on the same age of data — now literally, via
    /// the shared constant rather than a numerically-equal copy (#2794).</summary>
    public static readonly TimeSpan StaleWindow =
        TimeSpan.FromMinutes(ServerHealthThresholds.CollectionStoppedMinutesDefault);

    /// <summary>True when the newest snapshot is too old to describe the server right now — collection stopped,
    /// the server went away, or the collector is failing. A stale reading must never render as a current state.</summary>
    public bool IsStale => CollectionTime is null || DateTime.UtcNow - CollectionTime.Value >= StaleWindow;

    /// <summary>
    /// What to SHOW for Agent, which is not the same question as what the last row said.
    ///
    /// <para>Three cases the old <c>Running</c>/<c>Stopped</c> pair collapsed wrongly. A stale reading is
    /// <c>unknown</c>, not "Stopped" — a server nobody has collected from in days is not evidence Agent is
    /// down. A server where Agent has NEVER been seen running is <c>not present</c>, not "Stopped" — nothing
    /// stopped, the target simply does not run Agent, and Lite/Darling collect in-process so nothing here
    /// depends on it. Only a fresh reading on a server that HAS run Agent is a genuine "Stopped".</para>
    /// </summary>
    public string StatusDisplay =>
        IsStale ? "unknown (stale)"
        : AgentRunning ? "Running"
        : EverSeenRunning ? (AgentStatusDesc ?? "Stopped")
        : "not present";

    /// <summary>Does this row warrant the attention (red) treatment? Only a fresh, genuinely-stopped Agent on a
    /// server that runs one. Stale and never-present are neutral — they are absence of signal, not a problem.</summary>
    public bool IsAgentProblem => !IsStale && !AgentRunning && EverSeenRunning;

    /// <summary><c>agent_status.next_scheduled_run</c> is the monitored server's own local wall clock, and
    /// this shows it as-is — not converted to the selected display mode — matching
    /// <see cref="JobHistoryRow.RunTimeLocal"/> in this file. Darling's read of the same column de-skews it
    /// to UTC in SQL and then converts, so the two SKUs present this grid differently on purpose in
    /// Darling's case and by inheritance here; the frame is stated at the property rather than only in the
    /// class summary because that is where a reader checks it.</summary>
    public string NextScheduledRunLocal => NextScheduledRun?.ToString("yyyy-MM-dd HH:mm:ss") ?? "None scheduled";
}
