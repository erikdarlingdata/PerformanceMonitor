/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One retained job-history row for the Job History tab (issue #1433) — a single collected
/// <c>sysjobhistory</c> row (a step or the step_id 0 job-outcome). The Darling twin of Lite's
/// <c>JobHistoryRow</c>: the same duration / step / retry display helpers and the same failure /
/// long-runtime / retry flags for the grid's color-coding. run_datetime is the monitored server's LOCAL
/// wall clock, so <see cref="ViewerDataService.GetJobHistoryAsync"/> converts it to naive-UTC in C# with the
/// server's <see cref="ServerClock"/> before it reaches this row — exactly like the Default Trace reader
/// (#4766) — so <see cref="RunTimeLocal"/> sorts consistently with every other viewer grid and renders through
/// <see cref="ViewerTimeHelper.ForDisplay"/>, as the plain wall time: a stored server-local time cannot say which pass
/// of the repeated autumn hour it was, so it never takes the offset suffix a real instant does.
/// </summary>
public sealed class ViewerJobHistoryRow
{
    public int ServerId { get; init; }

    /// <summary>The operator's display alias when one is registered, the raw collected name otherwise
    /// (#2126 — the Server column and filter combo show the same names every other tab does).</summary>
    public string ServerName { get; init; } = "";

    public long InstanceId { get; init; }
    public string JobId { get; init; } = "";
    public string JobName { get; init; } = "";
    public bool JobEnabled { get; init; }
    public string? CategoryName { get; init; }
    public int StepId { get; init; }
    public string? StepName { get; init; }
    public int RunStatus { get; init; }
    public string? RunStatusDesc { get; init; }

    /// <summary>run_datetime as naive UTC: the stored server-local time converted with the server's
    /// <see cref="ServerClock"/> (its time zone where known, else its offset), so a run on either side of a
    /// daylight-saving change lands at its real UTC time (#4766).</summary>
    public DateTime? RunDateTimeUtc { get; init; }

    public long RunDurationSeconds { get; init; }
    public int RetriesAttempted { get; init; }
    public string? Message { get; init; }
    public DateTime? LastSuccessfulRunUtc { get; init; }
    public bool IsLongRunning { get; init; }

    /// <summary>The viewer row for a store row (<see cref="DarlingJobHistoryRow"/>); the times are already naive UTC.</summary>
    public static ViewerJobHistoryRow From(DarlingJobHistoryRow dto) => From(dto, null);

    /// <summary><see cref="From(DarlingJobHistoryRow)"/> stamped with the row's own server's clock (D5 of the final walk).</summary>
    public static ViewerJobHistoryRow From(DarlingJobHistoryRow dto, ServerClock? clock)
    {
        ArgumentNullException.ThrowIfNull(dto);
        return new()
        {
            Clock = clock,
            ServerId = dto.ServerId,
            ServerName = dto.ServerName,
            InstanceId = dto.InstanceId,
            JobId = dto.JobId,
            JobName = dto.JobName,
            JobEnabled = dto.JobEnabled,
            CategoryName = dto.CategoryName,
            StepId = dto.StepId,
            StepName = dto.StepName,
            RunStatus = dto.RunStatus,
            RunStatusDesc = dto.RunStatusDesc,
            RunDateTimeUtc = dto.RunDateTimeUtc,
            RunDurationSeconds = dto.RunDurationSeconds,
            RetriesAttempted = dto.RetriesAttempted,
            Message = dto.Message,
            LastSuccessfulRunUtc = dto.LastSuccessfulRunUtc,
            IsLongRunning = dto.IsLongRunning,
        };
    }

    /// <summary>The store row for a viewer row, the inverse of <see cref="From"/>.</summary>
    internal static DarlingJobHistoryRow ToDto(ViewerJobHistoryRow row)
    {
        ArgumentNullException.ThrowIfNull(row);
        return new DarlingJobHistoryRow(
            row.ServerId, row.ServerName, row.InstanceId, row.JobId, row.JobName, row.JobEnabled, row.CategoryName,
            row.StepId, row.StepName, row.RunStatus, row.RunStatusDesc, row.RunDateTimeUtc, row.RunDurationSeconds,
            row.RetriesAttempted, row.Message, row.LastSuccessfulRunUtc, row.IsLongRunning);
    }

    /// <summary>
    /// <see cref="RunDateTimeUtc"/> in the current display mode, as the plain wall time and never with the repeated-hour
    /// UTC offset that <see cref="ViewerTimeHelper.FormatForDisplay(DateTime, string)"/> adds (#4766). That offset is only
    /// true for a real instant, and this one was converted from a STORED server-local time: a wall time that happens
    /// twice on the autumn change day reads as its first occurrence (<see cref="ServerClock.ToUtc"/>), so a step that
    /// ran at 01:30 the second time (-05:00) would print "-04:00", the other pass's offset. The bare text is what
    /// the row's own wall clock said.
    /// </summary>
    public string RunTimeLocal => RunDateTimeUtc is { } t
        ? ForRowDisplay(t).ToString("yyyy-MM-dd HH:mm:ss")
        : "";

    /// <summary>This row's own server's clock (its time zone where one is known, else its UTC offset; the viewer
    /// machine's offset while none is collected), stamped by <see cref="ViewerDataService.GetJobHistoryAsync"/> from the
    /// fleet's clocks, as Alert History's rows are (D5 of the final walk). Server mode converts on it, so a SQL Server's
    /// jobs read in that server's hour whichever server tab is open, and with none open they no longer read in the
    /// machine's. Null (a row built without one) falls back to the active server's clock.</summary>
    public ServerClock? Clock { get; init; }

    private DateTime ForRowDisplay(DateTime naiveUtc) =>
        ViewerTimeHelper.ConvertToDisplay(
            naiveUtc, MultiServerTime.EffectiveMode(ViewerTimeHelper.CurrentDisplayMode, MixedServers), Clock ?? ViewerTimeHelper.ActiveServerClock);

    /// <summary>True when the list this row sits in holds runs of several servers (#6137), set by
    /// <see cref="ViewerDataService.GetJobHistoryAsync"/>: Server time cannot apply across servers, so every row of such a list
    /// reads in the viewer's local time (<see cref="MultiServerTime"/>).</summary>
    public bool MixedServers { get; set; }

    public string DurationFormatted => FormatDuration(RunDurationSeconds);

    public string StepDisplay => StepId == 0 ? "(Job outcome)" : $"{StepId}: {StepName}";

    public string RetriesDisplay => RetriesAttempted > 0 ? RetriesAttempted.ToString(System.Globalization.CultureInfo.InvariantCulture) : "";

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

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Retained SQL Agent job-run history for the fleet Job History tab. Reads the BASE
    /// <c>job_history</c> table (no <c>v_*</c> view — a collector added after V14 has none; the bare name
    /// resolves through the store's <c>search_path</c>, like default_trace_events / server_properties),
    /// windowing on the run time so "last N hours/days" means jobs that RAN in that window (a first-run
    /// backfill of a year of history does not flood a short window the way a collection_time filter would).
    /// <para>
    /// run_datetime is the monitored server's LOCAL wall clock, so it is converted to naive-UTC in C# with
    /// the server's <see cref="ServerClock"/> (its time zone id where SQL Server reports one, else the
    /// collected <c>server_properties.utc_offset_minutes</c>, else UTC) and windowed against the naive-UTC
    /// bound ($1), so the returned timestamps share the viewer's UTC frame and render/sort consistently on
    /// the tab. The SQL cannot do that conversion (PostgreSQL <c>AT TIME ZONE</c> does not resolve Windows
    /// zone ids, and one subtracted offset is an hour off on the far side of a daylight-saving change), so it
    /// pre-filters with the latest offset, widened by an hour, and <see cref="ApplyJobHistoryWindow"/> filters
    /// exactly after the conversion (#4766).
    /// Long-runtime is computed reader-side via a per-job window function (a step_id 0 outcome exceeding 2x
    /// its job's average successful-outcome duration, floored at 60s), and each row carries its job's last
    /// successful outcome run. With no <paramref name="serverId"/> it aggregates ALL servers (the tab
    /// default); with one it scopes to that server (the Server filter combo). server_name resolves through
    /// the <c>servers</c> registry to the operator's display alias when one exists (#2126), so the tab
    /// speaks the same names as the rest of the viewer.
    /// </para>
    /// </summary>
    /// <summary>#8133: when set, an All Servers job-history read guarantees each server with rows in the window its share of the row cap
    /// (<see cref="JobHistoryFilter.ShareCapPerServer"/>) before the newest runs of the rest. The Job History tab sets it; every other
    /// caller reads the newest runs of the whole fleet.</summary>
    internal bool ShareJobHistoryCapPerServer { get; set; }

    public async Task<List<ViewerJobHistoryRow>> GetJobHistoryAsync(
        DateTime sinceUtc, int? serverId = null, int limit = 2000, DateTime? untilUtc = null, int? runStatus = null, string? category = null,
        CancellationToken cancellationToken = default)
    {
        /* #5562 R6: a finished range's end goes into the read (the shared reader's UntilUtc), so the SQL bounds the runs before the
           per-server top-N and the row cap count them. A window that ended in the past on a busy fleet keeps every run inside it, not
           the newest N of everything since the start. The picker's range is closed at its start and open at its end (a run at the next
           day's start is not in "yesterday"); the reader's is open at its start and closed at its end, so each bound is taken one
           microsecond (the store's precision) earlier (ReaderBound).
           #5703: the tab's Status and Category go into the read the same way. The row cap keeps the newest N runs of the whole fleet,
           and one busy server (a job every minute) fills it with its latest runs, so a filter applied to the rows afterwards never
           saw an older failure on a quieter server: the All Servers grid lost runs the single-server grid showed. The reader's
           filters run inside the per-server top-N, so the cap counts only matching runs. They do not touch the job stats (the long-running
           flag and the last success come from the job's successful outcomes, whatever status the grid is filtered to).
           #8133: with ShareJobHistoryCapPerServer an All Servers read guarantees every server with rows in the window its share of the
           cap (JobHistoryFilter.ShareCapPerServer), so one server that runs a job every minute cannot fill the page alone and a
           fleet that fits under the cap comes back whole. One server reads its whole cap either way. */
        var share = serverId is null && ShareJobHistoryCapPerServer;
        var filter = untilUtc is null && runStatus is null && string.IsNullOrWhiteSpace(category) && !share
            ? null
            : new JobHistoryFilter(
                RunStatus: runStatus,
                Category: string.IsNullOrWhiteSpace(category) ? null : category,
                UntilUtc: untilUtc is { } until ? ReaderBound(until) : null,
                ShareCapPerServer: share);
        var dtos = await DarlingJobHistoryReader.GetAsync(
            _dataSource, ReaderBound(sinceUtc), serverId, limit, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, filter, cancellationToken);

        /* D5: each row converts on its own server's clock, read from the fleet's held clocks (ServerClockCache), the way
           Alert History's rows do, not on whichever server tab happens to be active. */
        var clocks = await _alertClocks.GetAsync(cancellationToken);
        var nowUtc = DateTime.UtcNow;
        var rows = new List<ViewerJobHistoryRow>(dtos.Count);
        foreach (var dto in dtos)
        {
            rows.Add(ViewerJobHistoryRow.From(dto, ViewerTimeHelper.ClockForServerOrMachine(clocks, dto.ServerId, TimeZoneInfo.Local, nowUtc)));
        }

        StampMixedServers(rows);

        return rows;
    }

    /// <summary>
    /// A bound of the picker's range as the shared job history reader takes it. The picker's range holds its start and not its end;
    /// the reader's holds its end and not its start. One microsecond, the store's precision, earlier on either bound reads the same runs.
    /// </summary>
    internal static DateTime ReaderBound(DateTime pickerBoundUtc) => pickerBoundUtc.AddTicks(-TimeSpan.TicksPerMicrosecond);

    /// <summary>Marks every row of a list that holds several servers (#6137), so each reads on the one clock the header names.</summary>
    internal static void StampMixedServers(List<ViewerJobHistoryRow> rows)
    {
        var mixed = MultiServerTime.IsMixed(rows.Select(r => r.ServerId));
        foreach (var row in rows)
        {
            row.MixedServers = mixed;
        }
    }

    /// <summary>
    /// The Job History tab's Server choices that do not depend on the runs it read (#5703): every managed server a job history can be asked
    /// of (the sidebar's set, <see cref="GetManagedServersAsync"/>, narrowed by <see cref="OffersJobHistory"/>), by the name the grid's Server
    /// column speaks. A server with runs in the window is still offered, from the rows. The runs alone would leave a quiet server out of the
    /// drop-down whenever a busier server's newest runs fill the row cap, and a server with no SQL Agent (an Azure SQL Database) out for good.
    /// </summary>
    public async Task<List<JobHistoryFilterChoices.ServerChoice>> GetJobHistoryServerChoicesAsync(CancellationToken cancellationToken = default) =>
        (await GetJobHistoryServersAsync(cancellationToken)).Choices;

    /// <summary>The Job History tab's registered servers: the Server drop-down's choices, and which of them are Azure SQL Databases (no SQL Agent).</summary>
    /// <param name="Choices">The offered servers.</param>
    /// <param name="AzureSqlDatabaseIds">Which of them are Azure SQL Databases.</param>
    /// <param name="EngineGapNotes">The servers whose engine never runs the job history collector (a PostgreSQL target), by id, each with the engine's own sentence
    /// (#8564). Null reads as none.</param>
    public sealed record JobHistoryServers(
        List<JobHistoryFilterChoices.ServerChoice> Choices, IReadOnlySet<int> AzureSqlDatabaseIds,
        IReadOnlyDictionary<int, string>? EngineGapNotes = null);

    /// <summary>Reads the registered servers the Job History tab offers (<see cref="OffersJobHistory"/>), with the Azure SQL Databases among them marked.</summary>
    public async Task<JobHistoryServers> GetJobHistoryServersAsync(CancellationToken cancellationToken = default)
    {
        var servers = await GetManagedServersAsync(cancellationToken);
        return ServersOf(servers);
    }

    /// <summary>
    /// Whether the Job History Server drop-down offers this registered server (#6391): a server the job history collector runs on
    /// (<see cref="JobHistoryCollector.CollectsOn"/>: not a disabled server or a PostgreSQL target; Amazon RDS and Azure SQL Managed Instance
    /// run SQL Agent and stay), and also an enabled Azure SQL Database. It has no SQL Agent and never any rows, but it is a registered server,
    /// so it must be pickable for the tab to say so in plain words; filtering it out left it unpickable with the sentence never shown.
    /// </summary>
    internal static bool OffersJobHistory(DarlingServer server) =>
        JobHistoryCollector.CollectsOn(server.IsEnabled, server.EngineKind, server.EngineEdition)
        || IsEnabledAzureSqlDatabase(server)
        || EngineGapNoteOf(server) is not null;

    /// <summary>
    /// #8564: the engine's own sentence for an enabled server whose engine never runs the job history collector (a PostgreSQL target), the same
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/> the Agent Alerts, Database Protection and Identity Capacity tabs show. It is
    /// offered in the Server drop-down so the tab can say why it has no runs, instead of the usual note that reads as a true negative. Null for a
    /// server that runs SQL Agent, an Azure SQL Database (it has its own sentence) or a disabled server.
    /// </summary>
    internal static string? EngineGapNoteOf(DarlingServer server) =>
        server.IsEnabled && !JobHistoryCollector.CollectsOn(true, server.EngineKind, CollectorEngineCapability.UnknownEngineEdition)
            ? CollectorEngineCapability.NotCollectedMessage(
                string.IsNullOrEmpty(server.DisplayName) ? server.ServerName : server.DisplayName,
                server.EngineEdition, server.EngineKind, "job_history", server.AwsRdsKind)
            : null;

    private static bool IsEnabledAzureSqlDatabase(DarlingServer server) =>
        server.EngineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition
        && JobHistoryCollector.CollectsOn(server.IsEnabled, server.EngineKind, CollectorEngineCapability.UnknownEngineEdition);

    /// <summary>Maps the managed servers to the Job History servers: those <see cref="OffersJobHistory"/>, by display name.</summary>
    internal static JobHistoryServers ServersOf(IEnumerable<DarlingServer> servers)
    {
        var offered = servers.Where(OffersJobHistory).ToList();
        return new JobHistoryServers(
            offered
                .Select(s => new JobHistoryFilterChoices.ServerChoice(s.ServerId, string.IsNullOrEmpty(s.DisplayName) ? s.ServerName : s.DisplayName))
                .ToList(),
            offered.Where(IsEnabledAzureSqlDatabase).Select(s => s.ServerId).ToHashSet(),
            offered
                .Select(s => (s.ServerId, Note: EngineGapNoteOf(s)))
                .Where(x => x.Note is not null)
                .ToDictionary(x => x.ServerId, x => x.Note!));
    }

    /// <summary>Maps the managed servers to Server choices (see <see cref="ServersOf"/>).</summary>
    internal static List<JobHistoryFilterChoices.ServerChoice> ServerChoicesOf(IEnumerable<DarlingServer> servers) =>
        ServersOf(servers).Choices;

    /// <summary>
    /// The Job History tab's Category choices (#5703): every category with a run in the window, from a read of its own that the row cap
    /// and the tab's Status and Category filters do not touch (<see cref="DarlingJobHistoryReader.GetCategoriesAsync"/>). At All
    /// Servers the grid's read holds only the newest runs of the whole fleet, so a quieter server's categories would be missing from
    /// the drop-down until a Status filter surfaced them.
    /// </summary>
    /// <param name="sinceUtc">The window's start: the one the grid's read takes.</param>
    /// <param name="untilUtc">The window's end for a range that ended in the past, else null.</param>
    /// <param name="serverId">The server picked in the tab's Server drop-down, or null at All Servers: the read is that server's, so a
    /// category only another server has is not offered (picking it would give an empty grid).</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    public Task<List<string>> GetJobHistoryCategoriesAsync(
        DateTime sinceUtc, DateTime? untilUtc = null, int? serverId = null, CancellationToken cancellationToken = default) =>
        DarlingJobHistoryReader.GetCategoriesAsync(
            _dataSource, ReaderBound(sinceUtc), untilUtc is { } until ? ReaderBound(until) : null,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, serverId, cancellationToken);

    /// <summary>
    /// The exact window, after the server-local to UTC conversion: keeps the runs at or after
    /// <paramref name="sinceUtc"/> (the SQL pre-filter is widened by an hour, so a run just before the
    /// window can still be in the set), orders them newest first by their real UTC time (the SQL orders by
    /// the latest offset, which is an hour off across a daylight-saving change), and keeps the newest
    /// <paramref name="limit"/> (#4766).
    /// </summary>
    internal static List<ViewerJobHistoryRow> ApplyJobHistoryWindow(List<ViewerJobHistoryRow> rows, DateTime sinceUtc, int limit)
    {
        var kept = DarlingJobHistoryReader.ApplyWindow(rows.ConvertAll(ViewerJobHistoryRow.ToDto), sinceUtc, limit);
        return kept.ConvertAll(ViewerJobHistoryRow.From);
    }

    /// <summary>
    /// Where the job history's coverage starts for the window, through the shared probe (<see cref="DataWindowFloor"/>) over the
    /// <c>job_history</c> collector table (#4966): the later of the server's first collection and the table's retention edge, or
    /// its first row in the window if that is earlier. Job history is an event surface: the first collection copies the server's
    /// msdb history, so a run's own time (the time the read windows on) can sit long before the collection that stored it, and
    /// the caller names the earlier of this and the earliest run it shows (<see cref="ViewerEventDataStart.Of"/>). With a
    /// <paramref name="serverId"/> the answer is that server's; with none it is the earliest coverage among the servers that
    /// hold a row, or logged a run, in the window (the fleet scope of <see cref="DataWindowFloor.GetAsync"/>), the form the tab's
    /// All Servers view reads. A window no longer than <see cref="DurationTrendRouting.TruncationSlack"/> can never get a coverage
    /// note, so it starts no query for either form (<see cref="DataWindowFloor.GetForServerAsync"/> says the same for one server;
    /// the fleet form has no such guard of its own). Null when no server in scope counts and when the window lies wholly before the
    /// coverage.
    /// </summary>
    /// <param name="serverId">The server the tab shows, or null for every server.</param>
    /// <param name="startUtc">The window's start, the one the read takes (<see cref="GetJobHistoryAsync"/>).</param>
    /// <param name="endUtc">The window's end.</param>
    public async Task<DateTime?> GetJobHistoryDataStartAsync(
        int? serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return null;
        }

        /* async, so a failure on the way to the query is a faulted task the tab's note step logs, never a throw out of the
           tab's load that costs the grid its rows. */
        var source = DataWindowFloor.Source.ForCollectorTable("job_history");
        return serverId is int id
            ? await DataWindowFloor.GetForServerAsync(
                _dataSource, source, id, startUtc, endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken)
            : await DataWindowFloor.GetAsync(
                _dataSource, [source], null, startUtc, endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
    }

    /// <summary>One server's oldest <c>job_history</c> row by collection: an ordered one-row read on <c>idx_job_history_time</c>
    /// <c>(server_id, collection_time)</c>, as <see cref="ServerDataStart.SqlServerSql"/> does for the charts. $1 server_id.</summary>
    public const string JobHistoryOldestCollectionServerSql =
        "SELECT collection_time FROM job_history WHERE server_id = $1 ORDER BY collection_time ASC LIMIT 1";

    /// <summary>The All Servers twin of <see cref="JobHistoryOldestCollectionServerSql"/>: the oldest collection of any server.</summary>
    public const string JobHistoryOldestCollectionFleetSql =
        "SELECT collection_time FROM job_history ORDER BY collection_time ASC LIMIT 1";

    /// <summary>One server's oldest run, on the server's wall clock as stored: an ordered one-row read on <c>idx_job_history_server_run</c>
    /// <c>(server_id, run_datetime)</c>. The caller takes it to UTC on the server's clock, as the grid takes each row. $1 server_id.
    /// Exact and fast on an uncompressed table, so it is the read where the store has no oldest-run rollup. On a TimescaleDB store a
    /// compressed chunk keeps no rows in that index, and the read sorts every chunk's rows for the server to keep one (#8549), so
    /// <see cref="GetJobHistoryOldestRunsAsync"/> takes the rollup there.</summary>
    public const string JobHistoryOldestRunServerSql =
        "SELECT server_id, run_datetime FROM job_history WHERE server_id = $1 ORDER BY run_datetime ASC LIMIT 1";

    /// <summary>The All Servers twin of <see cref="JobHistoryOldestRunServerSql"/>: every server's oldest run, each found by its own
    /// ordered one-row read, on each server's wall clock as stored.</summary>
    public const string JobHistoryOldestRunsFleetSql = @"
SELECT s.server_id, r.run_datetime
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT run_datetime FROM job_history WHERE server_id = s.server_id ORDER BY run_datetime ASC LIMIT 1
) AS r";

    /// <summary>Is <c>collect.job_history_oldest_daily</c> (V263, #8549) a real continuous aggregate, not the plain view a store without
    /// a hypertable carries? Read from the core catalogs, so it runs on plain PostgreSQL: a continuous aggregate's view reads from a table
    /// in <c>_timescaledb_internal</c>, the plain view reads <c>job_history</c>. False when the relation is absent (an older store).</summary>
    public const string JobHistoryOldestDailyIsAggregateSql = @"
SELECT EXISTS
(
    SELECT 1
    FROM pg_rewrite AS rw
    JOIN pg_depend AS d ON d.classid = 'pg_rewrite'::regclass AND d.objid = rw.oid AND d.refclassid = 'pg_class'::regclass
    JOIN pg_class AS t ON t.oid = d.refobjid
    JOIN pg_namespace AS n ON n.oid = t.relnamespace
    WHERE rw.ev_class = to_regclass('collect.job_history_oldest_daily')
    AND   n.nspname = '_timescaledb_internal'
)";

    /// <summary>The rollup's oldest and newest bucket: with raw's oldest collection (<see cref="JobHistoryOldestHeadServerSql"/> already read it)
    /// what the rollup read needs to decide which days it can take from the rollup. Two values, one read.</summary>
    public const string JobHistoryOldestDailyBoundsSql = @"
SELECT
    (SELECT min(bucket) FROM collect.job_history_oldest_daily),
    (SELECT max(bucket) FROM collect.job_history_oldest_daily)";

    /// <summary>The first read of <see cref="GetJobHistoryOldestRetainedAsync"/> for one server (#10112), what three reads gave before: the
    /// server's oldest collection, the whole store's oldest collection (raw's edge, for the rollup's range), and whether the rollup is a real
    /// aggregate (<see cref="JobHistoryOldestDailyIsAggregateSql"/>). $1 server_id.</summary>
    public const string JobHistoryOldestHeadServerSql = @"
SELECT
    (SELECT collection_time FROM job_history WHERE server_id = $1 ORDER BY collection_time ASC LIMIT 1),
    (SELECT collection_time FROM job_history ORDER BY collection_time ASC LIMIT 1),
    (" + JobHistoryOldestDailyIsAggregateSql + ")";

    /// <summary>The All Servers twin of <see cref="JobHistoryOldestHeadServerSql"/>: the two oldest collections are one, read once.</summary>
    public const string JobHistoryOldestHeadFleetSql = @"
WITH f AS
(
    SELECT collection_time FROM job_history ORDER BY collection_time ASC LIMIT 1
)
SELECT
    (SELECT collection_time FROM f),
    (SELECT collection_time FROM f),
    (" + JobHistoryOldestDailyIsAggregateSql + ")";

    /// <summary>The rollup's form of <see cref="JobHistoryOldestRunsFleetSql"/> (#8549): every server's oldest run, from the rollup's buckets in
    /// [$1, $2) and raw <c>job_history</c> for every collection before $1 or from $2 on. The caller picks $1 and $2 so that every bucket in the
    /// range is whole in raw's retention and in the rollup: $1 is the first bucket after the day of raw's oldest row (and no earlier than the
    /// rollup's first), $2 the end of the rollup's last bucket. The two raw reads are plain ranges on <c>collection_time</c>, which exclude
    /// every chunk inside [$1, $2), and each reads the one edge day, or the one open day, not the whole store. The open side (#10112) takes
    /// each server's oldest run by an ordered one-row read on <c>(server_id, run_datetime)</c>, not a grouped minimum over every row from
    /// $2 on: the grouped read costs the width of the window the rollup lags behind. A server whose rows from $2 on all have no run gives
    /// no run, as the minimum did. Joined to <c>servers</c> as the read it replaces is.</summary>
    public const string JobHistoryOldestRunsFleetRollupSql = @"
SELECT s.server_id, m.oldest_run
FROM servers AS s
JOIN
(
    SELECT u.server_id, min(u.oldest_run) AS oldest_run
    FROM
    (
        SELECT server_id, oldest_run_datetime AS oldest_run FROM collect.job_history_oldest_daily WHERE bucket >= $1 AND bucket < $2
        UNION ALL
        SELECT server_id, min(run_datetime) FROM job_history WHERE collection_time < $1 GROUP BY server_id
        UNION ALL
        SELECT sv.server_id, r.run_datetime
        FROM servers AS sv
        CROSS JOIN LATERAL
        (
            SELECT run_datetime FROM job_history WHERE server_id = sv.server_id AND collection_time >= $2 ORDER BY run_datetime ASC LIMIT 1
        ) AS r
    ) AS u
    GROUP BY u.server_id
) AS m ON m.server_id = s.server_id";

    /// <summary>The one-server form of <see cref="JobHistoryOldestRunsFleetRollupSql"/>. $1 and $2 as there, $3 server_id.</summary>
    public const string JobHistoryOldestRunServerRollupSql = @"
SELECT $3::integer AS server_id, min(u.oldest_run) AS oldest_run
FROM
(
    SELECT oldest_run_datetime AS oldest_run FROM collect.job_history_oldest_daily WHERE server_id = $3 AND bucket >= $1 AND bucket < $2
    UNION ALL
    SELECT min(run_datetime) FROM job_history WHERE server_id = $3 AND collection_time < $1
    UNION ALL
    SELECT min(run_datetime) FROM job_history WHERE server_id = $3 AND collection_time >= $2
) AS u";

    /// <summary>
    /// The oldest instant the store holds job history from, for the Job History tab's time range picker's "Data starts" note: the
    /// earlier of the oldest <c>job_history</c> row's collection and the oldest run it holds, for <paramref name="serverId"/>, or for
    /// every server with a null <paramref name="serverId"/> (the tab's All Servers view), as naive UTC, or null when the scope has no
    /// row yet. A first collection copies the history msdb already holds, so a run can sit long before the collection that stored
    /// it, and the grid shows it: the note names that run. The note previews whatever range a reader types, so it cannot take the
    /// grid's window-bounded coverage probe (<see cref="GetJobHistoryDataStartAsync"/>): a probe answers the oldest row inside the
    /// window it was asked about, which for a covered window is the window's own start. Each server's oldest run is read on its wall
    /// clock as stored and taken to UTC here, on the clock the grid takes that server's rows to UTC with
    /// (<see cref="ViewerTimeHelper.ClockForServerOrMachine"/> over <see cref="GetServerClocksAsync"/>): the clock follows the
    /// server's time zone across a daylight-saving change, which one fixed offset cannot. One head read (the oldest collections and the
    /// rollup's kind), the rollup's bounds when it is a real aggregate, the oldest runs, and the clocks beside them (#10112); the tab
    /// caches the answer per scope. A read that fails throws; the caller keeps what it had.
    /// </summary>
    public async Task<DateTime?> GetJobHistoryOldestRetainedAsync(int? serverId, CancellationToken cancellationToken = default)
    {
        /* #10112: the clocks need nothing the other reads give, so they are read beside them, not after. Awaited only when a run is found,
           as before: a store with no run never waits on them. */
        var clocksTask = GetServerClocksAsync(serverId, cancellationToken);
        var head = await ReadJobHistoryOldestHeadAsync(serverId, cancellationToken);
        DateTime? oldest = head.ScopeOldestCollection is { } collected ? DateTime.SpecifyKind(collected, DateTimeKind.Utc) : null;

        var runs = await GetJobHistoryOldestRunsAsync(serverId, head, cancellationToken);

        if (runs.Count > 0)
        {
            var clocks = await clocksTask;
            var nowUtc = DateTime.UtcNow;
            foreach (var (id, runWall) in runs)
            {
                var runUtc = DateTime.SpecifyKind(
                    ViewerTimeHelper.ClockForServerOrMachine(clocks, id, TimeZoneInfo.Local, nowUtc).ToUtc(runWall), DateTimeKind.Utc);
                if (oldest is null || runUtc < oldest.Value)
                {
                    oldest = runUtc;
                }
            }
        }

        return oldest;
    }

    /// <summary>What <see cref="JobHistoryOldestHeadServerSql"/> and <see cref="JobHistoryOldestHeadFleetSql"/> read: the scope's oldest
    /// collection, the whole store's, and whether the oldest-run rollup is a real aggregate. A collection is null when there is no row.</summary>
    internal readonly record struct JobHistoryOldestHead(DateTime? ScopeOldestCollection, DateTime? RawOldestCollection, bool IsAggregate);

    /// <summary>One read of the three facts the "Data starts" read starts from (#10112), where each was a read of its own.</summary>
    internal async Task<JobHistoryOldestHead> ReadJobHistoryOldestHeadAsync(int? serverId, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(serverId is null ? JobHistoryOldestHeadFleetSql : JobHistoryOldestHeadServerSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        if (serverId is int id)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = id });
        }

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        await reader.ReadAsync(cancellationToken);
        return new JobHistoryOldestHead(
            reader.IsDBNull(0) ? null : reader.GetDateTime(0),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            reader.GetBoolean(2));
    }

    /// <summary>
    /// Every server's oldest run as stored, or <paramref name="serverId"/>'s alone (#8549). Where the store holds the oldest-run rollup
    /// as a real continuous aggregate (<see cref="JobHistoryOldestDailyIsAggregateSql"/>) the days the rollup holds are read from it and the
    /// rest from raw: the day raw's oldest row is on (retention drops whole chunks, so that day can have lost rows its bucket still counts),
    /// every day before the rollup's first bucket, and every day after its last (the open day, and any day its refresh has not reached).
    /// The answer is the same one <see cref="JobHistoryOldestRunsFleetSql"/> and <see cref="JobHistoryOldestRunServerSql"/> give: a bucket
    /// is the smallest run among rows collected that day, a late collection holding an older run sits in the day it was collected, and a
    /// day the rollup holds whole is never part of the raw reads. A store with no rollup, a plain view, or no usable bucket takes the
    /// ordered one-row reads, which are exact on an uncompressed table.
    /// </summary>
    internal async Task<List<(int ServerId, DateTime RunWall)>> GetJobHistoryOldestRunsAsync(int? serverId, CancellationToken cancellationToken) =>
        await GetJobHistoryOldestRunsAsync(serverId, await ReadJobHistoryOldestHeadAsync(null, cancellationToken), cancellationToken);

    /// <summary><see cref="GetJobHistoryOldestRunsAsync(int?, CancellationToken)"/> from a head already read (#10112).</summary>
    internal async Task<List<(int ServerId, DateTime RunWall)>> GetJobHistoryOldestRunsAsync(int? serverId, JobHistoryOldestHead head, CancellationToken cancellationToken)
    {
        var range = await ReadJobHistoryOldestDailyRangeAsync(head, cancellationToken);
        var runs = new List<(int ServerId, DateTime RunWall)>();
        string sql;
        if (range is not null)
        {
            sql = serverId is null ? JobHistoryOldestRunsFleetRollupSql : JobHistoryOldestRunServerRollupSql;
        }
        else
        {
            sql = serverId is null ? JobHistoryOldestRunsFleetSql : JobHistoryOldestRunServerSql;
        }

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        if (range is { } window)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = window.Lo });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = window.Hi });
        }

        if (serverId is int id)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = id });
        }

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(1))
            {
                runs.Add((reader.GetInt32(0), reader.GetDateTime(1)));
            }
        }

        return runs;
    }

    /// <summary>
    /// The bucket range [lo, hi) <see cref="JobHistoryOldestRunsFleetRollupSql"/> may take from the rollup, or null when the store has no
    /// real rollup or it holds no bucket past raw's edge day. <c>lo</c> is the later of the rollup's first bucket and the first midnight after
    /// the day of raw's oldest row; <c>hi</c> is the end of the rollup's last bucket.
    /// </summary>
    internal async Task<(DateTime Lo, DateTime Hi)?> ReadJobHistoryOldestDailyRangeAsync(CancellationToken cancellationToken) =>
        await ReadJobHistoryOldestDailyRangeAsync(await ReadJobHistoryOldestHeadAsync(null, cancellationToken), cancellationToken);

    /// <summary><see cref="ReadJobHistoryOldestDailyRangeAsync(CancellationToken)"/> from a head already read (#10112): a store whose rollup
    /// is not a real aggregate, or whose raw holds no row, reads nothing more.</summary>
    internal async Task<(DateTime Lo, DateTime Hi)?> ReadJobHistoryOldestDailyRangeAsync(JobHistoryOldestHead head, CancellationToken cancellationToken)
    {
        if (!head.IsAggregate || head.RawOldestCollection is not { } rawOldestCollection)
        {
            return null;
        }

        await using var bounds = _dataSource.CreateCommand(JobHistoryOldestDailyBoundsSql);
        bounds.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await bounds.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.IsDBNull(1))
        {
            return null;
        }

        return JobHistoryOldestDailyRange(reader.GetDateTime(0), reader.GetDateTime(1), rawOldestCollection);
    }

    /// <summary><see cref="ReadJobHistoryOldestDailyRangeAsync"/>'s rule on its three inputs, apart from the read: the rollup's first and
    /// last bucket and raw's oldest collection. Null when no bucket is left after raw's edge day.</summary>
    internal static (DateTime Lo, DateTime Hi)? JobHistoryOldestDailyRange(DateTime firstBucket, DateTime lastBucket, DateTime rawOldestCollection)
    {
        var afterEdgeDay = rawOldestCollection.Date.AddDays(1);
        var lo = firstBucket > afterEdgeDay ? firstBucket : afterEdgeDay;
        var hi = lastBucket.AddDays(1);
        return lo < hi ? (lo, hi) : null;
    }

    /// <summary>
    /// Each server's clock from its newest <c>server_properties</c> row that has an offset (the time zone id
    /// alongside it where the store has the V134 column, else the offset alone), keyed by server id. A server
    /// with no row is absent, and its stored times are read as UTC — what the old SQL's <c>COALESCE(..., 0)</c>
    /// did. With <paramref name="serverId"/> it reads that one server (#4766).
    /// </summary>
    internal Task<Dictionary<int, ServerClock>> GetServerClocksAsync(int? serverId, CancellationToken cancellationToken) =>
        DarlingServerClocksReader.GetAsync(_dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// One server's clock for text that belongs to it (#7343): its collected clock, else the viewer machine's offset, the rule
    /// every list row uses (<see cref="ViewerTimeHelper.ClockForServerOrMachine"/>).
    /// </summary>
    internal async Task<ServerClock> GetServerClockOrMachineAsync(int serverId, CancellationToken cancellationToken) =>
        ViewerTimeHelper.ClockForServerOrMachine(
            await GetServerClocksAsync(serverId, cancellationToken), serverId, TimeZoneInfo.Local, DateTime.UtcNow);

    internal static string BuildServerClocksSql(bool scopedToServer, bool withZone) =>
        DarlingServerClocksReader.BuildSql(scopedToServer, withZone);

    /// <summary>
    /// <paramref name="serverId"/>'s entry in <paramref name="clocks"/>, else the UTC clock: a server with no
    /// collected offset has its stored times read as UTC, as the old SQL's <c>COALESCE(..., 0)</c> did (#4766).
    /// </summary>
    internal static ServerClock ClockFor(IReadOnlyDictionary<int, ServerClock> clocks, int serverId)
    {
        return DarlingServerClocksReader.ClockFor(clocks, serverId);
    }

    /// <summary>The job-history statement, which lives in <see cref="DarlingJobHistoryReader"/> beside its reader. $1 window start
    /// (naive UTC); when <paramref name="scopedToServer"/>, $2 server_id, then the floor and the limit.</summary>
    internal static string BuildJobHistorySql(bool scopedToServer) =>
        DarlingJobHistoryReader.BuildJobHistorySql(scopedToServer);

    /// <summary>Maps one row of <see cref="BuildJobHistorySql"/>'s result set. The run time and the last
    /// successful run arrive as the server's own wall clock; they leave as naive UTC, converted with that
    /// server's clock from <paramref name="clocks"/> (UTC when it has none).</summary>
    internal static ViewerJobHistoryRow ReadJobHistoryRow(DbDataReader reader, IReadOnlyDictionary<int, ServerClock> clocks) =>
        ViewerJobHistoryRow.From(DarlingJobHistoryReader.ReadRow(reader, clocks));

    /// <summary>
    /// The latest SQL Agent status snapshot per server (issue #1433 Phase 2) — Running/Stopped, startup
    /// type, and next scheduled run — read from the base <c>agent_status</c> table (newest row per server).
    /// <c>next_scheduled_run</c> is the server's local wall clock (from msdb), so the SQL returns it raw and
    /// it is converted to naive-UTC in C# with that server's <see cref="ServerClock"/> (like the job run
    /// times, so a next run on the far side of a daylight-saving change lands at its real UTC time), then
    /// rendered in the viewer's local time. With no <paramref name="serverId"/> it returns one row per server
    /// (the fleet header roll-up); with one it scopes to that server. The tab header consumes this; the
    /// "Agent Not Running" self-alert reads the same <c>agent_status</c> data service-side.
    /// </summary>
    public async Task<List<ViewerAgentStatusRow>> GetAgentStatusAsync(int? serverId = null, CancellationToken cancellationToken = default)
    {
        var sql = BuildAgentStatusSql(serverId.HasValue);
        var clocks = await GetServerClocksAsync(serverId, cancellationToken);

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        if (serverId.HasValue)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId.Value });
        }

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        return await ReadAgentStatusRowsAsync(reader, clocks, cancellationToken);
    }

    /// <summary>
    /// Builds <see cref="GetAgentStatusAsync"/>'s SQL text, split out so Darling.Tests can pin both shapes
    /// (fleet-wide and single-server) without a live Postgres. When <paramref name="scopedToServer"/>, $1 is
    /// the server_id. The next run leaves as the server's own wall clock (<c>next_scheduled_run_local</c>);
    /// <see cref="ReadAgentStatusRowsAsync"/> converts it (#4766).
    /// </summary>
    internal static string BuildAgentStatusSql(bool scopedToServer)
    {
        var serverFilter = scopedToServer ? "WHERE a.server_id = $1" : string.Empty;

        return $@"
WITH latest AS (
    SELECT
        a.server_id,
        COALESCE(reg.display_name, a.server_name) AS server_name,
        a.agent_running,
        a.agent_status_desc,
        a.agent_startup_desc,
        a.next_scheduled_run AS next_scheduled_run_local,
        ROW_NUMBER() OVER (PARTITION BY a.server_id ORDER BY a.collection_time DESC) AS rn
    FROM agent_status AS a
    LEFT JOIN servers AS reg ON reg.server_id = a.server_id
    {serverFilter}
)
SELECT
    server_id,
    server_name,
    agent_running,
    agent_status_desc,
    agent_startup_desc,
    next_scheduled_run_local
FROM latest
WHERE rn = 1
ORDER BY server_name";
    }

    /// <summary>
    /// Maps <see cref="BuildAgentStatusSql"/>'s result set. The next scheduled run arrives as the server's
    /// own wall clock and leaves as naive UTC, converted with that row's server clock from
    /// <paramref name="clocks"/> (UTC when it has none).
    /// </summary>
    internal static async Task<List<ViewerAgentStatusRow>> ReadAgentStatusRowsAsync(
        DbDataReader reader, IReadOnlyDictionary<int, ServerClock> clocks, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerAgentStatusRow>();

        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0);

            rows.Add(new ViewerAgentStatusRow
            {
                ServerId = serverId,
                ServerName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                AgentRunning = !reader.IsDBNull(2) && reader.GetBoolean(2),
                AgentStatusDesc = reader.IsDBNull(3) ? null : reader.GetString(3),
                AgentStartupDesc = reader.IsDBNull(4) ? null : reader.GetString(4),
                NextScheduledRunUtc = reader.IsDBNull(5) ? null : ClockFor(clocks, serverId).ToUtc(reader.GetDateTime(5)),
            });
        }

        return rows;
    }
}

/// <summary>
/// The latest SQL Agent status snapshot for one server (issue #1433 Phase 2) — the Darling twin of Lite's
/// <c>AgentStatusRow</c>. Drives the Job History tab header and the "Agent Not Running" self-alert.
/// next_scheduled_run is converted to naive-UTC in C# with the server's clock and rendered in the viewer's
/// local time.
/// </summary>
public sealed class ViewerAgentStatusRow
{
    public int ServerId { get; init; }
    public string ServerName { get; init; } = "";
    public bool AgentRunning { get; init; }
    public string? AgentStatusDesc { get; init; }
    public string? AgentStartupDesc { get; init; }
    public DateTime? NextScheduledRunUtc { get; init; }

    public string StatusDisplay => AgentRunning ? "Running" : (AgentStatusDesc ?? "Stopped");

    /// <summary>
    /// <see cref="NextScheduledRunUtc"/> as the plain wall time (#4766). It was converted from the server's stored wall
    /// clock, which cannot say which pass of a repeated autumn hour it was, so it never takes the UTC offset that
    /// <see cref="ViewerTimeHelper.FormatForDisplay(DateTime, string)"/> adds for a real instant.
    /// </summary>
    public string NextScheduledRunLocal => NextScheduledRunUtc is { } t
        ? ViewerTimeHelper.ForDisplay(t).ToString("yyyy-MM-dd HH:mm:ss")
        : "None scheduled";
}
