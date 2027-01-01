/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_running_jobs</c>, the SQL Agent running jobs, mirroring Lite's <c>McpJobTools</c> field-for-field. A stored read of
/// the latest snapshot through <see cref="DarlingJobReader"/>. The envelope carries the snapshot's stamp as <c>captured_at</c>
/// (#3653).
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpJobTools
{
    /// <summary>#7459: the answer for no running jobs once every gate and the freshness bound have passed. A successful running_jobs run
    /// says no job was running as of that run (empty); with no successful run the tool never looked (unavailable).</summary>
    internal static string EmptyRunningJobsStatus(CollectorRunFacts runFacts)
    {
        var (status, message) = runFacts.RunningJobsEmpty();
        return McpHelpers.Status(status, message);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_running_jobs"), Description("Gets currently running SQL Agent jobs with duration comparison. Shows each job's current duration vs its historical average and p95, flagging jobs that are running longer than usual. start_time is UTC, matching the captured_at on this payload (msdb records the Agent start in the monitored server's local clock; this read de-skews it), so start_time and current_duration_seconds agree. LATEST IS A TIME: this reads the newest running-jobs snapshot (with as_of, the newest at or before it), not a window, and captured_at is the instant it was collected - each job and its current_duration_seconds are as of that stamp, not now.")]
    public static async Task<string> GetRunningJobs(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            var asOfRead = asOfUtc.HasValue
                ? await DarlingJobReader.ReadRunningJobsAsOfAsync(postgres, resolved.ServerId, asOfUtc.Value, cancellationToken)
                : null;
            var read = asOfRead is null
                ? await DarlingJobReader.ReadRunningJobsAsync(postgres, resolved.ServerId, cancellationToken)
                : new DarlingJobReader.RunningJobsRead(asOfRead.Jobs, null);
            var rows = read.Jobs;
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "running_jobs", cancellationToken)
                    ?? (asOfRead is not null && asOfUtc is DateTime at
                        ? asOfRead.NoneFoundAt is DateTime noneAt
                            ? McpHelpers.Status("empty", $"No SQL Agent job was running at the collection of {McpHelpers.FormatUtcInstant(noneAt)}.")
                            : McpHelpers.Status("unavailable", AsOfSnapshot.NoneMessage("running jobs", asOfRead.Lookback, at))
                        : null)
                    /* #2546: the msdb case. "No running SQL Agent jobs found" is an affirmative claim about
                       the server's Agent, and it is the wrong one when the monitoring login was refused the
                       job tables — the collector runs, is denied, and records that denial with the GRANT to
                       issue. Reporting it here is the difference between "nothing is running" and "we cannot
                       see what is running". */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "running_jobs", cancellationToken)
                    /* #2559: the case the line above cannot see. StatusAsync reports what the collector's last
                       run RECORDED, and a collector whose AppliesTo gate is off never runs — the runner returns
                       before writing any collection_log row, deliberately, because a per-cycle fake row was
                       thousands of rows a day of noise. So the gated-off server produced no evidence, this fell
                       through to the "empty" line below, and we went back to asserting the Agent is idle on a
                       server we were never permitted to look at. That is the exact claim #2546 set out to
                       remove, surviving in the one case that records nothing to read.

                       The gate is !IsAzureSqlDb && !IsAwsRds. The engine half is already answered above,
                       so AWS RDS is the only remaining candidate (#2559 removed HasMsdbAccess from this gate). Since #6894 the registry records the RDS fact on
                       every connect and the capability read above answers not_collected for it, so this route is reached only by a server no
                       connect has stamped yet (or a read that failed).
                       The message still names it as a possible cause: a run that is merely late looks the same
                       from here. The text is shared with Lite, so the two tools cannot drift. */
                    ?? await DarlingRuntimePrecondition.GatedOffStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "running_jobs",
                        CollectorRuntimePrecondition.RunningJobsPossibleCauses,
                        cancellationToken)
                    /* The freshness bound (#1812): the last good collection is older than three missed cycles, so "none found" would be
                       a claim about now that the store cannot back (an offline server, a lost msdb login or a switched-off collector
                       all look like this). It says when collection last worked. */
                    ?? (read.LastGoodCollection is DateTime lastGood
                        ? McpHelpers.Status("unavailable", PerformanceMonitor.Alerting.RunningJobsCurrency.NotCurrentNote(lastGood))
                        : null)
                    /* #7459: the last fallback used to say "empty" and hedge that the collector may not have run, which is the tool saying it
                       does not know whether it looked. A good run on record is the look: empty, as of that run. No run on record is unavailable. */
                    ?? EmptyRunningJobsStatus(await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "running_jobs", null, null, cancellationToken));

            var jobs = rows.Select(r => new
            {
                job_name = r.JobName,
                job_id = r.JobId,
                job_enabled = r.JobEnabled,
                start_time = McpHelpers.FormatUtcInstant(r.StartTimeUtc),
                current_duration_seconds = r.CurrentDurationSeconds,
                current_duration_formatted = DarlingJobReader.FormatDuration(r.CurrentDurationSeconds),
                avg_duration_seconds = r.AvgDurationSeconds,
                avg_duration_formatted = DarlingJobReader.FormatDuration(r.AvgDurationSeconds),
                p95_duration_seconds = r.P95DurationSeconds,
                p95_duration_formatted = DarlingJobReader.FormatDuration(r.P95DurationSeconds),
                successful_run_count = r.SuccessfulRunCount,
                is_running_long = r.IsRunningLong,
                percent_of_average = r.PercentOfAverage
            });

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3653: captured_at, the #3637 census's one spelling for a latest read's stamp - see
                   DarlingMcpDataTools.GetServerProperties for why it is a cut-over and not an alias. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                running_job_count = rows.Count,
                long_running_count = rows.Count(r => r.IsRunningLong),
                jobs
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_running_jobs", ex);
        }
    }

    /// <summary>The run statuses <c>get_job_history</c> accepts, by their <c>sysjobhistory</c> codes 0 to 3.</summary>
    private static readonly string[] HistoryStatuses = ["Failed", "Succeeded", "Retry", "Canceled"];

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_job_history"), Description("Gets retained SQL Agent job runs ending at as_of, newest first, for a server or fleet. Filters apply before limit. Times UTC. Empty: none matched; not_collected: this engine has no Agent. window_truncated: floor, not limit; effective_start: reach; truncated: more left. Agent: agent_running, agent_status_desc, next_run, captured_at (empty: hints); fleet: agents_total/_running (servers with a snapshot), agents_not_running (stopped or unknown).")]
    public static Task<string> GetJobHistory(
        NpgsqlDataSource postgres,
        [Description("Server name or display name. Omit for every server.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Exact job name, case-insensitive.")] string? job_name = null,
        [Description("Run status: Failed, Succeeded, Retry or Canceled.")] string? status = null,
        [Description("Exact job category name, case-insensitive.")] string? category = null,
        [Description("Maximum number of runs to return. Default 100.")] int limit = 100,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Only runs of at least this many seconds. Omit for all runs.")] int? min_duration_seconds = null,
        [Description("Rows to skip (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => GetJobHistoryPage(postgres, server_name, hours_back, job_name, status, category, limit, as_of, min_duration_seconds,
            cancellationToken, offset, McpResponseBudget.DefaultBytes, logger);

    /// <summary>#12927: the read behind the tool. The web page passes no budget and keeps every row.</summary>
    #pragma warning disable CA1068 // the page arguments trail the token, as on the tool
    internal static async Task<string> GetJobHistoryPage(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? job_name, string? status, string? category, int limit,
        string? as_of, int? min_duration_seconds = null, CancellationToken cancellationToken = default,
        int offset = 0, int? responseByteBudget = null, ILogger? logger = null)
    {
    #pragma warning restore CA1068
        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd)
            ?? McpHelpers.ValidateTop(limit)
            ?? McpHelpers.ValidateOffset(offset, limit, "limit")
            ?? McpHelpers.ValidateChoice(status, HistoryStatuses, "status")
            ?? (min_duration_seconds < 0 ? McpHelpers.Refusal("min_duration_seconds", $"Invalid min_duration_seconds value '{min_duration_seconds}'. Must be zero or a positive number of seconds.") : null);
        if (validation != null) return validation;

        try
        {
            /* Fleet-wide when no server is named: the resolver would auto-pick or refuse, and neither is the
               answer to "every server". A named server resolves through the registry as everywhere else. */
            (int ServerId, string DisplayName)? scope = null;
            /* #6860: the registry is read in both forms: the one rule for the name an answer shows (AnswerNameOf, #6179) names every row. */
            var (servers, fault) = await DarlingServerResolver.LoadEnabledOrFaultAsync(postgres, cancellationToken);
            if (fault != null) return fault;
            if (!string.IsNullOrWhiteSpace(server_name))
            {
                /* #6860: the answer names the server by its display name (#6179), not the registry connection key. */
                var (resolved, error) = DarlingServerResolver.ResolveOrErrorForAnswer(servers, server_name);
                if (error != null) return error;
                scope = (resolved.ServerId, resolved.DisplayName);
                ReadScope.NoteServer(resolved.ServerId, servers.Find(s => s.ServerId == resolved.ServerId)?.AddedUtc, resolved.DisplayName);
            }

            var filter = new JobHistoryFilter(
                string.IsNullOrWhiteSpace(job_name) ? null : job_name.Trim(),
                string.IsNullOrWhiteSpace(status) ? null : Array.FindIndex(HistoryStatuses, s => string.Equals(s, status.Trim(), StringComparison.OrdinalIgnoreCase)),
                string.IsNullOrWhiteSpace(category) ? null : category.Trim(),
                windowEnd,
                min_duration_seconds) { AllowedServerIds = DarlingServerResolver.WebAllowedServerIds };

            var requestedStart = windowEnd.AddHours(-hours_back);
            var fetched = await DarlingJobHistoryReader.GetAsync(
                postgres, requestedStart, scope?.ServerId, offset + limit + 1, McpCommandDeadlines.ReadSeconds, filter, cancellationToken);
            var fromOffset = fetched.Skip(offset).ToList();
            var truncated = fromOffset.Count > limit;
            if (offset > 0 && fetched.Count > 0 && fetched.Count <= offset)
                return McpHelpers.Status("empty", $"No job runs past offset {offset}: the window holds {fetched.Count}.");
            /* The reader's SQL label is the Viewer's column: COALESCE(display_name, collected name) over every registered server, enabled
               or not. The answer must not take it. A row of an enabled server answers AnswerNameOf (the clash check is over the enabled
               registry). Every other row (a disabled server, a removed one, or one with no servers row) answers its connection key,
               servers.server_name when a servers row exists, else the collected name, and never a display name: a disabled server that
               still carries a display name an enabled server also carries would otherwise show two servers under one name. */
            var answerNames = servers.ToDictionary(x => x.ServerId, x => DarlingServerResolver.AnswerNameOf(servers, x));
            var shown = fromOffset.Take(limit).ToList();
            var otherIds = shown.Select(r => r.ServerId).Where(id => !answerNames.ContainsKey(id)).Distinct().ToArray();
            var keys = new Dictionary<int, string>();
            if (otherIds.Length > 0)
            {
                await using var keyCommand = postgres.CreateCommand("SELECT server_id, server_name FROM servers WHERE server_id = ANY($1)");
                keyCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                keyCommand.Parameters.AddWithValue(otherIds);
                await using var keyReader = await keyCommand.ExecuteReaderAsync(cancellationToken);
                while (await keyReader.ReadAsync(cancellationToken))
                {
                    keys[keyReader.GetInt32(0)] = keyReader.GetString(1);
                }
            }

            var rows = shown
                .Select(r => answerNames.TryGetValue(r.ServerId, out var named) ? r with { ServerName = named }
                    : keys.TryGetValue(r.ServerId, out var key) ? r with { ServerName = key } : r)
                .ToList();

            var source = DataWindowFloor.Source.ForCollectorTable("job_history");
            /* #7010: the shared notice. This read built its own verdict from GetForServerAsync, which answers null for a window of 90 minutes or
               less and for one the store holds nothing in, and a null floor read as covered, so an EMPTY answer over a window before the data
               said window_truncated false. The notice reads a null floor on an empty answer as NOT covered. Job history is an event surface (a
               run's own time can sit long before the collection that stored it), so coverage starts at the earlier of the probe's floor and the
               oldest run shown (ReadEventAsync). */
            string[]? scopedNames = scope is { } one ? [servers.First(x => x.ServerId == one.ServerId).ServerName] : null;
            var notice = DarlingServerResolver.WebAllowedServerIds is not null ? McpWindowNotice.Unavailable : await DarlingMcpWindowNotice.ReadEventAsync(
                () => DataWindowFloor.GetAsync(postgres, [source], scopedNames, requestedStart, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken),
                rows.Count > 0 ? rows[^1].RunDateTimeUtc : null, requestedStart, windowEnd, "job_history", emptyAnswer: rows.Count == 0, fleet: scopedNames is null, cancellationToken: cancellationToken,
                /* #12948: one named server is judged here, the fleet below (#13018). */
                watched: scopedNames is [var scopedName] ? DarlingMcpWindowNotice.WatchedByTable(postgres, "job_history", scopedName, requestedStart, windowEnd, null, cancellationToken) : null);

            if (rows.Count == 0)
            {
                if (scope is { } s1)
                {
                    var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, s1.ServerId, s1.DisplayName, "job_history", cancellationToken);
                    if (notCollected != null) return notCollected;
                }
                else
                {
                    /* #6178: no server named. When no registered server can have an Agent (every one an Azure SQL Database),
                       "no runs matched" is not_collected, not a true negative. One server that could have jobs keeps the empty answer. */
                    var fleetNotCollected = await DarlingEngineCapability.FleetNotCollectedStatusAsync(postgres, "job_history", cancellationToken);
                    if (fleetNotCollected != null) return fleetNotCollected;
                }

                /* An empty answer is where "the Agent was stopped" matters most, so its hints carry the Agent state too. */
                var emptyHints = new Dictionary<string, object?>();
                Dictionary<string, object?> fleetHints = [];
                if (scope is null)
                {
                    (notice, fleetHints) = await JudgeFleetAsync(postgres, notice, answerNames, requestedStart, windowEnd, logger, cancellationToken);
                }

                notice.AddTo(emptyHints);
                /* #13018: tells the Job History page a range the row floor alone cut from one that was not watched. */
                if (notice is { WindowState: "partly_watched", WatchSentence: null }) emptyHints["cut_by_retention"] = true;
                foreach (var (key, value) in fleetHints) emptyHints[key] = value;
                await AddAgentStateAsync(postgres, emptyHints, scope, answerNames, windowEnd, cancellationToken);
                return McpHelpers.WatchedStatus(McpHelpers.Status("empty", notice.QuietUnlessCut(factual: "No job runs matched in the requested time range", coveredClaim: "."), emptyHints));
            }

            var runs = rows.Select(r => new
            {
                run_time = McpHelpers.FormatEffectiveStart(r.RunDateTimeUtc),
                server = r.ServerName,
                job_name = r.JobName,
                category = r.CategoryName,
                step = r.StepId == 0 ? "(Job outcome)" : $"{r.StepId}: {r.StepName}",
                status = r.RunStatus >= 0 && r.RunStatus < HistoryStatuses.Length ? HistoryStatuses[r.RunStatus] : r.RunStatusDesc,
                duration_seconds = r.RunDurationSeconds,
                duration_formatted = DarlingJobReader.FormatDuration(r.RunDurationSeconds),
                retries = r.RetriesAttempted,
                last_success = McpHelpers.FormatEffectiveStart(r.LastSuccessfulRunUtc),
                is_long_running = r.IsLongRunning,
                message = McpHelpers.Truncate(r.Message, 500)
            }).ToList();

            var envelope = new Dictionary<string, object?>();
            envelope["server"] = scope?.DisplayName;
            envelope["hours_back"] = hours_back;
            if (!notice.IsUnavailable)
            {
                envelope["effective_start"] = notice.EffectiveStart;
                envelope["window_truncated"] = notice.WindowTruncated;
                envelope["truncation_note"] = notice.TruncationNote;
            }

            envelope["shown"] = runs.Count;
            envelope["truncated"] = truncated;
            await AddAgentStateAsync(postgres, envelope, scope, answerNames, windowEnd, cancellationToken);
            envelope["runs"] = runs;
            var reply = JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
            /* #12927: the MCP page is held to the response budget, oldest runs left off. A run is stored after it ends, so a run from
               before as_of can still arrive between two calls and move the pages. */
            return responseByteBudget is int budget
                ? McpResponseBudget.CapOffsetReply(reply, "runs", "newest first", "job runs", "limit", offset, McpResponseBudget.AsOfArgument(windowEnd),
                    (payload, kept, inScope) =>
                    {
                        payload["shown"] = kept;
                        payload["truncated"] = truncated || kept < inScope;
                    }, budget, " A run stored between the calls moves the pages, so a run can come back twice.")
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_job_history", ex);
        }
    }

    /// <summary>How many servers a fleet sentence names.</summary>
    private const int MaxNamedNotWatched = 10;

    /// <summary>How many servers one list under <c>hints</c> holds, so the reply of a large fleet stays under the response limit. A count stands beside it.</summary>
    private const int MaxListedNotWatched = 100;

    /// <summary>
    /// #13018: an empty fleet answer judged for every server that can have an Agent, in one read. A server that was not watched for the whole
    /// range and a server that could not be judged (its run history is gone or starts later, or the read failed) are counted and named apart. The state is
    /// <c>partly_watched</c> while one server watched a part of the range. The hints hold the lists and their counts.
    /// </summary>
    private static async Task<(McpWindowNotice Notice, Dictionary<string, object?> Hints)> JudgeFleetAsync(
        NpgsqlDataSource postgres, McpWindowNotice notice, IReadOnlyDictionary<int, string> answerNames, DateTime start, DateTime end,
        ILogger? logger, CancellationToken cancellationToken)
    {
        var hints = new Dictionary<string, object?>();
        var allowed = DarlingServerResolver.WebAllowedServerIds;
        var servers = answerNames.Where(s => allowed is null || allowed.Contains(s.Key)).Select(s => (ServerId: s.Key, ServerName: s.Value)).ToList();
        var noAgent = await DarlingEngineCapability.NotCollectedReasonsAsync(postgres, servers, "job_history", cancellationToken);
        servers.RemoveAll(s => noAgent.ContainsKey(s.ServerId));
        if (servers.Count == 0)
        {
            return (notice, hints);
        }

        /* The runs alone decide here, so no server costs a read of its own. Purged rows are the fleet's row floor's to say (below). */
        var verdicts = await CardWatchReader.JudgePairsAsync(
            postgres, servers.Select(s => (s.ServerId, "job_history")).ToList(), (_, _) => true, start, end,
            McpCommandDeadlines.ReadSeconds,
            onFailure: ex => logger?.LogWarning(ex, "The watched range of the fleet's job history could not be read"), cancellationToken: cancellationToken);
        var missed = servers
            .Select(s => (Name: s.ServerName, Verdict: verdicts.GetValueOrDefault((s.ServerId, "job_history"), WatchVerdict.Unknown)))
            .Where(s => !s.Verdict.IsAllClear)
            .OrderBy(s => s.Name, StringComparer.OrdinalIgnoreCase)
            .ToList();
        if (missed.Count == 0)
        {
            return (notice.Judged(new WatchVerdict(WatchKind.AllClear, null), end), hints);
        }

        /* PartlyWatched is the group whose older part alone is unknown. */
        var groups = missed.ToLookup(s => Unjudged(s.Verdict) ? s.Verdict.Kind : WatchKind.NotWatched);
        var unwatched = groups[WatchKind.NotWatched].ToList();
        var unjudged = missed.Where(s => Unjudged(s.Verdict)).ToList();
        AddServers("servers_not_watched", unwatched);
        AddServers("servers_not_judged", unjudged);

        /* One reason holds for the whole fleet: its own sentence says it. A partly watched range has times of its own per server. */
        if (unjudged.Count == servers.Count && groups.Count == 1 && !groups.Contains(WatchKind.PartlyWatched))
        {
            return (notice.Judged(unjudged[0].Verdict, end), hints);
        }

        var nothingWatched = missed.Count == servers.Count && missed.All(s => s.Verdict.Kind != WatchKind.PartlyWatched);
        var of = $"of {CountText.Plural(servers.Count, "server")}";
        var parts = new List<string>();
        if (unwatched.Count > 0)
        {
            parts.Add(nothingWatched && unjudged.Count == 0
                ? $"No server was watched in this range, so this is not an all-clear: {Named(unwatched)}."
                : $"The job_history collector did not watch the whole range on {unwatched.Count} {of}, so a run there can be missing: {Named(unwatched)}.");
        }

        if (groups[WatchKind.PartlyWatched].ToList() is { Count: > 0 } older)
        {
            parts.Add($"The run history does not reach back to the start of this range on {older.Count} {of}, so it cannot show whether all of the part before "
                + $"{older.Max(s => s.Verdict.FromUtc!.Value).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} UTC was watched: {Named(older)}.");
        }

        if (groups[WatchKind.NotHeld].ToList() is { Count: > 0 } gone)
        {
            parts.Add($"The run history no longer covers this range on {gone.Count} {of}, so it cannot show whether they were watched: {Named(gone)}.");
        }

        if (groups[WatchKind.Unknown].ToList() is { Count: > 0 } unread)
        {
            parts.Add($"The run history of {unread.Count} {of} could not be read, so it is unknown whether they were watched: {Named(unread)}.");
        }

        var notHeld = DarlingMcpWindowNotice.HoldsNothing(notice);
        if (!nothingWatched && notice.TruncationNote is { } floorNote)
        {
            parts.Add(floorNote);
        }

        var sentence = string.Join(" ", parts);
        var states = missed.Select(s => s.Verdict.State).Distinct().ToList();
        return (
            new McpWindowNotice(nothingWatched || notHeld ? null : notice.EffectiveStart ?? McpHelpers.FormatEffectiveStart(start), true, sentence)
            {
                WindowState = nothingWatched
                    ? states.Count == 1 ? states[0] : unjudged.Count > 0 ? "unknown" : "not_watched"
                    : notHeld ? "not_held" : "partly_watched",
                WatchSentence = sentence,
            },
            hints);

        static bool Unjudged(WatchVerdict verdict) => verdict.Kind is WatchKind.NotHeld or WatchKind.Unknown || verdict.OnlyOlderPartUnknown;

        static string Named(List<(string Name, WatchVerdict Verdict)> group) =>
            string.Join(", ", group.Take(MaxNamedNotWatched).Select(s => s.Name))
            + (group.Count > MaxNamedNotWatched ? $" and {group.Count - MaxNamedNotWatched} more" : "");

        void AddServers(string key, List<(string Name, WatchVerdict Verdict)> group)
        {
            if (group.Count == 0) return;
            hints[key + "_count"] = group.Count;
            hints[key] = group.Take(MaxListedNotWatched)
                .Select(s => new Dictionary<string, object?> { ["server"] = s.Name, ["window_state"] = s.Verdict.State }).ToList();
        }
    }

    /// <summary>
    /// The Agent state as of <paramref name="windowEnd"/> (the <c>as_of</c> anchor, or now), so a past <c>as_of</c> reads what the
    /// Agent was doing then (#5242). The Agent read is an addition to the runs: any error but cancellation reads as null, so the
    /// answer goes out without the Agent fields instead of losing the runs.
    /// </summary>
    private static async Task<List<DarlingJobReader.AgentState>?> TryReadAgentStatesAsync(
        NpgsqlDataSource postgres, int? serverId, DateTime windowEnd, CancellationToken cancellationToken)
    {
        try
        {
            var states = await DarlingJobReader.ReadLatestAgentStatesAsync(postgres, serverId, windowEnd, cancellationToken);
            return DarlingServerResolver.WebAllowedServerIds is { } ids
                ? states.Where(state => ids.Contains(state.ServerId)).ToList()
                : states;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// Adds the SQL Agent state to an answer's envelope. One named server gets the four fields flat. The fleet gets
    /// <c>agents_total</c>, <c>agents_running</c> and <c>agents_not_running</c> (each server whose Agent is stopped or unknown).
    /// A server with no Agent service is listed with <see cref="DarlingJobReader.NoAgentServiceDescription"/> and a null flag,
    /// not counted as stopped. A named server with no snapshot at or before the window's end reads as unknown. A null
    /// <paramref name="states"/> (the read failed) adds nothing.
    /// </summary>
    private static async Task AddAgentStateAsync(
        NpgsqlDataSource postgres, Dictionary<string, object?> envelope, (int ServerId, string DisplayName)? scope,
        IReadOnlyDictionary<int, string> answerNames, DateTime windowEnd, CancellationToken cancellationToken)
    {
        var states = await TryReadAgentStatesAsync(postgres, scope?.ServerId, windowEnd, cancellationToken);
        /* A named server with no snapshot is unknown only when the agent_status collector runs on its engine. Where it does not (an
           RDS instance, an Azure SQL Database) the gap is structural, and the description says so instead of sending the reader
           to collection health, the same engine gate get_running_jobs and get_agent_alerts answer through. */
        string? notCollected = null;
        if (states is { Count: 0 } && scope is { } named)
        {
            var reasons = await DarlingEngineCapability.NotCollectedReasonsAsync(postgres, [(named.ServerId, named.DisplayName)], "agent_status", cancellationToken);
            reasons.TryGetValue(named.ServerId, out notCollected);
        }
        AddAgentState(envelope, scope, answerNames, states, notCollected);
    }

    private static void AddAgentState(
        Dictionary<string, object?> envelope, (int ServerId, string DisplayName)? scope,
        IReadOnlyDictionary<int, string> answerNames, List<DarlingJobReader.AgentState>? states, string? notCollected = null)
    {
        if (states is null) return;
        if (scope is null)
        {
            /* Counts for every server, detail only for the ones that are not known to be running: a healthy fleet adds
               a few bytes however many servers it has, and a stopped or unknown Agent is named. */
            envelope["agents_total"] = states.Count;
            envelope["agents_running"] = states.Count(a => a.AgentRunning == true);
            envelope["agents_not_running"] = states.Where(a => a.AgentRunning != true).Select(a => AgentFields(a, answerNames)).ToList();
            return;
        }

        var one = states.Count > 0
            ? states[0]
            : new DarlingJobReader.AgentState(scope.Value.DisplayName, null, notCollected ?? DarlingJobReader.AgentUnknownDescription, null, default);
        envelope["agent_running"] = one.AgentRunning;
        envelope["agent_status_desc"] = one.AgentStatusDesc;
        envelope["next_run"] = McpHelpers.FormatEffectiveStart(one.NextRunUtc);
        envelope["captured_at"] = states.Count > 0 ? McpHelpers.FormatEffectiveStart(one.CapturedAtUtc) : null;
    }

    /* #6860: the server is named by the same answer-name rule as runs[] (answerNames, built from AnswerNameOf over the enabled
       registry, which is the population the Agent read covers), so one payload names a server one way and the name resolves
       back as server_name. The reader's SQL label is the fallback for a state with no id. */
    private static Dictionary<string, object?> AgentFields(DarlingJobReader.AgentState a, IReadOnlyDictionary<int, string> answerNames) => new()
    {
        ["server"] = answerNames.GetValueOrDefault(a.ServerId, a.Server),
        ["agent_running"] = a.AgentRunning,
        ["agent_status_desc"] = a.AgentStatusDesc,
        ["captured_at"] = McpHelpers.FormatEffectiveStart(a.CapturedAtUtc)
    };
}
