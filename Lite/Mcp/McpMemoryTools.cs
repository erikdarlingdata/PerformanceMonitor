using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpMemoryTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_memory_stats"), Description("Gets the latest memory statistics snapshot: physical memory, buffer pool size, plan cache size, memory utilization %, and SQL Server memory model. Use this for a quick memory health check; use get_memory_clerks to see detailed breakdown by component. LATEST IS A TIME: this reads one snapshot, not a window, and captured_at is the instant that snapshot was collected - read it before treating any figure as current, because the newest row a store holds can be minutes or days old." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetMemoryStats(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var stats = await dataService.GetLatestMemoryStatsAsync(resolved.ServerId);
            if (stats == null)
            {
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_stats")
                    ?? McpHelpers.Status("unavailable", "No memory stats available."));
            }

            /* ONE edition for the whole answer, read once from the source every Lite MCP engine gate reads (the newest
               collected server_properties row), the same one NotCollectedStatusAsync reads on this tool's miss path.
               engine_edition, memory_note and the memory-state pair all follow it, so the tool cannot disagree with its
               own gate. The memory read carries no edition of its own. */
            var engineEdition = await McpEngineCapability.EngineEditionAsync(dataService, resolved.ServerId);

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, MemoryStatsPayload(resolved.DisplayName, stats, engineEdition));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_memory_stats", ex);
        }
    }

    /// <summary>
    /// The <c>get_memory_stats</c> payload for one snapshot and the engine edition the tool read
    /// (<see cref="CollectorEngineCapability.UnknownEngineEdition"/> if none). Darling's tool emits the same shape
    /// and words.
    ///
    /// <para>On Azure SQL Database (edition 5) <c>total_physical_memory_mb</c> is the database's memory limit, so a
    /// last <c>memory_note</c> is added. The stored memory state there is a constant "Available", so
    /// <c>system_memory_state</c> is null with a note (<see cref="ServerHardwareScope.MemoryStateOrNull"/>).</para>
    /// </summary>
    internal static string MemoryStatsPayload(string serverName, MemoryStatsRow stats, int engineEdition)
    {
        var payload = new
        {
            server = serverName,
            /* #3541 A10: the one stamp every latest-snapshot read publishes, under the one name. */
            captured_at = McpHelpers.FormatUtcInstant(stats.CollectionTime),
            total_physical_memory_mb = stats.TotalPhysicalMemoryMb,
            available_physical_memory_mb = stats.AvailablePhysicalMemoryMb,
            memory_utilization_pct = Math.Round(stats.MemoryUtilizationPercent, 1),
            system_memory_state = ServerHardwareScope.MemoryStateOrNull(engineEdition, stats.SystemMemoryState),
            system_memory_state_note = ServerHardwareScope.MemoryStateNoteFor(engineEdition),
            sql_memory_model = stats.SqlMemoryModel,
            target_server_memory_mb = stats.TargetServerMemoryMb,
            total_server_memory_mb = stats.TotalServerMemoryMb,
            buffer_pool_mb = stats.BufferPoolMb,
            plan_cache_mb = stats.PlanCacheMb,
            engine_edition = engineEdition == CollectorEngineCapability.UnknownEngineEdition ? (int?)null : engineEdition
        };

        if (!ServerHardwareScope.HardwareIsTheHosts(engineEdition))
            return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);

        var scoped = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        return ServerHardwareScope.WithMemoryNote(scoped).ToJsonString(McpHelpers.JsonOptions);
    }

    [McpServerTool(Name = "get_memory_trend"), Description("Gets memory usage over time in time buckets: total server, target, buffer pool and plan cache memory, with granted memory from the memory-grant series joined per bucket. total_granted_mb is null where that series has no snapshot (granted_note says why); use get_memory_grants for grant detail. A reply over the 32,768-byte response budget keeps the newest whole points: budget_truncated is true with a budget_note saying how many of how many points fit and the time of the first point returned (set as_of to that time to read the points before it, or pass a wider bucket_minutes when the note offers one)." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetMemoryTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #3960: bucketed as on Darling; the desktop chart's per-collection read (GetMemoryTrendAsync) is untouched. */
            var budget = TrendBudget.Mcp(TrendBuckets.MemoryMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var points = await dataService.GetMemoryBucketsAsync(resolved.ServerId, hours_back, windowEnd, bucketMinutes);

            if (points.Count == 0)
            {
                /*
                    A bare empty array here told an MCP client nothing at all -- and Darling's twin already
                    returned a status envelope, so the same tool name gave two different answers depending
                    on which SKU it was pointed at. Both now make the same distinction in the same words: a
                    server that collected fine and was quiet in THIS window wants the window widened, while
                    a server the collector has never touched wants somebody to go look at collection, and
                    widening will never fill it. Probed only here, against the SAME source the trend read.
                */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_stats", awsRdsKind: AwsRdsKind.None);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_stats", range: (windowEnd.AddHours(-hours_back), windowEnd));
                if (precondition != null)
                {
                    return precondition;
                }

                var emptyNotice = await McpQueryTools.EmptyWindowNoticeAsync(dataService, QueryWindowRelation.MemoryStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "memory_stats");
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(await dataService.HasAnyMemoryStatAsync(resolved.ServerId)
                    ? McpHelpers.Status(
                        "empty",
                        McpQueryTools.QuietWindowMessage(emptyNotice, $"No memory samples recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}", ". This server HAS collected memory stats before, so this window is genuinely quiet rather than broken: widen hours_back to find the most recent samples."))
                    : McpHelpers.Status(
                        "unavailable",
                        $"No memory stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: the memory_stats collector has stored nothing at all for this server. Check that collection is running and that the server is enabled; get_memory_stats will be equally empty until it does."),
                    dataService, emptyNotice, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd));
            }

            /* Joined from the memory-grant series (#3548), SUM(granted_memory_mb) across pools per snapshot — the
               series the Memory Overview overlay charts — bucketed at the SAME width and joined on the bucket
               (#3960), where it used to be the nearest snapshot within 30 seconds of each memory sample. A bucket no
               grant snapshot fell into publishes null, never a fabricated 0 (#3529); a genuine 0.0 still appears
               where snapshots exist with nothing granted. Darling's tool builds the same payload. */
            var grants = await dataService.GetGrantBucketsAsync(resolved.ServerId, hours_back, windowEnd, bucketMinutes);
            /* #3653 A5: the window's baseline discontinuities, the payload's trailing key on every trend tool of
               both SKUs — see BaselineDiscontinuities; Darling's DarlingMcpTrendTools carries the same block. */
            var discontinuities = await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            var trendReply = await McpQueryTools.WithDataWindowNoticeAsync(TrendPayloads.MemoryTrend(
                resolved.DisplayName, hours_back, points, grants, bucketMinutes, bucket_minutes is not null,
                budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities)),
                dataService, QueryWindowRelation.MemoryStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "memory_stats");

            /* #11243: a week of memory points ran past the 32,768-byte response budget with no word of it. The newest whole points that fit are
               kept and the reply says so (budget_truncated, budget_note with how many of how many fit, the first point returned, the bucket
               width that fits the window and the as_of that reads the points before it), as get_query_trend does. The bucket is not widened here:
               the note offers a wider bucket_minutes and the caller passes it. Darling's twin. */
            var masterNote = await McpMasterFigures.NoteAsync(dataService, serverManager, resolved.ServerId);
            return McpMasterFigures.With(McpResponseBudget.CapArrayInReply(
                trendReply, "trend", "newest points kept, oldest first", "points",
                kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, 1, points[points.Count - kept].BucketStart),
                "budget_truncated", "budget_note", McpMasterFigures.BudgetFor(masterNote), keepNewest: true), masterNote);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_memory_trend", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_memory_clerks"), Description("Gets the top memory consumers by memory clerk type: shows which SQL Server components are using the most memory. LATEST IS A TIME: this reads the newest clerk snapshot, not a window, and captured_at is the instant it was collected.")]
    public static async Task<string> GetMemoryClerks(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetLatestMemoryClerksAsync(resolved.ServerId);

            if (rows.Count == 0)
                /*
                    ONE branch here, deliberately, and it is the reason this read gets no existence probe.
                    The read is "every clerk at MAX(collection_time)", so zero rows back is logically the
                    same statement as zero rows in the table — any probe against that source would agree
                    with the read by construction. What the caller needs told is that an empty clerk list is
                    NEVER a quiet period, because on a live SQL Server it cannot be. Same words as Darling's
                    twin.
                */
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_clerks", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_clerks")
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No memory-clerk snapshot is available for {resolved.DisplayName}. This read returns the LATEST snapshot rather than a window, so an empty result is never a quiet period: a live SQL Server always has memory clerks. It means nothing the memory_clerks collector stored is still retained, either because it has not run for this server or because its rows have aged out. Check get_collection_health and get_collection_log for the memory_clerks collector."));

            var result = rows.Select(r => new
            {
                clerk_type = r.ClerkType,
                memory_mb = Math.Round(r.MemoryMb, 2)
            });

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* Every row shares this stamp by construction (the read is every clerk at MAX(collection_time)). */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                clerks = result
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_memory_clerks", ex);
        }
    }

    [McpServerTool(Name = "get_memory_pressure_events"), Description("Gets memory pressure events (memory_notification: RESOURCE_MEMPHYSICAL_LOW/_HIGH, RESOURCE_MEMVIRTUAL_LOW, RESOURCE_MEM_STEADY) from RING_BUFFER_RESOURCE_MONITOR, over a sample_time window ending at as_of (default 24h), oldest first. Newest 200 (limit); summary counts the window; read truncated. memory_indicators_process/_system: 0-1 normal, 2 medium (Resource Monitor trims caches, cuts grants), 3+ severe (aggressive eviction); process is this instance, system is the whole box. Empty: none in the window. not_collected: Azure SQL DB (no ring buffer) or a non-SQL Server target.\n<<GUIDE>> A reply past the 32 KB budget drops the oldest events and says so (budget_truncated, budget_note). Gets memory pressure notifications from the RING_BUFFER_RESOURCE_MONITOR ring buffer (same source as sp_pressuredetector). Returns RESOURCE_MEMPHYSICAL_LOW, RESOURCE_MEMVIRTUAL_LOW, RESOURCE_MEMPHYSICAL_HIGH, and RESOURCE_MEM_STEADY notifications with indicator values.\n\nIndicator scale (applies to both memory_indicators_process and memory_indicators_system):\n  0-1 = normal, no pressure\n  2   = medium pressure (SQL Server's Resource Monitor starts trimming caches and reducing grants)\n  3+  = severe pressure (aggressive buffer pool / plan cache eviction)\n\nmemory_indicators_process = SQL Server process itself is under memory pressure (workload-induced).\nmemory_indicators_system  = Windows is signaling low memory system-wide (could be other tenants on the box).\n\nNot available on Azure SQL DB (ring buffer not exposed). Process pressure: check get_memory_grants and get_memory_clerks. System pressure with process normal: check get_server_properties (likely another process on the box, not SQL Server)." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetMemoryPressureEvents(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Newest events to return, still oldest first. Default 200, max 1000. summary counts the whole window; read truncated.")] int limit = 200,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        /* limit is refused before the server is resolved, the same order as Darling, so a bad server name with a bad limit
           gets the same refusal on both products. */
        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var page = await dataService.GetMemoryPressureEventsPageAsync(resolved.ServerId, hours_back, limit, asOfUtc: windowEnd);
            var rows = page.Rows;
            if (rows.Count == 0)
            {
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_pressure_events", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_pressure_events", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    ?? await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty", "No memory pressure events found in the requested time range.",
                        (await McpQueryTools.WindowNoticeAsync(
                            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.MemoryPressureEvents, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd),
                            windowEnd.AddHours(-hours_back), windowEnd, "memory_pressure_events", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back), watchedBy: ["memory_pressure_events"]);
            }

            /* #4966: where this server's memory_pressure_events data starts for the window. The list is windowed on sample_time,
               the ring-buffer event's own time, which can sit before the first run that stored it, and the probe reads that same
               column beside the collector's runs (QueryWindowRelationTimeColumn), so the oldest event shown can never be older
               than the probe's floor: the plain notice, not the event-time form. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notice = await McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.MemoryPressureEvents, resolved.ServerId, requestedStart, windowEnd),
                requestedStart, windowEnd, "memory_pressure_events");

            string? rowCapNote = page.Truncated
                ? McpEventListBudget.RowCapLimitNote(page.ShownEvents, page.TotalEvents, limit, McpHelpers.MaxTop)
                : null;
            var reply = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: always present (false and null when the store covered the window). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #7516: the cap, whether the window held more (observed from the extra row), and the whole window's counts. events_returned is the
                   page's count; total_events is the window's. */
                limit,
                truncated = page.Truncated,
                events_returned = page.ShownEvents,
                /* #9337: the page's raw rows. events_returned counts events (a notification and one second), the unit total_events uses, so
                   it never exceeds total_events; several rows can share an event. */
                rows_returned = rows.Count,
                order = "oldest_first",
                oldest_returned_at = McpHelpers.FormatEffectiveStart(rows[0].SampleTime),
                newest_returned_at = McpHelpers.FormatEffectiveStart(rows[^1].SampleTime),
                limit_note = rowCapNote,
                indicator_note = PerformanceMonitor.Common.MemoryPressureIndicatorNote.For(
                    rows.Select(r => ((string?)r.MemoryNotification, (int?)r.MemoryIndicatorsProcess, (int?)r.MemoryIndicatorsSystem))),
                summary = new
                {
                    total_events = page.TotalEvents,
                    medium_or_worse_events = page.MediumOrWorseEvents,
                    by_notification = page.ByNotification.Select(n => new
                    {
                        memory_notification = n.MemoryNotification,
                        events = n.Events,
                        medium_or_worse_events = n.MediumOrWorseEvents
                    })
                },
                events = rows.Select(r => new
                {
                    sample_time = McpHelpers.FormatUtcInstant(r.SampleTime),
                    memory_notification = r.MemoryNotification,
                    memory_indicators_process = r.MemoryIndicatorsProcess,
                    memory_indicators_system = r.MemoryIndicatorsSystem,
                    memory_node_id = r.MemoryNodeId
                })
            }, McpHelpers.JsonOptions);

            /* #13021: rows with no event at medium or worse read as "no pressure", so the reply says how much of the range was watched. Darling's twin does the same. */
            if (page.MediumOrWorseEvents == 0)
            {
                reply = McpHelpers.WithWatchVerdict(
                    reply, await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "memory_pressure_events", requestedStart, windowEnd, overRows: true), windowEnd);
            }

            /* #11243: the page above is capped by rows (limit), not by bytes, so the default 200 rows of a busy week still ran past the
               32,768-byte response budget with no word of it. The newest events that fit are kept, whole events only, still oldest first
               (the page is the newest limit rows, so it is the oldest that go). budget_truncated and budget_note say so beside the
               limit_note, which keeps describing the row cap until the budget cut the page, then names the events kept and drops "Raise limit". The counts that describe the array are rewritten for the rows kept.
               Darling's twin does the same. */
            return McpResponseBudget.CapArrayInReply(
                reply, "events", "newest events kept, oldest first", "events",
                kept => McpEventListBudget.CutRemedy(kept, "oldest", rows[rows.Count - kept].SampleTime, rows[^1].SampleTime),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes,
                onKept: (payload, kept) =>
                {
                    var keptRows = rows.Skip(rows.Count - kept).ToList();
                    var shownEvents = LocalDataService.CountMemoryPressureEvents(keptRows);
                    payload["events_returned"] = shownEvents;
                    /* The row cap's "Raise limit" sentence is wrong once the budget cut the page: a larger limit cannot return more. Every measured size
                       sets the note, so the uncut size gets the row cap's own back. */
                    payload["limit_note"] = page.Truncated && kept < rows.Count ? McpEventListBudget.BudgetCutLimitNote(shownEvents, page.TotalEvents) : rowCapNote;
                    payload["rows_returned"] = kept;
                    payload["oldest_returned_at"] = McpHelpers.FormatEffectiveStart(keptRows[0].SampleTime);
                },
                keepNewest: true);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_memory_pressure_events", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Windowed)]
    [McpServerTool(Name = "get_resource_semaphore"), Description("Same snapshots as get_memory_grants, per semaphore+pool, plus target/max-target ceilings its grants[]/window[] omit. Granted/available memory, waiters, timeout/forced pressure, window ends at as_of. TWO READS: grants[] is the NEWEST snapshot (moment: captured_at/age_seconds); window[] aggregates EVERY snapshot (peak waiters+when, peak/min memory, summed timeout/forced deltas). Read window[] for 'was there pressure', grants[] for 'is there pressure now'. No rows: unavailable (not_collected first). interval_known false (restart marker or pre-column): zero deltas aren't 'no timeouts'. <<GUIDE>> Gets resource semaphore statistics showing granted vs available workspace memory against the target/max-target ceiling, waiter counts, and timeout/forced grant pressure indicators. High waiter counts or rising timeout/forced deltas indicate memory grant pressure affecting query performance. TWO READS UNDER ONE WINDOW: grants[] is the NEWEST snapshot in the window (one row per resource semaphore and pool), stamped once as captured_at with age_seconds against the window's end - it is a moment, not the window. window[] aggregates EVERY snapshot in the window per (resource_semaphore_id, pool_id): peak_waiter_count and peak_waiters_at (the most sessions ever seen waiting for a grant and when), peak_granted_memory_mb and peak_granted_at (the largest granted memory and when - not the time of peak waiters), min_available_memory_mb, and timeout_errors_in_window / forced_grants_in_window (the SUM of the per-interval deltas across the window). Each grants[] row also carries sample_interval_seconds, the measured seconds its two deltas accrued over; it is null with interval_known false when the row is a restart marker (no delta was knowable, so the zero deltas beside it are not 'no timeouts') or predates the column. interval_seconds is the interval these deltas cover, null when it can't be known - the same name the latch and spinlock tools use; sample_interval_seconds carries the same value and is kept for existing readers. " + McpToolGuideTopics.MemoryGrantWindowReadOrder)]
    public static async Task<string> GetResourceSemaphore(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24. window[] aggregates every snapshot in these hours; grants[] is the newest snapshot in them.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var rows = await dataService.GetResourceSemaphoreSnapshotAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            if (rows.Count == 0)
            {
                /* #7005: the window notice, so an empty answer says whether the store holds the window. */
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    ?? McpHelpers.Status("unavailable", "No memory grant data available."),
                    dataService, QueryWindowRelation.MemoryGrantStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "memory_grant_stats"));
            }

            /* #3541 A10: the window half, over the SAME window the latest read searched — its last_snapshot_at
               IS captured_at, so the two halves describe one span of the same rows. Same shape as Darling's. */
            var window = await dataService.GetResourceSemaphoreWindowAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            var result = rows.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                resource_semaphore_id = r.ResourceSemaphoreId,
                pool_id = r.PoolId,
                target_memory_mb = Math.Round(r.TargetMemoryMb, 2),
                /* #7676: null for the small-query semaphore (id 1): the DMV has no max target for it and the store keeps that NULL. */
                max_target_memory_mb = r.MaxTargetMemoryMb is double maxTarget ? Math.Round(maxTarget, 2) : (double?)null,
                total_memory_mb = Math.Round(r.TotalMemoryMb, 2),
                available_memory_mb = Math.Round(r.AvailableMemoryMb, 2),
                granted_memory_mb = Math.Round(r.GrantedMemoryMb, 2),
                used_memory_mb = Math.Round(r.UsedMemoryMb, 2),
                grantee_count = r.GranteeCount,
                waiter_count = r.WaiterCount,
                timeout_error_count = r.TimeoutErrorCount,
                forced_grant_count = r.ForcedGrantCount,
                timeout_error_count_delta = r.TimeoutErrorCountDelta,
                forced_grant_count_delta = r.ForcedGrantCountDelta,
                /* #3540 (v61): the interval the deltas accrued over, the way the perfmon and file-I/O tools
                   hand it over. A stored 0 is the calculator's no-delta-knowable marker (a restart, not a
                   quiet semaphore) and is reported as null rather than 0 — 0 seconds is not a measurement;
                   a pre-v61 row that never recorded one is null too. interval_known states the one thing
                   both nulls have in common: the two *_delta zeros beside them are not "none this interval". */
                sample_interval_seconds = r.SampleIntervalSeconds is > 0 ? r.SampleIntervalSeconds : null,
                /* #3653 item 17: the same fact under the name get_latch_stats/get_spinlock_stats use, beside
                   the original sample_interval_seconds rather than in place of it. */
                interval_seconds = r.SampleIntervalSeconds is > 0 ? r.SampleIntervalSeconds : null,
                interval_known = r.SampleIntervalSeconds is > 0
            });

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithDataWindowNoticeAsync(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                window_start = McpHelpers.FormatUtcInstant(windowEnd.AddHours(-hours_back)),
                window_end = McpHelpers.FormatUtcInstant(windowEnd),
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                age_seconds = McpLatestSnapshotStamp.AgeSeconds(rows[0].CollectionTime, windowEnd),
                grants = result,
                window = window.Select(WindowShape),
                window_note = WindowSamplingNote
            }, McpHelpers.JsonOptions),
                dataService, QueryWindowRelation.MemoryGrantStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "memory_grant_stats"));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_resource_semaphore", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Windowed)]
    [McpServerTool(Name = "get_memory_grants"), Description("Per-pool read of the snapshots get_resource_semaphore keeps per semaphore (it adds the target/max-target ceilings). Granted vs available workspace memory, waiters, timeout/forced grant deltas, over a window ending at as_of (default 1h). TWO READS: grants[] is the NEWEST snapshot in the window (a moment: captured_at/age_seconds); window[] aggregates EVERY snapshot in it, per pool (peak waiters+when, peak/min memory, summed timeout/forced deltas). Read window[] for 'was there pressure', grants[] for 'is there pressure now'. No rows: unavailable (or not_collected first). <<GUIDE>> Gets resource semaphore statistics showing granted vs available workspace memory per resource pool, waiter counts, and timeout/forced grant deltas. High waiter counts or rising timeout deltas indicate memory grant pressure affecting query performance. TWO READS UNDER ONE WINDOW: grants[] is the NEWEST snapshot in the window (one row per pool, summed across its semaphores), stamped once as captured_at with age_seconds against the window's end - it is a moment, not the window. window[] aggregates EVERY snapshot in the window per pool: peak_waiter_count and peak_waiters_at (the most sessions ever seen waiting on the pool at one instant and when), peak_granted_memory_mb and peak_granted_at (the largest granted memory and when - not the time of peak waiters), min_available_memory_mb, and timeout_errors_in_window / forced_grants_in_window (the SUM of the per-interval deltas across the window). " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.MemoryGrantWindowReadOrder)]
    public static async Task<string> GetMemoryGrants(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 1. window[] aggregates every snapshot in these hours; grants[] is the newest snapshot in them.")] int hours_back = 1,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #7879: grants[] is the newest collection itself. The chart read this used to take its last row from buckets a
               long window (past about 25 hours) averages into one stamped at the bucket start, so "now" was a mean over minutes. */
            var rows = await dataService.GetMemoryGrantsLatestAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            if (rows.Count == 0)
            {
                /* #7005: the window notice, so an empty answer says whether the store holds the window. */
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    ?? McpHelpers.Status("unavailable", "No memory grant data available."),
                    dataService, QueryWindowRelation.MemoryGrantStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "memory_grant_stats"));
            }

            /* grants[] is the latest snapshot in the window; window[] is the whole window (#3541 A10). */
            var latestTime = rows[0].CollectionTime;
            var latest = rows;
            var window = await dataService.GetMemoryGrantsWindowAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            var result = latest.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                pool_id = r.PoolId,
                available_memory_mb = Math.Round(r.AvailableMemoryMb, 2),
                granted_memory_mb = Math.Round(r.GrantedMemoryMb, 2),
                used_memory_mb = Math.Round(r.UsedMemoryMb, 2),
                grantee_count = r.GranteeCount,
                waiter_count = r.WaiterCount,
                timeout_error_count_delta = r.TimeoutErrorCountDelta,
                forced_grant_count_delta = r.ForcedGrantCountDelta
            });

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithDataWindowNoticeAsync(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                window_start = McpHelpers.FormatUtcInstant(windowEnd.AddHours(-hours_back)),
                window_end = McpHelpers.FormatUtcInstant(windowEnd),
                captured_at = McpHelpers.FormatUtcInstant(latestTime),
                age_seconds = McpLatestSnapshotStamp.AgeSeconds(latestTime, windowEnd),
                grants = result,
                window = window.Select(WindowShape),
                window_note = WindowSamplingNote
            }, McpHelpers.JsonOptions),
                dataService, QueryWindowRelation.MemoryGrantStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "memory_grant_stats"));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_memory_grants", ex);
        }
    }

    /// <summary>#6129: the window's peaks are maxima over the snapshots taken every collection interval, so a wait or grant
    /// shorter than the interval can fall between two snapshots. A peak of 0 is therefore "none sampled", not "no grant
    /// pressure": RESOURCE_SEMAPHORE waits in get_wait_stats can coexist with peak_waiter_count 0.</summary>
    internal const string WindowSamplingNote =
        "window[] peaks are sampled once per collection interval and can miss a wait or grant shorter than it; a peak of 0 does not rule out grant pressure (check RESOURCE_SEMAPHORE in get_wait_stats). A peak of 0 has a null *_at.";

    /// <summary>
    /// The window half's payload shape, shared by both lenses. The pool lens carries a null <c>resource_semaphore_id</c>, which
    /// <see cref="McpHelpers.JsonOptions"/> writes, so the key set is the same on both. Twin of Darling's
    /// <c>DarlingMcpMemoryGrantTools.WindowShape</c>.
    /// </summary>
    internal static object WindowShape(MemoryGrantWindowRow w) => new
    {
        resource_semaphore_id = w.ResourceSemaphoreId,
        pool_id = w.PoolId,
        snapshots_in_window = w.SnapshotsInWindow,
        first_snapshot_at = McpHelpers.FormatUtcInstant(w.FirstSnapshotAt),
        last_snapshot_at = McpHelpers.FormatUtcInstant(w.LastSnapshotAt),
        peak_waiter_count = w.PeakWaiterCount,
        peak_waiters_at = w.PeakWaiterCount > 0 ? McpHelpers.FormatUtcInstant(w.PeakWaitersAt) : null,
        peak_granted_memory_mb = Math.Round(w.PeakGrantedMemoryMb, 2),
        peak_granted_at = w.PeakGrantedMemoryMb > 0 ? McpHelpers.FormatUtcInstant(w.PeakGrantedAt) : null,
        min_available_memory_mb = Math.Round(w.MinAvailableMemoryMb, 2),
        timeout_errors_in_window = w.TimeoutErrorsInWindow,
        forced_grants_in_window = w.ForcedGrantsInWindow
    };
}
