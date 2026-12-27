using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpIoTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_file_io_stats"), Description("Gets the latest per-database-file I/O stats: read/write counts, bytes, stall times, calculated latency. LATEST IS A TIME: the newest snapshot, not a window (with as_of, the newest at or before it); captured_at is when it was collected, and the deltas cover the sample_interval_seconds ending there. For latency over time use get_file_io_trend. sample_interval_seconds 0 means no delta was knowable for that file (first sighting, counter reset, a gap) and that row's latencies are null, not 0. <<GUIDE>> Gets the latest file I/O statistics per database file: read/write counts, bytes, stall times, and calculated latency. High read latency (>20ms) or write latency (>10ms for data, >2ms for log) often indicates storage bottlenecks. Each row carries sample_interval_seconds, the measured seconds its deltas accrued over; a 0 means no delta was knowable for that file at this collection (first sighting, counter reset, or a gap past the delta policy, typically a restart) and its latencies are null rather than 0. A file with no reads has a null read latency, and one with no writes a null write latency. LATEST IS A TIME: this reads the newest file-I/O snapshot, not a window, and captured_at is the instant it was collected; the deltas cover the sample_interval_seconds ending there.")]
    public static async Task<string> GetFileIoStats(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            /* #5244: database_name appended LAST (H1). A blank is "no filter"; any other value is kept exactly (no trim). The filter is
               on the newest capture's ROWS, so captured_at is the server's whatever the filter, and every answer says which database it
               was limited to (the database_name echo), as Darling's twin does. */
            var names = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };
            var echo = McpDatabaseSelection.Describe(names);
            var rows = await dataService.GetLatestFileIoStatsAsync(resolved.ServerId, names, asOfUtc);
            if (rows.Count == 0)
            {
                /* A filtered read whose newest capture exists but holds none of the chosen database is empty, not unavailable
                   ("nothing was ever collected"): the probe is the same newest-capture read, unfiltered. */
                if (names != null && await dataService.GetLatestFileIoStatsAsync(resolved.ServerId, asOfUtc: asOfUtc) is { Count: > 0 } capture)
                {
                    return McpHelpers.StatusForDatabase("empty",
                        $"The newest file I/O snapshot for {resolved.DisplayName} (captured_at {capture[0].CollectionTime:o}) holds no files{McpDatabaseSelection.ForChosen(names)}. "
                        + "The name must match a collected database exactly; omit database_name for every database.",
                        echo);
                }

                return McpHelpers.WithDatabase(
                           await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "file_io_stats")
                           ?? (asOfUtc is DateTime at
                               ? McpHelpers.Status("unavailable", AsOfSnapshot.NoneMessage("file I/O", AsOfSnapshot.FileIoLookback, at))
                               : null)
                           /* #10204: the collector's newest run recorded a named precondition: say what to fix instead of "unavailable". */
                           ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "file_io_stats"),
                           echo)
                    ?? McpHelpers.StatusForDatabase("unavailable", "No file I/O stats available.", echo);
            }

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                file_name = r.FileName,
                file_type = r.FileType,
                physical_name = r.PhysicalName,
                /* The log file of an Azure SQL Database Hyperscale database carries no size: the log lives in the log
                   service. size_mb is null for it and size_note says why, the same text Darling's payload and the web
                   table use. Every other file keeps its size and a null size_note. */
                size_mb = r.SizeMb is double sizeMb ? Math.Round(sizeMb, 1) : (double?)null,
                size_note = r.SizeNote,
                delta_reads = r.DeltaReads,
                delta_writes = r.DeltaWrites,
                delta_read_bytes = r.DeltaReadBytes,
                delta_write_bytes = r.DeltaWriteBytes,
                delta_stall_read_ms = r.DeltaStallReadMs,
                delta_stall_write_ms = r.DeltaStallWriteMs,
                /* #3540: the measured seconds the deltas accrued over, handed to the caller as the perfmon
                   tools hand theirs. 0 means no delta on this row was knowable (first sighting, counter reset,
                   a gap past the policy) and the latencies are null for it rather than the "0.00 ms" a restart
                   used to read as; null on the interval itself is a pre-v60 row that never recorded one. */
                sample_interval_seconds = r.SampleIntervalSeconds,
                avg_read_latency_ms = r.AvgReadLatencyMs is double readMs ? Math.Round(readMs, 2) : (double?)null,
                avg_write_latency_ms = r.AvgWriteLatencyMs is double writeMs ? Math.Round(writeMs, 2) : (double?)null
            });

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = echo,
                /* #3541 A10: every file row shares this stamp (the read is every file at MAX(collection_time)). */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                files = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_file_io_stats", ex);
        }
    }

    [McpServerTool(Name = "get_file_io_trend"), Description("Gets file I/O read and write latency over time per database, data and log files pooled, heaviest I/O stall first; past the top five the rest fold into one (other) line. database_name charts one database per file. Useful for spotting degradation in storage performance." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetFileIoTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("One database, charted per file. Omit for every database.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* An unusable width is refused before anything is read, as on Darling; the cap waits for the ranking,
               because it depends on how many lines there are to draw. */
            var widthError = TrendBuckets.ValidateWidth(bucket_minutes);
            if (widthError != null) return widthError;

            /* #3897: two reads, as on Darling. The ranking's length decides the bucket width — five lines and an
               "(other)" line need coarser buckets than two lines do to stay inside the same budget — and the
               bucketed read charts exactly the series the ranking counted. The desktop chart's own read
               (GetFileIoLatencyTrendAsync) is ALSO bucketed now (#4234), to its own per-call budget — a
               separate read, on a separate clock, from this tool's ranking-driven GetFileIoTrendAsync. */
            /* #5244: a blank is "every database" and any other value is kept exactly, never trimmed, so a padded name matches nothing, as on
               Darling (its twin stopped trimming in the same change, one rule for the whole filter family). */
            var scope = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var series = await dataService.GetFileIoSeriesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, scope);

            if (series.Count == 0)
            {
                /* Same two states as the memory trend, same probe discipline, same words as Darling's twin.
                   The quiet-window sentence carries one extra clause the others do not need: the ranking
                   counts only series that read or wrote, so a genuinely idle file set is empty here even on a
                   server whose file_io_stats collector ran every cycle. */
                /* #5244: every answer shape says which database it was limited to (null for every database), as Darling's twin does. */
                var gated = McpHelpers.WithDatabase(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "file_io_stats"), scope);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = McpHelpers.WithDatabase(
                    await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "file_io_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)), scope);
                if (precondition != null)
                {
                    return precondition;
                }

                var everCollected = await dataService.HasAnyFileIoStatAsync(resolved.ServerId);
                var emptyNotice = await McpQueryTools.EmptyWindowNoticeAsync(dataService, QueryWindowRelation.FileIoStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "file_io_stats");

                /* A scoped read that found nothing is first a question about the NAME — Darling's twin's rule. */
                if (scope is not null && everCollected)
                {
                    /* #7005: the window notice rides every empty answer below. */
                    return await McpQueryTools.WithEmptyWindowNoticeAsync(
                        McpHelpers.StatusForDatabase(
                            "empty",
                            emptyNotice is { WindowTruncated: true, EffectiveStart: null }
                                ? McpQueryTools.QuietWindowMessage(emptyNotice, $"No file I/O samples recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, for database '{scope}' or any other", "")
                                : TrendPayloads.FileIoScopeEmptyMessage(resolved.DisplayName, scope, hours_back), scope),
                        dataService, emptyNotice, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd);
                }

                return await McpQueryTools.WithEmptyWindowNoticeAsync(everCollected
                    ? McpHelpers.StatusForDatabase(
                        "empty",
                        McpQueryTools.QuietWindowMessage(emptyNotice, $"No file I/O samples recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}", ". This server HAS collected file I/O stats before, so this window is genuinely quiet rather than broken: widen hours_back, or read it as no measurable read or write activity on any file in this window."), scope)
                    : McpHelpers.StatusForDatabase(
                        "unavailable",
                        $"No file I/O stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: the file_io_stats collector has stored nothing at all for this server. Check that collection is running and that the server is enabled; get_file_io_stats will be equally empty until it does.", scope),
                    dataService, emptyNotice, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd);
            }

            var budget = TrendBudget.Mcp(TrendBuckets.FileIoMcpAutoPoints, TrendBuckets.FileIoMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, TrendPayloads.LinesFor(series.Count), budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var points = await dataService.GetFileIoTrendAsync(
                resolved.ServerId, hours_back, asOfUtc: windowEnd, scope, TrendPayloads.ChartedFor(series.Count), bucketMinutes);
            /* #3653 A5: the window's baseline discontinuities as the trailing key — see BaselineDiscontinuities. */
            var discontinuities = await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            /* One builder for both SKUs' envelope (TrendPayloads), so the keys and sentences cannot drift. */
            return await McpQueryTools.WithDataWindowNoticeAsync(TrendPayloads.FileIoTrend(
                resolved.DisplayName, hours_back, scope, series, points, bucketMinutes, bucket_minutes is not null,
                budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities)),
                dataService, QueryWindowRelation.FileIoStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "file_io_stats");
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_file_io_trend", ex);
        }
    }
}
