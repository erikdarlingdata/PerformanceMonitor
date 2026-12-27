/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for I/O attribution, paired with the <c>pg_io_stats</c> collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgIoTools
{
    /// <summary>
    /// Explains what a <c>context</c> value means, the dimension with no SQL Server counterpart. The prose lives in <see cref="DarlingPgIoReader.ContextMeaning"/>
    /// so the MCP surface and the Viewer share one copy (#2530). This delegating member stays because tests name it.
    /// </summary>
    internal static string ContextMeaning(string? context) => DarlingPgIoReader.ContextMeaning(context);

    /// <summary>#6206: the first PostgreSQL major with <c>pg_stat_io</c>. Delegates to the one copy in the store project.</summary>
    internal const int PgStatIoFirstMajor = DarlingPgIoReader.PgStatIoFirstMajor;

    /// <summary>#6206: why <c>pg_io_stats</c> is not collected below <see cref="PgStatIoFirstMajor"/>, or null. Delegates to the one copy the Viewer also asks.</summary>
    internal static string? NotCollectedForVersionMessage(string serverName, int? postgresMajorVersion) =>
        DarlingPgIoReader.NotCollectedForVersionMessage(serverName, postgresMajorVersion);

    /// <summary>
    /// #8918: the <c>not_collected</c> answer for a PostgreSQL 15 or older target, or null. Read only on an empty answer, so a server with
    /// rows pays nothing. Both I/O reads that can come back empty ask it before saying a window was idle.
    /// </summary>
    internal static async Task<string?> VersionGapStatusAsync(NpgsqlDataSource postgres, int serverId, string displayName, CancellationToken cancellationToken)
    {
        var versionGap = await VersionGapMessageAsync(postgres, serverId, displayName, cancellationToken);
        return versionGap is null ? null : McpHelpers.Status("not_collected", versionGap);
    }

    /// <summary>#8918: the sentence behind <see cref="VersionGapStatusAsync"/>, or null when the major is unknown or 16 and newer.</summary>
    internal static async Task<string?> VersionGapMessageAsync(NpgsqlDataSource postgres, int serverId, string displayName, CancellationToken cancellationToken)
    {
        var (postgresMajor, _) = await DarlingEngineCapability.PostgresTargetFactsAsync(postgres, serverId, cancellationToken);
        return NotCollectedForVersionMessage(displayName, postgresMajor);
    }

    /// <summary>
    /// #7459: the status and finding for a window with no pg_stat_io activity. The collector stores cumulative counters and the read differences them,
    /// so two or more successful runs with no movement is a measurement (empty), and fewer than two is a window nobody measured (unavailable).
    /// #12948: "no counter moved" also needs a window watched to its end, else the watched-range sentence stands in its place.
    /// </summary>
    internal static (string Status, string Finding) EmptyWindowAnswer(CollectorRunFacts runFacts, int hoursBack, McpWindowNotice notice)
    {
        var runs = runFacts.SuccessfulRunsInWindow ?? 0;
        if (runs >= CollectorRunFacts.RunsForDeltaBaseline)
        {
            return ("empty", notice.QuietUnlessCut(
                factual: string.Create(System.Globalization.CultureInfo.InvariantCulture,
                    $"No (backend_type, object, context) combination recorded read, write, extend or hit activity in this window: the pg_io_stats collector ran successfully {CountText.Plural(runs, "time")} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}"),
                coveredClaim: " and no counter moved between them."));
        }

        /* #12948: with no part of the window watched, the sentence says why (every run failed, no run, not registered yet). */
        if (notice is { WatchSentence: { } sentence, EffectiveStart: null })
        {
            return ("unavailable", sentence + " This is a collection gap, not an all-clear: check collection health.");
        }

        return ("unavailable", string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"The pg_io_stats collector ran successfully {CountText.Plural(runs, "time")} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, and activity is the difference between two of its snapshots, so this window was not measured. This is a collection gap, not an all-clear: check collection health."));
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_io_stats"), Description("Gets PostgreSQL I/O attributed to WHO, WHAT and WHY - backend_type/object/context from pg_stat_io, differenced across the window. track_io_timing is OFF by default: when untracked every *_time_ms and avg_read_ms are null, never a false 0.000; busiest_basis names the fallback ranking. Write counters are always null on Aurora, never a true zero. THE PAGE IS BOUNDED BY limit: combinations_returned/truncated. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_reads/pct_of_total_read_time divide by total_reads/total_read_time_ms; returned_reads states the page's own share. <<GUIDE>> Gets PostgreSQL I/O attributed to WHO did it, to WHAT, and WHY - the (backend_type, object, context) breakdown from pg_stat_io, differenced across the requested window. Richer than SQL Server's file-level dm_io_virtual_file_stats: instead of 'this file is busy' you get 'autovacuum workers are reading relations in the vacuum context', which names the cause. The context dimension is the one with no SQL Server equivalent and the one that changes the remedy - it separates ordinary buffer-pool misses (where more shared_buffers or a better index helps) from sequential scans that deliberately bypass the pool via a ring buffer (where it will not help at all), from vacuum's ring buffer, from a standby applying WAL. Reports whether the server tracks I/O TIMING at all: track_io_timing is OFF by default in PostgreSQL, and its zero read_time would otherwise divide out to a latency of 0.000 ms that reads as an impossibly fast disk rather than an unmeasured one - the time fields are null when untracked, and busiest_basis says what the ranking actually used. They are null too when the setting changed inside the window (io_timing_changes says when, with other_node true when another node took over in that time and null when that is not known), because each row sums the whole window, and for an operation that has a count and no recorded time. The wal object follows track_wal_io_timing instead, so its times can stand where the others are null and the other way round. order says what ranked the page. avg_read_ms divides by timed_reads, the reads with a recorded time. Also reports whether write counters are TRACKED at all (write_counters_tracked per row, write_counters_tracked_anywhere once), because on Amazon Aurora they are not measured - backends there do not write data files, the storage layer does, and the engine reports the write side as NULL on some majors and as 0 on others - so the flag is false there and the write fields are null, where a zero would otherwise read as 'no writes happened'. Requires PostgreSQL 16 or later; valid on a standby. THE PAGE IS BOUNDED BY limit: combinations_returned is how many combinations you got, truncated says the window held more, and the rows are the busiest so the ones past the cap did less. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_reads' denominator is total_reads and pct_of_total_read_time's is total_read_time_ms, each the WHOLE window's figure across every combination that moved, computed in the same statement as the rows - so a three-row page does not sum to 100%, and the gap between returned_reads / returned_read_time_ms (what the page adds up to) and the totals is the I/O the cap left out; returned_pct_of_total_reads and returned_pct_of_total_read_time are those ratios stated once.")]
    public static async Task<string> GetPgIoStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum (backend_type, object, context) combinations to return, busiest first. Default 20. Bounds the page - read truncated for more; the shares stay of the whole window whatever this is set to.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            /* Asked of the server's OWN configuration rather than inferred from the zeros, exactly as the
               trend sibling asks it (#3536): the two readings a zero latency permits — "the disk is
               instant" and "nobody is timing it" — are not distinguishable in the counters, and
               track_io_timing is OFF by default, so the zeros are the ordinary case rather than a fault. */
            var timing = (await DarlingPgIoTiming.ReadOrUnreadAsync(postgres, resolved.ServerId, now.AddHours(-hours_back), windowEnd,
                ex => logger?.LogWarning(ex, "The track_io_timing history could not be read in full, so {Tool} answers without the missing part.", "get_pg_io_stats"), cancellationToken))
                .Over(now.AddHours(-hours_back), windowEnd);

            /* #3541 A7: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal - and the window's reads and read time ride on the same statement, so the shares
               below have denominators the cap cannot shrink. */
            var page = await DarlingPgIoReader.GetPgIoPageAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1,
                byReads: timing.OnThroughout == false, cancellationToken);

            /* The setting is not known and nothing on a cut page took data file time: choose the page by what ranks it. */
            if (timing.OnThroughout is null && page.Rows.Count > limit
                && !DarlingPgIoReader.PgIoTimes.Of(page.Rows.Take(limit).ToList(), null, timing).Timed)
            {
                page = await DarlingPgIoReader.GetPgIoPageAsync(
                    postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, byReads: true, cancellationToken);
            }

            if (page.Rows.Count == 0)
            {
                /* Ask the engine BEFORE offering the idle-server reading (#2532). "No combination recorded
                   activity" is a statement about a PostgreSQL instance; said about a SQL Server target it
                   is not a weak answer but a false one, and it is the one an agent asking by name gets. */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_io_stats", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #6206: pg_stat_io does not exist before PostgreSQL 16, so the collector never runs on an older target and
                   there is nothing to wait for. Said as not_collected with the version, not as an empty window. */
                var versionGap = await VersionGapMessageAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
                if (versionGap != null)
                {
                    return McpHelpers.Status("not_collected", versionGap);
                }

                /* #7459: pg_io_stats stores cumulative counters and the read differences them, so an empty window is a measurement only when
                   the collector took at least two snapshots in it. With fewer, nobody looked and the word is unavailable. */
                var runFacts = await DarlingCollectorRunFactsReader.ReadAsync(
                    postgres, resolved.ServerId, "pg_io_stats", now.AddHours(-hours_back), now, cancellationToken);

                /* #4966: the nothing-found word is an empty answer, so it carries the window floor under hints. #7459: the unavailable word
                   is the same read with nothing found, so it asks the same probe (emptyAnswer is about the rows, not the word): with no
                   row and no run in the window the notice then says the window was not covered, instead of hints that call it covered. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_io_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, logger, cancellationToken);
                var (emptyStatus, emptyFinding) = EmptyWindowAnswer(runFacts, hours_back, emptyNotice);
                return await DarlingServerOfflineNote.UnavailableOrEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    status = emptyStatus,
                    hints = emptyNotice.AsHints(),
                    finding = emptyFinding,
                }, McpHelpers.JsonOptions), emptyNotice), cancellationToken);
            }

            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_io_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, logger, cancellationToken);
            return BuildIoJson(resolved.DisplayName, hours_back, page, limit, timing.OnThroughout, notice, timing);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_io_stats", ex);
        }
    }

    /// <summary>Each change of <c>track_io_timing</c> in the window, or null when there is none. With <c>other_node</c> the two values can be of two nodes, and null says that this is not known.</summary>
    internal static object? TimingChanges(DarlingPgIoTiming.Summary? timing) =>
        timing is not { Changes.Count: > 0 }
            ? null
            : timing.Changes.Select(c => new
            {
                switched_on = c.On,
                after = McpHelpers.FormatUtcInstant(c.AfterUtc),
                seen_at = McpHelpers.FormatUtcInstant(c.SeenUtc),
                other_node = c.OtherNode,
            }).ToList();

    /// <summary>
    /// The response body, split out so the wire shape can be asserted without a live store.
    /// <para><c>timingSetting</c> says whether <c>track_io_timing</c> was on for the whole window, or null when it was not collected:
    /// then a non-zero time in the window is the only evidence and is stated as inference. A row sums the whole window, so a change inside
    /// it (<paramref name="timing"/>) leaves every time figure without a denominator (#13450). WAL rows and operations without a time are
    /// decided one by one (<see cref="DarlingPgIoReader.PgIoTimes"/>).</para>
    /// <para>Denominators are the window's, not the page's (#3541): <paramref name="page"/> carries <c>WindowTotalReads</c> and
    /// <c>WindowTotalReadTimeMs</c> from the same statement. The page's own sums are <c>returned_reads</c> and
    /// <c>returned_read_time_ms</c>.</para>
    /// <para><paramref name="page"/> holds up to <c>limit + 1</c> rows. The extra one signals truncation and is cut before the
    /// projection and the timing inference.</para>
    /// </summary>
    internal static string BuildIoJson(
        string serverName,
        int hoursBack,
        DarlingPgIoReader.PgIoPage page,
        int limit,
        bool? timingSetting,
        McpWindowNotice? windowNotice = null,
        DarlingPgIoTiming.Summary? timing = null)
    {
        var notice = windowNotice ?? McpWindowNotice.Unavailable;
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;

        var times = DarlingPgIoReader.PgIoTimes.Of(rows, timingSetting, timing);
        var timingTracked = times.Timed;
        var timingChange = timing?.ChangeSentence(utc => McpHelpers.FormatUtcInstant(utc));
        var timingUnknown = timing?.UnknownSentence(utc => McpHelpers.FormatUtcInstant(utc));
        if (!timingTracked)
        {
            /* Read time that the page does not show cannot rank it. */
            rows = rows.OrderByDescending(r => r.Reads).ToList();
        }

        var totalReads = page.WindowTotalReads;
        var totalReadTime = page.WindowTotalReadTimeMs;
        var returnedReads = rows.Sum(r => r.Reads);
        var returnedReadTime = rows.Sum(r => r.ReadTimeMs);
        var walTimeMissing = rows.Any(r => r.IsWal && ((r.Reads > 0 && times.ReadMs(r) is null)
            || (r.WriteCountersTracked && r.Writes > 0 && times.WriteMs(r) is null)));
        var walTimed = rows.Any(r => r.IsWal && (times.ReadMs(r) > 0 || times.WriteMs(r) > 0));

        var combinations = rows.Select(r =>
        {
            var accesses = r.Reads + r.Hits;
            var readTime = times.ReadMs(r);
            return new
            {
                backend_type = r.BackendType,
                object_type = r.ObjectType,
                context = r.Context,
                context_meaning = ContextMeaning(r.Context),
                reads = r.Reads,
                /* Every time figure is null when the server does not measure I/O time (#3536), rather
                   than the 0.0 the arithmetic produces: that zero is a fact about the configuration, and
                   printed as a time it is the most reassuring wrong number here. */
                read_time_ms = readTime is { } readMs ? Math.Round(readMs, 1) : (double?)null,
                /* Per-read latency is the figure that separates "a lot of I/O" from "slow I/O", and
                   they have completely different remedies. */
                avg_read_ms = times.AvgReadMs(r) is { } avgMs ? Math.Round(avgMs, 3) : (double?)null,
                timed_reads = readTime > 0 ? r.TimedReads ?? r.Reads : (long?)null,
                hits = r.Hits,
                /* A hit ratio scoped to this combination, which is the only scope where it means
                   anything: a server-wide ratio averages bulkread's deliberate misses together with
                   normal-context misses and understates both. */
                hit_pct = accesses > 0 ? Math.Round((double)r.Hits / accesses * 100, 1) : (double?)null,
                /* Of the WINDOW's totals, never of the page's — see the remarks. */
                pct_of_total_reads = totalReads > 0 ? Math.Round((double)r.Reads / totalReads * 100, 1) : 0,
                pct_of_total_read_time = timingTracked && readTime is not null
                    ? (totalReadTime > 0 ? Math.Round(r.ReadTimeMs / totalReadTime * 100, 1) : 0)
                    : (double?)null,
                extends = r.Extends,
                extend_time_ms = times.ExtendMs(r) is { } extendMs ? Math.Round(extendMs, 1) : (double?)null,
                evictions = r.Evictions,
                /* Ring-buffer reuse, NOT eviction pressure. Conflating the two is the standard
                   misreading of this view: reuses are a bulk operation recycling its OWN buffers. */
                reuses = r.Reuses,
                writes = r.WriteCountersTracked ? r.Writes : (long?)null,
                write_time_ms = r.WriteCountersTracked && times.WriteMs(r) is { } writeMs ? Math.Round(writeMs, 1) : (double?)null,
                write_counters_tracked = r.WriteCountersTracked,
                /* The block size an operation moves. Gone from 18, where a read is no longer one
                   block, so it is null there and read_bytes below is measured instead of derived. */
                block_bytes = r.OpBytes > 0 ? r.OpBytes : (long?)null,
                /* One name for the volume answer, and bytes_source says how it was arrived at. From 18
                   these are measured totals; below 18 they are reads x block size. Never both, and
                   never silently swapped: the two are different quantities, and on 18 the old estimate
                   would UNDERCOUNT because a vectored read covers several blocks. */
                read_bytes = r.ReadVolume,
                write_bytes = r.WriteVolume,
                extend_bytes = r.ExtendBytesTracked ? r.ExtendBytes : (decimal?)null,
                bytes_source = r.AnyBytesTracked
                    ? "measured"
                    : (r.OpBytes > 0 ? "estimated_from_block_size" : "unavailable"),
                stats_reset = McpHelpers.FormatUtcInstant(r.StatsReset),
            };
        })
        .ToList();

        var anyWritesTracked = rows.Any(r => r.WriteCountersTracked);
        /* #2655: PostgreSQL 18 replaced op_bytes with measured byte totals. Said once at the top for
           the same reason the write flag is: a caller has to know which quantity it is reading before
           it compares two servers, and the two are not comparable. */
        var bytesMeasured = rows.Any(r => r.AnyBytesTracked);
        var bytesEstimated = !bytesMeasured && rows.Any(r => r.OpBytes > 0);

        /* #7409: nothing is busiest when no combination read anything. The first row of an all-zero window is only
           the first of a tie (it read "autovacuum worker" on a server whose client backends did four times the buffer
           hits), so the name is null and the tile draws a dash. When read time cannot rank (timing off, or every
           measured time is zero) the read count ranked, and the tile says so. */
        var busiest = totalReads > 0 || (timingTracked && totalReadTime > 0)
            ? $"{rows[0].BackendType}/{rows[0].ObjectType}/{rows[0].Context}"
            : null;
        var rankedByReads = !(timingTracked && totalReadTime > 0);

        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            /* #4966: the window floor, right after hours_back. */
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            status = "io_activity",
            /* #3541 A3 dialect: the page described as a page. combinations_returned is the page's count, in
               the `<noun>s_returned` spelling every other paged tool uses (queries_returned,
               wait_events_returned, waits_returned); truncated beside it says whether the window held more.
               #3613 kept the older `combination_count` only because the web I/O tile read it by key - a
               bare count beside window totals reads as the window's, and the tile now reads this key
               (#3653). No time bounds: each row is one combination differenced across the whole window, so
               there is no page reach to report, only a cap. */
            combinations_returned = combinations.Count,
            truncated,
            order = timingTracked ? "read_time_ms_desc_then_reads_desc" : "reads_desc",
            /* The WINDOW's reads and read time, across every combination that moved — the denominators of
               every pct_of_total_reads / pct_of_total_read_time above. NOT the sums of the rows; those are
               returned_reads / returned_read_time_ms. The read-time total is null under untracked timing
               for the same reason every other time figure is: it is a sum of stored zeros, not a measurement. */
            total_reads = totalReads,
            total_read_time_ms = timingTracked ? Math.Round(totalReadTime, 1) : (double?)null,
            returned_reads = returnedReads,
            returned_read_time_ms = timingTracked ? Math.Round(returnedReadTime, 1) : (double?)null,
            returned_pct_of_total_reads = totalReads > 0 ? Math.Round((double)returnedReads / totalReads * 100, 1) : 0,
            returned_pct_of_total_read_time = timingTracked
                ? (totalReadTime > 0 ? Math.Round(returnedReadTime / totalReadTime * 100, 1) : 0)
                : (double?)null,
            /* The key survives untracked timing for the web tile's sake; busiest_basis beside it says
               what the ranking actually used. The reader orders by read time and then by read count, so
               over a store of zero times the count IS the ordering rather than a tiebreak. */
            busiest_by_read_time = busiest,
            /* #7409: a short tag the page draws beside the name when the ranking was the read COUNT, because the
               busiest_basis sentence is too long for a tile. Null when read time ranked, and when nothing is busiest. */
            busiest_rank_note = busiest is not null && rankedByReads ? "(by reads)" : null,
            busiest_basis = timingTracked
                ? "total read time (read_time_ms), then read count"
                : times.PartOnly
                ? "read count (reads): track_io_timing was on for a part of this window only, so read time covers only that part"
                : "read count (reads): this server does not measure I/O time, so every read-time figure "
                  + "is zero in the store and cannot rank anything; the ordering falls back to the counter "
                  + "that exists",
            /* Said once at the top rather than repeated per row: on Aurora this is false everywhere,
               and a caller needs to know the write side is unmeasured before it concludes anything
               from the absence of writes. */
            write_counters_tracked_anywhere = anyWritesTracked,
            io_timing_tracked = timingTracked,
            io_timing_source = timing is { ReadFailed: true }
                ? "inferred from the data - the settings history could not be read, so track_io_timing is unknown and io_timing_tracked "
                  + "says only whether any data file I/O time was recorded in the window"
                : timingSetting is null
                ? "inferred from the data - this server's configuration has not been collected, so "
                  + "track_io_timing is unknown and the answer here is simply whether any non-zero I/O "
                  + "time appears in the window"
                : "the target's own track_io_timing, as collected into pg_server_config",
            io_timing_read_failed = timing is { ReadFailed: true },
            io_timing_changes = TimingChanges(timing),
            io_timing_part_only = times.PartOnly,
            io_timing_unknown_before = McpHelpers.FormatUtcInstant(timing?.UnknownBeforeUtc),
            io_timing_unknown_after = McpHelpers.FormatUtcInstant(timing?.UnknownAfterUtc),
            bytes_source = bytesMeasured
                ? "measured"
                : (bytesEstimated ? "estimated_from_block_size" : "unavailable"),
            note = (anyWritesTracked
                ? "All counters are windowed differences, clamped per interval so a stats reset cannot "
                + "produce a negative figure."
                : "All counters are windowed differences. This server tracks NO write counters: the "
                + "signature of Amazon Aurora, where backends do not write data files and the storage "
                + "layer does. Absent writes here mean unmeasured, not zero.")
                + " total_reads and total_read_time_ms are the WHOLE window's figures across every "
                + "combination that moved, computed in the same statement as the rows; each row's "
                + "pct_of_total_reads and pct_of_total_read_time divide by them, so the shares on a page do "
                + "not sum to 100 unless the page is the whole window (truncated = false). returned_reads "
                + "and returned_read_time_ms are what the rows returned add up to.",
            timing_note = (timingTracked
                ? "read_time_ms, avg_read_ms, write_time_ms and extend_time_ms are measured I/O times"
                  + (timingSetting is null ? "." : ": this server has track_io_timing on.")
                  + (timingUnknown is null ? "" : " " + timingUnknown + " A time there counts as recorded.")
                : times.PartOnly
                ? (timingChange ?? timingUnknown + " It was off in the rest, and times were recorded all the same, so it was on for a part.") + " Each row sums the whole window, so read_time_ms, avg_read_ms, write_time_ms, extend_time_ms and the "
                  + "read-time shares are NULL. get_pg_io_trend gives the latency of the timed part, and a window on one side of the "
                  + "change gives these figures."
                : timingSetting is null
                ? "read_time_ms, avg_read_ms, write_time_ms, extend_time_ms and the read-time shares are NULL because no time was recorded."
                  + (timingUnknown is null ? "" : " " + timingUnknown)
                : "read_time_ms, avg_read_ms, write_time_ms, extend_time_ms and the read-time shares are "
                  + "NULL throughout because this server does not measure I/O time. track_io_timing is off "
                  + "by DEFAULT in PostgreSQL, so this is the ordinary configuration rather than a fault - "
                  + "but it means the operation counts are the only I/O evidence here, and nothing in this "
                  + "store can say whether the storage is slow. Turning it on costs a clock read per "
                  + "operation; measure that on the platform before enabling it fleet-wide."
                  + (timingUnknown is null ? "" : " " + timingUnknown))
                + (rows.Any(r => times.ReadMs(r) > 0)
                    ? " avg_read_ms divides by timed_reads, the reads with a recorded time. A range of 6 hours or more can sum whole hours, "
                      + "so an hour in which timing was switched can count all of its reads."
                    : "")
                + (walTimeMissing
                    ? " The wal object follows track_wal_io_timing, not track_io_timing: a wal row with operations and no recorded time has NULL times."
                    : walTimed && !timingTracked
                    ? " The wal object follows track_wal_io_timing, not track_io_timing, so its times are measured and shown."
                    : ""),
            bytes_note = bytesMeasured
                ? "Byte totals are MEASURED, from PostgreSQL 18's read_bytes/write_bytes/extend_bytes. "
                  + "They are not comparable with the figures a pre-18 server reports, which are "
                  + "reads x block size - 18 reads several blocks per operation, so the older estimate "
                  + "undercounts."
                : (bytesEstimated
                    ? "Byte totals are ESTIMATED as count x block_bytes, which is exact below "
                      + "PostgreSQL 18 because one operation moves one block. PostgreSQL 18 measures "
                      + "them directly instead."
                    : "This server reports no byte figures at all: op_bytes is absent and the measured "
                      + "columns PostgreSQL 18 replaced it with are not being collected. The counts and "
                      + "times above are unaffected."),
            combinations,
        }, McpHelpers.JsonOptions), notice);
    }
}
