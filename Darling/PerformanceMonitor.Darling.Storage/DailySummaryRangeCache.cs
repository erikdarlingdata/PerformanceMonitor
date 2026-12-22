/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #4232: a read cache for a <see cref="DailySummarySql"/> range. Closed days are held as one block until the next UTC day boundary plus
/// <see cref="ClosedGrace"/> (#6809), and days at or before the retention horizon are re-read once per <see cref="SubHorizonTtl"/>. A
/// refresh re-runs only the open days. At most <see cref="MaxBlocks"/>, oldest evicted first.
/// <para>The caller resolves the tier-routed SQL ONCE for the range, and <c>runRange</c> must read every sub-range with that same text,
/// else a smaller range could route to another tier and change what <c>unique_queries</c> means. The text is part of the cache key.</para>
/// <para>Blocking waits span days, so a sub-range that stops short of the range's end is read one day past it and only its own days are
/// kept (<see cref="DailySummaryRangeCache.MissSubRanges"/>).</para>
/// <para><typeparamref name="TRow"/> should be the RAW immutable per-day row, with banding and horizon judgments re-applied after each
/// read, since they can move within a block's lifetime.</para>
/// </summary>
public sealed class DailySummaryRangeCache<TRow>
{
    /// <summary>How long after midnight UTC yesterday stays in the open (always-recomputed) set.</summary>
    public static readonly TimeSpan ClosedGrace = TimeSpan.FromHours(2);

    /// <summary>The most blocks this cache holds at once. The key carries the store, server, range and routed
    /// SQL, so an unbounded cache grows with every distinct combination a caller ever asks for; the fleet case
    /// is one or two ranges per server, and a block holds at most 366 rows, so this cap is generous headroom,
    /// not a tuned limit.</summary>
    public const int MaxBlocks = 1024;

    /// <summary>#6809: how long the days before the trust floor (the retention horizon) are served from a block.
    /// One hour is the pre-#6809 lifetime of every block, so a purge shows as fast as it did before, and a window
    /// that reaches past the horizon re-reads those days once per hour (as before) and never once per call.
    /// The rest of the block lives until <see cref="BlockExpiryUtc"/>.</summary>
    public static readonly TimeSpan SubHorizonTtl = TimeSpan.FromHours(1);

    private readonly Func<DateTime> _clock;
    private readonly ConcurrentDictionary<BlockKey, CachedBlock> _blocks = new();

    /// <summary>The number of blocks currently cached, for tests.</summary>
    internal int Count => _blocks.Count;

    /// <param name="clock">Defaults to the wall clock; tests pass one that can move (the same
    /// <c>Func&lt;DateTime&gt;?</c> shape <c>RdsLogSource</c> already uses), so the day-boundary and two-hour
    /// boundaries can be pinned without a real sleep.</param>
    public DailySummaryRangeCache(Func<DateTime>? clock = null)
        => _clock = clock ?? (() => DateTime.UtcNow);

    private readonly record struct BlockKey(object StoreKey, int ServerId, DateTime FromDate, DateTime ToDate, string RoutedSql, string ScopeKey);

    /// <summary><paramref name="ClosedRows"/> holds every closed day in the range, oldest first. The rows before
    /// <paramref name="TrustFromUtc"/> are the sub-horizon segment: they are re-read once <paramref name="SubHorizonExpiresAtUtc"/>
    /// passes (<see cref="SubHorizonTtl"/>), the rest live until <paramref name="ExpiresAtUtc"/>, the next UTC day
    /// boundary plus <see cref="ClosedGrace"/> after the block was built.</summary>
    private sealed record CachedBlock(List<TRow> ClosedRows, DateTime ClosedEndUtc, DateTime TrustFromUtc, DateTime SubHorizonExpiresAtUtc, DateTime ComputedAtUtc, DateTime ExpiresAtUtc);

    /// <summary>#6809: when a block built at <paramref name="nowUtc"/> stops being served: the next UTC day
    /// boundary plus <see cref="ClosedGrace"/>. By then the day after the block's last closed day has closed too,
    /// and a collector that was late for the days in the block has had a whole day to land its row. This replaces
    /// the old one-hour TTL, which sent the first load of every hour back to a cold read of ~30 compressed days.</summary>
    internal static DateTime BlockExpiryUtc(DateTime nowUtc) => nowUtc.Date.AddDays(1).Add(ClosedGrace);

    /// <summary>The UTC day at which the open (always-recomputed) portion of "now" begins: today, or yesterday
    /// while inside <see cref="ClosedGrace"/> of midnight.</summary>
    internal static DateTime OpenStartUtc(DateTime nowUtc)
    {
        var today = nowUtc.Date;
        return nowUtc < today.Add(ClosedGrace) ? today.AddDays(-1) : today;
    }

    /// <summary>
    /// The rows for the half-open <paramref name="fromDate"/>/<paramref name="toDate"/> UTC-day range, using the closed-day cache when
    /// <paramref name="asOfNow"/> is true. An explicit end time always runs <paramref name="runRange"/> over the whole range (#4232).
    /// <c>refreshSubHorizon</c> re-reads the sub-horizon segment now (#8824). <c>skipOpenDayTail</c> skips the open days' read when every
    /// closed day is held, and the rows leave those days out (#9039).
    /// </summary>
    /// <param name="storeKey">Distinguishes stores sharing a cache, by value. The service passes
    /// <see cref="DailySummaryRangeCache.StoreKeyFor"/> because each host has its own data source (#8451).</param>
    /// <param name="routedSql">The SQL resolved for THIS range, reused for every sub-range and folded into the cache key.</param>
    /// <param name="scopeKey">The scope rows were read under. Another scope never shares a block (#4925).</param>
    /// <param name="day">Reads a row's UTC day, to split closed from open rows.</param>
    /// <param name="trustFromUtc">Days before this (the retention horizon) come from the block for at most <see cref="SubHorizonTtl"/>,
    /// since
    /// a purge can land any time (#6809). Not per call, because the day spine reads many sources. Null means no floor.</param>
    /// <param name="runRange">Runs the statement for a half-open [start, end), oldest day first.</param>
    /// <param name="missParts">The most sub-ranges a miss is cut into (#8549). Effective only with
    /// <paramref name="runMissRanges"/>.</param>
    /// <param name="runMissRanges">Runs each [start, end) side by side and returns row lists in order (#8549). The caller owns concurrency.
    /// Null reads a miss as one statement.</param>
    public Task<List<TRow>> GetRangeAsync(
        object storeKey,
        int serverId,
        DateTime fromDate,
        DateTime toDate,
        string routedSql,
        bool asOfNow,
        Func<TRow, DateTime> day,
        Func<DateTime, DateTime, CancellationToken, Task<List<TRow>>> runRange,
        CancellationToken cancellationToken = default)
        => GetRangeAsync(storeKey, serverId, fromDate, toDate, routedSql, asOfNow, day, runRange, "", cancellationToken);

    /// <inheritdoc cref="GetRangeAsync(object, int, DateTime, DateTime, string, bool, Func{TRow, DateTime}, Func{DateTime, DateTime, CancellationToken, Task{List{TRow}}}, CancellationToken)"/>
    public async Task<List<TRow>> GetRangeAsync(
        object storeKey,
        int serverId,
        DateTime fromDate,
        DateTime toDate,
        string routedSql,
        bool asOfNow,
        Func<TRow, DateTime> day,
        Func<DateTime, DateTime, CancellationToken, Task<List<TRow>>> runRange,
        string scopeKey,
        CancellationToken cancellationToken,
        DateTime? trustFromUtc = null,
        bool refreshSubHorizon = false,
        int missParts = 1,
        Func<IReadOnlyList<(DateTime Start, DateTime End)>, CancellationToken, Task<IReadOnlyList<List<TRow>>>>? runMissRanges = null,
        bool skipOpenDayTail = false)
    {
        ArgumentNullException.ThrowIfNull(day);
        ArgumentNullException.ThrowIfNull(runRange);

        if (!asOfNow || fromDate >= toDate)
        {
            return await runRange(fromDate, toDate, cancellationToken).ConfigureAwait(false);
        }

        var nowUtc = _clock();
        var openStartUtc = OpenStartUtc(nowUtc);
        if (openStartUtc <= fromDate)
        {
            /* The whole requested window is still open (a short, recent range) -- nothing closed to cache. */
            return await runRange(fromDate, toDate, cancellationToken).ConfigureAwait(false);
        }

        var closedEndUtc = openStartUtc < toDate ? openStartUtc : toDate;
        var key = new BlockKey(storeKey, serverId, fromDate, toDate, routedSql, scopeKey ?? "");
        var floorUtc = trustFromUtc is { } trust && trust > fromDate ? trust : fromDate;

        /* A block is served until it expires (next UTC day boundary plus ClosedGrace, #6809) and only if its own
           closed end is not LATER than this call's (clock moved back). A block built before yesterday's two-hour
           grace expired has an EARLIER closed end: that is not a miss, the days from its closed end onward are read
           now and the newly closed ones are folded into the block, so the grace crossing costs one short read, not
           the range. */
        if (_blocks.TryGetValue(key, out var cached)
            && nowUtc < cached.ExpiresAtUtc
            && cached.ClosedEndUtc <= closedEndUtc)
        {
            var block = cached;

            /* #6809: the sub-horizon segment is re-read once per SubHorizonTtl, or at once when the floor rose past
               the block's (retention shortened, or the horizon moved). A floor that fell (retention raised) needs
               nothing: the block holds every closed day. */
            var trustUtc = floorUtc > block.TrustFromUtc ? floorUtc : block.TrustFromUtc;
            var subEndUtc = trustUtc < block.ClosedEndUtc ? trustUtc : block.ClosedEndUtc;
            if (subEndUtc > fromDate && (refreshSubHorizon || nowUtc >= block.SubHorizonExpiresAtUtc || trustUtc > block.TrustFromUtc))
            {
                /* The segment ends before the range does, so it is read one day past its end and that day's row is
                   dropped: a blocking wait that crosses the segment's last midnight stays on its own day (see the
                   type's remarks). The horizon day is the segment's last day and it is banded like any other day. */
                var subReadEndUtc = subEndUtc.AddDays(1) < toDate ? subEndUtc.AddDays(1) : toDate;
                var subRows = await runRange(fromDate, subReadEndUtc, cancellationToken).ConfigureAwait(false);
                var refreshed = new List<TRow>(subRows.Count + block.ClosedRows.Count);
                refreshed.AddRange(subRows.Where(row => day(row) < subEndUtc));
                refreshed.AddRange(block.ClosedRows.Where(row => day(row) >= subEndUtc));
                block = block with { ClosedRows = refreshed, TrustFromUtc = trustUtc, SubHorizonExpiresAtUtc = nowUtc + SubHorizonTtl };
                _blocks[key] = block;
            }

            var joined = new List<TRow>(block.ClosedRows.Count + 8);
            joined.AddRange(block.ClosedRows);

            /* #9039: a caller that discards the rows (the warmer) and finds a block that already holds every day closed so far has
               nothing to build from the open days, and their statement is the dearest one of the read (a count of the day's distinct
               queries over every raw row since midnight), so it is not run. The rows returned then leave out the open days. When the
               block has yet to close a day (the grace after midnight), the tail still runs because it grows the block. */
            if (block.ClosedEndUtc < toDate && !(skipOpenDayTail && block.ClosedEndUtc >= closedEndUtc))
            {
                var tailRows = await runRange(block.ClosedEndUtc, toDate, cancellationToken).ConfigureAwait(false);
                joined.AddRange(tailRows);

                if (closedEndUtc > block.ClosedEndUtc)
                {
                    var grown = new List<TRow>(block.ClosedRows);
                    grown.AddRange(tailRows.Where(row => day(row) < closedEndUtc));
                    _blocks[key] = block with { ClosedRows = grown, ClosedEndUtc = closedEndUtc };
                }
            }

            return joined;
        }

        /* #8549: a miss on this exact range is not yet a cold read. The warmer builds the Overview's 31-day block and
           an MCP call with only server_name asks for 30 days, a different key over the same days, so it read the whole
           month again (11.4 s on a busy store, 3 h 45 min after the service started). When another live block of the
           SAME store, server, statement, scope and end day begins on or before this call's start and has closed at
           least as far, its closed days are this call's closed days (a window that starts earlier and ends on the
           same day counts each of those days the same way, see the type's remarks), so this call starts from a copy
           of them cut to its own start and takes the usual short path (the open days, and the sub-horizon days when
           they are due). */
        if (!_blocks.ContainsKey(key))
        {
            var donor = _blocks
                .Where(entry => entry.Key.StoreKey.Equals(storeKey) && entry.Key.ServerId == serverId && entry.Key.ToDate == toDate
                    && entry.Key.FromDate <= fromDate && entry.Key.RoutedSql == routedSql && entry.Key.ScopeKey == (scopeKey ?? "")
                    && nowUtc < entry.Value.ExpiresAtUtc && entry.Value.ClosedEndUtc <= closedEndUtc)
                .OrderBy(entry => entry.Key.FromDate)
                .Select(entry => (KeyValuePair<BlockKey, CachedBlock>?)entry)
                .LastOrDefault();
            if (donor is { } found && found.Value.ClosedEndUtc > fromDate)
            {
                var sliced = found.Value with { ClosedRows = found.Value.ClosedRows.Where(row => day(row) >= fromDate).ToList() };
                if (_blocks.TryAdd(key, sliced))
                {
                    return await GetRangeAsync(storeKey, serverId, fromDate, toDate, routedSql, asOfNow, day, runRange, scopeKey ?? "", cancellationToken, trustFromUtc, refreshSubHorizon, missParts, runMissRanges, skipOpenDayTail).ConfigureAwait(false);
                }
            }
        }

        /* #8549: a cold range is one long statement over every closed day. A caller that passes runMissRanges reads
           it as a few day-aligned sub-ranges side by side instead. Each sub-range but the newest is read one day past
           its own end and that day's row is dropped here, so the joined rows are the one statement's rows (see the
           type's remarks) and the block below holds each closed day once, from the sub-range that owns it. */
        var plan = DailySummaryRangeCache.MissSubRanges(fromDate, toDate, closedEndUtc, runMissRanges is null ? 1 : missParts);
        List<TRow> full;
        if (plan.Count == 0)
        {
            full = await runRange(fromDate, toDate, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var parts = await runMissRanges!(plan.Select(part => (part.Start, part.ReadEnd)).ToList(), cancellationToken).ConfigureAwait(false);
            if (parts.Count != plan.Count)
            {
                throw new InvalidOperationException(
                    $"A split daily-summary read asked for {plan.Count} sub-ranges and was handed {parts.Count} row lists.");
            }

            full = [];
            for (var i = plan.Count - 1; i >= 0; i--)
            {
                var ownEndUtc = plan[i].End;
                full.AddRange(parts[i].Where(row => day(row) < ownEndUtc));
            }
        }

        var closedRows = full.Where(row => day(row) < closedEndUtc).ToList();

        /* #4232 follow-up: the key carries the range, so nothing ever replaces a block for a range nobody asks
           for again (a one-off days_back value, a server that's gone). Trim on every miss rather than on a
           timer -- this cache has no background thread, and a miss is exactly when growth happens. */
        foreach (var entry in _blocks)
        {
            if (nowUtc >= entry.Value.ExpiresAtUtc)
            {
                _blocks.TryRemove(entry); // KeyValuePair overload: never removes a block another caller just replaced
            }
        }

        while (_blocks.Count >= MaxBlocks && !_blocks.IsEmpty)
        {
            var oldest = _blocks.MinBy(entry => entry.Value.ComputedAtUtc);
            if (!_blocks.TryRemove(oldest))
            {
                break; // another caller changed it; the next miss trims again
            }
        }

        _blocks[key] = new CachedBlock(closedRows, closedEndUtc, floorUtc, nowUtc + SubHorizonTtl, nowUtc, BlockExpiryUtc(nowUtc));
        return full;
    }
}

/// <summary>The non-generic half of <see cref="DailySummaryRangeCache{TRow}"/>: a static member on the generic type
/// would need a row type to call (CA1000).</summary>
public static class DailySummaryRangeCache
{
    private static readonly ConditionalWeakTable<NpgsqlDataSource, StoreKey> StoreKeys = new();

    /// <summary>#6809: the <c>trustFromUtc</c> both callers pass: the day after the retention horizon. The horizon
    /// day itself can be half-deleted on the DELETE purge path, so it is read live too. One definition for the
    /// service and the Viewer.</summary>
    public static DateTime TrustFloorFor(DateTime retentionHorizon) => retentionHorizon.Date.AddDays(1);

    /// <summary>The fewest closed days one sub-range of a split miss owns. Every sub-range but the newest reads one
    /// day more than it owns, so a shorter one spends too much of its read on a day it does not keep.</summary>
    internal const int MinSubRangeDays = 3;

    /// <summary>How a miss on [<paramref name="fromDate"/>, <paramref name="toDate"/>) is cut into at most <paramref name="parts"/>
    /// sub-ranges read side by side, newest first (#8549). Empty means one statement: fewer than two parts, fewer than
    /// <see cref="MinSubRangeDays"/> closed days per part, or a bound that is not a whole UTC day. Each sub-range owns [Start, End) and is
    /// read over [Start, ReadEnd), one day past its end (capped) so a wait crossing midnight is told from one that ended. The newest also
    /// owns the open days.</summary>
    internal static IReadOnlyList<(DateTime Start, DateTime End, DateTime ReadEnd)> MissSubRanges(
        DateTime fromDate, DateTime toDate, DateTime closedEndUtc, int parts)
    {
        if (fromDate != fromDate.Date || toDate != toDate.Date || closedEndUtc != closedEndUtc.Date)
        {
            return [];
        }

        var closedDays = (int)(closedEndUtc - fromDate).TotalDays;
        var count = Math.Min(parts, closedDays / MinSubRangeDays);
        if (count < 2)
        {
            return [];
        }

        var ranges = new List<(DateTime Start, DateTime End, DateTime ReadEnd)>(count);
        var baseDays = closedDays / count;
        var olderWithOneMore = closedDays % count;
        var ownEnd = closedEndUtc;
        for (var i = 0; i < count; i++)
        {
            var start = i == count - 1 ? fromDate : ownEnd.AddDays(-(baseDays + (i >= count - olderWithOneMore ? 1 : 0)));
            var dayPastEnd = ownEnd.AddDays(1);
            ranges.Add(i == 0
                ? (start, toDate, toDate)
                : (start, ownEnd, dayPastEnd < toDate ? dayPastEnd : toDate));
            ownEnd = start;
        }

        return ranges;
    }

    /// <summary>The <c>storeKey</c> the service passes for a read through <paramref name="postgres"/>: the store it reaches (host, port
    /// and database), so the worker's, the web host's and the MCP host's data sources over one store share blocks (#8451). Login,
    /// application name and pool size are not part of the key because every login reads the same rows. A string that names no
    /// database reaches the login's own, as the server does. Parsed once per data source.</summary>
    public static object StoreKeyFor(NpgsqlDataSource postgres)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        return StoreKeys.GetValue(postgres, static source =>
        {
            var settings = new NpgsqlConnectionStringBuilder(source.ConnectionString);
            return new StoreKey(settings.Host ?? "", settings.Port, settings.Database ?? settings.Username ?? "");
        });
    }

    /// <summary>What <see cref="StoreKeyFor"/> answers: equal for two data sources over the same store.</summary>
    private sealed record StoreKey(string Host, int Port, string Database);
}
