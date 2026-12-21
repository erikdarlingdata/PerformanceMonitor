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
/// #4232: a reading-side cache for a <see cref="DailySummarySql"/> range read. It holds the CLOSED days of one range as one block until
/// the next UTC day boundary plus <see cref="ClosedGrace"/> (#6809). The retention horizon day and the days before it are re-read once
/// per <see cref="SubHorizonTtl"/> so a purge shows within the hour. A refresh inside the window re-runs the statement only over the
/// open days and joins them to the block. Expired blocks drop on the next miss, and the cache holds at most <see cref="MaxBlocks"/>,
/// evicting the oldest first.
///
/// <para>A day is closed two hours after it ends, so a collector that missed its cadence by a short outage can still land its row.</para>
///
/// <para>Callers own routing: the caller resolves the tier-routed statement text ONCE for the whole range, and its <c>runRange</c>
/// delegate (see <see cref="GetRangeAsync"/>) must read through that SAME text for every sub-range, because a smaller range resolved
/// alone could route to a different tier and change what <c>unique_queries</c> means between rows of one read. The routed text also
/// rides in the cache key.</para>
///
/// <para>No band or rank lives here (#4232 item 7). The blocking counts and peaks span days: the wait chain groups the reports of one
/// wait across the window and counts it once, on the day of its longest report. A window that STARTS later leaves kept days unchanged,
/// except for a row collected more than a day before its event time, a later report with a shorter wait time than an earlier one, and
/// derived starts that drift more than 2 s in total when the cut removes a middle report. A window that ENDS earlier turns the
/// reports before the end into a wait of its own on the last day. So a sub-range that stops short of the range's end (see
/// <see cref="DailySummaryRangeCache.MissSubRanges"/>, and the sub-horizon re-read) is read one day past its own end and only its own
/// days are kept. The extra day does not cover a wait still running a whole UTC day later with no report stored for that day.</para>
///
/// <para><typeparamref name="TRow"/> should be the RAW per-day row: cache rows from BEFORE any banding, threshold or horizon judgment
/// is stamped on, and re-apply that judgment to every row after <see cref="GetRangeAsync"/> returns, because a purge horizon or a
/// deadlock-rate setting can move inside the cache's lifetime. It should also be immutable (a record or struct), since the same row
/// instances go to every caller within a block's lifetime.</para>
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
    /// Returns the rows for the half-open <paramref name="fromDate"/>/<paramref name="toDate"/> UTC-day range, using the closed-day
    /// cache when <paramref name="asOfNow"/> is true. An explicit end time is not "as of now" and always runs
    /// <paramref name="runRange"/> over the whole range, unmemoized (#4232 item 5).
    /// The longer overload's <c>refreshSubHorizon</c> re-reads a block's sub-horizon segment on this call instead of when its hour is up.
    /// The warmer passes true on every pass so the hour never lapses under a visitor (#8824).
    /// <c>skipOpenDayTail</c> is for a caller that throws the rows away: on a block that already holds every closed day it skips the
    /// open days' read, and the rows it returns leave those days out (#9039).
    /// </summary>
    /// <param name="storeKey">Distinguishes stores sharing one cache instance. Compared by value. The service passes
    /// <see cref="DailySummaryRangeCache.StoreKeyFor"/>, which names the store a data source reaches, because the worker, the web host
    /// and the MCP host each hold their own data source over one store (#8451). A per-instance cache (the WPF viewer) can pass a constant.</param>
    /// <param name="routedSql">The statement text the caller resolved for THIS range, reused for every sub-range
    /// <paramref name="runRange"/> reads (see the type doc) and folded into the cache key.</param>
    /// <param name="scopeKey">Names the scope the rows were read under (see <see cref="DailySummaryAzureMasterScope.CacheScopeKey"/>).
    /// A read under another scope never shares a block (#4925).</param>
    /// <param name="day">Reads a row's UTC day, to split a freshly-read whole range into its closed and open rows.</param>
    /// <param name="trustFromUtc">Days before this UTC day (the retention horizon) are served from the block for at most
    /// <see cref="SubHorizonTtl"/>, because a purge can land any time after the horizon moves or an operator shortens retention (#6809).
    /// They are not re-read per call: the day spine reads nine sources for them, so that would cost a Viewer calendar on an older month
    /// 27 to 30 days on every refresh tick. Null means no floor.</param>
    /// <param name="runRange">Runs the statement for a half-open [start, end) sub-range and returns its rows, oldest day first. Called
    /// with the WHOLE range on a miss, and with only the open sub-range on a hit.</param>
    /// <param name="missParts">The most sub-ranges a cache miss is cut into (#8549). It takes effect only with
    /// <paramref name="runMissRanges"/>.</param>
    /// <param name="runMissRanges">Runs the statement for each [start, end) it is handed, side by side, and returns one row list per range
    /// in the order given (#8549). A miss with enough closed days for <see cref="DailySummaryRangeCache.MissSubRanges"/> to cut is read
    /// as those sub-ranges and returns and stores the same rows. The caller owns the concurrency, which is why this is a delegate.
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

    /// <summary>How a cache miss on [<paramref name="fromDate"/>, <paramref name="toDate"/>) is cut into at most
    /// <paramref name="parts"/> sub-ranges to read side by side, newest first (#8549). Empty means read as one statement: fewer than two
    /// parts, fewer than <see cref="MinSubRangeDays"/> closed days per part, or a bound that is not a whole UTC day. The closed days
    /// [<paramref name="fromDate"/>, <paramref name="closedEndUtc"/>) are cut into balanced runs of whole days, the older runs taking the
    /// remainder. A sub-range owns [Start, End) and is read over [Start, ReadEnd). The newest also owns the open days and reads to the
    /// range's end. Every other one reads one day past its own end, capped at the range's end, because the blocking wait is counted on
    /// the day of its longest report and the next day tells a wait that crosses that midnight from one that ended before it.</summary>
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
