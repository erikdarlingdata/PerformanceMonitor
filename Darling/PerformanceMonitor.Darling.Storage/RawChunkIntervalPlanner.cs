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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Derives each RAW hypertable's <c>chunk_time_interval</c> from its ingest rate and a RAM budget (#4211). Pure: every input is a plain value.
/// <see cref="TimescaleSupport.CompressAfterDays"/> stays 1 day for every table (#4211 ruling, issuecomment-5836205190), because a shorter
/// delay below the hourly refresh window removes the gap the product's lock safety relies on.
/// <para>The ladder is 24 h (<see cref="TimescaleSupport.ChunkIntervalDays"/>), 12 h and 6 h. Rungs under 6 h wait until the reads that plan
/// every chunk of a table are time bounded (#4211 finding M2).</para>
/// <para>Invariant: over every raw hypertable passed in, ingest rate times its own interval sums to at most the budget B, the cost of one
/// open chunk per table with indexes (#4211 finding H3). B comes from <see cref="ManagedBudgetBytes"/> or
/// <see cref="BringYourOwnBudgetBytes"/>.</para>
/// <para>When the sum exceeds B, tables narrow one rung at a time, heaviest rate first (ties by ordinal name), until it fits, all reach the
/// floor, or <see cref="PerTableChunkCountCap"/> refuses. A table changed within <see cref="MinimumDaysBetweenMoves"/> day is left alone,
/// so a restart loop cannot move it twice.</para>
/// <para>A table not narrowed today widens one rung, lightest rate first, only when the store-wide total after the move stays at or under
/// B/2 (#4211 ruling, issuecomment-5836734285), so a store near the line never flaps.</para>
/// <para>The cap forecasts a table's chunk count at the narrower rung (<c>NumChunks * CurrentIntervalHours / narrowerHours</c>, rounded up)
/// and holds the table with a reason when it exceeds the cap. Widening is never capped.</para>
/// <para>A current interval outside the ladder (a hand-set bring-your-own store) is reported unchanged with a reason, never snapped to a
/// rung.</para>
/// </summary>
public static class RawChunkIntervalPlanner
{
    /// <summary>The rungs, widest first. The top rung is read from
    /// <see cref="TimescaleSupport.ChunkIntervalDays"/> — decision 9 of the #4211 ruling makes that constant
    /// the ladder's ceiling — rather than restated as a second literal 24.</summary>
    public static readonly IReadOnlyList<int> RungHours = new[] { TimescaleSupport.ChunkIntervalDays * 24, 12, 6 };

    /// <summary>The narrowest interval a raw hypertable may reach under this rule (#4211 ruling decision 4;
    /// review finding M2 — the unbounded reads that would plan every chunk of a table narrower than this are
    /// not yet fixed).</summary>
    public const int FloorHours = 6;

    /// <summary>A table may move at most one rung per this many days, so a restart loop cannot move it twice
    /// and a manual override survives at least this long before <see cref="Plan"/> revisits it (#4211 ruling
    /// decision 4).</summary>
    public const int MinimumDaysBetweenMoves = 1;

    /// <summary>TimescaleDB calls over 1,000 chunks per hypertable an anti-pattern. <see cref="Plan"/> refuses a narrowing move whose
    /// forecast chunk count for that table exceeds this (#4457).</summary>
    public const long PerTableChunkCountCap = 1_000;

    /// <summary>One raw hypertable's planning inputs, all plain values.</summary>
    /// <param name="TableName">Used for the reason text and as the tie-break when two tables share a rate.</param>
    /// <param name="IngestBytesPerHour">Heap and indexes together, as <c>chunk_compression_stats()</c> reports for a closed chunk (#4211 finding H3).</param>
    /// <param name="CurrentIntervalHours">The table's <c>chunk_time_interval</c> today. Normally one of <see cref="RungHours"/>.</param>
    /// <param name="IntervalLastChangedUtc">When the interval last moved a rung, or <c>null</c> if never (eligible to move today).</param>
    /// <param name="NumChunks">The table's own chunk count from <c>timescaledb_information.hypertables.num_chunks</c> (#4457). A table with
    /// no compressed chunk drops out of the JOIN that builds <see cref="TableInput"/> before <see cref="Plan"/> sees it.</param>
    public readonly record struct TableInput(
        string TableName,
        double IngestBytesPerHour,
        int CurrentIntervalHours,
        DateTime? IntervalLastChangedUtc,
        long NumChunks);

    /// <summary>One table's decision: stay, narrow, or widen, with the reason a log line can carry
    /// verbatim.</summary>
    public readonly record struct Decision(
        string TableName,
        int CurrentIntervalHours,
        int TargetIntervalHours,
        string Reason)
    {
        /// <summary><c>true</c> when <see cref="TargetIntervalHours"/> differs from
        /// <see cref="CurrentIntervalHours"/> — the caller's cue to actually call
        /// <c>set_chunk_time_interval</c> and record the move.</summary>
        public bool Changes => TargetIntervalHours != CurrentIntervalHours;
    }

    /// <summary>
    /// 25% of <paramref name="totalPhysicalMemoryBytes"/>, the managed-store budget B (#4211 ruling decision 2). It uses the raw RAM figure,
    /// not the <c>SharedBuffersMb</c> output of <c>DarlingManagedPostgres.DeriveMemorySettings</c> (in the Service project, so no cref), which
    /// is capped at 1 GB for the co-located-store mitigation (#1559). No fallback for a non-positive input: the caller applies the fallback.
    /// </summary>
    public static double ManagedBudgetBytes(long totalPhysicalMemoryBytes) =>
        totalPhysicalMemoryBytes * 0.25;

    /// <summary>
    /// <c>max(shared_buffers, effective_cache_size / 3)</c>, the bring-your-own-store budget B (#4211 ruling decision 2). Plain
    /// <c>shared_buffers</c> defaults to 128 MB and would call almost every table heavy (#4211 finding H3). A tuned store lands near 25% of
    /// RAM, like <see cref="ManagedBudgetBytes"/>.
    /// </summary>
    public static double BringYourOwnBudgetBytes(double sharedBuffersBytes, double effectiveCacheSizeBytes) =>
        Math.Max(sharedBuffersBytes, effectiveCacheSizeBytes / 3.0);

    /// <summary>
    /// Plans at most one rung move per table in <paramref name="tables"/>, in input order. Deterministic.
    /// </summary>
    /// <param name="tables">Every RAW hypertable the store derives an interval for, including those that will not move: their current
    /// bytes still count against <paramref name="budgetBytes"/> (#4211 finding H3).</param>
    /// <param name="budgetBytes">B, from <see cref="ManagedBudgetBytes"/> or <see cref="BringYourOwnBudgetBytes"/>.</param>
    /// <param name="asOfUtc">"Now" for the <see cref="MinimumDaysBetweenMoves"/> check, passed in so a test can fix it.</param>
    public static IReadOnlyList<Decision> Plan(
        IReadOnlyList<TableInput> tables,
        double budgetBytes,
        DateTime asOfUtc)
    {
        if (tables is null)
        {
            throw new ArgumentNullException(nameof(tables));
        }

        var current = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var table in tables)
        {
            current[table.TableName] = table.CurrentIntervalHours;
        }

        double TotalBytes()
        {
            var sum = 0.0;
            foreach (var table in tables)
            {
                sum += table.IngestBytesPerHour * current[table.TableName];
            }

            return sum;
        }

        static int RungIndex(int hours)
        {
            for (var i = 0; i < RungHours.Count; i++)
            {
                if (RungHours[i] == hours)
                {
                    return i;
                }
            }

            return -1;
        }

        bool EligibleToday(TableInput table) =>
            table.IntervalLastChangedUtc is not DateTime last
            || (asOfUtc - last).TotalDays >= MinimumDaysBetweenMoves;

        var decisions = new Dictionary<string, Decision>(StringComparer.Ordinal);

        /* Tables outside the ladder, or already moved within the day limit, are decided up front and taken
           out of both passes below — see the class remarks for why neither pass may touch them. */
        foreach (var table in tables)
        {
            if (RungIndex(table.CurrentIntervalHours) < 0)
            {
                decisions[table.TableName] = new Decision(
                    table.TableName, table.CurrentIntervalHours, table.CurrentIntervalHours,
                    string.Create(CultureInfo.InvariantCulture, $"held at {table.CurrentIntervalHours} h: outside the {string.Join("/", RungHours)} h ladder, no safe step known"));
            }
            else if (!EligibleToday(table))
            {
                decisions[table.TableName] = new Decision(
                    table.TableName, table.CurrentIntervalHours, table.CurrentIntervalHours,
                    string.Create(CultureInfo.InvariantCulture, $"held at {table.CurrentIntervalHours} h: moved within the last {MinimumDaysBetweenMoves} day(s)"));
            }
        }

        /* Pass 1 — narrow, heaviest rate first, one rung per table, only while the store-wide total still
           exceeds budget at that table's turn. A table visited while the total already fits is left for
           pass 2 to consider for widening instead. */
        var byRateDescending = tables
            .Where(t => !decisions.ContainsKey(t.TableName))
            .OrderByDescending(t => t.IngestBytesPerHour)
            .ThenBy(t => t.TableName, StringComparer.Ordinal);

        foreach (var table in byRateDescending)
        {
            if (TotalBytes() <= budgetBytes)
            {
                continue;
            }

            var rungIndex = RungIndex(current[table.TableName]);
            if (rungIndex == RungHours.Count - 1)
            {
                continue; /* already at the floor — pass 2 may still consider widening it */
            }

            var narrower = RungHours[rungIndex + 1];

            /* Forecast this table's OWN chunk count at the narrower interval — a shorter interval means MORE
               chunks over the same retained span, in inverse proportion to the interval — rounded up so a
               forecast that lands just over the cap (e.g. 1,000.4) still holds rather than rounding down into
               "fits". Integer math throughout: NumChunks and CurrentIntervalHours are both bounded well under
               a value that could overflow a long once multiplied together. */
            var forecastChunks = (table.NumChunks * table.CurrentIntervalHours + narrower - 1) / narrower;
            if (forecastChunks > PerTableChunkCountCap)
            {
                decisions[table.TableName] = new Decision(
                    table.TableName, table.CurrentIntervalHours, table.CurrentIntervalHours,
                    string.Create(CultureInfo.InvariantCulture, $"held at {table.CurrentIntervalHours} h: moving to {narrower} h would forecast {forecastChunks:N0} chunks, over the {PerTableChunkCountCap:N0} per-table cap"));
                continue;
            }

            current[table.TableName] = narrower;
            decisions[table.TableName] = new Decision(
                table.TableName, table.CurrentIntervalHours, narrower,
                string.Create(CultureInfo.InvariantCulture, $"moved to {narrower} h: store-wide open-chunk bytes exceeded the {budgetBytes:N0} B budget (rate-ordered, {table.IngestBytesPerHour:N0} B/h)"));
        }

        /* Pass 2 — widen, hysteresis-guarded (#4211 ruling, issuecomment-5836734285): a table moves back up one
           rung only when the store-wide open-chunk total, with that move made, stays at or under half of B.
           Narrowing starts above B and widening needs the total under B/2, so a store near the line never flaps.
           Lightest rate first, so the moves that add the fewest bytes go first; a rate tie breaks on the table
           name, as in pass 1. */
        var halfBudget = budgetBytes / 2.0;
        foreach (var table in tables
                     .OrderBy(t => t.IngestBytesPerHour)
                     .ThenBy(t => t.TableName, StringComparer.Ordinal))
        {
            if (decisions.ContainsKey(table.TableName))
            {
                continue;
            }

            var rungIndex = RungIndex(current[table.TableName]);
            if (rungIndex == 0)
            {
                continue; /* already at the ceiling; falls through to the default reason below */
            }

            var wider = RungHours[rungIndex - 1];
            var widenedTotal = TotalBytes() - (table.IngestBytesPerHour * current[table.TableName])
                + (table.IngestBytesPerHour * wider);
            if (widenedTotal > halfBudget)
            {
                decisions[table.TableName] = new Decision(
                    table.TableName, table.CurrentIntervalHours, table.CurrentIntervalHours,
                    string.Create(CultureInfo.InvariantCulture, $"held at {table.CurrentIntervalHours} h: at {wider} h the store would hold {widenedTotal:N0} B, over half the {budgetBytes:N0} B budget"));
                continue;
            }

            current[table.TableName] = wider;
            decisions[table.TableName] = new Decision(
                table.TableName, table.CurrentIntervalHours, wider,
                string.Create(CultureInfo.InvariantCulture, $"moved up to {wider} h: the store holds {widenedTotal:N0} B, under half the {budgetBytes:N0} B budget"));
        }

        var results = new List<Decision>(tables.Count);
        foreach (var table in tables)
        {
            results.Add(decisions.TryGetValue(table.TableName, out var decision)
                ? decision
                : new Decision(
                    table.TableName, table.CurrentIntervalHours, table.CurrentIntervalHours,
                    string.Create(CultureInfo.InvariantCulture, $"unchanged at {table.CurrentIntervalHours} h: fits within budget")));
        }

        return results;
    }
}
