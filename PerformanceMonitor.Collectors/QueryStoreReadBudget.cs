/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Threading;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The per-database time budget on the live Query Store runtime-stats read (#5813), shared by both products and
/// both fan-out shapes (the enumerated driver and the Azure SQL Database per-database loop).
///
/// <para><b>Bounds</b> one statement: the runtime-stats read for one database, open to the end of the drain. The
/// watermark refresh before it and the plan and text fetches after it are outside it. Darling's plan-XML fetch has
/// <see cref="PlanFetchBudget"/> and its statement-text fetch has <see cref="TextFetchBudget"/> (#6102).</para>
///
/// <para><b>Why.</b> Query Store slowness is spiky: a read that is fast at the median can stall, and a row cap would not
/// help it. A per-database bound stops one slow database from using the whole item budget, and the next pass usually lands
/// outside the spike.</para>
///
/// <para><b>A timeout collects nothing.</b> The database's watermark does not move, so the next pass reads from the
/// same place and no interval is lost or written twice. Other databases are written as usual. The collection_log row
/// keeps the #2623 partial-failure note, and a pass in which every database failed is an ERROR (#3754).</para>
/// </summary>
public static class QueryStoreReadBudget
{
    /// <summary>
    /// 30 seconds, a tenth of the 5-minute default cadence, above every healthy read measured in the field (#5813). A
    /// database that needs more keeps its watermark and finishes next pass. If it keeps timing out, the #2111 adaptive
    /// shrink narrows its window and hands the skipped range to the backfill worker.
    /// </summary>
    public static readonly TimeSpan Budget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The per-database, per-pass budget on Darling's plan-XML fetch that follows the read (#5813). The read budget alone
    /// did not bound the slow runs, because the plan fetch was most of their time. 30 s for the reason given at
    /// <see cref="Budget"/>.
    ///
    /// <para><b>Cuts are the safety net.</b> Each chunk asks for <see cref="PlanFetchWidth"/> plans, predicted from the
    /// database's last measured time per plan. A chunk cut anyway keeps the plans received, and every id not received
    /// stays in the plan-fetch backlog that the next pass fetches first. The watermark is unaffected.</para>
    ///
    /// <para><b>A cut usually receives nothing</b>, because the statement decompresses every requested plan into a temp
    /// table before the first row. The runner counts it as a fetch failure (#2776 backoff) and records at least twice the
    /// cut chunk's share (<see cref="NextMsPerPlan"/>), so the same width is never cut empty twice.</para>
    /// </summary>
    public static readonly TimeSpan PlanFetchBudget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The share of the time left a predicted plan-fetch chunk aims to fill (#5813). A width sized to end exactly at the
    /// budget is cut whenever the next pass runs slightly slower, and a cut usually receives nothing (see
    /// <see cref="PlanFetchBudget"/>), so a quarter of headroom absorbs the wobble.
    /// </summary>
    public const double PlanFetchHeadroom = 0.75;

    /// <summary>
    /// How many plans the next plan-fetch chunk asks for (#5813):
    /// <c>clamp(floor(timeLeft x PlanFetchHeadroom / msPerPlan), floor, maxWidth)</c>. With no measurement the width is
    /// <paramref name="maxWidth"/>. The floor is 1 for a pass's first chunk, so a slow database still progresses, and 0
    /// for a later chunk, meaning stop and leave the rest to the next pass. No time left is always 0.
    /// </summary>
    public static int PlanFetchWidth(TimeSpan timeLeft, double? msPerPlan, int maxWidth, bool firstChunk) =>
        FetchWidth(timeLeft, msPerPlan, maxWidth, firstChunk, PlanFetchHeadroom);

    private static int FetchWidth(TimeSpan timeLeft, double? msPerId, int maxWidth, bool firstChunk, double headroom)
    {
        if (timeLeft <= TimeSpan.Zero || maxWidth <= 0)
        {
            return 0;
        }

        if (msPerId is not double perId || perId <= 0 || double.IsNaN(perId) || double.IsInfinity(perId))
        {
            return maxWidth;
        }

        var predicted = Math.Floor(timeLeft.TotalMilliseconds * headroom / perId);
        var floor = firstChunk ? 1 : 0;
        if (predicted <= floor)
        {
            return floor;
        }

        return predicted >= maxWidth ? maxWidth : (int)predicted;
    }

    /// <summary>
    /// The time per plan a plan-fetch pass leaves for the next one (#5813). A pass that received plans measured target
    /// milliseconds over plans received. A pass cut before receiving anything records <c>2 x targetMs / cutWidth</c>, so
    /// the next width is at most half the cut one and a cut-empty loop ends. Any other pass keeps the previous figure.
    /// </summary>
    public static double? NextMsPerPlan(double? previous, long targetMs, int plansReceived, bool cut, int cutWidth) =>
        NextMsPerId(previous, targetMs, plansReceived, cut, cutWidth);

    private static double? NextMsPerId(double? previous, long targetMs, int received, bool cut, int cutWidth)
    {
        if (received > 0)
        {
            return Math.Max(targetMs, 1L) / (double)received;
        }

        if (cut && cutWidth > 0)
        {
            return 2.0 * Math.Max(targetMs, 1L) / cutWidth;
        }

        return previous;
    }

    /// <summary>
    /// The per-database, per-pass budget on Darling's statement-text fetch (#6102), a separate budget from
    /// <see cref="PlanFetchBudget"/> because text and plans come from two statements with their own cost per id. 30 s for
    /// the reason <see cref="PlanFetchBudget"/> gives.
    ///
    /// <para>The mechanism is the plan side's: each chunk asks for <see cref="TextFetchWidth"/> ids, a cut chunk keeps the
    /// texts it received, and unreceived ids stay in the text backlog. The statement materialises every requested text
    /// before shipping a row, so a cut usually receives nothing, the runner counts a fetch failure (#2776 backoff) and
    /// records a time per id (<see cref="NextMsPerText"/>) that halves the next width.</para>
    /// </summary>
    public static readonly TimeSpan TextFetchBudget = TimeSpan.FromSeconds(30);

    /// <summary>The share of the time left a predicted text-fetch chunk aims to fill (#6102): the same quarter of
    /// headroom as <see cref="PlanFetchHeadroom"/>, for the same reason (a width sized to end exactly at the budget is cut
    /// whenever the next pass runs a little slower, and a cut usually receives nothing).</summary>
    public const double TextFetchHeadroom = 0.75;

    /// <summary>
    /// How many ids the next text-fetch chunk asks for (#6102):
    /// <c>clamp(floor(timeLeft x TextFetchHeadroom / msPerText), floor, maxWidth)</c>. No measurement is
    /// <paramref name="maxWidth"/>. The floor is 1 for a pass's first chunk and 0 for a later one. No time left is
    /// always 0.
    /// </summary>
    public static int TextFetchWidth(TimeSpan timeLeft, double? msPerText, int maxWidth, bool firstChunk) =>
        FetchWidth(timeLeft, msPerText, maxWidth, firstChunk, TextFetchHeadroom);

    /// <summary>
    /// The time per text id a text-fetch pass leaves for the next one (#6102), by the rules of
    /// <see cref="NextMsPerPlan"/>.
    /// </summary>
    public static double? NextMsPerText(double? previous, long targetMs, int textsReceived, bool cut, int cutWidth) =>
        NextMsPerId(previous, targetMs, textsReceived, cut, cutWidth);

    /// <summary>
    /// The words <c>get_collection_health</c> appends to a timed-out database's name (#5813). Rendered, never stored:
    /// <c>collection_log.slowest_item</c> is an identity column (the clutter reader groups by it as the database name), so
    /// it holds the plain name. See <see cref="RenderSlowestItem"/>.
    /// </summary>
    public const string TimedOutMarker = " (timed out)";

    /// <summary>
    /// The <c>slowest</c> name <c>get_collection_health</c> shows (#5813): the stored name plus
    /// <see cref="TimedOutMarker"/> when the item is a query_store database whose cost is exactly <see cref="Budget"/>,
    /// the milliseconds <see cref="ObserveTimeout"/> records. Exactly, not at least, because a completed database's read,
    /// fetches and store write together can pass 30 s. A completed database landing on 30,000 ms to the millisecond reads
    /// as timed out, the price of no new column.
    /// </summary>
    public static string? RenderSlowestItem(string? collectorName, string? slowestItem, int? slowestItemMs) =>
        slowestItem is not null
        && slowestItemMs == (int)Budget.TotalMilliseconds
        && string.Equals(collectorName, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
            ? slowestItem + TimedOutMarker
            : slowestItem;

    /// <summary>
    /// Starts the read budget for one database: a linked source, so host shutdown still cancels the read, that also
    /// cancels after <paramref name="budget"/>. Null for every collector but query_store, so their reads stay as they were.
    /// </summary>
    public static CancellationTokenSource? Start(string collectorName, TimeSpan budget, CancellationToken outer) =>
        string.Equals(collectorName, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
            ? EnumeratedCollectorDriver.StartItemBudget(budget, outer)
            : null;

    /// <summary>Did THIS read's budget fire, as opposed to the host shutting down? Shutdown wins the ambiguous case, as
    /// in <see cref="EnumeratedCollectorDriver.ItemBudgetExpired"/>.</summary>
    public static bool Expired(CancellationTokenSource? readBudget, CancellationToken outer) =>
        EnumeratedCollectorDriver.ItemBudgetExpired(readBudget, outer);

    /// <summary>
    /// Counts a timed-out read in the run's fan-out cost, with the budget as its milliseconds and the plain database
    /// name. Returns false and observes nothing for any other exception. The item's SQL time is already in the run's
    /// blended total (the enumerated driver adds every item's slice in its finally, and the Azure per-database loops add a
    /// failed database's slice in their catch arms), so this keeps the item count on the same denominator.
    /// </summary>
    public static bool ObserveTimeout(Exception exception, FanoutCostAccumulator fanout)
    {
        ArgumentNullException.ThrowIfNull(fanout);
        if (exception is not QueryStoreReadTimeoutException timeout)
        {
            return false;
        }

        fanout.Observe(timeout.Database, (long)timeout.Budget.TotalMilliseconds);
        return true;
    }
}

/// <summary>
/// One database's Query Store runtime-stats read ran past <see cref="QueryStoreReadBudget.Budget"/> (#5813). The
/// per-database skip arms in both products catch it as an ordinary per-item failure.
/// </summary>
public sealed class QueryStoreReadTimeoutException : TimeoutException
{
    /// <summary>The message: <c>{0}</c> = the database, <c>{1}</c> = the budget as <see cref="EnumeratedCollectorDriver.DescribeBudget"/> renders it.</summary>
    public const string MessageFormat =
        "Query Store read for database [{0}] timed out at its {1} budget; the database keeps its watermark and the next pass reads it from there.";

    /// <summary><see cref="MessageFormat"/> parsed once (CA1863); the const stays the greppable text.</summary>
    private static readonly CompositeFormat s_message = CompositeFormat.Parse(MessageFormat);

    /// <summary>Creates the timeout for <paramref name="database"/>, keeping whatever the provider raised as the inner exception.</summary>
    public QueryStoreReadTimeoutException(string database, TimeSpan budget, Exception? innerException)
        : base(string.Format(CultureInfo.InvariantCulture, s_message, database, EnumeratedCollectorDriver.DescribeBudget(budget)), innerException)
    {
        Database = database;
        Budget = budget;
    }

    /// <summary>The database whose read timed out.</summary>
    public string Database { get; }

    /// <summary>The budget it ran out of.</summary>
    public TimeSpan Budget { get; }
}

/// <summary>
/// Throttles the timed-out warning to once per server, database and UTC day (#5813), the #4428 pattern of
/// <c>CollectorDeltaCalculator.NoteWaitStatsClear</c>. Each timeout still lands in the run's collection_log row.
/// In memory, so a restart warns once more.
/// </summary>
public sealed class QueryStoreReadTimeoutLog
{
    private readonly ConcurrentDictionary<(int ServerId, string Database), DateOnly> _lastWarned = new();

    /// <summary>True the first time a (server, database) pair times out on a UTC day, false for the rest of that day.</summary>
    public bool ShouldWarn(int serverId, string database, DateTime nowUtc)
    {
        var today = DateOnly.FromDateTime(nowUtc);
        var key = (serverId, database);
        if (_lastWarned.TryGetValue(key, out var last) && last == today)
        {
            return false;
        }

        _lastWarned[key] = today;
        return true;
    }
}
