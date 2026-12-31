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
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-run outcome of the enumeration driver. <see cref="SqlMs"/> is the slice, the sum of each item's watermark
/// plus read stopwatch, both of which can touch the HOST STORE (#3192). The failure account rides the result so a
/// run where every item threw is not recorded as SUCCESS (#3754, #2623).
/// </summary>
/// <param name="Rows">Rows written across every item whose read AND flush succeeded.</param>
/// <param name="SqlMs">Summed per-item read slices, see the type remarks.</param>
/// <param name="StorageMs">Summed per-item flush slices.</param>
/// <param name="Attempted">Items the loop reached.</param>
/// <param name="Failed">Items whose read faulted and were skipped (#2150 budget expiry included). OOM and
/// cancellation propagate and are not counted.</param>
/// <param name="FailedItems">Those items by name, in loop order.</param>
/// <param name="FirstError">First failed item's exception, kept whole so the all-failed rethrow classifies it.
/// Null when nothing failed.</param>
/// <param name="StoppedAfter">Last item started when <see cref="PassBudget"/> ended the loop early, else null. The host
/// hands it to the next pass's <see cref="PassBudget.ResumeOrder"/>.</param>
/// <param name="Total">The item list's count, so the stop note can say how many were left.</param>
public readonly record struct EnumeratedRunResult(
    int Rows,
    long SqlMs,
    long StorageMs,
    int Attempted = 0,
    int Failed = 0,
    IReadOnlyList<string>? FailedItems = null,
    Exception? FirstError = null,
    string? StoppedAfter = null,
    int Total = 0)
{
    /// <summary>
    /// True when every item reached faulted, so the run must not land as SUCCESS (#3754). Each host rethrows
    /// <see cref="FirstError"/>. The null clause keeps a host from rethrowing null.
    /// </summary>
    public bool AllItemsFailed => Attempted > 0 && Failed == Attempted && FirstError is not null;

    /// <summary>
    /// The #2623 partial-failure note, null when nothing or everything failed. Composed here so the enumerated and
    /// Azure per-database fan-outs word a loss alike.
    /// </summary>
    public string? PartialFailureNote =>
        EnumeratedCollectorDriver.BuildPartialFailureNote(
            Failed, Attempted, FailedItems ?? Array.Empty<string>(), FirstError?.Message);

    /// <summary>The items of <paramref name="items"/>, the loop's own list, that were read and stored (#13785).</summary>
    public IReadOnlyList<string> ItemsRead(IReadOnlyList<string> items)
    {
        var failed = new HashSet<string>(FailedItems ?? [], StringComparer.Ordinal);
        return items.Take(Attempted).Where(item => !failed.Contains(item)).ToList();
    }
}

/// <summary>
/// Cost of a per-database fan-out: item count, dearest item and its time (#2472, #2468).
/// Read <c>SlowestItemMs / duration_ms</c> for width versus concentration, the other ratio only shows evenness (#3502).
/// </summary>
/// <param name="ItemCount">Items that completed a read, empty batch or not, matching the blended total's denominator.</param>
/// <param name="SlowestItem">The dearest item's name.</param>
/// <param name="SlowestItemMs">That item's SQL plus storage milliseconds.</param>
public readonly record struct FanoutCost(int ItemCount, string SlowestItem, int SlowestItemMs);

/// <summary>
/// Accumulates per-item costs into one <see cref="FanoutCost"/>, shared by both SKUs and both fan-out shapes.
/// </summary>
public sealed class FanoutCostAccumulator
{
    private int _itemCount;
    private string? _slowestItem;

    /* -1, not 0: an item that genuinely cost 0 ms still has to become the slowest one when it is the only
       item, and 0 as the floor would leave SlowestItem null on a fan-out that really did run. */
    private long _slowestMs = -1;

    /// <summary>Records one item's total cost. Ties keep the FIRST item seen, so a run's answer does not
    /// wobble between equally-priced databases from cycle to cycle.</summary>
    public void Observe(string item, long itemMs)
    {
        _itemCount++;
        if (itemMs > _slowestMs)
        {
            _slowestMs = itemMs;
            _slowestItem = item;
        }
    }

    /// <summary>The rollup, or null when nothing fanned out — a plain single-query collector, or an
    /// enumeration that yielded no items. Null is the honest answer there: the columns say "this run had no
    /// fan-out", which is not the same claim as "its fan-out was free".</summary>
    public FanoutCost? Result =>
        _itemCount > 0 && _slowestItem is not null
            ? new FanoutCost(_itemCount, _slowestItem, (int)Math.Min(_slowestMs, int.MaxValue))
            : null;
}

/// <summary>
/// An item the enumeration query could not PROBE (#1837), before it reaches the driver. Per-item collection
/// failures go to <c>onItemError</c> instead.
/// </summary>
public readonly record struct EnumerationProbeFailure(string Item, string Error);

/// <summary>
/// What the shared enumeration read produced: the item list both runners iterate, the items whose probe
/// failed, and the collection-log note (null on the ordinary path) the host attaches to the run's row.
/// </summary>
public sealed record EnumerationOutcome(
    IReadOnlyList<string> Items,
    IReadOnlyList<EnumerationProbeFailure> ProbeFailures,
    string? Note);

/// <summary>
/// The payload-path twin of <see cref="EnumerationOutcome"/> (#1851): probe failures and note, with no item list
/// because the result set is the payload.
/// </summary>
public sealed record ProbeFailureOutcome(
    IReadOnlyList<EnumerationProbeFailure> ProbeFailures,
    string? Note);

/// <summary>
/// Accumulates payload probe failures across one per-database cycle (#1875), so the run gets one note and one
/// capped log burst. <see cref="Add"/> deliberately discards each read's <see cref="ProbeFailureOutcome.Note"/>.
/// </summary>
public sealed class CycleProbeFailures
{
    private readonly List<EnumerationProbeFailure> _failures = new();
    private readonly string? _refusingService;

    /// <param name="refusingService">The service that refuses CONNECT ANY DATABASE, so a no-access sentence gives the fix (#6889).</param>
    public CycleProbeFailures(string? refusingService = null)
    {
        _refusingService = refusingService;
    }

    /// <summary>Every failure this cycle's databases reported, in the order they were read.</summary>
    public IReadOnlyList<EnumerationProbeFailure> Failures => _failures;

    /// <summary>
    /// The ONE note for the whole cycle, composed through <see cref="EnumeratedCollectorDriver.BuildNote"/> like the other channels.
    /// Null when nothing failed.
    /// </summary>
    public string? Note => EnumeratedCollectorDriver.BuildNote(enumerationWasEmpty: false, _failures, _refusingService);

    /// <summary>
    /// Folds one database's read into the cycle. The outcome's own note is discarded on purpose (see the
    /// type remarks); its failures are what carry forward.
    /// </summary>
    public void Add(ProbeFailureOutcome outcome)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        _failures.AddRange(outcome.ProbeFailures);
    }
}

/// <summary>
/// Control flow for the enumeration collectors' per-item loop (#1556). It flushes each item's batch before reading
/// the next, so peak memory is one database's rows. SQL, storage and log text belong to the caller's delegates.
/// </summary>
public static class EnumeratedCollectorDriver
{
    /// <summary>
    /// collection_log message when enumeration returns no items. The run records SUCCESS with 0 rows, so this
    /// fixed, greppable text says why (#1837). Shared by both hosts.
    /// </summary>
    public const string EmptyEnumerationMessage = "enumeration yielded 0 items - nothing to collect this cycle";

    /// <summary>
    /// collection_log note for probe failures (#1837), <c>{0}</c> = "1 item" or "3 items". A count and pointer only,
    /// per-item text goes to the app log (capped at <see cref="MaxLoggedProbeFailures"/>).
    /// </summary>
    public const string ProbeFailureNoteFormat = "{0} failed the enumeration probe - see the app log for the per-item errors";

    /// <summary>
    /// How many per-item probe failures each host writes to the app log before collapsing the rest into the count. A login that
    /// cannot enter ANY database fails every probe, and that must not become hundreds of log lines per cycle.
    /// </summary>
    public const int MaxLoggedProbeFailures = 5;

    /// <summary>
    /// The per-item app-log line for one probe failure, written by both hosts (at most <see cref="MaxLoggedProbeFailures"/> per
    /// cycle). A const so the wording is identical in Lite and Darling and each logging call keeps a constant message template.
    /// </summary>
    public const string ProbeFailureLogTemplate =
        "{Collector} on '{Server}': enumeration could not probe [{Item}] - {Error}";

    /// <summary>
    /// The one line that closes out a capped probe-failure burst, so the suppressed remainder is never
    /// silent — the failure mode this whole contract exists to end.
    /// </summary>
    public const string ProbeFailureOverflowLogTemplate =
        "{Collector} on '{Server}': {Total} item(s) failed their enumeration probe; {Suppressed} beyond the first {Shown} not logged.";

    /// <summary>
    /// Item name reported when the probe-failure set itself cannot be read (wrong shape or faulted reader). It is not
    /// a database name, so it cannot collide.
    /// </summary>
    public const string ContractViolationItem = "(enumeration)";

    /// <summary>
    /// Reported for a probe-failure set of the wrong shape, as a failure rather than a throw, so a working cycle
    /// survives. Names the set by ROLE: an enumeration's second set and a payload's trailing one (#1837, #1851).
    /// </summary>
    public const string ContractViolationError =
        "the probe-failure result set must be (item_name, error_text); probe failures were not read";

    /// <summary>
    /// Unreadable trailing probe-failure set on the payload path (#1851), <c>{0}</c> = the reader's message. Reported
    /// as a probe failure because the payload rows already read are good.
    /// </summary>
    public const string UnreadableFailureSetErrorFormat =
        "the trailing probe-failure result set could not be read - {0}";

    /// <summary>Stand-in for a probe failure whose error column came back NULL — the failure still counts.</summary>
    public const string NoErrorText = "(no error text)";

    /// <summary>
    /// A genuine probe failure with a NULL item name, kept distinct from <see cref="ContractViolationItem"/>.
    /// </summary>
    public const string UnnamedItem = "(unnamed item)";

    /// <summary>
    /// What an item abandoned at its wall-clock budget reports (#2150), <c>{0}</c> = the budget rendered by
    /// <see cref="DescribeBudget"/>. Shared so the enumerated loop and each host's Azure SQL DB per-database loop use one wording.
    /// </summary>
    public const string WallClockBudgetErrorFormat =
        "abandoned after exceeding its {0} per-database wall-clock budget; the range was not "
        + "collected and will be re-read next cycle (the watermark did not advance)";

    /// <summary>
    /// collection_log status for a cycle the #2673 whole-server budget abandoned. SUCCESS would read as fresh, ERROR
    /// would page on a working guard. Every status read buckets by explicit list, so a new word is safe.
    /// <para>Baked into <c>collect.collection_health_hourly</c>: changing it needs the aggregate dropped and rebuilt
    /// (#3893, #3698).</para>
    /// </summary>
    public const string AbandonedStatus = "ABANDONED";

    /// <summary>
    /// What a whole-cycle #2673 abandonment writes to <c>collection_log.error_message</c>, <c>{0}</c> = the budget in seconds. Shared
    /// like <see cref="WallClockBudgetErrorFormat"/> so the wording cannot drift between hosts.
    /// </summary>
    public const string WholeCycleBudgetNoteFormat =
        "wall-clock budget ({0}s) reached; cycle abandoned";

    /// <summary>
    /// <see cref="WholeCycleBudgetNoteFormat"/> as a SQL <c>LIKE</c> pattern, since the budget differs per collector.
    /// <para>Baked into <c>collect.collection_health_hourly</c>: changing it needs the aggregate dropped and rebuilt
    /// (#3893, #3698).</para>
    /// </summary>
    public const string WholeCycleBudgetNoteSqlPattern = "wall-clock budget (%s) reached; cycle abandoned";

    /// <summary>
    /// Recognises an abandonment from the row: nothing stored plus its note. A stored row can carry SUCCESS
    /// status instead (#2803, #2926). <c>COALESCE</c> because <c>NULL LIKE</c> is NULL, and under <c>NOT</c> drops ordinary empty runs.
    /// <para>Baked into <c>collect.collection_health_hourly</c>: changing it needs the aggregate dropped and rebuilt
    /// (#3893, #3698).</para>
    /// </summary>
    public const string AbandonedByNotePredicateSql =
        "(rows_collected = 0 AND " + AbandonedNoteMatchSql + ")";

    /// <summary>The note half of <see cref="AbandonedByNotePredicateSql"/> (#8570): the part that reads
    /// <c>error_message</c>, which is never NULL because of the <c>COALESCE</c>. The fleet collection health read
    /// evaluates it once per row, into a group key, and applies the <c>rows_collected = 0</c> half to the sign of
    /// <c>rows_collected</c> that the same group key carries. The predicate's value is unchanged.</summary>
    public const string AbandonedNoteMatchSql =
        "COALESCE(error_message, '') LIKE '" + WholeCycleBudgetNoteSqlPattern + "'";

    /// <summary>
    /// Abandonment key the Collection-Health reads count on: the status or <see cref="AbandonedByNotePredicateSql"/>
    /// (#2926). Interpolated as a constant so a copy cannot drift.
    /// <para>Baked into <c>collect.collection_health_hourly</c>: changing it needs the aggregate dropped and rebuilt
    /// (#3893, #3698).</para>
    /// </summary>
    public const string AbandonedRunPredicateSql =
        "(status = '" + AbandonedStatus + "' OR " + AbandonedByNotePredicateSql + ")";

    /// <summary>
    /// Statuses the freshness reads count as a collection. Named so <see cref="AbandonedStatus"/>'s absence is testable.
    /// </summary>
    public static readonly IReadOnlyList<string> FreshnessSuccessStatuses = new[] { "SUCCESS", "SKIPPED" };

    /// <summary>
    /// The closed set of <c>collection_log.status</c> values a log filter may name (#3869), ordered successes, guards,
    /// faults. <c>WARNING</c> comes from the fleet maintenance passes under the reserved <c>(fleet)</c> server name.
    /// </summary>
    public static readonly IReadOnlyList<string> CollectionLogStatuses = new[]
    {
        "SUCCESS", "SKIPPED", "YIELDED", "ABANDONED", "ERROR",
        "PERMISSIONS", "EXTENSION_MISSING", "SESSION_MISSING", "WARNING"
    };

    /// <summary>
    /// Status of a run that returned, shared by both hosts so a hardcoded SUCCESS cannot hide an abandonment.
    /// </summary>
    /// <param name="abandoned">
    /// Set only where the #2673 whole-server budget gave up, storing nothing and advancing no watermark.
    /// </param>
    public static string ClassifyReturnedRun(bool abandoned) =>
        abandoned ? AbandonedStatus : "SUCCESS";

    /// <summary>
    /// Note for a per-database cycle where only SOME databases failed (#2623, #2622). <c>{0}</c> failed,
    /// <c>{1}</c> attempted, <c>{2}</c> up to <see cref="MaxNamedFailedDatabases"/> names, <c>{3}</c> first error.
    /// The text lives in <see cref="PartialDatabaseFailureNote.Format"/> beside the reader that parses it (#4748).
    /// </summary>
    public const string PartialDatabaseFailureNoteFormat = PartialDatabaseFailureNote.Format;

    /// <summary>
    /// How many failed database names <see cref="BuildPartialFailureNote"/> spells out before collapsing
    /// the rest into "and N more". The note column is a one-line summary read at a glance.
    /// </summary>
    public const int MaxNamedFailedDatabases = 3;

    /// <summary><see cref="PartialDatabaseFailureNoteFormat"/> parsed once (CA1863).</summary>
    private static readonly CompositeFormat s_partialFailureNote = CompositeFormat.Parse(PartialDatabaseFailureNoteFormat);

    /// <summary><see cref="ProbeFailureNoteFormat"/> parsed once (CA1863) — the const stays the greppable, pinnable text.</summary>
    private static readonly CompositeFormat s_probeFailureNote = CompositeFormat.Parse(ProbeFailureNoteFormat);

    /// <summary><see cref="WallClockBudgetErrorFormat"/> parsed once (CA1863).</summary>
    private static readonly CompositeFormat s_wallClockBudget = CompositeFormat.Parse(WallClockBudgetErrorFormat);

    /// <summary><see cref="UnreadableFailureSetErrorFormat"/> parsed once (CA1863).</summary>
    private static readonly CompositeFormat s_unreadableFailureSet = CompositeFormat.Parse(UnreadableFailureSetErrorFormat);

    /// <summary><see cref="WholeCycleBudgetNoteFormat"/> parsed once (CA1863).</summary>
    private static readonly CompositeFormat s_wholeCycleBudgetNote = CompositeFormat.Parse(WholeCycleBudgetNoteFormat);

    /// <summary>
    /// The #2673 whole-cycle abandonment note, rendered. A method because both HOSTS build this one, and exposing the format string
    /// would leave each to parse it and pick its own culture.
    /// </summary>
    public static string WholeCycleBudgetNote(int budgetSeconds) =>
        string.Format(CultureInfo.InvariantCulture, s_wholeCycleBudgetNote, budgetSeconds);

    /// <summary>
    /// Reads the item list, then an OPTIONAL second result set of (item_name, error_text) probe failures (#1837).
    /// Failures cannot ride the first set because it is the database list itself.
    /// </summary>
    /// <param name="reader">An open reader positioned on the enumeration's first result set.</param>
    public static async Task<EnumerationOutcome> ReadEnumerationAsync(DbDataReader reader, CancellationToken cancellationToken, string? refusingService = null)
    {
        ArgumentNullException.ThrowIfNull(reader);

        var items = new List<string>();
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        var probeFailures = await ReadProbeFailuresAsync(reader, cancellationToken);
        return new EnumerationOutcome(items, probeFailures, BuildNote(items.Count == 0, probeFailures, refusingService));
    }

    /// <summary>
    /// Reads a payload collector's optional trailing (item_name, error_text) failure set (#1851, #1837). Call only
    /// after <see cref="ICollectorDefinition{TRow}.ReadAsync"/> drained the payload and only when the definition
    /// declares <see cref="ICollectorDefinition{TRow}.EmitsProbeFailures"/>: <c>tempdb_stats</c> reads two sets of its
    /// own. No trailing set means zero failures, since some targets never emit one.
    /// </summary>
    /// <param name="reader">The payload reader, already drained by the definition's own read.</param>
    public static async Task<ProbeFailureOutcome> ReadPayloadProbeFailuresAsync(
        DbDataReader reader,
        CancellationToken cancellationToken,
        string? refusingService = null)
    {
        ArgumentNullException.ThrowIfNull(reader);

        IReadOnlyList<EnumerationProbeFailure> failures;
        try
        {
            failures = await ReadProbeFailuresAsync(reader, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Advancing past the payload can throw where an enumeration's read cannot: the batch may
               have raised an error AFTER emitting its rows, and the provider surfaces that here. The
               payload rows are already materialized and are about to be written, so this reports itself
               through the contract instead of discarding a good collection to announce it. */
            failures = new[]
            {
                new EnumerationProbeFailure(
                    ContractViolationItem,
                    string.Format(CultureInfo.InvariantCulture, s_unreadableFailureSet, ex.Message)),
            };
        }

        /* enumerationWasEmpty: false — a payload collector has no enumeration whose emptiness could be
           reported, and its own empty-payload case is already visible as rows_collected = 0. */
        return new ProbeFailureOutcome(failures, BuildNote(enumerationWasEmpty: false, failures, refusingService));
    }

    /// <summary>
    /// Composes the collection-log note for one enumeration: the empty-enumeration breadcrumb, the probe-failure summary, both, or null
    /// for the ordinary path. The single place either note text is built, so the two hosts write the same string.
    /// </summary>
    public static string? BuildNote(bool enumerationWasEmpty, IReadOnlyList<EnumerationProbeFailure> probeFailures, string? refusingService = null)
    {
        ArgumentNullException.ThrowIfNull(probeFailures);

        /* #6889: the rows that say "the login has no user in this database" are not failures to probe; they get their
           own sentence, naming the databases, and the generic count covers only the rest. */
        var (noAccess, _) = NoDatabaseAccessNote.Partition(probeFailures);
        var generic = BuildNote(enumerationWasEmpty, probeFailures.Count - noAccess.Count);
        return MergeNotes(generic, NoDatabaseAccessNote.Sentence(noAccess, refusingService));
    }

    /// <summary>The count-only form of <see cref="BuildNote(bool, IReadOnlyList{EnumerationProbeFailure}, string?)"/>.</summary>
    public static string? BuildNote(bool enumerationWasEmpty, int probeFailureCount)
    {
        var probeNote = probeFailureCount > 0
            ? string.Format(CultureInfo.InvariantCulture, s_probeFailureNote, CountText.Plural(probeFailureCount, "item"))
            : null;

        return (enumerationWasEmpty, probeNote) switch
        {
            (true, null) => EmptyEnumerationMessage,
            (true, not null) => $"{EmptyEnumerationMessage}; {probeNote}",
            (false, _) => probeNote,
        };
    }

    /// <summary>
    /// Composes <see cref="PartialDatabaseFailureNoteFormat"/>. Null when nothing or everything failed, since the
    /// all-failed case rethrows and is classified as an error. A pass its budget stopped (<paramref name="passStopped"/>) does not
    /// rethrow, so its failures are named even when nothing else was asked (#13661).
    /// </summary>
    public static string? BuildPartialFailureNote(
        int failed, int attempted, IReadOnlyList<string> failedDatabases, string? firstError, bool passStopped = false)
    {
        if (failed <= 0 || attempted <= 0 || (failed >= attempted && !passStopped))
        {
            return null;
        }

        var named = failedDatabases.Count <= MaxNamedFailedDatabases
            ? string.Join(", ", failedDatabases)
            : string.Join(", ", failedDatabases.Take(MaxNamedFailedDatabases))
              + $", and {failedDatabases.Count - MaxNamedFailedDatabases} more";

        if (string.IsNullOrWhiteSpace(named))
        {
            named = UnnamedItem;
        }

        return string.Format(
            CultureInfo.InvariantCulture,
            s_partialFailureNote,
            failed,
            attempted,
            named,
            string.IsNullOrWhiteSpace(firstError) ? NoErrorText : firstError);
    }

    /// <summary>
    /// Joins two collection-log notes, either of which may be null. Shared because a cycle note comes from two independent sources
    /// (probe failures and skipped databases) and a host-local join could silently drop one.
    /// </summary>
    public static string? MergeNotes(string? first, string? second)
    {
        if (string.IsNullOrWhiteSpace(first))
        {
            return string.IsNullOrWhiteSpace(second) ? null : second;
        }

        return string.IsNullOrWhiteSpace(second) ? first : $"{first}; {second}";
    }

    /// <summary>
    /// Advances to the optional trailing result set and reads its (item_name, error_text) rows. No such result set returns an empty
    /// list. The single implementation behind BOTH channels: the enumeration read and <see cref="ReadPayloadProbeFailuresAsync"/>.
    /// </summary>
    internal static async Task<IReadOnlyList<EnumerationProbeFailure>> ReadProbeFailuresAsync(
        DbDataReader reader,
        CancellationToken cancellationToken)
    {
        if (!await reader.NextResultAsync(cancellationToken))
        {
            return Array.Empty<EnumerationProbeFailure>();
        }

        /* A second result set that is not (item_name, error_text) is a first-party SQL defect. Report it
           AS a probe failure instead of throwing: this contract exists so silent enumeration problems
           become visible, and killing the collection cycle to say so would trade one invisible defect for
           a loud unrelated one. */
        if (reader.FieldCount < 2)
        {
            return new[] { new EnumerationProbeFailure(ContractViolationItem, ContractViolationError) };
        }

        var failures = new List<EnumerationProbeFailure>();
        while (await reader.ReadAsync(cancellationToken))
        {
            /* GetValue().ToString() rather than GetString(): a second result set with the right column
               COUNT but a non-string column would throw InvalidCastException out of here and fail the
               whole collection cycle — the outcome the arity check above deliberately avoids. Read
               loosely and the malformed set still reports itself as a probe failure. */
            var item = reader.IsDBNull(0) ? UnnamedItem : reader.GetValue(0).ToString() ?? UnnamedItem;
            var error = reader.IsDBNull(1) ? NoErrorText : reader.GetValue(1).ToString() ?? NoErrorText;
            failures.Add(new EnumerationProbeFailure(item, error));
        }

        return failures;
    }

    /// <summary>
    /// Runs the per-item loop: refresh the watermark, read, surface the cap warning, then flush before the next item.
    /// </summary>
    /// <param name="items">The enumerated items (database names), already listed by the caller.</param>
    /// <param name="perItemWatermark">
    /// Refreshes <see cref="CollectorContext.Watermark"/> for this item. Null when there is no per-database watermark.
    /// </param>
    /// <param name="readItem">
    /// The SQL phase, returning a non-null batch. All its time, host-store work included, is billed to
    /// <see cref="EnumeratedRunResult.SqlMs"/> (#3192), so hosts subtract <see cref="CollectorContext"/> phase stamps.
    /// </param>
    /// <param name="writeBatch">
    /// Flushes one item's batch, skipped when empty. A failure propagates, and batches already flushed stay committed.
    /// </param>
    /// <param name="onItemComplete">Called after a successful read AND flush (#1565). The truncation warning context
    /// persists until the next item's read resets it.</param>
    /// <param name="onItemError">Per-item skip log, invoked when one item fails (offline DB, timeout, permissions).</param>
    /// <param name="perItemBudget">
    /// Wall-clock ceiling for one item's watermark plus read (#2150), from <c>ICollectorDefinition.PerItemWallClockBudget</c>.
    /// Expiry skips that item. The write is outside it, so a flush is never left partially written.
    /// </param>
    /// <param name="passBudget">
    /// Whole-pass ceiling (#6875), from <c>ICollectorDefinition.PassWallClockBudget</c>. Null is unbounded. Once spent,
    /// no item starts and <see cref="EnumeratedRunResult.StoppedAfter"/> names the last one.
    /// </param>
    public static async Task<EnumeratedRunResult> RunAsync<TRow>(
        IReadOnlyList<string> items,
        Func<string, CancellationToken, Task>? perItemWatermark,
        Func<string, CancellationToken, Task<List<TRow>>> readItem,
        Func<List<TRow>, CancellationToken, Task> writeBatch,
        Action<string, int, long, long> onItemComplete,
        Action<string, Exception> onItemError,
        CancellationToken cancellationToken,
        TimeSpan? perItemBudget = null,
        PassBudget? passBudget = null)
    {
        var totalRows = 0;
        string? stoppedAfter = null;
        string? lastStarted = null;
        long sqlMs = 0;
        long storageMs = 0;

        /* #3754: the per-item failure account, kept beside the per-item catch that produces it. Before
           this the two catch arms below handed the exception to onItemError and forgot it, so a run in
           which EVERY item faulted returned Rows = 0 and nothing else, and both hosts wrote SUCCESS. The
           Azure per-database loop in each host already counts attempted/failed/firstFailure for its own
           fan-out (#2623); this is the enumerated fan-out's copy of the same three facts, returned on the
           result so the hosts compose the note and rethrow from shared numbers instead of each re-deriving
           them inside a closure. */
        var attempted = 0;
        var failed = 0;
        var failedItems = new List<string>();
        Exception? firstError = null;

        foreach (var item in items)
        {
            cancellationToken.ThrowIfCancellationRequested();

            /* #6875: the pass budget, checked before an item STARTS and never inside one. The first item always
               runs (attempted is still 0), so a budget shorter than one database's read still moves the rotation
               on. Items from here on are not read and write nothing, so a collector that stores a per-database
               marker stores none for them. */
            if (attempted > 0 && passBudget is { Spent: true })
            {
                stoppedAfter = lastStarted;
                break;
            }

            lastStarted = item;
            attempted++;

            List<TRow>? batch = null;
            long itemSqlMs = 0;
            var sqlSlice = Stopwatch.StartNew();

            /* #2150: the item's wall-clock budget. Null for every collector that declares none, in which
               case itemToken IS cancellationToken and this loop is what it always was. */
            using var itemBudget = StartItemBudget(perItemBudget, cancellationToken);
            var itemToken = itemBudget?.Token ?? cancellationToken;
            try
            {
                /* Per-database watermark refresh (query_store): its cutoff — including the catch-up
                   clamp — is computed HERE, inside the loop, so each database's commit advances only its
                   own watermark and an abort loses no other database's intervals. Inside the budget on
                   purpose: it is a store read, and a store that has stopped answering is exactly the kind
                   of stall the budget exists to bound. */
                if (perItemWatermark is not null)
                {
                    await perItemWatermark(item, itemToken);
                }

                batch = await readItem(item, itemToken);
            }
            catch (OutOfMemoryException)
            {
                /* OOM is filtered OUT of the per-item skip below and rethrown: it is fatal to this run,
                   not a routine one-database skip. There is no cross-item accumulator to clear — the
                   per-item batch is a local that unwinds with this frame — so filter+rethrow is the whole
                   handler; the host classifies the run ERROR. */
                throw;
            }
            catch (Exception ex) when (ItemBudgetExpired(itemBudget, cancellationToken))
            {
                /* #2150: THIS item ran out of wall clock. Reported as a per-item failure so the sweep
                   continues, which is the entire point — one database must not be able to starve the rest.
                   Ahead of the generic catch because a cancelled command does not reliably arrive as an
                   OperationCanceledException, so the generic filter cannot be trusted to claim it; and the
                   token check is what keeps a real shutdown out of this arm. `ex` is deliberately dropped
                   in favour of the budget message: whatever the provider raised on cancellation is an
                   artifact of HOW it was cancelled, not why. */
                _ = ex;
                var budgetFailure = ItemBudgetException(perItemBudget!.Value);
                /* #3754: counted as a failed item like the generic arm below, with the BUDGET exception as
                   the recorded error for the same reason it is the logged one — it says why, where the
                   provider's cancellation artifact says only how. Named before the hook so the account
                   cannot depend on what the host's closure does with the exception. */
                failed++;
                failedItems.Add(item);
                firstError ??= budgetFailure;
                onItemError(item, budgetFailure);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && cancellationToken.IsCancellationRequested)
            {
                /* The host is stopping, and the read's cancellation arrived as the PROVIDER's exception rather
                   than an OperationCanceledException (SqlClient reports a cancelled command as a SqlException).
                   The token says what happened; the type does not. Surfaced as the cancellation it is, so the
                   host's cancellation arm claims the run: the skip arm below would count a stop as a failed
                   database and, on the last item, as an ERROR run. The provider's exception rides along as the
                   cause. */
                throw new OperationCanceledException(ex.Message, ex, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* One item failing is routine (an offline/mid-restore database, a permissions oddity, a
                   timeout) — skip it and keep collecting the rest, matching the original per-item loop.
                   OCE and OOM deliberately propagate (they are not per-item faults).

                   #3754: and COUNTED. Skipping the item is still right; skipping it with no trace on the
                   run is what let an every-item failure record SUCCESS. The exception is kept whole (not
                   its message) so the host's all-failed rethrow surfaces the original type for
                   classification. */
                failed++;
                failedItems.Add(item);
                firstError ??= ex;
                onItemError(item, ex);
            }
            finally
            {
                itemSqlMs = sqlSlice.ElapsedMilliseconds;
                sqlMs += itemSqlMs;
            }

            /* A null batch means the read faulted and was skipped above; a successful read is a non-null
               (possibly empty) list. */
            if (batch is null)
            {
                continue;
            }

            /* Empty batch: no COPY/appender opened (rows_collected = Σ non-empty batch counts). */
            long itemStorageMs = 0;
            if (batch.Count > 0)
            {
                var storageSlice = Stopwatch.StartNew();
                await writeBatch(batch, cancellationToken);
                itemStorageMs = storageSlice.ElapsedMilliseconds;
                storageMs += itemStorageMs;
                totalRows += batch.Count;
            }

            /* Completion hook AFTER the flush so it carries both per-item slices (#1565). The context
               truncation signal is still this item's — the next read resets it. */
            onItemComplete(item, batch.Count, itemSqlMs, itemStorageMs);
        }

        return new EnumeratedRunResult(totalRows, sqlMs, storageMs, attempted, failed, failedItems, firstError, stoppedAfter, items.Count);
    }

    /// <summary>
    /// Starts one item's budget (#2150), or null when none is declared. Linked to the outer token so host shutdown
    /// still cancels. Callers pass its token to the work and dispose it.
    /// </summary>
    public static CancellationTokenSource? StartItemBudget(TimeSpan? budget, CancellationToken outer)
    {
        if (budget is not TimeSpan span || span <= TimeSpan.Zero)
        {
            return null;
        }

        var source = CancellationTokenSource.CreateLinkedTokenSource(outer);
        source.CancelAfter(span);
        return source;
    }

    /// <summary>
    /// True when this item's budget fired rather than a host shutdown, which wins if both are cancelled.
    /// Classifies on tokens: cancelling a SqlClient command often surfaces as a provider exception, not
    /// <see cref="OperationCanceledException"/>.
    /// </summary>
    public static bool ItemBudgetExpired(CancellationTokenSource? itemBudget, CancellationToken outer) =>
        itemBudget is not null
        && itemBudget.IsCancellationRequested
        && !outer.IsCancellationRequested;

    /// <summary>The exception handed to the per-item error hook for an abandoned item, so both loops report
    /// it identically. A <see cref="TimeoutException"/> because that is what it is — and because the hosts'
    /// hooks log <c>ex.Message</c>, which carries the whole explanation.</summary>
    public static TimeoutException ItemBudgetException(TimeSpan budget) =>
        new(string.Format(CultureInfo.InvariantCulture, s_wallClockBudget, DescribeBudget(budget)));

    /// <summary>
    /// Renders a budget the way the operator set it, choosing the unit. Fixing minutes would report a sub-minute budget as
    /// "0.0-minute", which names no number, and small values are what a person types while diagnosing.
    /// </summary>
    public static string DescribeBudget(TimeSpan budget) =>
        budget < TimeSpan.FromMinutes(1)
            ? string.Format(CultureInfo.InvariantCulture, "{0:0.###}-second", budget.TotalSeconds)
            : string.Format(CultureInfo.InvariantCulture, "{0:0.#}-minute", budget.TotalMinutes);
}
