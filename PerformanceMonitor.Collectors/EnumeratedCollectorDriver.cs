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
/// Per-run outcome of the enumeration driver: rows written, the summed SQL/storage slice times, and (#3754) the per-item FAILURE
/// account the run's collection_log row is classified from.
///
/// <para><see cref="SqlMs"/> is the SLICE, not a target-side total (#3192): the sum of each item's stopwatch around
/// <c>perItemWatermark</c> plus <c>readItem</c>, both of which can touch the HOST STORE. See <c>RunAsync</c>'s <c>readItem</c>
/// parameter and the <see cref="CollectorContext"/> stamps that let a host attribute it.</para>
///
/// <para>The failure account rides the result (#3754) because the driver owns the per-item catch and no host code runs there. Hosts'
/// <c>onItemError</c> closures only logged, so a collector whose every item threw returned <see cref="Rows"/> = 0 and was recorded
/// as <c>SUCCESS</c> (<c>database_scoped_config</c> on Azure SQL DB read HEALTHY that way). The Azure per-database loop already had
/// the attempted/failed count, partial-failure note and all-failed rethrow (#2623). Keeping the account here means hosts cannot
/// forget to count or disagree on what "all failed" means. <c>onItemError</c> still fires per item for the host log line and
/// query_store's adaptive-shrink stamp.</para>
/// </summary>
/// <param name="Rows">Rows written across every item whose read AND flush succeeded.</param>
/// <param name="SqlMs">Summed per-item read slices, see the type remarks for what that includes.</param>
/// <param name="StorageMs">Summed per-item flush slices.</param>
/// <param name="Attempted">Items the loop reached. Equal to the item list's count unless cancellation
/// stopped the sweep, in which case the run is already propagating an exception and nothing reads this.</param>
/// <param name="Failed">Items whose read faulted and were skipped: the routine per-item catch AND the #2150
/// budget-expiry catch. OOM and cancellation propagate and are not counted: they end the run.</param>
/// <param name="FailedItems">Those items by name, in loop order, which <see cref="PartialFailureNote"/>
/// spells out (capped) so an operator can see WHICH database was lost.</param>
/// <param name="FirstError">The first failed item's exception, kept whole so the all-failed host rethrow
/// (<see cref="AllItemsFailed"/>) surfaces the original type and stack for classification (a SqlException
/// classifies PERMISSIONS on its number, a TimeoutException reads as a timeout). Null when nothing failed.</param>
/// <param name="StoppedAfter">The last item the loop started when the pass budget (<see cref="PassBudget"/>) ended it
/// before the list was done. Null when the loop covered every item. The host keeps it and hands it to the next
/// pass's <see cref="PassBudget.ResumeOrder"/>.</param>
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
    /// True when the loop reached at least one item and EVERY item it reached faulted, so the run stored nothing because it could read
    /// nothing, which must not land as <c>SUCCESS</c> (#3754). Each host rethrows <see cref="FirstError"/> on this so the run is
    /// classified from the real exception. The <c>FirstError is not null</c> clause keeps a host from rethrowing null.
    /// </summary>
    public bool AllItemsFailed => Attempted > 0 && Failed == Attempted && FirstError is not null;

    /// <summary>
    /// The #2623 partial-failure note for this run, <see cref="EnumeratedCollectorDriver.PartialDatabaseFailureNoteFormat"/> composed
    /// from this result's own counts. Null when nothing failed or when EVERYTHING did (the all-failed case rethrows and an ERROR row
    /// carries the message). Composed here so the enumerated fan-out and the Azure per-database fan-out word a loss alike.
    /// </summary>
    public string? PartialFailureNote =>
        EnumeratedCollectorDriver.BuildPartialFailureNote(
            Failed, Attempted, FailedItems ?? Array.Empty<string>(), FirstError?.Message);
}

/// <summary>
/// What a per-database fan-out cost, rolled up to what a blended <c>collection_log</c> row cannot say: how many items it covered,
/// which one was dearest, and what that one cost (#2472).
///
/// <para>The point is the DERIVED figures. <c>SlowestItemMs * ItemCount / duration_ms</c> is 1.0 for a perfectly even fan-out and
/// rises with concentration, which <c>max_duration_ms</c> and <c>p95_duration_ms</c> cannot show because they aggregate over RUNS.
/// The read side derives <c>SlowestItemMs / duration_ms</c>, the slowest item's share of the pass, and THAT carries the
/// width-versus-concentration verdict (#3502): the ratio's ceiling is <c>ItemCount</c>, so on a wide fan-out it reads high with no
/// concentration behind it, and it stays published as the evenness reading only.</para>
///
/// <para>A rollup and not a distribution: the full per-item series would need its own retained hypertable, while this rides three
/// nullable columns on a row that is written anyway (#2468).</para>
/// </summary>
/// <param name="ItemCount">Items whose cost was counted: every item that completed a read, empty batch or not,
/// because their SQL slices are in the blended total too and the ratio has to be against the same denominator.</param>
/// <param name="SlowestItem">The dearest item's name (a database, for every fan-out that exists today).</param>
/// <param name="SlowestItemMs">That item's SQL plus storage milliseconds.</param>
public readonly record struct FanoutCost(int ItemCount, string SlowestItem, int SlowestItemMs);

/// <summary>
/// Accumulates a fan-out's per-item costs into one <see cref="FanoutCost"/>. Shared by both SKUs and both fan-out shapes (the
/// enumeration driver's <c>onItemComplete</c> hook and the Azure per-database connection loop) so they agree on what a slow
/// database is.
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
/// One item the enumeration query could not PROBE (#1837): the per-item eligibility check failed (a database mid-restore, a login
/// that cannot enter it, a cross-database reference the target rejected). Distinct from a per-item COLLECTION failure, which
/// <c>onItemError</c> reports: this one happens before the item reaches the driver.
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
/// What the shared PAYLOAD-path probe-failure read produced (#1851): the items the collector's own internal enumeration could not
/// probe, and the collection-log note (null on the ordinary path). The payload twin of <see cref="EnumerationOutcome"/>, minus the
/// item list, since the result set the host consumed IS the payload.
/// </summary>
public sealed record ProbeFailureOutcome(
    IReadOnlyList<EnumerationProbeFailure> ProbeFailures,
    string? Note);

/// <summary>
/// Accumulates payload probe failures across the databases of ONE per-database cycle (#1875) into one note on one collection_log
/// row and one capped burst of app-log lines.
///
/// <para>The plain path reads a collector's trailing failure set once. The per-database path reads it once per monitored database,
/// so single-shot note assignments would keep only the LAST database's, and the host's capped logger would give a 200-database
/// Azure server 200 bursts instead of one. Accumulating here, beside the read, avoids re-deriving it in each runner's loop body.</para>
///
/// <para><see cref="Add"/> takes the whole <see cref="ProbeFailureOutcome"/> so that discarding the per-read
/// <see cref="ProbeFailureOutcome.Note"/> (wrong on this path) is one documented step.</para>
/// </summary>
public sealed class CycleProbeFailures
{
    private readonly List<EnumerationProbeFailure> _failures = new();
    private readonly bool _awsRds;

    /// <param name="awsRds">True for an Amazon RDS target, so a no-access sentence names the CREATE USER that fixes it (#6889).</param>
    public CycleProbeFailures(bool awsRds = false)
    {
        _awsRds = awsRds;
    }

    /// <summary>Every failure this cycle's databases reported, in the order they were read.</summary>
    public IReadOnlyList<EnumerationProbeFailure> Failures => _failures;

    /// <summary>
    /// The ONE note for the whole cycle, composed through <see cref="EnumeratedCollectorDriver.BuildNote"/> like the other channels.
    /// Null when nothing failed.
    /// </summary>
    public string? Note => EnumeratedCollectorDriver.BuildNote(enumerationWasEmpty: false, _failures, _awsRds);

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
/// The shared control-flow driver for the enumeration collectors' per-item loop (#1556). Both hosts (Lite to DuckDB, Darling to
/// Postgres) accumulated EVERY database's rows into one list before a single write, which let one 24-server query_store cycle
/// balloon to 13GB. The driver FLUSHES each item's batch before reading the next, so peak memory is one database's rows.
///
/// <para>The driver owns only the control flow: iteration, cancellation, the per-item catch SHAPE and failure ACCOUNT (#3754, see
/// <see cref="EnumeratedRunResult"/>), the per-item flush, and the interleaved SQL/storage timing. The caller's delegates own
/// everything app-specific: the SQL connection and per-item query (readItem), the storage engine (writeBatch), the host store's
/// per-database watermark read and catch-up clamp (perItemWatermark), and the log text (onItemComplete / onItemError).</para>
/// </summary>
public static class EnumeratedCollectorDriver
{
    /// <summary>
    /// What both hosts put on the collection_log row when an enumerated collector's enumeration query returned NO items, so the driver
    /// never runs. That cycle records SUCCESS with 0 rows, which looks like a healthy collector whose databases were quiet. The status
    /// stays SUCCESS (not a failure, and #1837's health-banding is the larger fix) and this fixed, greppable message says WHY the row
    /// is empty. Shared so the two runners use the same wording.
    /// </summary>
    public const string EmptyEnumerationMessage = "enumeration yielded 0 items - nothing to collect this cycle";

    /// <summary>
    /// The collection-log note for an enumeration that reported PROBE failures (#1837), <c>{0}</c> = how many items failed, as "1 item"
    /// or "3 items". A count and a pointer, because the note column is a one-line summary and one server can fail to probe hundreds of
    /// databases. The per-item text goes to the app log (capped at <see cref="MaxLoggedProbeFailures"/> lines).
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
    /// The item name reported when the probe-failure result set itself could not be read as (item_name, error_text): the wrong SHAPE
    /// (see <see cref="ReadEnumerationAsync"/>) or a reader that faulted advancing to it (see <see cref="ReadPayloadProbeFailuresAsync"/>).
    /// Not a database name, so it cannot collide with one.
    /// </summary>
    public const string ContractViolationItem = "(enumeration)";

    /// <summary>
    /// What a probe-failure result set with the wrong shape reports. It becomes a probe failure rather than a throw, so a bad
    /// enumeration surfaces as a Collection Health note plus an app-log line instead of failing an otherwise working cycle.
    ///
    /// <para>Names the set by its ROLE, because it is an enumeration's SECOND result set (#1837) and a payload collector's TRAILING
    /// one (#1851).</para>
    /// </summary>
    public const string ContractViolationError =
        "the probe-failure result set must be (item_name, error_text); probe failures were not read";

    /// <summary>
    /// What an UNREADABLE trailing probe-failure set reports on the payload path (#1851), <c>{0}</c> = the reader's own message.
    /// Reached when advancing past the payload throws, as when a batch raised an error after emitting its rows. Reported AS a probe
    /// failure because the payload rows already read are good, and failing the cycle to announce a diagnostics fault would be worse.
    /// </summary>
    public const string UnreadableFailureSetErrorFormat =
        "the trailing probe-failure result set could not be read - {0}";

    /// <summary>Stand-in for a probe failure whose error column came back NULL — the failure still counts.</summary>
    public const string NoErrorText = "(no error text)";

    /// <summary>
    /// Stand-in for a GENUINE probe failure whose item-name column came back NULL. Distinct from <see cref="ContractViolationItem"/>,
    /// so a real failure the enumeration failed to name does not look like a malformed-result-set diagnostic. No shipped enumeration
    /// produces it (query_store takes the name from sys.databases).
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
    /// The collection_log status for a cycle the #2673 whole-server wall-clock budget abandoned, shared so both hosts write the same value.
    ///
    /// <para>Its own status, because every alternative says something false. <c>SUCCESS</c> would count the run, which shipped nothing and
    /// advanced no watermark, as the newest success in <c>ReadCollectionSignalsAsync</c>'s <c>status IN ('SUCCESS', 'SKIPPED')</c>, so a
    /// collector abandoning every cycle would read as perpetually fresh. <c>ERROR</c> would page on a guard doing its job.
    /// <c>YIELDED</c> is the 1s LOCK_TIMEOUT guard and reads as lock contention on the TARGET. <c>SKIPPED</c> is a healthy no-op, while
    /// this is work attempted that shipped nothing.</para>
    ///
    /// <para>Safe to add because every read buckets by explicit list (<c>IN ('ERROR', 'PERMISSIONS')</c>, <c>= 'YIELDED'</c>,
    /// <c>IN ('SUCCESS', 'SKIPPED')</c>), never by complement, and <c>collection_log.status</c> has no CHECK constraint. The self-alert's
    /// consecutive-failure fast path is server-scoped across every collector, so one abandoning collector cannot empty its success
    /// window.</para>
    ///
    /// <para>FROZEN INTO A MATERIALIZED AGGREGATE (#3893): this status word (through <see cref="AbandonedRunPredicateSql"/>) is baked into
    /// <c>collect.collection_health_hourly</c> (<c>TimescaleSupport.CreateCollectionHealthHourlySql</c>). Changing it requires dropping and
    /// rebuilding the aggregate, because <c>CREATE ... IF NOT EXISTS</c> keeps the OLD meaning in already-materialized buckets (#3698).
    /// <c>FleetCollectionHealthRawReadLiveTests</c> proves the composed read equals the raw read
    /// (<c>DarlingFleetReader.FleetCollectionHealthSql</c>), not the buckets on disk.</para>
    /// </summary>
    public const string AbandonedStatus = "ABANDONED";

    /// <summary>
    /// What a whole-cycle #2673 abandonment writes to <c>collection_log.error_message</c>, <c>{0}</c> = the budget in seconds. Shared
    /// like <see cref="WallClockBudgetErrorFormat"/> so the wording cannot drift between hosts.
    /// </summary>
    public const string WholeCycleBudgetNoteFormat =
        "wall-clock budget ({0}s) reached; cycle abandoned";

    /// <summary>
    /// <see cref="WholeCycleBudgetNoteFormat"/> as a SQL <c>LIKE</c> pattern, the budget replaced by <c>%</c> so ONE pattern matches
    /// every budget. Pinned equal to the format with <c>{0}</c> substituted, so re-wording the note cannot leave reads matching a
    /// sentence nothing writes.
    ///
    /// <para>The budget differs per collector (<c>procedure_stats</c>, <c>query_stats</c> and <c>plan_correction</c> use 120 s,
    /// <c>query_store</c> uses <c>QueryStoreCollector.PerDatabaseWallClockBudget</c>), so equality against one rendered sentence would
    /// miss the rest.</para>
    ///
    /// <para>FROZEN INTO A MATERIALIZED AGGREGATE (#3893): this pattern (through <see cref="AbandonedByNotePredicateSql"/>) is baked into
    /// <c>collect.collection_health_hourly</c> (<c>TimescaleSupport.CreateCollectionHealthHourlySql</c>). Changing it requires dropping
    /// and rebuilding the aggregate (#3698). <c>FleetCollectionHealthRawReadLiveTests</c> proves the composed read equals the raw read
    /// (<c>DarlingFleetReader.FleetCollectionHealthSql</c>), not the buckets on disk.</para>
    /// </summary>
    public const string WholeCycleBudgetNoteSqlPattern = "wall-clock budget (%s) reached; cycle abandoned";

    /// <summary>
    /// How a read recognises a whole-cycle #2673 abandonment from the ROW rather than from its status: nothing stored, and the
    /// abandonment's own note. Both hold for every abandonment ever written, which <see cref="AbandonedStatus"/> does not.
    ///
    /// <para><c>collection_log</c> is an append-only hypertable, so rows written before #2803 gave abandonment its own status carry
    /// <c>status = 'SUCCESS'</c> beside <c>rows_collected = 0</c> and this note (#2926). A count keyed on the status alone reads them as
    /// zero abandonments AND as successes, under-reporting in the direction that looks healthy.</para>
    ///
    /// <para><c>COALESCE</c> rather than a bare <c>LIKE</c>: <c>NULL LIKE</c> is NULL, and under a <c>NOT</c> a NULL would drop an
    /// ordinary empty run out of the success count.</para>
    ///
    /// <para>FROZEN INTO A MATERIALIZED AGGREGATE (#3893): this predicate (success_count, abandoned_count and
    /// last_zero_row_streak_break_time) is baked into <c>collect.collection_health_hourly</c>
    /// (<c>TimescaleSupport.CreateCollectionHealthHourlySql</c>). Changing it requires dropping and rebuilding the aggregate (#3698).
    /// <c>FleetCollectionHealthRawReadLiveTests</c> proves the composed read equals the raw read
    /// (<c>DarlingFleetReader.FleetCollectionHealthSql</c>), not the buckets on disk.</para>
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
    /// The era-invariant abandonment key the five Collection-Health reads count on (#2926): this status, or
    /// <see cref="AbandonedByNotePredicateSql"/> for the rows that predate it.
    ///
    /// <para>SQL text, because the five reads are <c>const</c> strings in three projects against two engines. Each interpolates this
    /// constant as a constant interpolated string, so a drifted copy is a build error. The pins carry what no compiler can state: every
    /// banding read selects the count, and none hand-rolls a status-only bucket beside the shared one.</para>
    ///
    /// <para>FROZEN INTO A MATERIALIZED AGGREGATE (#3893): this predicate (abandoned_count) is baked into
    /// <c>collect.collection_health_hourly</c> (<c>TimescaleSupport.CreateCollectionHealthHourlySql</c>). Changing it requires dropping
    /// and rebuilding the aggregate (#3698). <c>FleetCollectionHealthRawReadLiveTests</c> proves the composed read equals the raw read
    /// (<c>DarlingFleetReader.FleetCollectionHealthSql</c>), not the buckets on disk.</para>
    /// </summary>
    public const string AbandonedRunPredicateSql =
        "(status = '" + AbandonedStatus + "' OR " + AbandonedByNotePredicateSql + ")";

    /// <summary>
    /// The statuses the freshness reads count as a collection having happened:
    /// <c>DarlingSelfAlertEvaluator.ReadCollectionSignalsAsync</c>'s <c>last_success</c> and <c>recent_success</c>, and the health
    /// reads' <c>last_success_time</c>. Named so that <see cref="AbandonedStatus"/> not being one of them is assertable.
    /// </summary>
    public static readonly IReadOnlyList<string> FreshnessSuccessStatuses = new[] { "SUCCESS", "SKIPPED" };

    /// <summary>
    /// Every value <c>collection_log.status</c> can carry, as the CLOSED SET a caller filtering the log may name (#3869). The writers
    /// are <see cref="ClassifyReturnedRun"/>, <see cref="AbandonedStatus"/>, Lite's <c>RemoteCollectorService</c>,
    /// <c>DarlingWorker.PostgresFaultOutcome</c> and its sibling catch arms, <see cref="CollectorRuntimePrecondition.ExtensionMissingStatus"/>,
    /// and the two fleet-maintenance passes (<c>DarlingRetention</c>, <c>OversizedPlanBacklogSweep</c>), whose partial-failure rollup writes
    /// <c>WARNING</c>. Those rows are reachable through the reserved <c>(fleet)</c> server name, so omitting it would refuse a value the
    /// log carries.
    ///
    /// <para>Ordered by what a triage caller reaches for: successes, then guards, then faults. A refusal prints this order and is read by
    /// someone hunting failures.</para>
    ///
    /// <para>Declared here, beside the statuses this type owns, because both SKUs' readers link this assembly and neither can hold a
    /// private copy.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> CollectionLogStatuses = new[]
    {
        "SUCCESS", "SKIPPED", "YIELDED", "ABANDONED", "ERROR",
        "PERMISSIONS", "EXTENSION_MISSING", "SESSION_MISSING", "WARNING"
    };

    /// <summary>
    /// How a run that RETURNED (rather than threw) becomes a collection_log status, shared by both hosts so a hardcoded <c>"SUCCESS"</c>
    /// cannot hide a whole-cycle abandonment.
    /// </summary>
    /// <param name="abandoned">
    /// <c>CollectorRunResult.Abandoned</c> / <c>RunTelemetry.Abandoned</c>, set only where the #2673 whole-server wall-clock budget gave
    /// up, having stored nothing and advanced no watermark.
    /// </param>
    public static string ClassifyReturnedRun(bool abandoned) =>
        abandoned ? AbandonedStatus : "SUCCESS";

    /// <summary>
    /// The collection-log note for a per-database cycle where SOME databases failed and the rest succeeded (#2623). <c>{0}</c> = how many
    /// failed, <c>{1}</c> = how many were attempted, <c>{2}</c> = up to <see cref="MaxNamedFailedDatabases"/> of their names, <c>{3}</c> =
    /// the first error's message.
    ///
    /// <para>Tolerating the failure is right, but a cycle that recorded only SUCCESS looks like a target with nothing to report when the
    /// failing database is the only one with data (#2622).</para>
    ///
    /// <para>Names, unlike <see cref="ProbeFailureNoteFormat"/>: a probe failure is usually one login problem repeated across databases,
    /// while this is usually a few specific databases and the name is the lead. Capped for the case where it is not.</para>
    ///
    /// <para>The text lives in <see cref="PartialDatabaseFailureNote.Format"/> (#4748), beside the reader the health band uses to find the
    /// counts again.</para>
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
    /// Reads an enumeration query's result: the item list, then the OPTIONAL SECOND RESULT SET of (item_name, error_text) rows describing
    /// items the enumeration could not probe (#1837).
    ///
    /// <para>Probe failures cannot ride the first result set, because it IS the item list both runners consume as database names. An
    /// enumeration with ONE result set has no probe failures, no note and nothing logged. Shared between the hosts so the item read, the
    /// failure read and the note wording cannot drift.</para>
    /// </summary>
    /// <param name="reader">An open reader positioned on the enumeration's first result set.</param>
    public static async Task<EnumerationOutcome> ReadEnumerationAsync(DbDataReader reader, CancellationToken cancellationToken, bool awsRds = false)
    {
        ArgumentNullException.ThrowIfNull(reader);

        var items = new List<string>();
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        var probeFailures = await ReadProbeFailuresAsync(reader, cancellationToken);
        return new EnumerationOutcome(items, probeFailures, BuildNote(items.Count == 0, probeFailures, awsRds));
    }

    /// <summary>
    /// The PAYLOAD path's half of the probe-failure contract (#1851). A collector whose one result set IS the payload (such as
    /// <c>database_size_stats</c>'s server-side cursor) may return an OPTIONAL result set of (item_name, error_text) AFTER its payload,
    /// which the host reads here through the same reader, composer, templates and log cap as the enumeration path (#1837).
    ///
    /// <para>Call this AFTER <see cref="ICollectorDefinition{TRow}.ReadAsync"/> has drained the payload and only when the definition
    /// declares <see cref="ICollectorDefinition{TRow}.EmitsProbeFailures"/>. A payload reader may hold result sets its own
    /// <c>ReadAsync</c> chose to consume or ignore (<c>tempdb_stats</c> reads two), and this read must never reinterpret one as failures.</para>
    ///
    /// <para>A declaring collector that returns NO trailing set reads as zero failures and no note. That lets one definition declare the
    /// contract for a shape only some targets produce: <c>database_size_stats</c> emits the set from its on-prem cursor and has no cursor
    /// on Azure SQL DB.</para>
    /// </summary>
    /// <param name="reader">The payload reader, already drained by the definition's own read.</param>
    public static async Task<ProbeFailureOutcome> ReadPayloadProbeFailuresAsync(
        DbDataReader reader,
        CancellationToken cancellationToken,
        bool awsRds = false)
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
        return new ProbeFailureOutcome(failures, BuildNote(enumerationWasEmpty: false, failures, awsRds));
    }

    /// <summary>
    /// Composes the collection-log note for one enumeration: the empty-enumeration breadcrumb, the probe-failure summary, both, or null
    /// for the ordinary path. The single place either note text is built, so the two hosts write the same string.
    /// </summary>
    public static string? BuildNote(bool enumerationWasEmpty, IReadOnlyList<EnumerationProbeFailure> probeFailures, bool awsRds = false)
    {
        ArgumentNullException.ThrowIfNull(probeFailures);

        /* #6889: the rows that say "the login has no user in this database" are not failures to probe; they get their
           own sentence, naming the databases, and the generic count covers only the rest. */
        var (noAccess, _) = NoDatabaseAccessNote.Partition(probeFailures);
        var generic = BuildNote(enumerationWasEmpty, probeFailures.Count - noAccess.Count);
        return MergeNotes(generic, NoDatabaseAccessNote.Sentence(noAccess, awsRds));
    }

    /// <summary>The count-only form of <see cref="BuildNote(bool, IReadOnlyList{EnumerationProbeFailure}, bool)"/>.</summary>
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
    /// Composes <see cref="PartialDatabaseFailureNoteFormat"/> for a per-database cycle that lost SOME databases but not all. Null when
    /// nothing failed, and null when EVERYTHING failed: that case rethrows the first failure so the run is classified as an error, and a
    /// note would compete with the error message.
    /// </summary>
    public static string? BuildPartialFailureNote(
        int failed, int attempted, IReadOnlyList<string> failedDatabases, string? firstError)
    {
        if (failed <= 0 || attempted <= 0 || failed >= attempted)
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
    /// Runs the per-item loop: for each item, (optionally) refresh its per-database watermark, read its rows, surface the
    /// cap/byte-budget WARNING, then flush that batch before moving on.
    /// </summary>
    /// <param name="items">The enumerated items (database names), already listed by the caller.</param>
    /// <param name="perItemWatermark">
    /// Refreshes <see cref="CollectorContext.Watermark"/> for this item before its query is built: the per-database watermark read
    /// plus its clamp. Null when the definition has no per-database watermark.
    /// </param>
    /// <param name="readItem">
    /// The SQL phase: builds the per-item query, runs it, and materializes the batch. Returns a non-null (possibly empty) list. Its wall
    /// time is summed into <see cref="EnumeratedRunResult.SqlMs"/>.
    ///
    /// <para>Whatever this closure does is billed to <see cref="EnumeratedRunResult.SqlMs"/>, including work against the HOST STORE
    /// (#3192). <c>query_store</c>'s closure calls the deferred plan-XML and statement-text fetches, each of which round-trips the
    /// store, so most of its <c>SqlMs</c> is store time. The same holds for <paramref name="perItemWatermark"/>.
    /// <see cref="CollectorContext"/> carries the phase stamps that let a host attribute it (<c>PerItemWatermarkMs</c>,
    /// <c>PerItemPlan/TextProbeMs</c>, <c>PerItemPlan/TextWriteMs</c> are the store terms), and a host that persists <c>SqlMs</c> as
    /// target-side without them publishes the wrong number.</para>
    /// </param>
    /// <param name="writeBatch">
    /// The storage phase: writes ONE item's batch to the host store. Skipped for an empty batch. Its wall time is summed into
    /// <see cref="EnumeratedRunResult.StorageMs"/>. A flush failure PROPAGATES, because storage failure is systemic, and batches already
    /// flushed stay committed.
    /// </param>
    /// <param name="onItemComplete">Per-item completion hook (item, batch count, SQL ms, storage ms), invoked after a successful read
    /// AND its flush (#1565: the hosts log a per-database line from this, and surface the row-cap / byte-budget warning, whose context
    /// truncation signal persists until the next item's read resets it).</param>
    /// <param name="onItemError">Per-item skip log, invoked when one item fails (offline DB, timeout, permissions).</param>
    /// <param name="perItemBudget">
    /// Wall-clock ceiling for one item's watermark refresh plus its read (#2150), from <c>ICollectorDefinition.PerItemWallClockBudget</c>.
    /// Null for a collector that declares none.
    ///
    /// <para>Several definitions declare a budget (<c>CollectorCatalog.HasWallClockBudget</c>), and some of them also enumerate (such as
    /// <c>plan_correction</c>), so this is stated relationally and not by name. Exceeding it abandons THAT item as a per-item failure and
    /// continues. The WRITE is outside the budget, because abandoning a flush underway would leave a partially-written batch.</para>
    /// </param>
    /// <param name="passBudget">
    /// The whole pass's ceiling (#6875), from <c>ICollectorDefinition.PassWallClockBudget</c>. Null leaves the loop unbounded. Once spent,
    /// no further item starts and <see cref="EnumeratedRunResult.StoppedAfter"/> names the last one started.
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
    /// Starts one item's wall-clock budget (#2150), or returns null when the definition declares none, so the unbounded path is
    /// unchanged. See <c>RunAsync</c>'s <c>perItemBudget</c> parameter.
    ///
    /// <para>A LINKED source, so host shutdown still cancels the item promptly. Callers must pass
    /// <see cref="CancellationTokenSource.Token"/> to the work and dispose the source when the item ends.</para>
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
    /// Did THIS item's budget fire, as opposed to the host shutting down?
    ///
    /// <para>A budget expiry is a per-item fault to report and skip, while shutdown must propagate and stop the sweep. Shutdown WINS
    /// the ambiguous case: if both are cancelled this returns false, because misreading a shutdown as a per-item skip would keep the
    /// loop collecting through it.</para>
    ///
    /// <para>Classifies on the TOKENS and not the exception type: cancelling a SqlClient command mid-execute does not reliably surface as
    /// <see cref="OperationCanceledException"/> and commonly arrives as a provider exception ("Operation cancelled by user"),
    /// depending on whether the cancellation landed during the open or the drain.</para>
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
