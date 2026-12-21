using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Context for an analysis run — what server, what time range.
/// </summary>
public class AnalysisContext
{
    public int ServerId { get; set; }

    /// <summary>
    /// The databases monitored as their own targets on this target's server. Set only for an Azure SQL Database
    /// <c>master</c> target (the list <c>AzureMasterScope</c> gives the alert sweep). The blocking and deadlock facts and
    /// the anomaly counts skip those databases' events, which come from their own targets. Null or empty changes nothing.
    /// </summary>
    public IReadOnlyList<string>? SeparatelyMonitoredDatabases { get; set; }

    /// <summary>
    /// The databases this node holds only as a SECONDARY copy in an Availability Group (#5558), resolved once per pass
    /// from the store's AG snapshots at or before <see cref="TimeRangeEnd"/>. Facts whose data replicates from the primary
    /// (<see cref="FactReplicaScope"/>) skip these databases, so the primary reports each finding once. Every unknown
    /// (collector off, stale rows, standalone, Azure SQL Database) leaves it null or empty, so the filter fails open.
    /// </summary>
    public IReadOnlySet<string>? SecondaryReplicaDatabases { get; set; }

    /// <summary>
    /// True for an on-demand read a person or an agent is waiting on (Lite's <c>get_analysis_facts</c> and
    /// <c>compare_analysis</c>, #9195). The plan regression check then answers from outcomes a background pass cached, and for
    /// a pair with no cached answer makes at most the live plan fetches <see cref="InteractiveFetches"/> allows the whole
    /// call (3 fetches, 3 s). A candidate beyond the allowance stays in the fact and is counted unverified. Fetched answers
    /// are cached. Default false, the background pass. Darling does not read it.
    /// </summary>
    public bool InteractiveRead { get; set; }

    /// <summary>
    /// #9994: true only on the context of the app's scheduled analysis pass. Lite's plan regression family builds the
    /// compare's buckets after such a pass has read its own window, and for no other context. Darling does not read it.
    /// </summary>
    public bool ScheduledPass { get; set; }

    /// <summary>
    /// #11734: true for a pass someone is waiting on (Lite's on-demand <c>analyze_server</c>): the config-change attribution
    /// compare reads its two windows at the same time, on a thread each, as <c>compare_analysis</c> does. Unlike
    /// <see cref="InteractiveRead"/> it leaves the plan checks on the pass's own fetch budget. Darling does not read it.
    /// </summary>
    public bool OverlapAttributionWindows { get; set; }

    /// <summary>
    /// The live plan fetches an interactive read may make, shared by every context of one call so that
    /// <c>compare_analysis</c>'s two windows together stay inside one allowance (#9195). Created on first use when the caller set none.
    /// </summary>
    public InteractivePlanFetchAllowance? InteractiveFetches { get; set; }
    public string ServerName { get; set; } = string.Empty;
    public DateTime TimeRangeStart { get; set; }
    public DateTime TimeRangeEnd { get; set; }

    /// <summary>
    /// The token the pass's store reads observe. Default <see cref="CancellationToken.None"/>: a caller that plumbs none
    /// (the fact-inspection paths) never classifies an abandon, because that requires this token to be SIGNALLED.
    /// Carried on the context because it already reaches every pipeline stage.
    /// <para>Since #2430 it is the pass's EFFECTIVE token, linked by the Darling worker from the stopping token and armed
    /// with the per-pass budget (#2299), so it fires on an ordinary timeout as well as at shutdown. That is why
    /// <see cref="ShutdownToken"/> exists: this token cannot say which of the two happened.</para>
    /// <para>#9879: a family read under the on-demand time budget sees a token that also ends at
    /// <see cref="FamilyDeadline"/> (<see cref="UseTokenForThisFlow"/>), for its own async flow only.</para>
    /// </summary>
    public CancellationToken CancellationToken
    {
        get => _flowToken.Value ?? _passToken;
        set => _passToken = value;
    }

    private CancellationToken _passToken;
    private readonly AsyncLocal<CancellationToken?> _flowToken = new();

    /// <summary>The pass's own token, whatever the current flow reads through (#9879).</summary>
    public CancellationToken PassToken => _passToken;

    /// <summary>
    /// Makes <see cref="CancellationToken"/> return <paramref name="token"/> on the current async flow, or the pass's
    /// token again when null (#9879). Set around one family read under <see cref="FamilyDeadline"/> so its statements stop
    /// at the deadline without a second token on every family signature.
    /// </summary>
    public void UseTokenForThisFlow(CancellationToken? token) => _flowToken.Value = token;

    /// <summary>
    /// When the time the pass gives its family reads is over (#9879). Default <see cref="CancellationToken.None"/>: no
    /// budget. An on-demand <c>analyze_server</c> pass arms it for <see cref="FamilyBudget"/>. A family read that has not
    /// finished when it fires is stopped and named in <see cref="FamiliesLeftOutForTime"/>. Other families and the anomaly
    /// detector do not observe it.
    /// </summary>
    public CancellationToken FamilyDeadline { get; set; }

    /// <summary>The length of the budget behind <see cref="FamilyDeadline"/>, for the reply's note (#9879). Null with no budget.</summary>
    public TimeSpan? FamilyBudget { get; set; }

    /// <summary>
    /// The families left out because <see cref="FamilyDeadline"/> fired before their read finished (#9879), in family
    /// order. Not a collection failure: the read was stopped on purpose, so it is never counted as unreadable.
    /// </summary>
    public List<string> FamiliesLeftOutForTime { get; } = [];

    /// <summary>
    /// #11356: when each family and anomaly detector of an on-demand pass started and how long it took, counted from the
    /// start of the call. Null for a pass that keeps none (the scheduled pass, a comparison).
    /// </summary>
    public ReadTimeline? ReadTimeline { get; set; }

    /// <summary>
    /// The facts each family that finished under <see cref="FamilyDeadline"/> added, by family name (#10096). Null keeps none.
    /// A comparison sets it on both windows, so a family one window left out for time can be removed from the other too.
    /// </summary>
    public Dictionary<string, List<Fact>>? FactsByFamilyUnderDeadline { get; set; }

    /// <summary>
    /// When the time the pass gives its anomaly detectors is over (#9879). Default <see cref="CancellationToken.None"/>: no
    /// budget. An on-demand <c>analyze_server</c> pass arms it for <see cref="DetectorBudget"/>. A detector that has not
    /// finished when it fires is stopped, adds no fact, and is named in <see cref="DetectorsLeftOutForTime"/>.
    /// </summary>
    public CancellationToken DetectorDeadline { get; set; }

    /// <summary>The length of the budget behind <see cref="DetectorDeadline"/>, for the reply's note (#9879). Null with no budget.</summary>
    public TimeSpan? DetectorBudget { get; set; }

    /// <summary>
    /// The anomaly detectors the pass left out because <see cref="DetectorDeadline"/> fired before they finished (#9879),
    /// in detector order. Not a failure: the detector was reading and was stopped on purpose.
    /// </summary>
    public List<string> DetectorsLeftOutForTime { get; } = [];

    /// <summary>
    /// When the pass stops drilling into its findings (#9879). Default <see cref="CancellationToken.None"/>: no budget.
    /// An on-demand <c>analyze_server</c> pass arms it for <see cref="DrillDownBudget"/>. A finding whose drill-down has
    /// not finished keeps no drill-down and is named in <see cref="DrillDownsLeftOutForTime"/>. The finding stays.
    /// </summary>
    public CancellationToken DrillDownDeadline { get; set; }

    /// <summary>The length of the budget behind <see cref="DrillDownDeadline"/>, for the reply's note (#9879). Null with no budget.</summary>
    public TimeSpan? DrillDownBudget { get; set; }

    /// <summary>
    /// The root fact key of each finding the pass left without a drill-down because <see cref="DrillDownDeadline"/> fired
    /// (#9879), once per finding, in finding order.
    /// </summary>
    public List<string> DrillDownsLeftOutForTime { get; } = [];

    /// <summary>
    /// When the time the pass gives the before and after compare of a configuration change is over (#9879). Default
    /// <see cref="CancellationToken.None"/>: no budget. An on-demand <c>analyze_server</c> pass arms it for
    /// <see cref="ConfigCompareBudget"/>. A compare not finished by then is stopped, the <c>CONFIG_CHANGED</c> finding
    /// keeps the change without a verdict, and it is named in <see cref="ComparesLeftOutForTime"/>.
    /// </summary>
    public CancellationToken ConfigCompareDeadline { get; set; }

    /// <summary>The length of the budget behind <see cref="ConfigCompareDeadline"/>, for the reply's note (#9879). Null with no budget.</summary>
    public TimeSpan? ConfigCompareBudget { get; set; }

    /// <summary>
    /// The root fact key of each finding whose before and after compare the pass left out because
    /// <see cref="ConfigCompareDeadline"/> fired before it finished (#9879).
    /// </summary>
    public List<string> ComparesLeftOutForTime { get; } = [];

    /// <summary>
    /// The last instant of the pass (#9879): when every read no stage owns stops. Default <see cref="CancellationToken.None"/>.
    /// An on-demand <c>analyze_server</c> pass sets it after every stage's instant. A read (opening reads, configuration
    /// snapshots, prior weeks' findings, mute rules) not finished by then is stopped and named in <see cref="ReadsLeftOutForTime"/>.
    /// </summary>
    public CancellationToken PassEndDeadline { get; set; }

    /// <summary>The length of the time behind <see cref="PassEndDeadline"/>, for the reply's note (#9879). Null with none.</summary>
    public TimeSpan? PassEndBudget { get; set; }

    /// <summary>
    /// The reads no stage owns that the pass left out because <see cref="PassEndDeadline"/> fired before they finished
    /// (#9879), by the names <see cref="StageTimeBudget"/> gives them, each once, in the order the pass runs them.
    /// </summary>
    public List<string> ReadsLeftOutForTime { get; } = [];

    /// <summary>
    /// Whether the pass left anything out because a time budget ended (#9879): a family, an anomaly detector, a
    /// configuration compare, a drill-down or a read no stage owns. Such a pass stores no findings
    /// (<see cref="StoresFindings"/>), because its batch would be the newest and the reads that serve it as the server's
    /// current state would show findings missing or without drill-down. Read it once the stages have run, since they fill
    /// the lists. Always false with no budget.
    /// </summary>
    public bool LeftOutForTime =>
        FamiliesLeftOutForTime.Count > 0 || DetectorsLeftOutForTime.Count > 0 || ComparesLeftOutForTime.Count > 0
        || DrillDownsLeftOutForTime.Count > 0 || ReadsLeftOutForTime.Count > 0;

    /// <summary>
    /// The host's stopping token, and ONLY that (#2430). Default <see cref="CancellationToken.None"/>: no shutdown to
    /// distinguish, correct for on-demand callers.
    /// Separate from <see cref="CancellationToken"/> because that armed token answers "are we stopping?" yes on every
    /// timeout, which would log an ordinary overrun as "abandoned at shutdown".
    /// </summary>
    public CancellationToken ShutdownToken { get; set; }

    /// <summary>
    /// The monitored SERVER's UTC offset (SYSDATETIME - SYSUTCDATETIME), captured once at analysis start.
    /// <see cref="TimeRangeStart"/> and <see cref="TimeRangeEnd"/> are server-local, matching the collectors' SYSDATETIME
    /// stamps, and this converts the window to UTC for persistence and display. <see cref="TimeSpan.Zero"/> when the clock
    /// probe was unavailable. Lite and Darling never set it, only the retired Dashboard does.
    /// </summary>
    public TimeSpan ServerUtcOffset { get; set; }

    /// <summary>
    /// The explicit UTC instant this pass's window was anchored at (#2506's <c>as_of</c>), or null when the window ends at
    /// "now". Null is the only shape the scheduled worker, the WPF viewers and the alerting path produce.
    /// <para>It is carried because <see cref="TimeRangeEnd"/> cannot answer the question: a scheduled pass's end is "now"
    /// and an anchored pass's end can be a second ago. <see cref="PersistFindings"/> needs the answer, and a comparison
    /// against the clock would make persistence depend on how long the pass took to start.</para>
    /// </summary>
    public DateTime? AsOfUtc { get; set; }

    /// <summary>
    /// #9957: true when the window's end is the clock at the read (no <c>as_of</c>). Lite's plan regression cost read ends
    /// such a window at the newest row the store holds, so reads between two collections share one scan. Darling ignores it.
    /// Separate from <see cref="AsOfUtc"/>, which also decides persistence and the anomaly baselines.
    /// </summary>
    public bool WindowEndsAtClock { get; set; }

    /// <summary>
    /// Whether this pass's findings are WRITTEN to the store. False for exactly one reason: the window was anchored at a
    /// past instant, which makes the pass exploratory.
    /// <para>A finding row's identity is its <c>analysis_time</c>, the moment the pass ran, not the window it looked at.
    /// The Recommendations tab reads <c>MAX(analysis_time)</c> as the server's CURRENT state, and the findings read
    /// collapses on <c>(story_path_hash, incident_id)</c> into occurrences, first_seen, last_seen and peak_severity. A
    /// backdated pass stamped now would replace the current state and inflate those stats. The persisted
    /// <c>time_range_start</c> and <c>time_range_end</c> do not help, since no consumer filters on them.</para>
    /// <para>It is derived, not a settable flag, so there is no way to express "anchored AND persist".</para>
    /// </summary>
    public bool PersistFindings => AsOfUtc is null;

    /// <summary>
    /// Whether this pass writes its findings and notifies listeners: a current pass (<see cref="PersistFindings"/>) that
    /// left nothing out for time (<see cref="LeftOutForTime"/>), so the stored latest batch is always a whole pass. Read it
    /// after the drill-down stage, the last one that can leave something out.
    /// </summary>
    public bool StoresFindings => PersistFindings && !LeftOutForTime;

    /// <summary>
    /// The NOMINAL length of the examined window in milliseconds, <see cref="TimeRangeEnd"/> minus
    /// <see cref="TimeRangeStart"/>, whether or not the collector was running for any of it.
    /// <para>#3538: not the denominator for a rate or fraction fact, because collector downtime would read as improvement
    /// (the numerator loses its rows and the denominator loses nothing). Rates divide by <see cref="ObservedDurationMs"/>.
    /// This is for what is about the window itself: the coverage fraction's denominator, the <c>period_duration_ms</c> and
    /// <c>period_hours</c> metadata, and caveat prose.</para>
    /// </summary>
    public double PeriodDurationMs => (TimeRangeEnd - TimeRangeStart).TotalMilliseconds;

    /// <summary>
    /// The shortest lookback a "latest value" read takes from <see cref="TimeRangeEnd"/> for each series' newest sample
    /// (#3896): the database files summed into <c>DATABASE_TOTAL_SIZE_MB</c> and counted by <c>FILE_AUTOGROWTH_PERCENT</c>,
    /// the volumes behind <c>DISK_SPACE</c>, the memory clerks, the plan-cache snapshot and the memory_stats row.
    /// <para>An upper bound only would scan the server's entire retained history and answer "latest EVER": a dropped
    /// database's files stayed in the size total until retention aged them out. With the bound a series with no sample in
    /// the lookback is gone or its collector is down, and the fact is better absent than stale (#3524 and #3551 report a
    /// dead collector).</para>
    /// <para>A day at least, longer only for a collector scheduled slower than twice a day (<see cref="LatestValueLookbackFor"/>).
    /// The on-load config snapshots (server_config, database_config, trace_flags, server_properties) are NOT bounded this
    /// way: they are written once per connect, so the newest capture can be weeks old on a healthy server.</para>
    /// </summary>
    public static readonly TimeSpan LatestValueLookback = TimeSpan.FromHours(24);

    /// <summary>
    /// The lookback for a latest-value read fed by a collector that runs every <paramref name="frequencyMinutes"/>: a day,
    /// or twice the interval if longer (#3896). Cadences are operator-editable and a collection advances by exactly the
    /// interval (#1553), so a flat day would drop a daily collector's fact on a pass between the day and the next sample,
    /// resolving then re-firing its findings. Null for an on-load collector (0), whose reads anchor on its newest capture.
    /// </summary>
    public static TimeSpan? LatestValueLookbackFor(int frequencyMinutes) =>
        frequencyMinutes <= 0
            ? null
            : TimeSpan.FromMinutes(Math.Max(LatestValueLookback.TotalMinutes, 2.0 * Math.Min(frequencyMinutes, MaxLookbackFrequencyMinutes)));

    /// <summary>The longest collector frequency the look-back honours, in minutes (one year): the same cap as
    /// <c>CollectorScheduleDefaults.MaxFrequencyMinutes</c>, which this project cannot reference. A stored frequency above it would
    /// push the look-back start before the earliest date a timestamp can hold (#6227).</summary>
    public const int MaxLookbackFrequencyMinutes = 525_600;

    /// <summary>
    /// Each latest-value read's lower bound for this pass, keyed by the feeding collector (#3896): <see cref="TimeRangeEnd"/>
    /// less <see cref="LatestValueLookbackFor"/>, or its newest capture when it runs on load. Stamped once per pass by the
    /// SKU's fact collector from each collector's EFFECTIVE schedule, and read by the drill-down that lists the same rows,
    /// so a fact and its drill-down agree on which rows are current. Null until stamped.
    /// </summary>
    public IReadOnlyDictionary<string, DateTime>? LatestValueStarts { get; set; }

    /// <summary>
    /// How often, in minutes, this server's blocking collectors (blocked-process-report read and DMV blocking snapshot)
    /// sample: the slower of the two EFFECTIVE schedules, stamped once per pass beside <see cref="LatestValueStarts"/>.
    /// The BLOCKING_CHAIN fact asks whether a chain's newest sample is within a couple of these of
    /// <see cref="TimeRangeEnd"/>. Null until stamped, then the shipped default cadence applies.
    /// </summary>
    public int? BlockingCollectionIntervalMinutes { get; set; }

    /// <summary>
    /// The lower bound a latest-value read over <paramref name="collectorName"/>'s table binds: the stamped
    /// <see cref="LatestValueStarts"/> entry, else <see cref="TimeRangeEnd"/> less <see cref="LatestValueLookback"/>.
    /// Anchored on the window's END, not "now", so a historical window reads the state as it stood then.
    /// </summary>
    public DateTime LatestValueStartFor(string collectorName) =>
        LatestValueStarts is not null && LatestValueStarts.TryGetValue(collectorName, out var start)
            ? start
            : TimeRangeEnd - LatestValueLookback;

    /// <summary>
    /// How much of the window the collector actually observed, stamped at the start of every pass from the wait-stats
    /// collection series (see <see cref="WindowCoverage"/>). Null until stamped. Every rate-fact site treats null as
    /// "nothing to divide by" and never falls back to the nominal window, because a silent fallback is the defect.
    /// </summary>
    public WindowCoverage? Coverage { get; set; }

    /// <summary>
    /// The first instant of the window that each family reading a raw table covers, keyed by family name
    /// (<see cref="RawDataClips.Families"/>), stamped by the family after it picks its route (#11406): the first raw row
    /// where it reads raw, or the earlier of its leading edge's first raw row and its rollup middle's start where it reads
    /// the rollup. A family with no stamp makes no claim. Raw tables are kept fewer days than the wait series
    /// <see cref="Coverage"/> reads, so <see cref="RawDataClips.For"/> uses this to say which families start after the
    /// window does. Families run side by side, so the writes are concurrent, and <see cref="RawDataClips.For"/> walks the
    /// fixed family list so the reply's order does not depend on who wrote first.
    /// </summary>
    public System.Collections.Concurrent.ConcurrentDictionary<string, DateTime> RawFirstRows { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// The denominator for every rate and fraction fact: wall-clock milliseconds inside the window over which collected
    /// deltas accrued (<see cref="WindowCoverage.ObservedMs"/>), or 0 when coverage is not stamped or the window was not
    /// observed. A site dividing by this checks for 0 first and emits NO fact, because a fabricated 0 rate reads as "idle".
    /// </summary>
    public double ObservedDurationMs => Coverage?.ObservedMs ?? 0;

    /// <summary>
    /// The fact families whose read FAILED this pass and contributed nothing (#3691), one entry per degrade site, recorded
    /// by <see cref="RecordCollectionFailure"/> beside the log line. Empty on a clean pass.
    /// <para>Every family read degrades to "no facts" on failure, so one unavailable table does not cost the server its
    /// other facts. Without this list a pass where every family failed looked like a quiet server and both
    /// <c>analyze_server</c> tools rendered the <c>empty</c> all-clear. The list lets the payload say which families were not read.</para>
    /// </summary>
    public List<CollectionFailure> CollectionFailures { get; } = [];

    /// <summary>
    /// How many fact families the collector RUNS in a pass, the <c>families_total</c> a caveat is stated against, stamped
    /// at the start of <c>CollectFactsAsync</c> from <see cref="CollectionCaveats.CountFamilies"/>. 0 until stamped,
    /// which the caveat prose treats as "unknown" rather than as a denominator.
    /// </summary>
    public int CollectionFamilyCount { get; set; }

    /// <summary>
    /// The queries the PLAN_REGRESSION fact reported this pass (#3902): one per (database, query_id) among its at most
    /// twenty offenders, stamped by the fact collector after the read. Null until then and when that read failed.
    /// <para>The regressed-queries drill-down lists the top five, the head of the fact's own ranking, so it computes
    /// rows for these queries only instead of deduplicating the whole Query Store slice again. It reads unrestricted
    /// when this is null or empty.</para>
    /// </summary>
    public IReadOnlyList<PlanRegressionOffender>? PlanRegressionOffenders { get; set; }

    /// <summary>
    /// Darling only (#8570): the plan XML the MISSING_INDEX / PLAN_WARNING fact read summarized this pass, as the store
    /// returned it (text, or gzip bytes decoded), before any statement is withheld. Null until the read finishes, when it
    /// failed, and on a drill-down run without a fact pass. Empty when the read found no plan.
    /// <para>The plan-advisory drill-down renders from these same plans without a second read of the window, and runs its
    /// own read when this is null.</para>
    /// </summary>
    public IReadOnlyList<string>? PlanAdvisoryPlanXmls { get; set; }

    /// <summary>
    /// Darling only (#8570): the fact sources the caller shows, set by <c>get_analysis_facts</c> when asked for one source.
    /// The SQL Server collector then reads only the families whose facts carry those sources or feed their scoring, and
    /// sets <see cref="FactSourcesNarrowed"/>. Null reads every family.
    /// </summary>
    public IReadOnlySet<string>? RequestedFactSources { get; set; }

    /// <summary>True when the collector skipped families for <see cref="RequestedFactSources"/> (#8570).</summary>
    public bool FactSourcesNarrowed { get; set; }

    /// <summary>
    /// The queries whose timeouts (Aborted runs) or errors (Exception runs) rose, as the PLAN_REGRESSION fact read them
    /// this pass (#6267). Null until the read and when it failed. A pass with failures and no cost offender has an empty
    /// <see cref="PlanRegressionOffenders"/>, which the cost drill-down reads as "every query", so it checks this list
    /// first and does not list cost rows the fact never reported.
    /// </summary>
    public IReadOnlyList<PlanRegressionFailureRule.Failure>? PlanRegressionFailures { get; set; }

    /// <summary>
    /// #9888: Lite's note that the plan regression cost read found no candidate and what its scan cost. The pass raises
    /// no fact then, so the reply has nothing else to carry the time. Null when the read priced a candidate, was answered
    /// from an earlier read, or did not run, and always null on Darling.
    /// </summary>
    public string? PlanRegressionCostNote { get; set; }

    /// <summary>
    /// Which source the PLAN_REGRESSION fact read this pass on Darling (#3953): true for the latest-snapshot interval
    /// table, false for the raw Query Store slice, null when the fact did not decide (it did not run, or Lite). The
    /// regressed-queries drill-down reads the SAME source, so a best plan the table holds and raw has purged does not
    /// vanish from the drill-down.
    /// </summary>
    public bool? PlanRegressionReadsIntervalTable { get; set; }

    /// <summary>
    /// The window start the PLAN_REGRESSION fact read from when it read per-day totals (#5448): the start of the day the
    /// exact 14-day edge falls in, since the daily read moves the edge in whole days. Null when the fact read the exact edge
    /// or did not run. The drill-down starts its window here when set, so its best plan is one the fact saw.
    /// </summary>
    public DateTime? PlanRegressionWindowStart { get; set; }

    /// <summary>
    /// Darling only (#5812): true when this pass may reuse the PLAN_REGRESSION candidate rows an earlier current pass on
    /// the same server read, while fresh (<c>PgFactCollector.PlanRegressionCandidateCache</c>). Set by the current-time
    /// on-demand callers (<c>analyze_server</c> and <c>get_analysis_facts</c> with no <c>as_of</c>). The scheduled pass
    /// sets <see cref="RefreshPlanRegressionCandidates"/> instead. False everywhere else, so a past <c>as_of</c> reads live.
    /// </summary>
    public bool ReusePlanRegressionCandidates { get; set; }

    /// <summary>
    /// Darling only (#5812): true for the scheduled pass with no <c>as_of</c>. It never reuses PLAN_REGRESSION candidates and
    /// always refills the cache, so on-demand calls within one analysis cadence reuse its read. False everywhere else.
    /// </summary>
    public bool RefreshPlanRegressionCandidates { get; set; }

    /// <summary>
    /// #5824: how long this pass's PLAN_REGRESSION read took, in milliseconds, whatever its outcome. Null when the read did
    /// not run on this pass (an engine whose collector has no such read, or a pass that ended before it).
    /// </summary>
    public long? PlanRegressionReadMs { get; set; }

    /// <summary>
    /// Records one failed read. <paramref name="family"/> is the family label the caveat counts by
    /// (<see cref="CollectionFailure.FamilyOf"/> from the collect method's name on the SQL Server collectors,
    /// <see cref="CollectionFailure.FamilyOfFile"/> from the partial file on the PostgreSQL-target one, whose families
    /// split reads across helper methods). <paramref name="read"/> is the reporting method's own name
    /// (<see cref="CallerMemberNameAttribute"/>), so the entry says WHICH read failed.
    /// <para>#4316: <paramref name="exception"/> and not a caller-built string, so <see cref="CollectionFailure.Message"/> is always
    /// <see cref="CollectionFailure.Describe"/>'s output. An exception's own message can name a role, a host or a relation,
    /// and this record is served to MCP clients.</para>
    /// </summary>
    public void RecordCollectionFailure(string family, string read, CollectionFailureOutcome outcome, Exception exception) =>
        (_failureBuffer.Value ?? CollectionFailures).Add(new CollectionFailure(family, read, outcome, CollectionFailure.Describe(exception, outcome)));

    /// <summary>
    /// #11347: records a read that answered, with a caveat on what it counted. <paramref name="message"/> is fixed text the
    /// caller owns, never an exception's. The family answered, so the entry has the <see cref="CollectionFailureOutcome.Caveat"/>
    /// outcome: renderers carry its message as is, and nothing that counts unread families counts it.
    /// </summary>
    public void RecordCollectionCaveat(string family, string read, string message) =>
        (_failureBuffer.Value ?? CollectionFailures).Add(new CollectionFailure(family, read, CollectionFailureOutcome.Caveat, message));

    /// <summary>
    /// How many family reads a collector may run at the same time on this pass (#9149). 1, the default, is serial: the
    /// scheduled worker keeps it because its sweeps already share the store's connection pool. An on-demand read
    /// (<c>analyze_server</c>, <c>get_analysis_facts</c>) sets it above 1 so a remote store answers in the longest chain of
    /// reads, not their sum. A collector clamps the figure to its own ceiling.
    /// </summary>
    public int FamilyParallelism { get; set; } = 1;

    /// <summary>
    /// How many of the anomaly detector's detectors a pass may run at once (#9879). 1, the default, is serial. An
    /// on-demand pass sets it above 1 so the detectors' store reads overlap. The detector caps it at its own ceiling.
    /// </summary>
    public int DetectorParallelism { get; set; } = 1;

    private readonly AsyncLocal<List<CollectionFailure>?> _failureBuffer = new();

    /// <summary>
    /// Starts collecting the failures the current async flow records into its own list instead of
    /// <see cref="CollectionFailures"/> (#9149). Concurrent families use it so the list reads in family order, not
    /// arrival order. The caller appends the returned list to <see cref="CollectionFailures"/> in the order it wants.
    /// </summary>
    public List<CollectionFailure> BufferCollectionFailuresForThisFlow()
    {
        var buffer = new List<CollectionFailure>();
        _failureBuffer.Value = buffer;
        return buffer;
    }

    /// <summary>Sends the current flow's failures to <see cref="CollectionFailures"/> again (#9879), for a caller that
    /// buffered one family on the pass's own flow and goes on to run the next on it.</summary>
    public void StopBufferingCollectionFailuresForThisFlow() => _failureBuffer.Value = null;

    /// <summary>
    /// The anomaly read a collector may start beside its family reads (#9879). Null, the default, runs the detector after
    /// collection ends. An on-demand <c>analyze_server</c> pass sets it so the detector's store reads overlap the family
    /// reads. A collector that never starts it leaves <see cref="AnomalyReadBesideFamilies.Run"/> null, and the pass then
    /// runs the detector after collection.
    /// </summary>
    public AnomalyReadBesideFamilies? AnomalyReadBesideFamilies { get; set; }

    /// <summary>
    /// Told the (query hash, database) of every BAD_ACTOR fact as soon as its collector has them (#11246), so an on-demand
    /// pass can start the drill-down's shared bad actor read beside the families still running. Null for every pass that does
    /// not start it: the scheduled pass, the Recommendations tab and Darling. The callee only starts work and does not throw.
    /// </summary>
    public Action<IReadOnlyList<(string Hash, string Database)>>? BadActorFactsFound { get; set; }
}

/// <summary>
/// The anomaly detector's read of one pass, for a collector to start beside its family reads (#9879). The detector reads
/// the server id, the window and the pass's token from the context and no family's facts, so it does not need the
/// families to finish first. The pass still places what it produced: the facts go after the family facts and the
/// failures after the family failures, where both land when the detector runs after collection.
/// </summary>
public sealed class AnomalyReadBesideFamilies(Func<AnalysisContext, Task<List<Fact>>> read)
{
    /// <summary>The detector's read.</summary>
    public Func<AnalysisContext, Task<List<Fact>>> Read { get; } = read ?? throw new ArgumentNullException(nameof(read));

    /// <summary>
    /// The read once a collector has started it, and null until then. A collector that starts it waits for it to settle
    /// before its own stage ends and does not rethrow its failure: the pass awaits this task where it runs the detector.
    /// </summary>
    public Task<List<Fact>>? Run { get; set; }

    /// <summary>
    /// The collection failures the read recorded, kept out of <see cref="AnalysisContext.CollectionFailures"/> while the
    /// families run. The pass appends them itself, after it has counted the families that were not read.
    /// </summary>
    public List<CollectionFailure> Failures { get; set; } = [];

    /// <summary>
    /// The gate the collector's family reads run under, for as long as the collector runs this read beside them, and
    /// null at every other time. The read holds one of its slots. A detector that runs more than one of its own reads at
    /// once takes each further slot from this gate, so the family reads and the detector's reads together never hold
    /// more slots than the gate has.
    /// </summary>
    public SemaphoreSlim? FamilyGate { get; set; }
}

/// <summary>
/// One statement the PLAN_REGRESSION fact reported (#3902) — see <see cref="AnalysisContext.PlanRegressionOffenders"/>. #10262: a
/// renumbered query_id can hold two statements, so the offender carries its statement's <see cref="QueryHash"/>. A NULL hash is a
/// statement the read could not tell apart, and it names every statement of the query.
/// </summary>
public readonly record struct PlanRegressionOffender(string DatabaseName, long QueryId, string? QueryHash = null)
{
    /// <summary>The key separator in <see cref="StatementFilter"/>'s keys: chr(1), which neither a database name nor a hash holds.</summary>
    private const char KeySeparator = '\u0001';

    /// <summary>
    /// #10262: the drill-down's statement filter, as two key lists. <c>Queries</c> holds <c>database chr(1) query_id</c> for each
    /// query every offender of which has a known hash, and <c>Statements</c> holds <c>database chr(1) query_id chr(1) query_hash</c>
    /// for those offenders. A drill-down row of such a query is kept only when its own statement is listed, so a statement the
    /// fact left out never reaches the drill-down or a force. That holds for its NULL-hash rows too: the fact named no NULL-hash
    /// statement of the query, so the input check never judged one with it. Every row of a query one of whose offenders has a
    /// NULL hash is kept as before: the check judged that query whole, and the statement cannot be told apart there.
    /// </summary>
    public static (string[] Queries, string[] Statements) StatementFilter(IEnumerable<PlanRegressionOffender> offenders)
    {
        var byQuery = offenders.GroupBy(o => (o.DatabaseName, o.QueryId)).Where(g => g.All(o => o.QueryHash is not null)).ToList();
        return (
            byQuery.Select(g => QueryKey(g.Key.DatabaseName, g.Key.QueryId)).ToArray(),
            byQuery.SelectMany(g => g.Select(o => QueryKey(o.DatabaseName, o.QueryId) + KeySeparator + o.QueryHash)).Distinct(StringComparer.Ordinal).ToArray());
    }

    private static string QueryKey(string database, long queryId) =>
        database + KeySeparator + queryId.ToString(System.Globalization.CultureInfo.InvariantCulture);
}

/// <summary>
/// How a family read failed (#3691) — the three-outcome degrade the collectors already classify for their log
/// level, plus the cancellation the Lite filter lets through, named so a payload reader can tell a growth
/// signal (<see cref="Timeout"/>) from a deploy-window skew (<see cref="MissingSchema"/>) from a fault
/// (<see cref="Error"/>) without reading the message text.
/// </summary>
public enum CollectionFailureOutcome
{
    /// <summary>The read outgrew its command deadline (57014 or a wrapped <see cref="TimeoutException"/>,
    /// classified structurally by <c>PgBaselineProvider.IsCommandTimeout</c>). A growth signal.</summary>
    Timeout,

    /// <summary>An <see cref="OperationCanceledException"/> that was NOT the pass's own abandonment (the
    /// abandon filter on every catch excludes that): a cancellation from somewhere else.</summary>
    Cancelled,

    /// <summary>The store does not have a table or column the read asked for (42P01 / 42703) — the
    /// pre-migration / rolling-deploy skew the collectors log at Debug. Still a family that was not read.</summary>
    MissingSchema,

    /// <summary>Anything else. A fault until someone says otherwise.</summary>
    Error,

    /// <summary>#11347: not a failure. The family answered, and the entry says what the answer counted
    /// (<see cref="AnalysisContext.RecordCollectionCaveat"/>). It is never an unread family: <see cref="CollectionCaveats.Describe"/>
    /// and <see cref="CollectionCaveats.ToPayload"/> keep it out of the unread count, and the unread-family writes skip it
    /// (<see cref="CollectionFailure.IsUnread"/>).</summary>
    Caveat
}

/// <summary>One failed read: which family, which read of it, how it failed, and <see cref="Describe"/>'s
/// non-message text for it — never the exception's own message (#4316).</summary>
public sealed record CollectionFailure(string Family, string Read, CollectionFailureOutcome Outcome, string Message)
{
    /// <summary>True for a read that did not complete (every outcome but <see cref="CollectionFailureOutcome.Caveat"/>, #11347).</summary>
    public bool IsUnread => Outcome != CollectionFailureOutcome.Caveat;

    /// <summary>#4316: the only text a collection-failure record carries: the exception's type, plus its SQLSTATE
    /// when it is a database error, and where the full error is. Never the message: a PostgreSQL or DuckDB message
    /// can name roles, hosts and relations, and this record is served to MCP clients.</summary>
    public static string Describe(Exception exception, CollectionFailureOutcome outcome)
    {
        var what = exception is DbException { SqlState: { Length: > 0 } sqlState }
            ? $"{exception.GetType().Name}, SQLSTATE {sqlState}"
            : exception.GetType().Name;

        /* #4316 round 1 (L1): the missing-schema arm logs at Debug (the expected pre-migration case), so at the
           default level the log holds nothing for it; say so rather than point at an empty log. */
        return outcome == CollectionFailureOutcome.MissingSchema
            ? $"{what}; a table or column the read needs is missing, logged only at Debug level"
            : $"{what}; the log has the full error";
    }

    /// <summary>
    /// The family label for a collector partial file: the dotted segment before <c>.cs</c>, lower-cased —
    /// <c>PgTargetFactCollector.Vacuum.cs</c> → <c>vacuum</c>, <c>PgTargetFactCollector.Write.cs</c> → <c>write</c>.
    /// For the collector whose families read through helper methods (the PostgreSQL target's vacuum family is
    /// three reads in three methods), the FILE is the family and the method is the read; the reporter takes the
    /// path from <see cref="CallerFilePathAttribute"/>, which is a compile-time
    /// constant on the call site in the partial file. Either directory separator is honoured, because the
    /// path is the build machine's.
    /// </summary>
    public static string FamilyOfFile(string callerFilePath)
    {
        var path = callerFilePath ?? string.Empty;
        var cut = Math.Max(path.LastIndexOf('/'), path.LastIndexOf('\\'));
        var file = cut >= 0 ? path[(cut + 1)..] : path;
        if (file.EndsWith(".cs", StringComparison.OrdinalIgnoreCase)) file = file[..^3];
        var dot = file.LastIndexOf('.');
        var segment = dot >= 0 ? file[(dot + 1)..] : file;
        return segment.Length == 0 ? "unknown" : segment.ToLowerInvariant();
    }

    /// <summary>
    /// The family label for a collect method name, derived rather than tabled: <c>CollectWriteFactsAsync</c>
    /// → <c>write</c>, <c>CollectPlanRegressionFactsAsync</c> → <c>plan_regression</c>,
    /// <c>CollectDatabaseSizeFactAsync</c> → <c>database_size</c>, <c>CollectObservedCoverageAsync</c> →
    /// <c>observed_coverage</c>. The prefix and the <c>Fact(s)Async</c> suffix are the collectors' naming
    /// convention (every family method in all three matches <c>Collect*Async(AnalysisContext, List&lt;Fact&gt;)</c>,
    /// which <see cref="CollectionCaveats.CountFamilies"/> also rests on); a name outside it is returned
    /// snake-cased whole rather than rejected, so a renamed method still reports under SOME name.
    /// </summary>
    public static string FamilyOf(string collectMethod)
    {
        var name = collectMethod ?? string.Empty;
        if (name.StartsWith("Collect", StringComparison.Ordinal)) name = name["Collect".Length..];
        foreach (var suffix in new[] { "FactsAsync", "FactAsync", "Async" })
        {
            if (name.EndsWith(suffix, StringComparison.Ordinal) && name.Length > suffix.Length)
            {
                name = name[..^suffix.Length];
                break;
            }
        }

        var sb = new StringBuilder(name.Length + 4);
        for (var i = 0; i < name.Length; i++)
        {
            var c = name[i];
            if (char.IsUpper(c) && i > 0 && !char.IsUpper(name[i - 1])) sb.Append('_');
            sb.Append(char.ToLowerInvariant(c));
        }
        return sb.Length == 0 ? "unknown" : sb.ToString();
    }

    /// <summary>The payload spelling of the outcome: <c>timeout</c>, <c>cancelled</c>, <c>missing_schema</c>, <c>error</c>.</summary>
    public static string Label(CollectionFailureOutcome outcome) => outcome switch
    {
        CollectionFailureOutcome.Timeout => "timeout",
        CollectionFailureOutcome.Cancelled => "cancelled",
        CollectionFailureOutcome.MissingSchema => "missing_schema",
        CollectionFailureOutcome.Caveat => "caveat",
        _ => "error"
    };
}

/// <summary>
/// What a facts read hands its caller about collection (#3691): the failures and the family total off the
/// context the read ran on, as ONE value so the read's tuple grows by one element rather than two (#5558 adds the
/// secondary-replica set the read filtered with, riding the same value for the same reason; the callers build the
/// <c>secondary_replica_note</c> from it with <c>AgReplicaScope.SkippedNote</c>, which this project cannot reference). Returned
/// rather than parked on a service property for the reason <c>CollectAndScoreFactsAsync</c>'s coverage is:
/// that path has no <c>IsAnalyzing</c> guard, two on-demand callers can overlap, and a shared property would
/// let one read the other's failures.
///
/// <para>#9888: <c>PlanRegressionCostNote</c> is Lite's note on a plan regression cost read that found no candidate (null on Darling and when owed nothing).</para>
///
/// <para>#8570: <c>SourcesNarrowed</c> is true when the collector read only the families the requested sources need
/// (<see cref="AnalysisContext.RequestedFactSources"/>), so the facts read are not the server's whole fact set.</para>
/// </summary>
public sealed record CollectionCaveatState(
    IReadOnlyList<CollectionFailure> Failures, int FamiliesTotal, IReadOnlySet<string>? SecondaryReplicaDatabases = null, bool SourcesNarrowed = false,
    string? PlanRegressionCostNote = null)
{
    /// <summary>The state the context carries after its collector ran (or threw before recording anything).</summary>
    public static CollectionCaveatState From(AnalysisContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return new(context.CollectionFailures, context.CollectionFamilyCount, context.SecondaryReplicaDatabases, context.FactSourcesNarrowed, context.PlanRegressionCostNote)
        {
            RawClips = RawDataClips.For(context),
            FamiliesLeftOutForTime = context.FamiliesLeftOutForTime,
            FamilyBudget = context.FamilyBudget,
            ReadTimeline = context.ReadTimeline,
            StageCuts = context.DetectorsLeftOutForTime.Count == 0
                ? StageTimeCuts.None
                : new StageTimeCuts(context.DetectorsLeftOutForTime, context.DetectorBudget, [], null) { Timeline = context.ReadTimeline }
        };
    }

    /// <summary>
    /// The families the read left out because its time budget ended before their read did (#10096), in family order.
    /// Empty for a read with no budget and for one whose family reads all finished.
    /// </summary>
    public IReadOnlyList<string> FamiliesLeftOutForTime { get; init; } = [];

    /// <summary>The budget the read gave its family reads (#10096), null when it had none.</summary>
    public TimeSpan? FamilyBudget { get; init; }

    /// <summary>#11356: the read's record of each family's start, so a <c>families_left_out</c> entry says whether it started. Null when none was kept.</summary>
    public ReadTimeline? ReadTimeline { get; init; }

    /// <summary>The anomaly detectors the read left out because their time budget ended (#10096). No cut for a read with
    /// no budget and for one whose detectors all finished.</summary>
    public StageTimeCuts StageCuts { get; init; } = StageTimeCuts.None;

    /// <summary>Whether the read left a family or an anomaly detector out for time (#10096).</summary>
    public bool LeftOutForTime => FamiliesLeftOutForTime.Count > 0 || StageCuts.Any;

    /// <summary>
    /// The sentences that name what the read left out for time, in the words <c>analyze_server</c> uses
    /// (<see cref="FamilyTimeBudget.Describe"/>, <see cref="StageTimeBudget.Describe"/>), or null when it left nothing out.
    /// </summary>
    public string? DescribeTimeBudget() =>
        CollectionCaveats.Compose(FamilyTimeBudget.Describe(FamiliesLeftOutForTime, FamilyBudget), StageTimeBudget.Describe(StageCuts));

    /// <summary>
    /// <see cref="Describe"/> followed by <see cref="DescribeTimeBudget"/> (#10096): the families that could not be read,
    /// then what the read left out for time. Null when neither has anything to say.
    /// </summary>
    public string? DescribeWithTimeBudget() => CollectionCaveats.Compose(CollectionCaveats.Compose(Describe(), RawDataClips.Describe(RawClips)), DescribeTimeBudget());

    /// <summary>
    /// Adds <c>families_left_out</c> and <c>detectors_left_out</c> only when owed (<see cref="FamilyTimeBudget.Attach"/>,
    /// <see cref="StageTimeBudget.Attach"/>). A read that left nothing out gets its payload back untouched.
    /// </summary>
    public object AttachTimeBudget(object payload, JsonSerializerOptions options) =>
        StageTimeBudget.Attach(FamilyTimeBudget.Attach(payload, FamiliesLeftOutForTime, FamilyBudget, options, ReadTimeline), StageCuts, options);

    /// <summary>True when at least one family failed — the only case in which anything is emitted.</summary>
    public bool Any => Failures.Count > 0;

    /// <summary>The caveat sentence, or null on a clean read (<see cref="CollectionCaveats.Describe"/>).</summary>
    public string? Describe() => CollectionCaveats.Describe(Failures, FamiliesTotal);

    /// <summary>Adds <c>collection_caveats</c> only when owed (<see cref="CollectionCaveats.Attach"/>).</summary>
    public object Attach(object payload, JsonSerializerOptions options)
    {
        var attached = CollectionCaveats.Attach(payload, Failures, FamiliesTotal, options);
        return RawDataClips.Attach(attached, RawClips, options);
    }

    /// <summary>The raw tables whose rows start after the window (#11406), named in the reply's raw_data_coverage block. Empty adds nothing.</summary>
    public IReadOnlyList<RawDataClip> RawClips { get; init; } = [];
}

/// <summary>
/// The <c>collection_caveats</c> block and its sentence (#3691), built once here so <c>analyze_server</c> and
/// <c>get_analysis_facts</c> say the same thing on both SKUs — the <see cref="WindowCoverage"/> pattern.
///
/// <para><b>Emitted only when a family failed.</b> The SQL Server exit checks pin a clean pass's payload
/// byte-for-byte, and the serializer the tools use writes nulls, so a <c>collection_caveats = null</c>
/// property would be a byte change on every clean pass for a caveat that was not owed. <see cref="Attach"/>
/// therefore returns the caller's payload object UNTOUCHED when there is nothing to say — the same object
/// through the same serializer call — and only a failing pass takes the path that adds the block.</para>
/// </summary>
public static class CollectionCaveats
{
    /// <summary>
    /// How many family reads a collector type runs: its non-public instance methods of the shape
    /// <c>Collect*Async(AnalysisContext, List&lt;Fact&gt;)</c>, which is every family method in all three
    /// collectors and nothing else (the public <c>CollectFactsAsync</c> entry point is excluded by
    /// visibility; a local function compiles to a mangled name that does not start with <c>Collect</c>).
    /// Derived from the type so a new family cannot leave the denominator stale.
    /// </summary>
    public static int CountFamilies(Type collectorType)
    {
        ArgumentNullException.ThrowIfNull(collectorType);
        return collectorType
            .GetMethods(BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Count(m =>
                m.Name.StartsWith("Collect", StringComparison.Ordinal)
                && m.Name.EndsWith("Async", StringComparison.Ordinal)
                && m.GetParameters() is { Length: 2 } p
                && p[0].ParameterType == typeof(AnalysisContext)
                && p[1].ParameterType == typeof(List<Fact>));
    }

    /// <summary>
    /// The caveat sentence, or null when no family failed. Names the count of DISTINCT families against the
    /// total, each family with its outcome(s), and says what the reader must not infer.
    /// </summary>
    public static string? Describe(IReadOnlyList<CollectionFailure> failures, int familiesTotal)
    {
        if (failures is null || failures.Count == 0) return null;

        /* #11347: a caveat is a family that answered, so its message goes after the unread sentence as it is, and it
           is not in the unread count. A pass with only caveats has no unread sentence. */
        var caveats = string.Join(" ", failures.Where(f => !f.IsUnread).Select(f => f.Message).Distinct(StringComparer.Ordinal));
        var byFamily = failures
            .Where(f => f.IsUnread)
            .GroupBy(f => f.Family, StringComparer.Ordinal)
            .Select(g => $"{g.Key} ({string.Join("/", g.Select(f => CollectionFailure.Label(f.Outcome)).Distinct())})")
            .ToList();
        if (byFamily.Count == 0) return caveats;

        var list = string.Join(", ", byFamily);
        var total = familiesTotal > 0 ? familiesTotal.ToString(System.Globalization.CultureInfo.InvariantCulture) : "an unknown number of";
        var unread = $"{byFamily.Count} of {total} fact families could not be read ({list}), the absence of findings is not evidence: nothing from those families was scored this pass, and a finding they would have rooted or corroborated is simply missing. The service log carries each failure; check get_collection_health for the store.";
        return caveats.Length == 0 ? unread : unread + " " + caveats;
    }

    /// <summary>The structured block: <c>families_failed</c> (DISTINCT families — a family whose two reads both
    /// failed is one family missing), <c>families_total</c>, <c>entries[{family, read, outcome, message}]</c>, one
    /// entry per failed read. Null when no family failed.</summary>
    public static object? ToPayload(IReadOnlyList<CollectionFailure> failures, int familiesTotal)
    {
        if (failures is null || failures.Count == 0) return null;
        return new
        {
            families_failed = failures.Where(f => f.IsUnread).Select(f => f.Family).Distinct(StringComparer.Ordinal).Count(),
            families_total = familiesTotal,
            entries = failures.Select(f => new
            {
                family = f.Family,
                read = f.Read,
                outcome = CollectionFailure.Label(f.Outcome),
                message = f.Message
            }).ToList()
        };
    }

    /// <summary>
    /// Adds <c>collection_caveats</c> to a payload object ONLY when a family failed. With no failures the
    /// very same <paramref name="payload"/> reference is returned, so the caller's serializer call is the
    /// one it always made and a clean pass's bytes cannot move. With failures the payload is serialized to
    /// a <see cref="JsonObject"/> with the caller's options, the block is appended as the LAST property,
    /// and the node is returned for the caller to serialize in place of the object.
    /// </summary>
    public static object Attach(object payload, IReadOnlyList<CollectionFailure> failures, int familiesTotal, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var block = ToPayload(failures, familiesTotal);
        if (block is null) return payload;

        var node = JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the payload did not serialize to a JSON object");
        node["collection_caveats"] = JsonSerializer.SerializeToNode(block, options);
        return node;
    }

    /// <summary>Joins an existing caveat (the coverage one, null at full coverage) with the collection one
    /// (null on a clean pass); null when both are, so a clean full-coverage pass keeps its null.</summary>
    public static string? Compose(string? existingCaveat, string? collectionCaveat) =>
        existingCaveat is null ? collectionCaveat
        : collectionCaveat is null ? existingCaveat
        : existingCaveat + " " + collectionCaveat;
}

/// <summary>
/// The share of an analysis window the collector was actually up for, measured from the collection
/// series itself (#3538 A2) — the stamp every rate and fraction fact divides by, and the evidence the
/// coverage caveat states.
///
/// <para><b>What it measures.</b> Every delta-family row (wait stats first among them) carries the
/// change since the PREVIOUS collection, so the row at time T accounts for the interval
/// (LAG(T), T]. The observed time in a window is therefore the sum of those intervals for the rows
/// inside it — the exact pattern the anomaly path already uses for its ms/sec rates ("interval via
/// LAG — never an assumed cadence", <c>PgAnomalyDetector.WaitRateWindowSql</c>), applied to the
/// denominator instead of to a per-sample rate. Three rules make the sum honest:</para>
/// <list type="bullet">
/// <item><description>An interval longer than the delta gap policy
/// (<c>CollectorDeltaCalculator.DefaultMaxGapSeconds</c>, an hour) counts as ZERO observed time, not as
/// an hour. The calculator DISCARDS a delta whose gap exceeds the policy — the row after a three-hour
/// outage is stored with delta 0 and no interval — so the numerator has already lost that stretch, and
/// a denominator that credited any of it would re-create the deflation in miniature.</description></item>
/// <item><description>The first in-window row's interval is clipped at the window start (its
/// predecessor is found by scanning one gap-policy back), so observed time never exceeds the nominal
/// window and the fraction needs no clamp. That row's delta straddles the boundary and is counted whole
/// by the numerator, as it always has been — a bias of at most one collection cadence per window, the
/// same one the nominal division carried, and not one this change is about.</description></item>
/// <item><description>A row with no predecessor inside the lookback — the first collection ever, or the
/// first after an outage longer than the policy — contributes nothing. Its delta was unknowable, and
/// so is the time it stands for.</description></item>
/// </list>
///
/// <para><b>Why wait_stats is the witness, on both SKUs.</b> It is the series the wait fractions
/// themselves are summed from, so numerator and denominator come from ONE set of rows and cannot
/// disagree about when the collector was up. It is also already the product's canary for "is this server
/// being collected": the analysis data-span gate (<c>TotalDataSpanSql</c>) and the anomaly baseline gate
/// (<c>HasBaselineDataSql</c>) both read it for exactly that reason. The blocking and deadlock rates
/// divide by the same observed time even though their rows come from event tables — those collectors
/// run in the same service on the same schedule, and when it was down neither table got rows either.
/// The collection log was the alternative witness; it was rejected because it records when a collector
/// RAN, not what interval its rows account for, and the gap policy is defined on the latter.</para>
///
/// <para><b>What it does not do.</b> It says nothing about the monitored server's own uptime — a
/// server that was down while the collector kept failing to reach it shows as unobserved here, which is
/// the right reading for a rate but not a claim about the server. And it does not correct the wait
/// numerator's other known scale-dependence: <c>delta_wait_time_ms</c> sums CONCURRENT waiting tasks,
/// so the same fraction of observed time means something different on 4 cores than on 64 (a 25%
/// CXPACKET fraction on a 64-core box is a handful of parallel queries; on a 4-core box it is most of
/// the machine). That is documented on the wait facts and left to the threshold work (#3538 A5).</para>
/// </summary>
public sealed class WindowCoverage
{
    /// <summary>
    /// Below this observed fraction the pass emits the <see cref="FactKey"/> context fact and every
    /// tool payload carries a caveat. Not fleet-measured — a judgment about materiality set by the
    /// #3538 engine review: at 70% the old nominal division was understating every rate by 1/0.7 ≈
    /// 1.43×, which is enough to move a fact across a severity band on the wait ladder (most
    /// concerning→critical pairs there are within a factor of two), while above it the understatement
    /// stays inside the ordinary sample-to-sample movement of a four-hour window. The rates themselves
    /// are corrected at EVERY coverage; this bar only decides when the correction is large enough that
    /// the reader must be told the window had a hole in it. Revise it against the fleet distribution of
    /// observed coverage once that has been measured.
    /// </summary>
    public const double PartialThreshold = 0.70;

    /// <summary>
    /// The context fact's source — its own, scored 0 by <c>FactScorer.ScoreAll</c>'s default arm
    /// (unknown sources score nothing), so it can never root a story or reach a notification. It exists
    /// to be READ: in <c>get_analysis_facts</c> next to the facts it qualifies, and in
    /// <c>compare_analysis</c> side by side across the two windows.
    /// </summary>
    public const string FactSource = "coverage";

    /// <summary>The context fact emitted when coverage is partial: Value = the observed fraction.</summary>
    public const string FactKey = "COLLECTION_GAP";

    /// <summary>Nominal window length in milliseconds (<see cref="AnalysisContext.PeriodDurationMs"/>).</summary>
    public double NominalMs { get; init; }

    /// <summary>Wall-clock milliseconds inside the window over which collected deltas accrued — the
    /// rate denominator. 0 when the window was not observed at all.</summary>
    public double ObservedMs { get; init; }

    /// <summary>Distinct collections whose rows landed inside the window (the orphan first row included).</summary>
    public int SampleCount { get; init; }

    /// <summary>When the first collection inside the window landed (UTC), or null when none did. With
    /// <see cref="LastSampleTime"/> it lets the empty-window message say when collection came back instead of
    /// guessing that it is still down (#6132).</summary>
    public DateTime? FirstSampleTime { get; init; }

    /// <summary>When the latest collection inside the window landed (UTC), or null when none did.</summary>
    public DateTime? LastSampleTime { get; init; }

    /// <summary>
    /// The longest single unobserved stretch inside the window, in milliseconds: the largest interval
    /// that exceeded the gap policy (clipped to the window), the lead-in before a first row that had no
    /// predecessor, or the tail after the last row — whichever is longest. Equals <see cref="NominalMs"/>
    /// when nothing was collected.
    /// </summary>
    public double LargestGapMs { get; init; }

    /// <summary>
    /// Observed share of the nominal window, 0..1. Clipping keeps <see cref="ObservedMs"/> at or under
    /// <see cref="NominalMs"/> by construction; the bound here is a guard against sub-millisecond
    /// rounding in the epoch arithmetic, not a correction of the measurement.
    /// </summary>
    public double Fraction => NominalMs > 0 ? Math.Clamp(ObservedMs / NominalMs, 0.0, 1.0) : 0.0;

    /// <summary>True when any observed time exists to divide by.</summary>
    public bool IsObserved => NominalMs > 0 && ObservedMs > 0;

    /// <summary>True when the window was observed, but less of it than <see cref="PartialThreshold"/>.</summary>
    public bool IsPartial => IsObserved && Fraction < PartialThreshold;

    /// <summary>The stamp for a window the collector never observed (no rows, a reversed or zero-length
    /// window, or only an orphan first row): nothing to divide by, and the whole window is the gap.</summary>
    public static WindowCoverage Unobserved(double nominalMs) => new()
    {
        NominalMs = Math.Max(0, nominalMs),
        ObservedMs = 0,
        SampleCount = 0,
        LargestGapMs = Math.Max(0, nominalMs)
    };

    /// <summary>
    /// The <see cref="FactKey"/> context fact: Value is the observed fraction; the metadata carries the
    /// numbers a reader needs to reason about the hole without re-deriving them. Built here so both
    /// SKUs emit exactly the same shape.
    /// </summary>
    public Fact ToGapFact(int serverId) => new()
    {
        Source = FactSource,
        Key = FactKey,
        Value = Fraction,
        ServerId = serverId,
        Metadata = new Dictionary<string, double>
        {
            ["covered_fraction"] = Fraction,
            ["observed_ms"] = ObservedMs,
            ["nominal_ms"] = NominalMs,
            ["unobserved_ms"] = Math.Max(0, NominalMs - ObservedMs),
            ["largest_gap_ms"] = LargestGapMs,
            ["sample_count"] = SampleCount
        }
    };

    /// <summary>
    /// The structured block every analysis tool payload carries (<c>coverage</c>), identical across
    /// SKUs because it is built once here. <c>partial</c> is the caller's branch point.
    /// </summary>
    public object ToPayload() => new
    {
        observed_fraction = Math.Round(Fraction, 4),
        observed_hours = Math.Round(ObservedMs / 3_600_000.0, 2),
        nominal_hours = Math.Round(NominalMs / 3_600_000.0, 2),
        largest_gap_hours = Math.Round(LargestGapMs / 3_600_000.0, 2),
        sample_count = SampleCount,
        partial = IsPartial,
        unobserved = !IsObserved
    };

    /// <summary>
    /// One sentence of prose for the caveats: what share of the window was observed and how long the
    /// largest hole was. Written once so <c>analyze_server</c>, <c>get_analysis_facts</c> and
    /// <c>compare_analysis</c> say the same thing on both SKUs.
    /// </summary>
    public string Describe()
    {
        var nominalHours = NominalMs / 3_600_000.0;
        var observedHours = ObservedMs / 3_600_000.0;
        var gapHours = LargestGapMs / 3_600_000.0;
        return !IsObserved
            ? $"the collector observed NONE of this {nominalHours:0.#}h window: no collection interval landed inside it"
            : $"the collector observed {PercentText.Of(Fraction)} of this {nominalHours:0.#}h window ({observedHours:0.##}h of collected time; " +
              $"largest unobserved stretch {gapHours:0.##}h)";
    }
}
