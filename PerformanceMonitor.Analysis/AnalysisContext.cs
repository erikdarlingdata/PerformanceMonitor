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
    /// The databases monitored as their own targets on this target's server. Set only for an Azure SQL
    /// Database <c>master</c> target (the same list <c>AzureMasterScope</c> gives the alert sweep). The
    /// blocking and deadlock facts and the anomaly counts skip those databases' events, because those
    /// findings come from the databases' own targets. Null or empty changes nothing.
    /// </summary>
    public IReadOnlyList<string>? SeparatelyMonitoredDatabases { get; set; }

    /// <summary>
    /// The databases this node holds only as a SECONDARY copy in an Availability Group (#5558), resolved once per
    /// pass at the same door as <see cref="SeparatelyMonitoredDatabases"/> from the store's own AG snapshots at or
    /// before <see cref="TimeRangeEnd"/>. The facts whose data replicates from the primary
    /// (<see cref="FactReplicaScope"/>) skip these databases, so the primary reports each finding once. Null or
    /// empty changes nothing: every unknown (collector off, stale rows, standalone, Azure SQL Database) leaves it
    /// null or empty, so the filter fails open.
    /// </summary>
    public IReadOnlySet<string>? SecondaryReplicaDatabases { get; set; }

    /// <summary>
    /// True for an on-demand read a person or an agent is waiting on (Lite's <c>get_analysis_facts</c> and
    /// <c>compare_analysis</c>, #9195). The plan regression inputs check then answers from the outcomes an earlier
    /// background pass cached, and for a pair with no cached answer makes at most the live plan fetches
    /// <see cref="InteractiveFetches"/> allows the whole call (3 fetches, 3 s). A candidate the allowance does not reach
    /// stays in the fact and is counted unverified, as one the background pass's fetch budget never reached is. Fetched
    /// answers are cached as the background pass's are. Default false, the background pass, which has its own budget.
    /// Darling does not read it.
    /// </summary>
    public bool InteractiveRead { get; set; }

    /// <summary>
    /// #9994: true only on the context of the app's scheduled analysis pass. Lite's plan regression family builds the compare's buckets
    /// after such a pass has read its own window, and for no other context: not the windows of a compare, not an on-demand read, not
    /// the Recommendations tab. Darling does not read it.
    /// </summary>
    public bool ScheduledPass { get; set; }

    /// <summary>
    /// #11734: true for a pass someone is waiting on (Lite's on-demand <c>analyze_server</c>): the compare its config-change attribution
    /// runs reads its two windows at the same time, on a thread each, as <c>compare_analysis</c> does. Unlike <see cref="InteractiveRead"/>
    /// it leaves the windows' plan checks on the pass's own fetch budget. Default false, the scheduled pass and the Recommendations tab,
    /// which read the two windows one after the other. Darling does not read it.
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
    /// The token the pass's store reads observe. Default <see cref="CancellationToken.None"/> — a
    /// caller that does not plumb one (the fact-inspection paths) keeps the prior behavior exactly,
    /// because every abandon classification requires this token to be SIGNALLED. Carried on the context
    /// rather than on thirty method signatures because the context already reaches every pipeline stage.
    ///
    /// <para>Originally this WAS the host's stopping token (#2299). Since #2430 it is the pass's
    /// EFFECTIVE token, which the Darling worker links from the stopping token and arms with the
    /// per-pass budget — so it now fires on an ordinary timeout against a perfectly healthy service,
    /// not only at shutdown. That is why <see cref="ShutdownToken"/> exists: something has to still know
    /// which of the two happened, and this token can no longer answer it.</para>
    ///
    /// <para>#9879: a family read that runs under the on-demand time budget sees a token that also ends at
    /// <see cref="FamilyDeadline"/> (<see cref="UseTokenForThisFlow"/>), for its own async flow only. Every other
    /// reader gets the pass's token.</para>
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
    /// token again when null (#9879). The family stage sets it around one family read that runs under
    /// <see cref="FamilyDeadline"/>, so the read's own statements stop at the deadline without a second token
    /// on every family signature.
    /// </summary>
    public void UseTokenForThisFlow(CancellationToken? token) => _flowToken.Value = token;

    /// <summary>
    /// When the time the pass gives its family reads is over (#9879). Default
    /// <see cref="CancellationToken.None"/>: no budget, which is the scheduled pass and every read that does not set
    /// one. An on-demand <c>analyze_server</c> pass arms it for <see cref="FamilyBudget"/>. A family read under the
    /// deadline that has not finished when it fires is stopped and named in <see cref="FamiliesLeftOutForTime"/>.
    /// The other families and the anomaly detector do not observe it.
    /// </summary>
    public CancellationToken FamilyDeadline { get; set; }

    /// <summary>The length of the budget behind <see cref="FamilyDeadline"/>, for the reply's note (#9879). Null with no budget.</summary>
    public TimeSpan? FamilyBudget { get; set; }

    /// <summary>
    /// The families the pass left out because <see cref="FamilyDeadline"/> fired before their read finished (#9879), in
    /// family order. Not a collection failure: the read was working and was stopped on purpose, so it is reported under
    /// its own name and never counted as a family that could not be read.
    /// </summary>
    public List<string> FamiliesLeftOutForTime { get; } = [];

    /// <summary>
    /// #11356: the record of when each family and each anomaly detector of an on-demand pass started and how long it took,
    /// counted from the start of the call. Null for a pass that keeps none (the scheduled pass, a comparison), and then the
    /// stages record nothing.
    /// </summary>
    public ReadTimeline? ReadTimeline { get; set; }

    /// <summary>
    /// The facts each family that read under <see cref="FamilyDeadline"/> and finished added, by family name (#10096).
    /// Null, the default, keeps none. A comparison of two windows sets it on both, so a family one window left out for
    /// time can be taken out of the other window too, by the facts that family added there.
    /// </summary>
    public Dictionary<string, List<Fact>>? FactsByFamilyUnderDeadline { get; set; }

    /// <summary>
    /// When the time the pass gives its anomaly detectors is over (#9879). Default <see cref="CancellationToken.None"/>:
    /// no budget, which is the scheduled pass and every read that does not set one. An on-demand <c>analyze_server</c>
    /// pass arms it for <see cref="DetectorBudget"/>. A detector that has not finished when it fires is stopped, adds no
    /// fact, and is named in <see cref="DetectorsLeftOutForTime"/>.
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
    /// When the pass stops drilling into its findings (#9879). Default <see cref="CancellationToken.None"/>: no budget,
    /// which is the scheduled pass and every read that does not set one. An on-demand <c>analyze_server</c> pass arms it
    /// for <see cref="DrillDownBudget"/>. A finding whose drill-down has not finished when it fires keeps no drill-down
    /// and is named in <see cref="DrillDownsLeftOutForTime"/>. The finding itself stays.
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
    /// <see cref="CancellationToken.None"/>: no budget, which is the scheduled pass. An on-demand <c>analyze_server</c>
    /// pass arms it for <see cref="ConfigCompareBudget"/>. A compare that has not finished when it fires is stopped, the
    /// <c>CONFIG_CHANGED</c> finding keeps the change without a verdict, and it is named in
    /// <see cref="ComparesLeftOutForTime"/>.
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
    /// The last instant of the pass (#9879): when every read no stage owns stops. Default
    /// <see cref="CancellationToken.None"/>: none, which is the scheduled pass. An on-demand <c>analyze_server</c> pass
    /// sets it after every stage's instant. Such a read (the pass's opening reads, the configuration snapshots, the prior
    /// weeks' findings, the mute rules) that has not finished when it fires is stopped and named in
    /// <see cref="ReadsLeftOutForTime"/>.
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
    /// Whether the pass left anything out because a time budget ended (#9879): a family
    /// (<see cref="FamiliesLeftOutForTime"/>), an anomaly detector (<see cref="DetectorsLeftOutForTime"/>), a
    /// configuration change's compare (<see cref="ComparesLeftOutForTime"/>), a finding's
    /// drill-down (<see cref="DrillDownsLeftOutForTime"/>) or a read no stage owns
    /// (<see cref="ReadsLeftOutForTime"/>). Such a pass stores no findings
    /// (<see cref="StoresFindings"/>): its batch would be the newest one, and the reads that serve the newest batch as the
    /// server's current state would show findings missing or without their drill-down and remediation. Read it once the
    /// stages have run, since they fill the lists. Always false with no budget, which is the scheduled pass.
    /// </summary>
    public bool LeftOutForTime =>
        FamiliesLeftOutForTime.Count > 0 || DetectorsLeftOutForTime.Count > 0 || ComparesLeftOutForTime.Count > 0
        || DrillDownsLeftOutForTime.Count > 0 || ReadsLeftOutForTime.Count > 0;

    /// <summary>
    /// The host's stopping token, and ONLY that (#2430). Default <see cref="CancellationToken.None"/>,
    /// which reads as "this pass has no shutdown to distinguish" — correct for the on-demand callers,
    /// whose cancellation is never a service stop.
    ///
    /// <para>Kept separate from <see cref="CancellationToken"/> because a classifier that asks the
    /// armed token "are we stopping?" gets a yes on every timeout, and would log an ordinary overrun on
    /// a running service as "abandoned at shutdown" at Information — a wrong answer that reads as a
    /// calm one, which is the worst kind.</para>
    /// </summary>
    public CancellationToken ShutdownToken { get; set; }

    /// <summary>
    /// The monitored SERVER's UTC offset (SYSDATETIME − SYSUTCDATETIME), captured once at
    /// analysis start. <see cref="TimeRangeStart"/>/<see cref="TimeRangeEnd"/> are in the
    /// server's LOCAL clock so every windowed read matches the collectors (which stamp rows
    /// with SYSDATETIME, server-local); this offset converts that window back to UTC for
    /// persistence/display. <see cref="TimeSpan.Zero"/> when the clock probe was unavailable
    /// (the window is then host-UTC — the prior behavior). Lite and Darling never set it, so it is zero
    /// in both; only the retired Dashboard, which shares this assembly, still fills it in.
    /// </summary>
    public TimeSpan ServerUtcOffset { get; set; }

    /// <summary>
    /// The explicit UTC instant this pass's window was anchored at (#2506's <c>as_of</c>), or null when
    /// the window simply ends at "now". Null is the ONLY shape the scheduled worker, the WPF viewers and
    /// the alerting path ever produce, so every one of them keeps its behaviour untouched.
    ///
    /// <para>It is carried rather than inferred because <see cref="TimeRangeEnd"/> cannot answer the
    /// question: a scheduled pass's end is "now" and an anchored pass's end can be a second ago, and the
    /// two are indistinguishable by value. <see cref="PersistFindings"/> is the decision that needs the
    /// answer, and getting it from a comparison against the clock would make persistence depend on how
    /// long the pass took to start.</para>
    /// </summary>
    public DateTime? AsOfUtc { get; set; }

    /// <summary>
    /// #9957: true when the window's end is the clock at the read (no <c>as_of</c>), false when it is an instant the caller chose. Lite's plan
    /// regression cost read ends such a window at the newest row the store holds, so the reads between two collections share one scan.
    /// Darling ignores it. A separate flag from <see cref="AsOfUtc"/>, which also decides persistence and the anomaly baselines.
    /// </summary>
    public bool WindowEndsAtClock { get; set; }

    /// <summary>
    /// Whether this pass's findings are WRITTEN to the store. False for exactly one reason: the window was
    /// anchored at a past instant, which makes the pass exploratory by definition.
    ///
    /// <para><b>Why the engine refuses instead of the caller remembering to ask.</b> A finding row's
    /// identity, for every consumer we have, is its <c>analysis_time</c> — the moment the pass ran, not the
    /// window it looked at. The viewers' Recommendations tab reads <c>MAX(analysis_time)</c> and calls the
    /// result the server's CURRENT state; the findings read filters on <c>analysis_time</c> and then
    /// collapses on <c>(story_path_hash, incident_id)</c> to produce occurrences / first_seen / last_seen /
    /// peak_severity. So a backdated pass stamped now would (a) become "what is wrong with this server" for
    /// every human looking at the viewer and (b) inflate the very occurrence stats an operator uses to
    /// decide whether a live incident is getting worse — caused, invisibly, by somebody else's exploratory
    /// read. Recording the window on the row does not fix either: <c>time_range_start</c>/
    /// <c>time_range_end</c> are ALREADY persisted and already returned, and no consumer filters on them.
    ///
    /// <para>Making it a derived rule rather than a settable flag is the point. There is no legitimate
    /// caller for "anchored AND persist", so there must be no way to express it — including for the next
    /// caller, who will not have read this comment.</para></para>
    /// </summary>
    public bool PersistFindings => AsOfUtc is null;

    /// <summary>
    /// Whether this pass writes its findings and notifies listeners of them: a current pass
    /// (<see cref="PersistFindings"/>) that left nothing out for time (<see cref="LeftOutForTime"/>). The stored latest
    /// batch is therefore always a whole pass. Read it after the drill-down stage, the last one that can leave something out.
    /// </summary>
    public bool StoresFindings => PersistFindings && !LeftOutForTime;

    /// <summary>
    /// The NOMINAL length of the examined window in milliseconds — <see cref="TimeRangeEnd"/> minus
    /// <see cref="TimeRangeStart"/>, whether or not the collector was running for any of it.
    ///
    /// <para>#3538 (A2): this is NOT the denominator for a rate or a fraction fact any more. It was, for
    /// every one of them, and that made collector downtime read as improvement: a wait that truly held
    /// 25% of the time the collector was up reads as 6% when the collector was down for three of the
    /// window's four hours, because the numerator lost three quarters of its rows and the denominator
    /// lost nothing. Rates divide by <see cref="ObservedDurationMs"/>. This property remains for the
    /// things that are legitimately about the window itself: the coverage fraction's own denominator,
    /// the <c>period_duration_ms</c> / <c>period_hours</c> metadata that states what window was asked
    /// for, and the caveat prose that says how much of it was seen.</para>
    /// </summary>
    public double PeriodDurationMs => (TimeRangeEnd - TimeRangeStart).TotalMilliseconds;

    /// <summary>
    /// The shortest lookback a "latest value" read takes from <see cref="TimeRangeEnd"/> for each series'
    /// newest sample (#3896): the database files summed into <c>DATABASE_TOTAL_SIZE_MB</c> and counted by
    /// <c>FILE_AUTOGROWTH_PERCENT</c>, the volumes behind <c>DISK_SPACE</c>, the memory clerks, the plan-cache
    /// snapshot and the memory_stats row.
    ///
    /// <para>Those reads used to take each series' newest row with only an upper bound, so they numbered
    /// the server's ENTIRE retained history to keep a few dozen rows (1.2 s for the database-size read alone
    /// on a 17-day DARLING01 store, most of it decompressing chunks) and, worse, answered "latest EVER": a
    /// dropped database's files stayed in the size total until retention aged them out — 31% over on that
    /// server.
    /// With the bound the answer is "present within the lookback", which is the right meaning. A series
    /// with no sample in the lookback is either gone or its collector is down, and in the second case the
    /// fact is better absent than stale; the coverage machinery (#3524/#3551) already reports a dead
    /// collector.</para>
    ///
    /// <para>A day at least, so a dropped database leaves the answer the next day; longer only for a
    /// collector scheduled slower than twice a day (<see cref="LatestValueLookbackFor"/>). The on-load config
    /// snapshots (server_config, database_config, trace_flags, server_properties) are NOT bounded this way:
    /// they are written once per connect, so their newest capture can be weeks old on a healthy
    /// server.</para>
    /// </summary>
    public static readonly TimeSpan LatestValueLookback = TimeSpan.FromHours(24);

    /// <summary>
    /// The lookback for a latest-value read fed by a collector that runs every
    /// <paramref name="frequencyMinutes"/>: a day, or twice the collector's interval if that is longer
    /// (#3896). Collector cadences are operator-editable and a steady-state collection advances by exactly
    /// the interval (#1553), so a flat day would drop a daily collector's fact on every pass that landed
    /// between the day and the next sample — and resolve, then re-fire, the findings built on it. Twice the
    /// interval covers the gap between runs with a whole interval to spare for a late or failed one. Null
    /// for an on-load collector (0), whose reads anchor on its newest capture instead, however old.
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
    /// Each latest-value read's lower bound for this pass, keyed by the collector that feeds it (#3896) —
    /// <see cref="TimeRangeEnd"/> less that collector's <see cref="LatestValueLookbackFor"/>, or its newest
    /// capture when it runs on load. Stamped once per pass by the SKU's fact collector from each collector's
    /// EFFECTIVE schedule (the operator's override where one is set), and read by the drill-down that lists
    /// the same rows, so a fact and its drill-down cannot disagree on which rows are current. Null until
    /// stamped.
    /// </summary>
    public IReadOnlyDictionary<string, DateTime>? LatestValueStarts { get; set; }

    /// <summary>
    /// How often, in minutes, this server's blocking collectors (the blocked-process-report read and the DMV
    /// blocking snapshot) sample: the slower of the two EFFECTIVE schedules, stamped once per pass beside
    /// <see cref="LatestValueStarts"/>. The BLOCKING_CHAIN fact asks whether a chain's newest sample is within a
    /// couple of these of <see cref="TimeRangeEnd"/> to say it was still blocking when the window ended. Null
    /// until stamped; the fact collector then uses the shipped default cadence.
    /// </summary>
    public int? BlockingCollectionIntervalMinutes { get; set; }

    /// <summary>
    /// The lower bound a latest-value read over <paramref name="collectorName"/>'s table binds: the stamped
    /// <see cref="LatestValueStarts"/> entry, else <see cref="TimeRangeEnd"/> less
    /// <see cref="LatestValueLookback"/> — the stamp's own answer for every shipped default cadence. Anchored
    /// on the window's END, not "now", so an anchored or historical window reads the state as it stood then.
    /// </summary>
    public DateTime LatestValueStartFor(string collectorName) =>
        LatestValueStarts is not null && LatestValueStarts.TryGetValue(collectorName, out var start)
            ? start
            : TimeRangeEnd - LatestValueLookback;

    /// <summary>
    /// How much of the window the collector actually observed, stamped by the fact collector at the
    /// start of every pass from the wait-stats collection series (see <see cref="WindowCoverage"/> for
    /// the measurement). Null until that stamp happens — a context that has not been through a collector
    /// has no observed time, and every rate-fact site treats that as "nothing to divide by" rather than
    /// falling back to the nominal window, because the silent fallback IS the defect this replaces.
    /// </summary>
    public WindowCoverage? Coverage { get; set; }

    /// <summary>
    /// The first instant of the window that each family reading a raw table covers, keyed by family name
    /// (<see cref="RawDataClips.Families"/>), stamped by the family itself after it has chosen its route (#11406): the first raw row
    /// where it reads raw, the earlier of the first raw row of its leading edge and the start of its rollup middle where it reads the
    /// rollup. The families of one table choose their routes apart, so each has its own stamp. A family with no stamp makes no claim.
    /// Raw tables are kept for fewer days than the wait series <see cref="Coverage"/> reads, so <see cref="RawDataClips.For"/> reads
    /// this to say which families start after the window does. Families run side by side (6 at a time in Darling, 4 in Lite), so the
    /// writes are concurrent: a concurrent dictionary, and <see cref="RawDataClips.For"/> walks the fixed family list, so the reply's
    /// order does not depend on who wrote first.
    /// </summary>
    public System.Collections.Concurrent.ConcurrentDictionary<string, DateTime> RawFirstRows { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// #11777: the first-row probes of one fact pass, one per raw table and window start. The query stats, BAD_ACTOR, parameter sensitivity
    /// and plan advisory families each stamp <see cref="RawFirstRows"/> from the same raw table, and a probe asks for the first row from the
    /// window start to the window end, so one answer serves every family whatever span it stamps: the first row at or before the span's end
    /// is that row, and none is none. The first family to ask sends the probe on its own snapshot, and the others await its answer.
    /// </summary>
    public System.Collections.Concurrent.ConcurrentDictionary<string, System.Threading.Tasks.Task<DateTime?>> RawFirstRowProbes { get; } = new(StringComparer.Ordinal);

    /// <summary>#11777: how many first-row probes this pass sent to the store, so a test can say a probe the families share ran once.</summary>
    public int RawFirstRowProbesSent => System.Threading.Volatile.Read(ref _rawFirstRowProbesSent);

    private int _rawFirstRowProbesSent;

    /// <summary>#11777: counts one probe sent to the store.</summary>
    public void NoteRawFirstRowProbeSent() => System.Threading.Interlocked.Increment(ref _rawFirstRowProbesSent);

    /// <summary>
    /// The denominator for every rate and fraction fact: wall-clock milliseconds inside the window over
    /// which collected deltas actually accrued (<see cref="WindowCoverage.ObservedMs"/>), or 0 when the
    /// coverage has not been stamped or the window was not observed at all. A site dividing by this must
    /// check for 0 first and emit NO fact — an unobserved window has no rate, and a fabricated 0 would
    /// read as "idle", which is the calm-sounding wrong answer the whole change exists to stop.
    /// </summary>
    public double ObservedDurationMs => Coverage?.ObservedMs ?? 0;

    /// <summary>
    /// The fact families whose read FAILED this pass and contributed nothing (#3691) — one entry per
    /// degrade site that fired, recorded by <see cref="RecordCollectionFailure"/> beside the log line every
    /// collector's <c>ReportCollectionFailure</c> already writes. Empty on a clean pass, and empty on a
    /// context that has not been through a collector.
    ///
    /// <para><b>Why the context and not only the log.</b> Every family read in all three collectors
    /// degrades to "no facts" on failure, which is right — one unavailable table must not cost a server
    /// its other thirty facts — and since #2826 the catch LOGS. But the pass learned nothing from it: a pass
    /// in which every family failed returned the same empty fact list as a quiet server, scored nothing,
    /// and both <c>analyze_server</c> tools rendered it as the <c>empty</c> all-clear. An operator (or the
    /// agent reading for them) trusted a clean card that was blind. The log line is written for whoever
    /// reads the service log; this list is for the pass itself, so the payload the caller actually sees can
    /// say which families were not read.</para>
    /// </summary>
    public List<CollectionFailure> CollectionFailures { get; } = [];

    /// <summary>
    /// How many fact families the collector RUNS in a pass — the <c>families_total</c> a caveat is stated
    /// against, stamped by the collector at the start of <c>CollectFactsAsync</c> from
    /// <see cref="CollectionCaveats.CountFamilies"/> over its own type, never hard-coded. 0 until a
    /// collector stamps it, which the caveat prose treats as "unknown" rather than as a denominator.
    /// </summary>
    public int CollectionFamilyCount { get; set; }

    /// <summary>
    /// The queries the PLAN_REGRESSION fact reported this pass (#3902): one entry per (database, query_id)
    /// among its at most twenty offenders, stamped by the fact collector after the read. Null until then,
    /// and null when that read failed.
    ///
    /// <para>The regressed-queries drill-down re-runs the same detection to list the top five with their
    /// text and plan ids, and before this it re-deduplicated the server's whole Query Store slice to do it:
    /// the most expensive read in the pass, twice. Its top five are the head of the fact's own ranking, so
    /// it now computes its rows for these queries only, and reads unrestricted when this is null or empty
    /// (a drill-down run without a fact pass, after a failed fact read, or with no fact to follow),
    /// exactly as it always did.</para>
    /// </summary>
    public IReadOnlyList<PlanRegressionOffender>? PlanRegressionOffenders { get; set; }

    /// <summary>
    /// Darling only (#8570): the plan XML the MISSING_INDEX / PLAN_WARNING fact read summarized this pass, as the store
    /// returned it (text, or gzip bytes decoded), before any statement is withheld. Stamped by the fact collector once
    /// that read finishes. Null until then, when the read failed, and on a drill-down run without a fact pass. Empty when
    /// the read found no plan.
    ///
    /// <para>The plan-advisory drill-down renders the specific indexes and warnings from the same top plans the fact
    /// counted. It reads them from here when this is set, and withholds each statement as it always has, so the
    /// drill-down analyzes the rows the fact analyzed without a second read of the window. It runs its own read when this
    /// is null.</para>
    /// </summary>
    public IReadOnlyList<string>? PlanAdvisoryPlanXmls { get; set; }

    /// <summary>
    /// Darling only (#8570): the fact sources the caller shows, set by <c>get_analysis_facts</c> when it is asked for one
    /// source. The SQL Server collector then reads only the families whose facts carry those sources or feed their scoring,
    /// and sets <see cref="FactSourcesNarrowed"/>. Null, the default, reads every family.
    /// </summary>
    public IReadOnlySet<string>? RequestedFactSources { get; set; }

    /// <summary>True when the collector skipped families for <see cref="RequestedFactSources"/> (#8570).</summary>
    public bool FactSourcesNarrowed { get; set; }

    /// <summary>
    /// The queries whose timeouts (Aborted runs) or errors (Exception runs) rose, as the PLAN_REGRESSION fact read them
    /// this pass (#6267), stamped by the fact collector after that read. Null until then, and null when the read failed.
    /// The regressed-queries drill-down lists them next to the cost offenders. A pass with failures and no cost offender
    /// has an empty <see cref="PlanRegressionOffenders"/>, which the cost drill-down reads as "every query": it checks
    /// this list first, so a fact raised by failures alone does not list cost rows it never reported.
    /// </summary>
    public IReadOnlyList<PlanRegressionFailureRule.Failure>? PlanRegressionFailures { get; set; }

    /// <summary>
    /// #9888: Lite's note that the plan regression cost read found no candidate and what its scan cost. The pass raises no fact then, so the
    /// reply has nothing else to carry the time. Null when the read priced a candidate, was answered from an earlier read, or did not run, and
    /// always null on Darling, which has no such scan.
    /// </summary>
    public string? PlanRegressionCostNote { get; set; }

    /// <summary>
    /// Which source the PLAN_REGRESSION fact read this pass on Darling (#3953): true for the latest-snapshot interval
    /// table, false for the raw Query Store slice, null when the fact did not decide (it did not run, or this is
    /// Lite, which has no such table). The regressed-queries drill-down reads the SAME source, so it can always
    /// reproduce what the fact reported: a best plan the table still holds and raw has purged would otherwise vanish
    /// from the drill-down.
    /// </summary>
    public bool? PlanRegressionReadsIntervalTable { get; set; }

    /// <summary>
    /// The window start the PLAN_REGRESSION fact actually read from (#5448), when it read per-day totals: the start of the
    /// day the exact 14-day edge falls in, because the daily read moves the edge in whole days. Null when the fact read the
    /// exact edge (raw, the interval table without day totals, or no fact), which is also what a drill-down without a fact
    /// pass uses. The regressed-queries drill-down starts its window here when set, so its best plan is one the fact saw.
    /// </summary>
    public DateTime? PlanRegressionWindowStart { get; set; }

    /// <summary>
    /// Darling only (#5812): true when this pass may reuse the PLAN_REGRESSION candidate rows an earlier current pass on
    /// the same server read, while they are fresh (<c>PgFactCollector.PlanRegressionCandidateCache</c>). Set by the
    /// current-time on-demand callers (<c>analyze_server</c> and <c>get_analysis_facts</c> with no <c>as_of</c>). The
    /// scheduled pass never sets it: it sets <see cref="RefreshPlanRegressionCandidates"/> instead. False everywhere else, so
    /// a past <c>as_of</c> and every other caller read live, as before.
    /// </summary>
    public bool ReusePlanRegressionCandidates { get; set; }

    /// <summary>
    /// Darling only (#5812): true for the scheduled pass with no <c>as_of</c>. It never reuses PLAN_REGRESSION candidates; it
    /// always reads and refills the cache, so the scheduled pass stays as fresh as before and the MCP and viewer calls that
    /// follow within one analysis cadence reuse its read. False everywhere else.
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
    /// <see cref="CollectionFailure.FamilyOfFile"/> from the partial file on the PostgreSQL-target one, whose
    /// families split their reads across helper methods); <paramref name="read"/> is the reporting method's
    /// own name (the reporter's <see cref="CallerMemberNameAttribute"/> value),
    /// kept beside it so the entry says WHICH read of the family failed.
    ///
    /// <para>#4316 round 1 B1: <paramref name="exception"/> rather than a caller-built string, so the record's
    /// <see cref="CollectionFailure.Message"/> is always <see cref="CollectionFailure.Describe"/>'s output and
    /// a fact collector cannot put the exception's own message — which can name a role, a host or a relation —
    /// into a record this project serves to MCP clients. There is no string parameter left to do that with.</para>
    /// </summary>
    public void RecordCollectionFailure(string family, string read, CollectionFailureOutcome outcome, Exception exception) =>
        (_failureBuffer.Value ?? CollectionFailures).Add(new CollectionFailure(family, read, outcome, CollectionFailure.Describe(exception, outcome)));

    /// <summary>
    /// #11347: records a read that answered, with a caveat on what it counted, as a collection caveat. <paramref name="message"/> is
    /// fixed text the caller owns, never an exception's. The family answered, so the entry has the <see cref="CollectionFailureOutcome.Caveat"/>
    /// outcome: the renderers carry its message as it is, and nothing that counts unread families counts it.
    /// </summary>
    public void RecordCollectionCaveat(string family, string read, string message) =>
        (_failureBuffer.Value ?? CollectionFailures).Add(new CollectionFailure(family, read, CollectionFailureOutcome.Caveat, message));

    /// <summary>
    /// How many family reads a collector may run at the same time on this pass (#9149). 1, the default, is the serial
    /// pass every caller had before: the scheduled worker keeps it, because its sweeps already share the store's
    /// connection pool. An on-demand read (<c>analyze_server</c>, <c>get_analysis_facts</c>) sets it above 1 so a
    /// store that is a network away answers in the longest chain of reads rather than the sum of them. A collector
    /// clamps the figure to its own ceiling.
    /// </summary>
    public int FamilyParallelism { get; set; } = 1;

    /// <summary>
    /// How many of the anomaly detector's detectors a pass may run at once (#9879). 1, the default, runs them one after
    /// another: the scheduled pass and every read that does not set it. An on-demand pass sets it above 1, so the
    /// detectors' store reads overlap. The detector caps it at its own ceiling.
    /// </summary>
    public int DetectorParallelism { get; set; } = 1;

    private readonly AsyncLocal<List<CollectionFailure>?> _failureBuffer = new();

    /// <summary>
    /// Starts collecting the failures that the current async flow records into its own list instead of
    /// <see cref="CollectionFailures"/> (#9149). Families that run at the same time use it so the list reads in family
    /// order, as the serial pass wrote it, and not in the order the failures happened to land. The caller appends the
    /// returned list to <see cref="CollectionFailures"/> itself, in the order it wants.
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
    /// The anomaly read a collector may start beside its family reads (#9879). Null, the default, is every pass that
    /// runs the anomaly detector after collection ends: the scheduled pass and every read that does not set one. An
    /// on-demand <c>analyze_server</c> pass sets it, so the detector's store reads overlap the family reads and do not
    /// add their whole length to the reply's wait. A collector that never starts it leaves
    /// <see cref="AnomalyReadBesideFamilies.Run"/> null, and the pass then runs the detector after collection.
    /// </summary>
    public AnomalyReadBesideFamilies? AnomalyReadBesideFamilies { get; set; }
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
