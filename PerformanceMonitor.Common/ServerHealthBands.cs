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

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// The collection-freshness bands the headless surfaces derive a server's connection status from — the
    /// viewer has no live ping to a monitored server, so "is this server reporting" is answered by how old the
    /// newest collection is (see <see cref="ServerHealthClassifier.ClassifyFreshness"/>).
    /// </summary>
    public enum ServerFreshness
    {
        /// <summary>The newest collection is within twice the fastest collector's cadence — Online (green).</summary>
        Fresh,

        /// <summary>Collection has lagged past twice the cadence but the server isn't long-dead — Warning (amber).</summary>
        Stale,

        /// <summary>The newest collection is long-dead — the Offline overlay (red).</summary>
        Offline,

        /// <summary>
        /// No collection has EVER landed for this server (this run or any prior) — the service has not reached it
        /// yet. Distinct from <see cref="Offline"/> (which means data STOPPED): during a slow fleet bootstrap a
        /// red "Offline" on a server that was merely still queued sent a 24-server field report chasing a phantom
        /// scheduler bug. Rendered as an amber "Awaiting first collection", never the red overlay. A read that
        /// cannot see all of history (a window, or retention) tells this apart from a server whose history is out
        /// of its reach through <see cref="ServerHealthClassifier"/>'s registration overload of
        /// <c>ClassifyFreshness</c> (#3967).
        /// </summary>
        NeverCollected,
    }

    /// <summary>
    /// One server's COLLECTION status, as a value rather than a rendered string — the discriminant every
    /// Darling surface that reports "is this server reporting" renders. The Overview card's word and colour,
    /// the sidebar row's dot, the fleet roll-up's label and the <c>list_servers</c> MCP status are all
    /// renderings OF THIS.
    ///
    /// <para><b>Why it lives here and not in the viewer.</b> It used to be a viewer-local enum, and three
    /// other places wrote their own copy of the same ladder anyway — one of them (the sidebar dot) had only
    /// four of the five states, so a registered-but-never-collected server got a grey "Unknown" dot beside an
    /// amber "Awaiting first collection" card, on the same screen, from the same
    /// <see cref="ServerHealthClassifier.ClassifyFreshness"/> call (#2473). Two of the copies live in the
    /// headless service, which cannot reference WPF, so the only place all four can render one ladder is
    /// this assembly.</para>
    ///
    /// <para><b>Why the name is not "card status".</b> Lite has a <c>ServerCardStatus</c> of its own and it
    /// answers a DIFFERENT question: Lite's word comes from a live connection check, this one from how old
    /// the newest collection is. #2457 turned down folding freshness into Lite's word precisely so the two
    /// axes stay apart, and the same distinction already has a type here —
    /// <see cref="Models.ServerConnectionStatus"/> is the connection answer, this is the collection one.
    /// Sharing a name across the two would have invited exactly the conflation both issues were about.</para>
    /// </summary>
    public enum ServerCollectionStatus
    {
        /// <summary>Collection is current.</summary>
        Online,

        /// <summary>Online, but the newest collection has lagged — the amber "Warning".</summary>
        Stale,

        /// <summary>Nothing has landed for long enough to call the server dark.</summary>
        Offline,

        /// <summary>Registered but never collected — the service has not reached it yet, not a dead server.</summary>
        AwaitingFirstCollection,

        /// <summary>Freshness was never classified. <see cref="ServerCollectionStatusRules.FlagsFor"/> cannot
        /// produce this; a hand-built card can, which is exactly why it is a named state rather than a
        /// fall-through.</summary>
        Unknown,
    }

    /// <summary>
    /// The three status flags a freshness band explodes into, as ONE value. Every surface that shows a server
    /// carries these three as separate settable properties (WPF binds them individually — the offline overlay
    /// reads <c>IsOnline</c>, the card border reads all three), so the flags cannot simply be replaced by the
    /// discriminant. What they CAN be is derived in one place: the sidebar dot's own
    /// <c>ApplyFreshness</c> set two of the three and silently dropped the third, which is the whole of #2473.
    /// Returning them together is what makes dropping one a visible edit rather than an omission.
    /// </summary>
    /// <param name="IsOnline">Reachability: true = fresh or stale, false = offline, null = not reached yet.</param>
    /// <param name="CollectionStale">The amber warning flag: the newest collection has lagged past
    /// <see cref="ServerHealthThresholds.StaleThreshold"/> but is not old enough to call the server dark. It is
    /// <see cref="ServerFreshness.Stale"/> and nothing else — no error count, no <c>collection_log</c> read.
    ///
    /// <para><b>It is named for freshness because that is its whole population, and the name is load-bearing.</b>
    /// Lite carries a flag of the same shape on its own card (<c>ServerCardStatusRules.Classify</c>) fed from
    /// <c>ErroringCollectors &gt; 0</c> — collectors that are actually failing. Two agents made four wrong
    /// inferences from this one in a day (#3098), every one of them a reasonable reading of a name that said
    /// errors, and the reading each time was falsified by the store: cards flagged with every collector
    /// <c>HEALTHY</c>, and cards clear with <c>ERROR</c> rows inside their own published window. Failure is
    /// reported on the axis that measures it — <c>failed_collector_count</c> and
    /// <see cref="ServerHealthClassifier.CollectorSeverity"/>.</para></param>
    /// <param name="AwaitingFirstCollection">No collection has EVER landed (a bootstrap state, not an outage).</param>
    public readonly record struct ServerCollectionFlags(
        bool? IsOnline,
        bool CollectionStale,
        bool AwaitingFirstCollection);

    /// <summary>
    /// The collection-status ladder, in ONE function, plus the three renderings of its result. Nothing else
    /// in the product may turn a freshness band into a status word.
    ///
    /// <para><b>The failure this exists to make impossible.</b> Four places derived this ladder independently:
    /// the WPF Overview card, the WPF sidebar dot, the web/MCP fleet roll-up, and <c>list_servers</c>. Three
    /// agreed; the sidebar dot had no arm for a never-collected server and fell through to grey "Unknown"
    /// while the card one panel over said amber "Awaiting first collection" (#2473). That is the same defect
    /// #2429 spent two review rounds on, and its argument applies unchanged: with a single discriminant there
    /// is no combination left for the renderings to disagree about, because they no longer each decide.</para>
    ///
    /// <para><b>Three renderings, not one, and that is deliberate.</b> <see cref="Word"/> is what a human
    /// reads on a card, a dot or a roll-up. <see cref="McpToken"/> is what an MCP client keys on — a
    /// consumer API whose values were published as machine tokens and cannot be re-spelled without breaking
    /// downstream automation. <see cref="Headline"/> is the sentence a tooltip opens on. They are three
    /// renderings of one decision; only the decision is shared, and only the decision needed to be.</para>
    /// </summary>
    public static class ServerCollectionStatusRules
    {
        /// <summary>
        /// The (<c>IsOnline</c>, <c>CollectionStale</c>, <c>AwaitingFirstCollection</c>) triple, resolved.
        /// The order matters and is the #2429 reading: an online server's flags win over an awaiting marker,
        /// so a stale card cannot also claim to be awaiting its first collection.
        /// </summary>
        public static ServerCollectionStatus Classify(bool? isOnline, bool collectionStale, bool awaitingFirstCollection) =>
            isOnline switch
            {
                true when collectionStale => ServerCollectionStatus.Stale,
                true => ServerCollectionStatus.Online,
                false => ServerCollectionStatus.Offline,
                _ => awaitingFirstCollection ? ServerCollectionStatus.AwaitingFirstCollection : ServerCollectionStatus.Unknown,
            };

        /// <summary>
        /// A freshness band exploded into the three flags every surface binds. <see cref="ServerFreshness.NeverCollected"/>
        /// leaves <c>IsOnline</c> null on purpose: the truth is "unknown, not reached yet", not "was up and died",
        /// and a red Offline on a merely-queued server is what sent a 24-server field report chasing a phantom
        /// scheduler bug.
        /// </summary>
        public static ServerCollectionFlags FlagsFor(ServerFreshness freshness) => freshness switch
        {
            ServerFreshness.NeverCollected => new ServerCollectionFlags(null, false, true),
            ServerFreshness.Offline => new ServerCollectionFlags(false, false, false),
            ServerFreshness.Stale => new ServerCollectionFlags(true, true, false),
            _ => new ServerCollectionFlags(true, false, false),
        };

        /// <summary>
        /// Freshness straight to the discriminant, for the surfaces that carry no flags of their own. Composed
        /// out of <see cref="FlagsFor"/> and <see cref="Classify"/> rather than switching on the band again —
        /// a second switch is a second ladder even when it returns the same type, which is the correction
        /// #2470 had to make once already.
        /// </summary>
        public static ServerCollectionStatus FromFreshness(ServerFreshness freshness)
        {
            var flags = FlagsFor(freshness);
            return Classify(flags.IsOnline, flags.CollectionStale, flags.AwaitingFirstCollection);
        }

        /// <summary>The words a human reads. They are also the <c>DataTrigger</c> values the WPF sidebar keys
        /// its dot colour off, so a word that stopped matching would silently fall through to the muted default
        /// dot rather than fail anything — which is why the viewer pins the trigger set against this enum.</summary>
        public static string Word(this ServerCollectionStatus status) => status switch
        {
            ServerCollectionStatus.Stale => "Warning",
            ServerCollectionStatus.Online => "Online",
            ServerCollectionStatus.Offline => "Offline",
            ServerCollectionStatus.AwaitingFirstCollection => "Awaiting first collection",
            _ => "Unknown",
        };

        /// <summary>
        /// The token the MCP <c>list_servers</c> / <c>get_server_status</c> surface publishes. It differs from
        /// <see cref="Word"/> in exactly one arm, and the difference is load-bearing rather than sloppy:
        /// <c>AwaitingFirstCollection</c> shipped as a machine token beside the pre-existing values, and MCP
        /// status values are a consumer API — clients key on them, so re-spelling one is a breaking change.
        /// Keeping the two vocabularies next to each other is what stops the next reader "fixing" the
        /// inconsistency.
        /// </summary>
        public static string McpToken(this ServerCollectionStatus status) => status switch
        {
            ServerCollectionStatus.Stale => "Warning",
            ServerCollectionStatus.Online => "Online",
            ServerCollectionStatus.Offline => "Offline",
            ServerCollectionStatus.AwaitingFirstCollection => "AwaitingFirstCollection",
            _ => "Unknown",
        };

        /// <summary>What the word MEANS, in words — the first line of whichever tooltip renders it. Every arm
        /// names collection explicitly, because the complaint in #2422 was precisely that a word and a colour
        /// left the reader guessing which axis they were about. In Darling that axis is always collection
        /// freshness: there is no live ping to a monitored server.</summary>
        public static string Headline(this ServerCollectionStatus status) => status switch
        {
            ServerCollectionStatus.Stale => "Warning: collection has lagged on this server",
            ServerCollectionStatus.Online => "Online: collection is current",
            ServerCollectionStatus.Offline => "Offline: nothing has been collected for long enough to call the server dark",
            ServerCollectionStatus.AwaitingFirstCollection =>
                "Awaiting first collection: registered, but the service has not reached it yet",
            _ => "Unknown: this server's collection freshness has not been classified",
        };
    }

    /// <summary>
    /// Per-metric health bands for an Overview card's severity dots — a verbatim mirror of the Dashboard's
    /// <c>HealthSeverity</c>. <see cref="Unknown"/> is a metric with no collected data (e.g. Threads on Azure SQL
    /// DB) — it never escalates the card's overall band.
    /// </summary>
    public enum HealthSeverity
    {
        Unknown,
        Healthy,
        Warning,
        Critical,
    }

    /// <summary>
    /// A server's fleet-health band — the SAME banding an Overview card computes, collapsed to one label per
    /// server (offline / critical → red, warning / stale → amber, else calm).
    /// </summary>
    public enum FleetHealthBand
    {
        Healthy,
        Warning,
        Critical,

        /// <summary>The server's collection is long-dead / never happened (the card's red offline overlay).</summary>
        Offline,
    }

    /// <summary>
    /// The one, documented place for the per-server health thresholds shared by the Darling web dashboard, the
    /// get_fleet_overview MCP tool, and the WPF viewer's Overview cards. Freshness thresholds and the per-metric
    /// severity cutoffs used to live twice (WPF <c>ServerSummaryItem</c> vs the service-side reads) at numerically
    /// equal but independently-editable values — a drift risk. They now live here once; each host maps a band to
    /// its own brush/color, but the numbers are read from this single source (#1562).
    /// </summary>
    public static class ServerHealthThresholds
    {
        /// <summary>
        /// The fastest scheduled collector's cadence (wait_stats / cpu_utilization / memory_stats etc. all run
        /// every minute), so MAX(collection_time) tracks a one-minute rhythm on a healthy server. Freshness bands
        /// are multiples of this.
        /// </summary>
        public static readonly TimeSpan CollectorCadence = TimeSpan.FromMinutes(1);

        /// <summary>Older than twice the cadence = the collection has visibly lagged (Warning).</summary>
        public static readonly TimeSpan StaleThreshold = TimeSpan.FromTicks(CollectorCadence.Ticks * 2);

        /// <summary>
        /// The ONE default for "collection has stopped", shared by the display's Offline band and the alert
        /// engine's Collection Stopped window (#2794). They used to disagree — display called a server dark at a
        /// bare 15 minutes while <c>DarlingSelfAlertEvaluator.StaleWindow</c> deliberately waited 30 — so one
        /// condition had two definitions, and the tighter one false-alarmed: a long <c>query_store</c> cycle
        /// holds the whole sweep body (the sweep skips relaunch while a body runs), so a healthy server
        /// legitimately goes quiet for 12–19 minutes with nothing failed anywhere. Measured on the production
        /// fleet: the worst legitimate inter-collection gap in 24h was 12m12s across 42 servers (issue-day load
        /// reached 19m18s), while genuine dark events run HOURS — so 30 minutes separates the two populations
        /// with real margin on both sides, and it is the number the alert engine already committed to.
        /// <c>AlertsConfig.CollectionStaleMinutes</c> can still widen the ALERT window per deployment; the
        /// display band stays at this shared default (it has no live settings on every surface), which is the
        /// conservative direction — the band can only be tighter than the alert, never looser.
        /// </summary>
        public const int CollectionStoppedMinutesDefault = 30;

        /// <summary>
        /// Older than this (or no collection at all) = the server is treated as Offline. Derived from
        /// <see cref="CollectionStoppedMinutesDefault"/> so the display's "dark" and the alert engine's
        /// "stopped" are the same claim (#2794); a server merely between stretched sweeps bands
        /// <see cref="ServerFreshness.Stale"/>, which is the honest reading.
        /// </summary>
        public static readonly TimeSpan OfflineThreshold = TimeSpan.FromMinutes(CollectionStoppedMinutesDefault);

        /* ── the CPU band's two cutoffs ── */

        /// <summary>
        /// The CPU band's Warning bar, in percent of a FIXED capacity (see
        /// <see cref="ServerHealthClassifier.CpuSeverity"/> for which percentage qualifies). Named here
        /// rather than left as a literal in the classifier because a SECOND surface bands on it: the
        /// Performance Calendar's daily aggregate counts "high-CPU samples" as samples whose total host CPU
        /// is at or above this bar, in SQL, in both SKUs (<c>DailySummarySql.RangeSql</c> and Lite's
        /// <c>LocalDataService.DailySummary</c>), and both suites pin that literal against this constant so
        /// the day cell and the card cannot drift apart on what "high CPU" means (#3539 A2).
        ///
        /// <para><b>Deliberately NOT the alert engine's configurable CPU threshold.</b> That knob governs
        /// when a page is DELIVERED and an operator may retune it; the calendar is a historical record
        /// whose SQL re-counts samples at read time, so binding the day cell to the knob would recolour
        /// every past day the moment the knob moved — the coupling #3539 objects to on the alert-count
        /// signal, and the one signal here where it would actually happen. The card band is a compile-time
        /// constant for the same reason, and it is the card the calendar is the day-scale analogue of.</para>
        /// </summary>
        public const double CpuWarningPercent = 80.0;

        /// <summary>The CPU band's Critical bar, percent of a fixed capacity — see
        /// <see cref="CpuWarningPercent"/> for why the pair is named.</summary>
        public const double CpuCriticalPercent = 95.0;

        /* ── the blocking RATE band (#3539 A3) ── */

        /// <summary>
        /// The shortest window a blocking rate is computed over — the SAME hour the deadlock band uses
        /// (<see cref="DeadlockRateMinimumWindow"/>): every surface that windows one count windows the
        /// other identically (the fleet reader's <c>hours_back</c>, <c>/api/fleet</c>, the viewer card's
        /// fixed hour), so a single minimum keeps the two bands rateable on exactly the same windows.
        ///
        /// <para><b>Written as its own literal, NOT as <c>= DeadlockRateMinimumWindow</c>, on purpose.</b>
        /// Static readonly fields initialise in textual order, and this one is declared above the deadlock
        /// constant; an alias here would read <see cref="TimeSpan.Zero"/> at initialisation and silently
        /// make every window rateable — a 15-minute sweep span multiplied into an hourly rate, and an
        /// undeclared window divided by zero. The tests pin the two equal instead.</para>
        /// </summary>
        public static readonly TimeSpan BlockingRateMinimumWindow = TimeSpan.FromHours(1);

        /// <summary>
        /// WARNING tier of the blocking COUNT arm, normalised over the window. <b>Unit: Darling reads this as blocked
        /// WAITS per hour (#7028), the count the blocking alerts use, and Lite reads it as blocked-process REPORTS per
        /// hour.</b> Lite stays on report rows because #7028 was built for Darling only.
        /// The tier keeps its stored value, which was measured in reports below. One wait is still one count however
        /// many reports SQL Server wrote for it. In a window that mixes hours, each hour now takes its own source as the
        /// alert does, so hours that have only DMV snapshots are no longer dropped and such a window can count more
        /// waits than the old report count did.
        ///
        /// <para><b>The top of the measured quiet mode.</b> 14 days of <c>blocked_process_reports</c> on
        /// the 43-server dogfood fleet — 2,398 reports over 14,448 server-hours, bucketed one server-hour
        /// at a time. 99.39% of server-hours hold no report at all; of the 88 that hold any, the
        /// distribution is bimodal: 51 hours hold 1–4 reports (35 hold exactly one), and a storm mode of 23
        /// hours sits at 20 or more (up to 232). The 5–10 band between them holds 5 hours in 14 days. So a
        /// tier at 5 per hour bands the whole quiet mode Healthy — the requirement, for the reason the
        /// deadlock tiers state it: the band exists to find the server in trouble — and fires on 37 of
        /// 14,448 server-hours (0.26%).</para>
        ///
        /// <para>The report count is a fair incident proxy on this population: the storm hours are MANY
        /// distinct victim/blocker pairs (the worst hour's 232 reports were 232 distinct pairs), not one
        /// long chain re-reporting; one pair re-firing up to 15 times exists but is the tail, not the
        /// mode.</para>
        /// </summary>
        public const double BlockingWarnPerHour = 5.0;

        /// <summary>
        /// CRITICAL tier of the blocking COUNT arm. <b>Unit: blocked WAITS per hour in Darling (#7028), blocked-process
        /// REPORTS per hour in Lite.</b> The tier keeps its stored value, which was measured in reports, below.
        ///
        /// <para><b>Placed inside the measured trough, the #3368 method.</b> On the same 14-day distribution
        /// the interval [5, 19] holds 14 server-hours (5 at 5–10, 9 at 11–19) against 23 at 20 or more, and
        /// the quiet mode ends at 4. Twenty is the lower edge of the storm mode — 4x the warning tier, above
        /// every hour of the quiet mode — so it catches a storm as it builds and nothing routine can reach
        /// it. 23 of 14,448 server-hours (0.16%) band Critical by count.</para>
        ///
        /// <para>Compare the rule this replaces: <c>count &gt;= 5 &rarr; Critical</c> fired on 37 of the 88
        /// active hours at a one-hour window, and on five reports per WEEK at the 168-hour one — the same
        /// server, the same code, Critical or Healthy on the window alone (#3539 A3).</para>
        /// </summary>
        public const double BlockingCriticalPerHour = 20.0;

        /// <summary>
        /// The WAIT arm's Critical bar, seconds: the longest single block in the window. Rate-independent
        /// on purpose — a 60-second block is a 60-second block whatever the window, and it is a claim about
        /// one event's magnitude rather than about frequency. Measured: 20 of 2,398 reports (0.83%) reached
        /// it, in 3 server-hours out of 14 days; the per-report distribution is p50 14.2 s, p90 18.9 s,
        /// p99 47.4 s, max 208 s. Unchanged from the pre-#3539 ladder.
        /// </summary>
        public const double BlockingCriticalWaitSeconds = 60.0;

        /// <summary>
        /// The WAIT arm's Warning bar, seconds — unchanged from the pre-#3539 ladder, and deliberately NOT
        /// re-derived here: the measurement that licensed the count tiers was a frequency distribution,
        /// and this arm bands on magnitude. On the measured population the median report already waits
        /// 14 s, so most hours with any blocking reach this bar; what the count tiers change is that
        /// CRITICAL is no longer reachable by a handful of reports in a quiet hour or a quiet week.
        /// </summary>
        public const double BlockingWarnWaitSeconds = 10.0;

        /* ── the deadlock RATE band (#3368) ── */

        /// <summary>
        /// The shortest window a deadlock rate is computed over. A window below this is not rateable and
        /// <see cref="ServerHealthClassifier.DeadlockSeverity"/> declines to band on one.
        ///
        /// <para><b>It costs nothing, which is why it is set here.</b> Every surface that windows this band
        /// takes its span as an integral number of hours with a floor of one:
        /// <c>McpHelpers.ValidateHoursBack</c> refuses anything below 1 and above
        /// <c>McpHelpers.MaxHoursBack</c>, <c>/api/fleet</c> clamps to the same pair, and the viewer's
        /// Overview card reads a fixed one hour. So no window this product can produce is excluded by the
        /// minimum, and the arithmetic below never divides by a fraction.</para>
        ///
        /// <para><b>What it buys is that one sample cannot be multiplied into a rate.</b> A single deadlock
        /// in a 60-second window is 60 per hour, which is true and says nothing: the whole hour was not
        /// observed. Declining to band is the honest reading, and it is the reading
        /// <see cref="HealthSeverity.Unknown"/> exists for on every other metric here.</para>
        /// </summary>
        public static readonly TimeSpan DeadlockRateMinimumWindow = TimeSpan.FromHours(1);

        /// <summary>
        /// WARNING tier, shipped default: deadlocks per hour, normalised over the window.
        ///
        /// <para><b>The 99.94th percentile of a measured production distribution.</b> 14 days of
        /// <c>collect.deadlocks</c> on a 43-server OLTP fleet — 2,722 deadlocks over 14,448 server-hours —
        /// bucketed one server-hour at a time: 86.5% of server-hours hold none, 97.4% hold at most one,
        /// 99.1% at most two, and 99.94% at most five. So a typical server-hour (0, 1 or 2) bands Healthy,
        /// which is the requirement — the band exists to find the server in trouble, and a fleet whose
        /// normal state is 11-20 deadlocks per hour across 43 servers has no such server most hours.</para>
        ///
        /// <para>Twenty of those 14,448 server-hours reach this tier or above, spread over 13 distinct
        /// servers — 18 band Warning and 2 band Critical. That is about one banded server-hour every 37
        /// hours fleet-wide, which is a rate an operator can read.</para>
        /// </summary>
        public const double DeadlockWarnPerHourDefault = 5.0;

        /// <summary>
        /// CRITICAL tier, shipped default: deadlocks per hour.
        ///
        /// <para><b>Placed inside a measured empty interval, not chosen for roundness.</b> The same 14-day
        /// distribution is bimodal with nothing between the two modes: the routine mode tops out at 15
        /// deadlocks in an hour (one server-hour in 14 days), and the next observation at all is <b>90</b>,
        /// then 102. The interval [16, 89] is empty across 43 servers and 14 days. 20 sits near its lower
        /// edge — 4x the warning tier, above every routine hour measured, and 4.5x below the smallest storm
        /// — so it catches a storm while it is building rather than only at full height, and nothing routine
        /// can reach it. Both storm hours band Critical; 0.014% of server-hours do.</para>
        /// </summary>
        public const double DeadlockCriticalPerHourDefault = 20.0;

        /// <summary>
        /// The FLOOR both deadlock-rate knobs clamp to.
        ///
        /// <para><b>It is what keeps the knob a rate.</b> One per hour is the tightest threshold that still
        /// describes a rate rather than an occurrence: on any window longer than an hour it means "more than
        /// one deadlock for every hour observed", so no setting reachable through this knob can restore the
        /// "any deadlock in the window is Critical" reading this band refuses (#3368). That reading is not a tighter
        /// threshold, it is a different claim, and it is unexpressible here by construction.</para>
        ///
        /// <para>A fleet where one deadlock an hour genuinely is the alarm can still say so; a fleet with a
        /// deliberate retry-on-deadlock design raises instead, which is the direction the field asked
        /// for.</para>
        /// </summary>
        public const double DeadlockRatePerHourFloor = 1.0;

        /// <summary>
        /// The CEILING both deadlock-rate knobs clamp to, so the knob stays a threshold rather than becoming
        /// an undisclosed off switch — <c>create_mute_rule</c> silences a signal visibly, is scoped, expires
        /// and is listed; a threshold parked out of reach reports nothing about what it suppressed.
        ///
        /// <para>1,000 per hour is an order of magnitude above the worst hour in the measured distribution
        /// (102). A server deadlocking faster than that is doing little else, and the CPU and blocking bands
        /// reach it first regardless.</para>
        /// </summary>
        public const double DeadlockRatePerHourCeiling = 1000.0;

        /* ── the settable blocking band (#6927) ── */

        /// <summary>
        /// The FLOOR the settable blocking rate tiers clamp to (#6927): one event per hour, for the reason
        /// <see cref="DeadlockRatePerHourFloor"/> gives. It keeps a tier a rate, and it keeps zero and
        /// negative values, which would band every window Critical, out of the classifier.
        /// </summary>
        public const double BlockingRatePerHourFloor = 1.0;

        /// <summary>The CEILING the settable blocking rate tiers clamp to (#6927), so a tier stays a threshold and
        /// not an undisclosed off switch. The worst measured server-hour held 232 reports, so 10,000 is far
        /// above anything real.</summary>
        public const double BlockingRatePerHourCeiling = 10000.0;

        /// <summary>The FLOOR the settable blocking wait tiers clamp to, seconds (#6927). A tier of zero would
        /// band every block Critical.</summary>
        public const double BlockingWaitSecondsFloor = 1.0;

        /// <summary>The CEILING the settable blocking wait tiers clamp to, seconds (#6927): one day.</summary>
        public const double BlockingWaitSecondsCeiling = 86400.0;
    }

    /// <summary>
    /// The settable tiers of the blocking band (#6927): blocking waits per hour and the longest single block in
    /// seconds, each with a Warning and a Critical bar. The same shape as <see cref="DeadlockRateThresholds"/>:
    /// the store holds what the operator set, these accessors clamp on read, and a <c>default</c> struct
    /// (every field zero) clamps to the floors rather than to zero.
    ///
    /// <para><b>Defaults are today's constants</b> (<see cref="ServerHealthThresholds.BlockingWarnPerHour"/> and
    /// its three siblings), so a store that never set them bands exactly as every build before this one
    /// did. Lite has no store and keeps the constants.</para>
    ///
    /// <para>Like the deadlock pair, the critical bar is not floored at the warning bar here, so a hand-edited
    /// pair reads as written. The writers refuse a pair with critical below warn.</para>
    /// </summary>
    public readonly record struct BlockingBandThresholds(
        double WarnPerHourRaw,
        double CriticalPerHourRaw,
        double WarnWaitSecondsRaw,
        double CriticalWaitSecondsRaw,
        double WarnSnapshotWaitSecondsRaw = 0,
        double CriticalSnapshotWaitSecondsRaw = 0)
    {
        /// <summary>Warning bar, blocking waits per hour, clamped.</summary>
        public double WarnPerHour => Clamp(WarnPerHourRaw, ServerHealthThresholds.BlockingRatePerHourFloor, ServerHealthThresholds.BlockingRatePerHourCeiling);

        /// <summary>Critical bar, blocking waits per hour, clamped independently of the warning bar.</summary>
        public double CriticalPerHour => Clamp(CriticalPerHourRaw, ServerHealthThresholds.BlockingRatePerHourFloor, ServerHealthThresholds.BlockingRatePerHourCeiling);

        /// <summary>Warning bar, longest block in seconds, clamped.</summary>
        public double WarnWaitSeconds => Clamp(WarnWaitSecondsRaw, ServerHealthThresholds.BlockingWaitSecondsFloor, ServerHealthThresholds.BlockingWaitSecondsCeiling);

        /// <summary>Critical bar, longest block in seconds, clamped independently of the warning bar.</summary>
        public double CriticalWaitSeconds => Clamp(CriticalWaitSecondsRaw, ServerHealthThresholds.BlockingWaitSecondsFloor, ServerHealthThresholds.BlockingWaitSecondsCeiling);

        /// <summary>#7028: Warning bar, the largest blocked wait summed across one DMV snapshot, seconds (the
        /// <c>Blocking Wait Time</c> alert's measure). 0 means the tier is off, which is what a bar of 0 means on
        /// the alert; any other value is clamped to 1 through 86400.</summary>
        public double WarnSnapshotWaitSeconds => ClampOptional(WarnSnapshotWaitSecondsRaw);

        /// <summary>#7028: Critical bar for the snapshot arm, seconds. 0 means the tier is off. Clamped
        /// independently of the warning bar.</summary>
        public double CriticalSnapshotWaitSeconds => ClampOptional(CriticalSnapshotWaitSecondsRaw);

        /// <summary>Today's constants: what a store at its V228 column defaults hands the band. The snapshot arm
        /// (#7028) is off (0), because the alert's own bar defaults to off.</summary>
        public static BlockingBandThresholds Default => new(
            ServerHealthThresholds.BlockingWarnPerHour,
            ServerHealthThresholds.BlockingCriticalPerHour,
            ServerHealthThresholds.BlockingWarnWaitSeconds,
            ServerHealthThresholds.BlockingCriticalWaitSeconds,
            0,
            0);

        private static double ClampOptional(double value) =>
            double.IsNaN(value) || value <= 0
                ? 0
                : Math.Clamp(value, ServerHealthThresholds.BlockingWaitSecondsFloor, ServerHealthThresholds.BlockingWaitSecondsCeiling);

        private static double Clamp(double value, double floor, double ceiling) =>
            double.IsNaN(value) ? floor : Math.Clamp(value, floor, ceiling);
    }

    /// <summary>
    /// The two settable tiers of the deadlock RATE band (#3368) — deadlocks per hour, normalised over the
    /// window the count was taken from, so one pair of numbers means the same thing on a one-hour read and a
    /// 24-hour one.
    ///
    /// <para><b>Raw in, clamped out.</b> The store holds what the operator set and
    /// <c>get_alert_settings</c> reports it back; these accessors clamp to
    /// <see cref="ServerHealthThresholds.DeadlockRatePerHourFloor"/> ..
    /// <see cref="ServerHealthThresholds.DeadlockRatePerHourCeiling"/> on read, the split
    /// <c>DarlingAlertSettings</c> uses for its own knobs. A hand-edited row cannot drive a nonsense
    /// threshold, and a <c>default</c> struct — every field zero — clamps to the floor rather than to zero,
    /// which would band every measured deadlock Critical.</para>
    ///
    /// <para><b>The critical tier is not floored at the warning tier.</b> Set below it, every fire is
    /// Critical and the Warning tier is empty, which is a coherent reading of what an operator who set it
    /// there asked for — where a <c>Math.Max</c> would silently band on a number no surface reports.</para>
    /// </summary>
    /// <param name="WarnPerHourRaw">The stored warning tier, before clamping.</param>
    /// <param name="CriticalPerHourRaw">The stored critical tier, before clamping.</param>
    public readonly record struct DeadlockRateThresholds(double WarnPerHourRaw, double CriticalPerHourRaw)
    {
        /// <summary>The warning tier the band evaluates, clamped.</summary>
        public double WarnPerHour => Clamp(WarnPerHourRaw);

        /// <summary>The critical tier the band evaluates, clamped independently of the warning tier.</summary>
        public double CriticalPerHour => Clamp(CriticalPerHourRaw);

        /// <summary>The shipped pair — what a store at its V120 column defaults hands the band, and what a
        /// bundle that declares no thresholds is banded on.</summary>
        public static DeadlockRateThresholds Default => new(
            ServerHealthThresholds.DeadlockWarnPerHourDefault,
            ServerHealthThresholds.DeadlockCriticalPerHourDefault);

        private static double Clamp(double value) =>
            double.IsNaN(value)
                ? ServerHealthThresholds.DeadlockRatePerHourFloor
                : Math.Clamp(
                    value,
                    ServerHealthThresholds.DeadlockRatePerHourFloor,
                    ServerHealthThresholds.DeadlockRatePerHourCeiling);
    }

    /// <summary>
    /// The raw per-metric inputs a server card bands on — no brushes, no store, no display strings. Every field
    /// is a value the collectors already produced; <see cref="ServerHealthClassifier"/> reduces them to the six
    /// per-metric bands, the card's overall band, and the fleet score. Both the service-side cross-server reader
    /// and the WPF viewer's <c>ServerSummaryItem</c> build this and hand it to the classifier, so the thresholds
    /// live in exactly one place.
    /// </summary>
    public readonly record struct ServerHealthMetrics
    {
        /// <summary>Total non-idle CPU (SQL + other-process, or the Performance Insights instance total),
        /// or null with no snapshot. It is what the CPU band evaluates only where its denominator is FIXED
        /// — see <see cref="CapacityUtilizationPercent"/>.</summary>
        public double? CpuPercentForAlert { get; init; }

        /// <summary>Percent of the CONFIGURED capacity ceiling in use (#3281) — Aurora Serverless v2's
        /// <c>os.general.acuUtilization.avg</c>. The figure the CPU band evaluates when
        /// <see cref="CpuPercentForAlert"/>'s denominator is an allocation that MOVES, which is every
        /// instance in the measured fleet. Null where none was recorded, and a null bands Unknown rather
        /// than Healthy: nothing measured the headroom for that minute.</summary>
        public double? CapacityUtilizationPercent { get; init; }

        /// <summary>Which collector produced <see cref="CpuPercentForAlert"/> — the fact that decides
        /// whether its denominator moves, and so which of the two percentages above the band may read
        /// (#3281). Its default arm is <see cref="FleetCpuSource.NotCollected"/>, so a bundle built by a
        /// path that sets no reading cannot land on an arm meaning "measured".</summary>
        public FleetCpuSource CpuSource { get; init; }

        /// <summary>True when the resource semaphore shows grant waiters, timeouts, or forced grants;
        /// <c>null</c> when this target has no resource-semaphore source at all (#3272 — every PostgreSQL
        /// target). Nullable for the reason <see cref="TotalThreads"/> is: <c>false</c> is a MEASUREMENT
        /// meaning the semaphore is calm, and a target with nothing to read must not be able to make
        /// it.</summary>
        public bool? HasMemoryPressure { get; init; }

        /// <summary>Blocking events in the window, or <c>null</c> when this target has no blocking source
        /// the card reads (#3272). Same reasoning as <see cref="HasMemoryPressure"/>: <c>0</c> is a
        /// measured quiet window.</summary>
        public int? BlockingCount { get; init; }

        /// <summary>#7616: on a PostgreSQL target, how many blocking captures ran in the window (the denominator of
        /// <see cref="BlockingCount"/>, which is how many of them saw any blocking). <c>null</c> on SQL Server, whose
        /// count is blocked waits. When it is set, the blocking band is
        /// <see cref="ServerHealthClassifier.PostgresBlockingSeverity"/>, a share of the captures actually taken.</summary>
        public long? BlockingCapturesTaken { get; init; }

        /// <summary>The worst blocking wait in the window, in seconds.</summary>
        public double MaxBlockedSeconds { get; init; }

        /// <summary>
        /// How long the window <see cref="BlockingCount"/> was counted over (#3539 A3) — the denominator of
        /// the blocking rate the count arm evaluates. The <see cref="DeadlockWindow"/> discipline, verbatim:
        /// <see cref="TimeSpan.Zero"/> means no window was declared and
        /// <see cref="ServerHealthClassifier.BlockingSeverity"/> refuses to compute a rate from it.
        ///
        /// <para>A property of its own rather than a reuse of the deadlock window, even though every
        /// production bundle fills both from the one variable that windowed both reads: each count carries
        /// its own denominator on its own terms, so a future surface that windows the two differently
        /// cannot silently band one count over the other's span. The rung census pins that every
        /// production bundle declares both.</para>
        /// </summary>
        public TimeSpan BlockingWindow { get; init; }

        /// <summary>#7028: the blocking band's snapshot arm value, in seconds, or <c>null</c> when this path carries
        /// none (Lite, and any bundle built before the arm existed). The largest total blocked wait of one DMV
        /// snapshot in the window, after the Blocking Wait Time alert's persistence gate, the alert's own measure.
        /// The arm runs only when this is not null and a snapshot tier is above 0.</summary>
        public double? PeakSnapshotWaitSeconds { get; init; }

        /// <summary>Deadlocks in the window, or <c>null</c> when this target has no deadlock source the
        /// card reads (#3272). Same reasoning as <see cref="HasMemoryPressure"/>.</summary>
        public int? DeadlockCount { get; init; }

        /// <summary>
        /// How long the window <see cref="DeadlockCount"/> was counted over (#3368) — the denominator of the
        /// deadlock rate the band evaluates.
        ///
        /// <para><b>A measurement property, so its <c>default</c> has to be unusable.</b>
        /// <see cref="TimeSpan.Zero"/> means no window was declared, and
        /// <see cref="ServerHealthClassifier.DeadlockSeverity"/> refuses to compute a rate from it rather
        /// than dividing by zero or reading it as "none per hour" — which would paint a green dot on a
        /// server that deadlocked. It is the <see cref="FleetCpuSource.NotCollected"/> discipline: a bundle
        /// built by a path that declares no window cannot land on an arm meaning "measured".</para>
        ///
        /// <para>Populated on the count's own terms: a bare deadlock count means different things over an
        /// hour and over a week. <see cref="MaxBlockedSeconds"/> needs no window because a wait duration
        /// carries its own scale; the blocking COUNT does need one, and carries it as
        /// <see cref="BlockingWindow"/> (#3539 A3).</para>
        /// </summary>
        public TimeSpan DeadlockWindow { get; init; }

        /// <summary>
        /// The store's deadlock-rate tiers (#3368), or <c>null</c> to band on the shipped pair.
        ///
        /// <para>Null is the unsupplied-seam fallback its #3297 sibling uses, so a path built before the
        /// knobs existed behaves like a store at its V120 defaults rather than banding on zeros.
        /// <c>DeadlockRateBandRungTests.EveryProductionMetricBundleDeclaresTheWindowAndTheTiers</c> is what
        /// stops a PRODUCTION path taking that fallback: on a store whose tiers were raised, a bundle that
        /// left this null would band on numbers <c>get_alert_settings</c> does not report — the "the setting
        /// did not stick" reading.</para>
        /// </summary>
        public DeadlockRateThresholds? DeadlockRateThresholds { get; init; }

        /// <summary>The blocking band's four tiers (#6927), or <c>null</c> for today's constants
        /// (<see cref="BlockingBandThresholds.Default"/>). A Darling path with a store hands the
        /// <c>config_alert_settings</c> values in so the card, the Overview tab, the calendar and the fleet
        /// sweep band on what the operator set. Lite has no such knobs and leaves it null.</summary>
        public BlockingBandThresholds? BlockingBandThresholds { get; init; }

        /// <summary>#7561: true when an identity column on this server is at or past the critical bar (an insert that will fail). It is not a
        /// seventh metric: <see cref="MetricSeverities"/> and <see cref="ServerHealthClassifier.MeasuredMetricCounts"/> do not see it. It raises
        /// <see cref="ServerHealthClassifier.OverallMetricSeverity"/> to Critical and counts as one Critical in <see cref="ServerHealthClassifier.FleetHealthScore"/>,
        /// so the dot, the strip counts, the severity sort and the MCP reply agree with the tile.</summary>
        public bool IdentityCapacityCritical { get; init; }

        /// <summary>#7647: true when a database on this server is in a state the Database State alert grades Critical (SUSPECT, RECOVERY_PENDING, EMERGENCY) in both of
        /// the two newest snapshots. Like <see cref="IdentityCapacityCritical"/> it is not one of the six metrics: it raises
        /// <see cref="ServerHealthClassifier.OverallMetricSeverity"/> to Critical and counts as one Critical in <see cref="ServerHealthClassifier.FleetHealthScore"/>. A server whose
        /// database state is not collected leaves it false, which is "no reading", not "healthy": the card says not collected for that part.</summary>
        public bool DatabaseStateCritical { get; init; }

        /// <summary>#10161: true when this server, as an availability group primary, has a replica the AG health read grades Warning or worse in its newest
        /// fresh sample (a disconnected secondary, a replica that is not healthy). It is not one of the six metrics and never Critical: a disconnected secondary
        /// is not the primary down. It lifts <see cref="ServerHealthClassifier.OverallMetricSeverity"/> to at least Warning and counts as one Warning in
        /// <see cref="ServerHealthClassifier.FleetHealthScore"/>. No AG sample, or a stale one, leaves it false.</summary>
        public bool AgReplicaUnhealthy { get; init; }

        /// <summary>Worker-thread ceiling (max_workers_count), or null with no scheduler snapshot (e.g. Azure SQL DB).</summary>
        public int? TotalThreads { get; init; }

        /// <summary>Worker threads the ceiling leaves after the current workers, never below 0, or null with no scheduler
        /// snapshot. Shown, not banded: current workers include idle pooled workers (#8778).</summary>
        public int? AvailableThreads { get; init; }

        /// <summary>Runnable tasks waiting for a CPU (total_runnable_tasks_count).</summary>
        public int ThreadsWaitingForCpu { get; init; }

        /// <summary>Requests starved of a worker thread (total_work_queue_count).</summary>
        public long RequestsWaitingForThreads { get; init; }

        /// <summary>Collectors whose 7-day band is FAILING (no success in over 24h).</summary>
        public int FailedCollectorCount { get; init; }

        /// <summary>
        /// How many collectors were banded at all for this server in the same health window (#3539 A8d) —
        /// every row of the per-collector aggregate, whatever band it landed on — the denominator that
        /// turns <see cref="FailedCollectorCount"/> into a share. Zero means no denominator was declared;
        /// <see cref="ServerHealthClassifier.CollectorSeverity"/> then bands a non-zero failing count
        /// Warning and never Critical, the fail-away-from-Healthy reading every undeclared denominator
        /// here takes — and a ZERO failing count Unknown rather than Healthy (#3539 A6), because with no
        /// collector banded there was nothing that could have failed.
        /// </summary>
        public int CollectorCount { get; init; }
    }

    /// <summary>
    /// Whether a card's SQL-Server-DMV-sourced metric readings are measurements at all, for this target's
    /// engine (#3272) — the ONE place that decision is made, so the service's fleet card and the viewer's
    /// Overview card cannot disagree about whether a zero means anything.
    ///
    /// <para><b>Why these travel together.</b> The memory-pressure and blocking rows on a card come from
    /// <c>v_memory_grant_stats</c> and <c>v_blocked_process_reports</c> / <c>v_dmv_blocking_snapshots</c> —
    /// SQL Server captures, neither of which a PostgreSQL target has a single row in. The per-metric reads
    /// therefore hand the card zeros, and a zero is indistinguishable from a genuinely calm SQL Server.
    /// Threads already escaped this because its ceiling is nullable and CPU escaped it in #3267; these had
    /// no way to say "not measured" at all. Deadlocks were the third member until #3539 gave the PostgreSQL
    /// card its own count (the <c>pg_stat_database.deadlocks</c> counter, differenced over the window), at
    /// which point the reading has a source on both engines and no longer passes through here. That arm
    /// carries its own measured/not-measured test instead — whether at least one difference was taken in
    /// the window — because a difference of fewer than two samples is not a zero, where a <c>COUNT(*)</c>
    /// over an event table is; the two fleet readers hold that decision beside the read.</para>
    ///
    /// <para><b>Blocking left this set in #7616.</b> A PostgreSQL target's blocking IS collected (<c>pg_blocking</c>) as per-minute SAMPLES of
    /// <c>pg_stat_activity</c>, a different unit from SQL Server's blocked-process report: a waiter seen in three consecutive captures is one
    /// wait observed three times. So the PostgreSQL card does not borrow SQL Server's wait count. It counts the captures in the window that
    /// saw any blocking, and <see cref="ServerHealthClassifier.PostgresBlockingSeverity"/> bands that count per hour against the same
    /// store tiers, with no longest-wait arm. A target with no capture in the window is still not measured: Unknown, never a 0 (#7654).
    /// The <c>lock_wait</c> log-event family (#3601) remains the event-grain evidence a future report-rate arm could read.</para>
    ///
    /// <para><b>It names the ENGINE, not the collector state.</b> A SQL Server whose deadlock collector is
    /// permission-denied also reads zero, and that stays Healthy here on purpose: #3017 routed that case to
    /// <c>failed_collector_count</c> / <see cref="ServerHealthClassifier.CollectorSeverity"/> and the fleet
    /// coverage block, which is where a fixable gap belongs. This distinguishes only the structural case,
    /// where no grant, collector run or upgrade of the monitored server produces the number.</para>
    /// </summary>
    public static class ServerMetricSources
    {
        /// <summary>
        /// The reading as measured, or <c>null</c> when this target's engine has no source behind it.
        /// Generic over the reading's own type because the metrics are a <c>bool</c> and an <c>int</c>,
        /// and the DECISION is the same for both — one function rather than two that could drift.
        /// </summary>
        /// <param name="reading">What the SQL Server metric read produced (a zero, for a target with no rows).</param>
        /// <param name="isPostgres">Whether the store SAYS this target is PostgreSQL. Absence of an engine
        /// token is false, matching <c>MonitoredEngineKind.IsPostgres</c>'s asymmetry: a row no connect has
        /// stamped keeps the SQL Server reading rather than being told its metrics do not exist.</param>
        public static T? DmvSourced<T>(T reading, bool isPostgres)
            where T : struct =>
            isPostgres ? null : reading;
    }

    /// <summary>
    /// The single, app-agnostic source of truth for a server's per-metric health bands, its overall card band,
    /// the collection-freshness band, and the fleet-ranking score. Reproduces the Dashboard's <c>ServerHealthStatus</c>
    /// CASE logic exactly. Pure + static so every host (web, MCP tool, WPF viewer) bands identically and the whole
    /// decision table is unit-testable without a store (#1562).
    /// </summary>
    public static class ServerHealthClassifier
    {
        /// <summary>
        /// Classify how fresh the newest collection is. Pure over (last-collection, now). Both instants are UTC
        /// (the store is naive UTC; <paramref name="nowUtc"/> is <see cref="DateTime.UtcNow"/>), so the
        /// subtraction is a true elapsed-time regardless of Kind.
        /// </summary>
        public static ServerFreshness ClassifyFreshness(DateTime? lastCollectionUtc, DateTime nowUtc)
        {
            if (!lastCollectionUtc.HasValue)
            {
                return ServerFreshness.NeverCollected;
            }

            var age = nowUtc - lastCollectionUtc.Value;
            if (age > ServerHealthThresholds.OfflineThreshold)
            {
                return ServerFreshness.Offline;
            }

            if (age > ServerHealthThresholds.StaleThreshold)
            {
                return ServerFreshness.Stale;
            }

            return ServerFreshness.Fresh;
        }

        /// <summary>
        /// Classify freshness from a newest-collection read that could only see collections from
        /// <paramref name="searchedFromUtc"/> on (#3935, #3967): the ladder above, except where that read's
        /// null is not the ladder's "never".
        ///
        /// <para><b>Why a null can mean two things.</b> A read with a window drops a server that went quiet
        /// before the window, and a read with no window drops one whose rows retention has purged. Both come
        /// back null, and to the ladder above a null is <see cref="ServerFreshness.NeverCollected"/>, so a server
        /// dark for longer than the read could see was called "Awaiting first collection" — the fleet card after
        /// its 48 hours (#3935), and every surface that reads the collection log with no window once the
        /// store's retention had dropped a long-dark server's history (#3967).</para>
        ///
        /// <para><b>The rule.</b> A newest collection bands exactly as the ladder bands it. With none, the
        /// server's registration decides: registered before <paramref name="searchedFromUtc"/>, it is Offline;
        /// registered at or after it, the ladder's never-collected reading stands, and that half is exact. A
        /// registration is written when collection can first begin (Darling's registry row at the first
        /// successful connect, Lite's server entry when it is added), so a server registered inside what the
        /// read could see could only have collected inside it, and the read found nothing. Registered before
        /// it, the server had time to collect and has sent nothing the read could see: Offline is the word, and
        /// it is what a read that could see all of history says whenever the server did once collect. A server
        /// whose collectors all fail (#8464) has no successful collection and reads by this same rule here; the
        /// overload that takes <c>attempted</c> tells it from one that has not been tried.</para>
        ///
        /// <para><b>No registration keeps the ladder's reading</b>, because nothing then says when collection
        /// could have begun. That is also the reading a caller gets by passing null for a server its read did
        /// not report at all: an absence of evidence never becomes a red Offline.</para>
        /// </summary>
        /// <param name="lastCollectionUtc">The newest collection the read found, or null when it found none.</param>
        /// <param name="registeredAtUtc">When the server was registered for collection, or null when unknown.</param>
        /// <param name="searchedFromUtc">The earliest instant the read could have found a collection at: a
        /// windowed read's lower bound, or the retention horizon of a read with no window.</param>
        /// <param name="nowUtc">The reference instant the ladder measures age from.</param>
        public static ServerFreshness ClassifyFreshness(
            DateTime? lastCollectionUtc,
            DateTime? registeredAtUtc,
            DateTime searchedFromUtc,
            DateTime nowUtc) =>
            !lastCollectionUtc.HasValue && registeredAtUtc.HasValue && registeredAtUtc.Value < searchedFromUtc
                ? ServerFreshness.Offline
                : ClassifyFreshness(lastCollectionUtc, nowUtc);

        /// <summary>
        /// The freshness ladder with the service's own connection answer folded in (#7590). A server whose connect has failed
        /// (<paramref name="connectDownSinceUtc"/> is the first failure of the current outage, stored on the registry) is
        /// <see cref="ServerFreshness.Offline"/> at once: the service has no connection to it, so no collector can run, and waiting out
        /// <see cref="ServerHealthThresholds.OfflineThreshold"/> only shows green tiles for up to 30 minutes. A server with no failed
        /// connect keeps the age rule untouched, including the 30 minute wait #2794 measured, because a quiet server with nothing failed is
        /// a different thing from one that cannot be reached. Every surface that bands from the registry calls this one function.
        /// </summary>
        public static ServerFreshness ClassifyFreshness(
            DateTime? lastCollectionUtc,
            DateTime? registeredAtUtc,
            DateTime searchedFromUtc,
            DateTime nowUtc,
            DateTime? connectDownSinceUtc) =>
            EffectiveConnectDownSince(lastCollectionUtc, connectDownSinceUtc).HasValue
                ? ServerFreshness.Offline
                : ClassifyFreshness(lastCollectionUtc, registeredAtUtc, searchedFromUtc, nowUtc);

        /// <summary>
        /// The registration rule with the log's failed rows folded in (#8464). A collector writes a row for every attempt, so a server
        /// with no successful collection falls into two kinds: one whose collectors have run and all failed (a login that connects but
        /// lacks VIEW SERVER STATE writes a PERMISSIONS row per collector per cycle), and one no collector has reached yet. With
        /// <paramref name="attempted"/> true and no successful collection the server is <see cref="ServerFreshness.Offline"/> at once:
        /// it has been tried and nothing arrives, whatever its registration's age, and the fleet card, <c>list_servers</c>, the Overview
        /// card, the sidebar dot, the Admin grid and every offline note say the same word for it. With no row at all the rule above
        /// stands, so a server that has not been tried stays awaiting its first collection, and one whose whole history retention
        /// dropped reads Offline from its registration. A newest collection bands as the ladder bands it, whatever the flag.
        /// </summary>
        /// <param name="attempted">Whether the log holds any collector row for the server, a failed one included; the cycle and
        /// analysis-pass rows are not collector runs and do not count.</param>
        public static ServerFreshness ClassifyFreshness(
            DateTime? lastCollectionUtc,
            DateTime? registeredAtUtc,
            DateTime searchedFromUtc,
            DateTime nowUtc,
            bool attempted) =>
            !lastCollectionUtc.HasValue && attempted
                ? ServerFreshness.Offline
                : ClassifyFreshness(lastCollectionUtc, registeredAtUtc, searchedFromUtc, nowUtc);

        /// <summary>
        /// <see cref="ClassifyFreshness(DateTime?, DateTime?, DateTime, DateTime, bool)"/> with the service's connection answer folded in
        /// (#7590), the one function every surface that bands from the registry and the collection log calls.
        /// </summary>
        public static ServerFreshness ClassifyFreshness(
            DateTime? lastCollectionUtc,
            DateTime? registeredAtUtc,
            DateTime searchedFromUtc,
            DateTime nowUtc,
            DateTime? connectDownSinceUtc,
            bool attempted) =>
            EffectiveConnectDownSince(lastCollectionUtc, connectDownSinceUtc).HasValue
                ? ServerFreshness.Offline
                : ClassifyFreshness(lastCollectionUtc, registeredAtUtc, searchedFromUtc, nowUtc, attempted);

        /// <summary>
        /// The stored failed-connect flag, or null once a collection newer than it proves a later connect worked (#7590). The flag is cleared by
        /// one write per connect that is allowed to fail, and a server that is collecting again must not read Offline for the rest of the session
        /// because that write was lost: the age rule heals itself, so this does too. Every reader that takes <c>connect_down_since</c> from the
        /// registry passes it through here with the newest collection it holds, and a surface with no collection time of its own is sent the
        /// resolved value (the web reads the fleet card).
        /// </summary>
        public static DateTime? EffectiveConnectDownSince(DateTime? lastCollectionUtc, DateTime? connectDownSinceUtc) =>
            connectDownSinceUtc.HasValue && lastCollectionUtc.HasValue && lastCollectionUtc.Value > connectDownSinceUtc.Value
                ? null
                : connectDownSinceUtc;

        /// <summary>
        /// The reason a failed connect puts on a card, in place of "collection stale" or "no recent collection" (#7590):
        /// <c>Server unreachable since 2026-11-04 14:03 UTC</c>, then the last connect error when one is stored. The time is UTC
        /// because the store is, and a surface that wants local time formats the stored instant itself.
        /// </summary>
        public static string UnreachableReason(DateTime sinceUtc, string? lastError)
        {
            var text = "Server unreachable since " + sinceUtc.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture) + " UTC";
            return string.IsNullOrWhiteSpace(lastError) ? text : text + ": " + lastError.Trim();
        }

        /// <summary>The <c>status</c> word of a <c>list_servers</c> row for a server whose data collection is turned off (#9087). It is the word
        /// Lite's window shows for the same setting (<c>ServerCardStatus.Disabled</c>).</summary>
        public const string DisabledServerStatus = "Disabled";

        /// <summary>The <c>reason</c> of that row (#9087): collection is off, and the tools that read collected data answer only for the servers listed with another status.</summary>
        public const string DisabledServerReason = "Data collection is turned off for this server, so the tools that read collected data answer only for the servers listed with another status.";

        /// <summary>
        /// What Collection Health says while a server's connect has failed (#7590): collection is waiting on the connection, since when,
        /// the last error (<see cref="UnreachableReason"/>), and when the service tries the connect next. A retry time already past reads
        /// <c>due now</c>: the service has not stored the next attempt yet. No stored time says nothing about the retry.
        /// </summary>
        public static string WaitingOnConnectionText(DateTime sinceUtc, string? lastError, DateTime? nextAttemptUtc, DateTime nowUtc)
        {
            /* A SQL Server error text usually ends with its own period ("Login failed for user 'x'."): a second one reads as a typo. */
            var reason = UnreachableReason(sinceUtc, lastError);
            var text = "Collection is waiting on the connection: the service cannot connect to this server, so no collector is running. " + reason + (reason.EndsWith('.') ? string.Empty : ".");
            if (!nextAttemptUtc.HasValue)
            {
                return text;
            }

            return text + " Next retry " + (nextAttemptUtc.Value <= nowUtc
                ? "is due now."
                : "at " + nextAttemptUtc.Value.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + " UTC.");
        }

        /// <summary>
        /// The <c>server_connection</c> block <c>get_collection_health</c> carries while a server is unreachable (#7590), the one shape for both
        /// SKUs: Darling builds it from the stored failed connect, Lite from its in-process connection check. <paramref name="nextAttemptUtc"/> is
        /// null where no retry time exists (Lite re-checks on its own interval and stores none). The collector rows beside it are the last runs from
        /// before the connection failed, and the sentence says so when there are any.
        /// </summary>
        public static object ServerConnectionBlock(DateTime sinceUtc, string? lastError, DateTime? nextAttemptUtc, DateTime nowUtc, bool hasCollectorRows) => new
        {
            status = "waiting_on_connection",
            since = sinceUtc.ToString("o", System.Globalization.CultureInfo.InvariantCulture),
            last_connect_error = lastError,
            /* The retry decision, UTC; null when none is stored. */
            next_connect_attempt = nextAttemptUtc?.ToString("o", System.Globalization.CultureInfo.InvariantCulture),
            message = WaitingOnConnectionText(sinceUtc, lastError, nextAttemptUtc, nowUtc)
                + (hasCollectorRows ? " The collector rows are the last runs from before the connection failed." : ""),
        };

        /// <summary>
        /// How a tile reads while its server is unreachable: the values are the last collected ones, and this says so with their age
        /// (<c>last known, 12 min ago</c>).
        /// </summary>
        public static string LastKnownLabel(DateTime? lastCollectionUtc, DateTime nowUtc)
        {
            if (!lastCollectionUtc.HasValue)
            {
                return "no last known value";
            }

            var age = nowUtc - lastCollectionUtc.Value;
            if (age < TimeSpan.Zero)
            {
                age = TimeSpan.Zero;
            }

            var words = age.TotalMinutes < 1 ? "under a minute"
                : age.TotalHours < 1 ? ((int)age.TotalMinutes).ToString(System.Globalization.CultureInfo.InvariantCulture) + " min"
                : age.TotalDays < 1 ? ((int)age.TotalHours).ToString(System.Globalization.CultureInfo.InvariantCulture) + " h"
                : ((int)age.TotalDays).ToString(System.Globalization.CultureInfo.InvariantCulture) + " d";
            return "last known, " + words + " ago";
        }

        /// <summary>
        /// CPU band: &gt;= 95% Critical, &gt;= 80% Warning; nothing bandable Unknown. One ladder, applied to
        /// whichever percentage is a fraction of a capacity that does not move.
        ///
        /// <para><b>The cutoffs are stated against a QUANTITY, not against a source</b> (#3267), and
        /// #3281 is the finding that the quantity was wrong on one of the two arms. SQL Server's arm is
        /// <c>100 - SystemIdle</c> from the <c>SCHEDULER_MONITOR</c> ring buffer — percent of a FIXED host,
        /// averaged over one minute, so 80 there means "this host is approaching saturation" and the ladder
        /// reads it directly.</para>
        ///
        /// <para><b>The Performance Insights arm bands on CAPACITY HEADROOM instead.</b> PI's
        /// <c>os.cpuUtilization.total.avg</c> is percent of the capacity CURRENTLY ALLOCATED, and all 153
        /// Aurora PostgreSQL instances in the measured fleet are <c>db.serverless</c>, where the allocation
        /// is re-sized continuously — so a one-vCPU instance reads exactly <c>100.0</c> with <c>idle</c>
        /// exactly <c>0.0</c> whenever one core stays busy for a minute, which is the routine trigger for
        /// scaling up. Measured at one such minute: <b>4 of 12 configured ACUs, 33% of the ceiling</b>. The
        /// ladder therefore reads <c>os.general.acuUtilization.avg</c> on this arm, where 100% means the
        /// configured ceiling really is reached. Nothing about the raw reading is miscollected and it stays
        /// collected and shown — it answers "was a core pinned" — it simply is not the saturation
        /// signal.</para>
        ///
        /// <para><b>Where no capacity reading exists the band is Unknown, never Healthy.</b> That is the
        /// rule #3271 set for this same card, and the fallback-to-raw-CPU shape would silently band
        /// percent-of-allocated as saturation. It does mean a hypothetical PROVISIONED instance — whose
        /// raw reading IS a fraction of fixed capacity — bands Unknown rather than on that reading, because
        /// an absent ACU sample cannot be told apart from a serverless instance PI had no capacity sample
        /// for; the measured fleet has no such population, and Unknown is the honest reading of "we do not
        /// know what this percentage is a fraction of".</para>
        ///
        /// <para>Which percentage is bandable is <see cref="FleetCpuProvenance.CpuBandInputPercent"/>'s
        /// decision rather than a branch here, because both cards also report the figure that decided.
        /// CloudWatch's <c>CPUUtilization</c> is still not the source: measured on one instance over one
        /// window at 6.8% against PI's 16.8% (see <c>PgCpuUtilizationCollector</c>).</para>
        /// </summary>
        /// <param name="cpuPercentForAlert">Total non-idle CPU, from whichever collector has it.</param>
        /// <param name="capacityUtilizationPercent">Percent of the configured capacity ceiling in use, or
        /// null where none was recorded.</param>
        /// <param name="cpuSource">Which collector produced the reading. Required rather than defaulted:
        /// a caller that kept the old single-argument call would compile and silently band a serverless
        /// instance's percent-of-allocated as saturation again, which is the entire defect.</param>
        public static HealthSeverity CpuSeverity(
            double? cpuPercentForAlert,
            double? capacityUtilizationPercent,
            FleetCpuSource cpuSource)
        {
            var banded = FleetCpuProvenance.CpuBandInputPercent(
                cpuPercentForAlert, capacityUtilizationPercent, cpuSource);

            if (!banded.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            if (banded >= ServerHealthThresholds.CpuCriticalPercent)
            {
                return HealthSeverity.Critical;
            }

            if (banded >= ServerHealthThresholds.CpuWarningPercent)
            {
                return HealthSeverity.Warning;
            }

            return HealthSeverity.Healthy;
        }

        /// <summary>Memory band — Critical on any resource-semaphore pressure, else Healthy; no source
        /// Unknown (#3272).
        ///
        /// <para><b>The Unknown arm is not cosmetic.</b> This band is read off
        /// <c>v_memory_grant_stats</c>, a SQL Server DMV capture a PostgreSQL target has no row in, so the
        /// zero counters such a card carried argued <c>false</c> and this returned <b>Healthy</b> — a
        /// positive claim of health about a metric nothing measured, rendered as a green dot. That is worse
        /// than the null it sat beside, and it is the same failure <see cref="CpuSeverity"/> and
        /// <see cref="ThreadsSeverity"/> already avoid by taking a nullable input.</para></summary>
        public static HealthSeverity MemorySeverity(bool? hasMemoryPressure)
        {
            if (!hasMemoryPressure.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            return hasMemoryPressure.Value ? HealthSeverity.Critical : HealthSeverity.Healthy;
        }

        /// <summary>
        /// Blocking waits per hour over <paramref name="window"/>, or <c>null</c> when the window
        /// is too short to normalise honestly (below <see cref="ServerHealthThresholds.BlockingRateMinimumWindow"/>,
        /// which includes a zero, negative or undeclared one) — <see cref="DeadlockRatePerHour"/>'s arithmetic
        /// over the blocking count (#3539 A3). Public for the same reason: both cards and the day cell REPORT
        /// the rate beside the count, because a band that reads a figure it does not show leaves "Blocking 7"
        /// against a Critical dot with no way to see which tier was crossed.
        /// </summary>
        public static double? BlockingRatePerHour(long blockingCount, TimeSpan window) =>
            RatePerHour(blockingCount, window, ServerHealthThresholds.BlockingRateMinimumWindow);

        /// <summary>
        /// Blocking band (#3539 A3): three arms, in this order — the longest single block's magnitude,
        /// then blocking waits per HOUR over the window against
        /// <see cref="ServerHealthThresholds.BlockingCriticalPerHour"/> / <see cref="ServerHealthThresholds.BlockingWarnPerHour"/>,
        /// then the wait arm's Warning bar; no source Unknown (#3272).
        ///
        /// <para><b>A rate on the count, because the count was window-scoped and the band was not.</b> The
        /// ladder this replaces read a raw count over a caller-chosen 1–168 hour window — <c>count &gt;= 5
        /// → Critical</c> — so five reports were Critical at a one-week read and Healthy at a one-hour read
        /// of the same server. Normalising removes the window from the answer, the way
        /// <see cref="DeadlockSeverity"/> did for deadlocks: one pair of tiers means the same condition on
        /// the MCP tool's <c>hours_back</c>, <c>/api/fleet</c>'s window, the viewer card's fixed hour, and —
        /// through the daily classifier — a calendar day and a fleet-sweep span. The tiers come off the
        /// 14-day distribution the tier constants cite: the quiet mode (1–4 reports an hour) bands Healthy
        /// by count; Critical sits at the lower edge of the storm mode.</para>
        ///
        /// <para><b>The wait arms are NOT normalised, and that is the point of having two kinds of arm.</b>
        /// The longest block in the window is a claim about one event's magnitude — 60 seconds blocked is
        /// 60 seconds blocked over any window — where a report count is a claim about frequency, which
        /// means nothing without its denominator. So the 60 s Critical arm fires whatever the rate (a
        /// rate-independent Critical, measured at 3 server-hours in 14 days), the 10 s Warning arm fires
        /// whatever the rate, and only the count is divided by the hours. On the measured fleet the median
        /// report waits 14 s, so Warning-by-blocking stays close to "any blocking" there; what changes is
        /// that Critical stops being reachable by a handful of reports.</para>
        ///
        /// <para><b>The unrateable arm fails away from Healthy, never into Critical</b> — #3368's rule. On a
        /// sub-hour or undeclared window the wait arms still apply (they need no denominator), and past them
        /// a non-zero count reads Warning: blocking demonstrably happened and no rate supports a Critical
        /// claim. A zero count on such a window reads Unknown, not Healthy — a window of no length measured
        /// nothing.</para>
        ///
        /// <para><b>What the count is, on each source.</b> The tiers were measured on
        /// <c>blocked_process_reports</c>; a card that falls back to the DMV blocking snapshots counts
        /// blocked-session snapshots instead (one per blocked session per collection cycle), a coarser unit
        /// on which the same numbers are conservative rather than calibrated — and there the wait arms,
        /// which read the same duration either way, carry the band.</para>
        ///
        /// <para>Compile-time constants, not store-backed knobs: the deadlock tiers' V120 knob is the
        /// precedent for making a threshold settable, and it is the shape this band would take if the
        /// field asks for it — a migration rung of its own, deliberately not ridden in on a re-banding.</para>
        /// </summary>
        /// <param name="blockingCountOrNullWhenUnmeasured">Blocking events counted in the window, or null where
        /// the engine has no blocking source behind the reading. The COUNT carries the measured/not-measured
        /// distinction on its own because a max wait means nothing without a population to have waited (see
        /// <see cref="MemorySeverity"/> for why the arm exists). A <c>long</c> for the daily classifier's
        /// day-scale roll-ups; every <c>int</c> caller widens implicitly.</param>
        /// <param name="maxBlockedSeconds">The longest single block in the window.</param>
        /// <param name="peakSnapshotWaitSeconds">#7028: the snapshot arm's value, the largest gated snapshot total
        /// in the window, in seconds, or null when the caller has none (Lite never passes it). The arm runs only
        /// when this is not null and a snapshot tier is above 0.</param>
        /// <param name="window">How long the count covers. Required rather than defaulted, for the reason
        /// <see cref="DeadlockSeverity"/>'s is: a caller that kept the old two-argument call would compile
        /// and silently band a bare count again, which is the entire defect.</param>
        public static HealthSeverity BlockingSeverity(
            long? blockingCountOrNullWhenUnmeasured,
            double maxBlockedSeconds,
            TimeSpan window,
            BlockingBandThresholds? thresholds = null,
            double? peakSnapshotWaitSeconds = null)
        {
            if (!blockingCountOrNullWhenUnmeasured.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            var arms = BlockingArmsFor(
                blockingCountOrNullWhenUnmeasured.Value,
                maxBlockedSeconds,
                window,
                thresholds ?? BlockingBandThresholds.Default,
                peakSnapshotWaitSeconds);

            if (arms.Wait == HealthSeverity.Critical
                || arms.Snapshot == HealthSeverity.Critical
                || arms.Rate == HealthSeverity.Critical)
            {
                return HealthSeverity.Critical;
            }

            if (arms.Wait == HealthSeverity.Warning || arms.Snapshot == HealthSeverity.Warning)
            {
                return HealthSeverity.Warning;
            }

            return arms.Rate;
        }

        /// <summary>#7616: a PostgreSQL blocking band needs at least this many captures in the window. One blocked capture of one
        /// taken is 100% of the share and would scale to 60 an hour, Critical, for a target registered a minute ago.</summary>
        public const int PostgresBlockingMinimumCaptures = 3;

        /// <summary>#7616: the PostgreSQL blocking captures per hour the tiers are written for, one a minute (the default
        /// <c>pg_blocking</c> cadence). The band scales its share to this, so an operator-tuned cadence does not move it.</summary>
        public const double PostgresBlockingNominalCapturesPerHour = 60.0;

        /// <summary>#7616: why a PostgreSQL blocking card with some captures but fewer than
        /// <see cref="PostgresBlockingMinimumCaptures"/> reads Unknown. One string for every surface that shows it.</summary>
        public const string PostgresBlockingTooFewCapturesDetail = "fewer than 3 captures in this window";

        /// <summary>
        /// #7616: PostgreSQL blocking captures per hour at the default one-a-minute cadence:
        /// <c>capturesWithBlocking / capturesTaken * 60</c>. A capture is a snapshot, so the share of the captures that saw
        /// blocking estimates the share of time blocked, whatever the cadence and however much of the window the collector
        /// covered (a rate over the NOMINAL hour reads quieter when the collector ran part of it, or ran every five minutes: #3695).
        /// <c>null</c> below <see cref="PostgresBlockingMinimumCaptures"/> captures, and when there is no count.
        /// </summary>
        public static double? PostgresBlockingRatePerHour(long? capturesWithBlocking, long capturesTaken) =>
            capturesWithBlocking.HasValue && capturesTaken >= PostgresBlockingMinimumCaptures
                ? (double)capturesWithBlocking.Value / capturesTaken * PostgresBlockingNominalCapturesPerHour
                : null;

        /// <summary>
        /// #7616: the PostgreSQL blocking band. The count is how many of the window's per-minute captures saw any blocking
        /// (the capture <c>get_pg_blocking</c> reads), over <paramref name="capturesTaken"/> captures. It bands
        /// <see cref="PostgresBlockingRatePerHour"/> against the store's per-hour tiers (<see cref="BlockingBandThresholds"/>,
        /// the #6927 bars, 5 and 20 by default, each read as at most 60 so a tier above 60 means every capture), so at the default cadence that is 5 and 20 minutes an hour with a blocked session
        /// in view. No count, no capture, or fewer than <see cref="PostgresBlockingMinimumCaptures"/> captures is Unknown, never a Healthy
        /// zero. There is no longest-wait arm: a capture records who waits behind whom at one instant, not how long the wait has run.
        /// </summary>
        public static HealthSeverity PostgresBlockingSeverity(
            long? capturesWithBlockingOrNullWhenNoCapture,
            long capturesTaken,
            BlockingBandThresholds? thresholds = null)
        {
            var rate = PostgresBlockingRatePerHour(capturesWithBlockingOrNullWhenNoCapture, capturesTaken);
            if (!rate.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            /* The rate cannot pass PostgresBlockingNominalCapturesPerHour, but the stored tiers accept 1 to 10000 for the SQL Server
               count. Clamped to the ceiling, a tier above 60 means every capture, so a target blocked in every capture still reaches
               Critical instead of reading Healthy under a Critical tier of 80. The SQL Server arm is not clamped. */
            var tiers = thresholds ?? BlockingBandThresholds.Default;
            var critical = Math.Min(tiers.CriticalPerHour, PostgresBlockingNominalCapturesPerHour);
            var warn = Math.Min(tiers.WarnPerHour, PostgresBlockingNominalCapturesPerHour);
            return rate.Value >= critical ? HealthSeverity.Critical
                : rate.Value >= warn ? HealthSeverity.Warning
                : HealthSeverity.Healthy;
        }

        /// <summary>#7616 / #3631: what the fleet's blocking total adds up, for the tile that shows it. SQL Server counts blocked
        /// waits and PostgreSQL counts the captures that saw blocking, and the total sums whichever the fleet has into one number, so
        /// the tile names both units when it has both engines. <c>null</c> for a fleet with neither.</summary>
        public static string? BlockingTotalUnitsDetail(bool hasSqlServer, bool hasPostgres) =>
            hasSqlServer && hasPostgres ? "SQL Server blocked waits plus PostgreSQL blocking captures, in one number"
            : hasSqlServer ? "blocked waits"
            : hasPostgres ? "blocking captures"
            : null;

        /// <summary>#7616: the reason text for a PostgreSQL blocking band, <c>Blocking 5 captures (25.0/hr)</c>. The rate is left off
        /// when there are too few captures to rate, and is written by <see cref="DailyHealthBandCalculator.RatePerHourText"/>,
        /// so a positive rate never reads as "0.0".</summary>
        public static string PostgresBlockingReason(long capturesWithBlocking, long capturesTaken)
        {
            var rate = PostgresBlockingRatePerHour(capturesWithBlocking, capturesTaken);
            return "Blocking " + capturesWithBlocking.ToString(CultureInfo.InvariantCulture)
                + (capturesWithBlocking == 1 ? " capture" : " captures")
                + (rate.HasValue ? " (" + DailyHealthBandCalculator.RatePerHourText(rate.Value) + "/hr)" : "");
        }

        /// <summary>#7444: what each of the band's three arms read, so the band and the reason text that names
        /// the arm that fired it come from ONE evaluation and cannot disagree about which arm crossed. Wait and
        /// Snapshot are Healthy, Warning or Critical (Snapshot is Healthy when its arm is off). Rate is the count
        /// arm: Healthy, Warning or Critical on a rateable window, and on an unrateable one Warning for a
        /// non-zero count and Unknown for zero (#3368's rule), in which case <c>RatePerHour</c> is null.</summary>
        private readonly record struct BlockingArms(
            HealthSeverity Wait,
            HealthSeverity Snapshot,
            HealthSeverity Rate,
            double? RatePerHour);

        private static BlockingArms BlockingArmsFor(
            long blockingCount,
            double maxBlockedSeconds,
            TimeSpan window,
            BlockingBandThresholds tiers,
            double? peakSnapshotWaitSeconds)
        {
            /* #7028: the snapshot arm reads the Blocking Wait Time alert's measure (the largest blocked wait summed
               across one DMV snapshot, after the alert's persistence gate). It runs only when the caller carries a
               value and a tier is above 0 (0 = off). */
            var snapshotSeconds = peakSnapshotWaitSeconds ?? 0;
            var snapshotArm = peakSnapshotWaitSeconds.HasValue;
            var snapshotCritical = tiers.CriticalSnapshotWaitSeconds;
            var snapshotWarn = tiers.WarnSnapshotWaitSeconds;

            var wait = maxBlockedSeconds >= tiers.CriticalWaitSeconds ? HealthSeverity.Critical
                : maxBlockedSeconds >= tiers.WarnWaitSeconds ? HealthSeverity.Warning
                : HealthSeverity.Healthy;

            var snapshot = snapshotArm && snapshotCritical > 0 && snapshotSeconds >= snapshotCritical ? HealthSeverity.Critical
                : snapshotArm && snapshotWarn > 0 && snapshotSeconds >= snapshotWarn ? HealthSeverity.Warning
                : HealthSeverity.Healthy;

            var ratePerHour = BlockingRatePerHour(blockingCount, window);
            var rate = !ratePerHour.HasValue
                ? (blockingCount > 0 ? HealthSeverity.Warning : HealthSeverity.Unknown)
                : ratePerHour.Value >= tiers.CriticalPerHour ? HealthSeverity.Critical
                : ratePerHour.Value >= tiers.WarnPerHour ? HealthSeverity.Warning
                : HealthSeverity.Healthy;

            return new BlockingArms(wait, snapshot, rate, ratePerHour);
        }

        /// <summary>#7444: the blocking reason a fleet card prints, naming the arm of <see cref="BlockingSeverity"/>
        /// that fired the band: <c>Blocking 1 (longest block 19.4 s)</c>, <c>Blocking 1 (peak snapshot 2.0 min)</c> or
        /// <c>Blocking 40 (12.5 waits/hr)</c>. Before this the text always named the rate, so a card the longest block
        /// had put at Warning read <c>Blocking 1 (0.0 waits/hr)</c>. Takes the band's own inputs and reads the same
        /// arms (<c>BlockingArmsFor</c>) against the same tiers, so the two cannot drift. When more than one arm
        /// fired it names the one with the higher severity, the longest block before the snapshot before the rate on a
        /// tie. A window too short to rate, with no wait arm fired, prints the count alone, which is all the band had.
        /// Durations use <see cref="DailyHealthBandCalculator"/>'s format, so the daily calendar and this line read
        /// alike.</summary>
        public static string BlockingReason(
            long blockingCount,
            double maxBlockedSeconds,
            TimeSpan window,
            BlockingBandThresholds? thresholds = null,
            double? peakSnapshotWaitSeconds = null)
        {
            var arms = BlockingArmsFor(
                blockingCount,
                maxBlockedSeconds,
                window,
                thresholds ?? BlockingBandThresholds.Default,
                peakSnapshotWaitSeconds);

            var head = "Blocking " + blockingCount.ToString(CultureInfo.InvariantCulture);
            var best = HealthSeverity.Warning;
            string? qualifier = null;

            if (arms.Wait >= best)
            {
                best = arms.Wait;
                qualifier = "longest block " + DailyHealthBandCalculator.FormatDurationMs(SecondsToMs(maxBlockedSeconds));
            }

            if (arms.Snapshot >= best && (qualifier is null || arms.Snapshot > best))
            {
                best = arms.Snapshot;
                qualifier = "peak snapshot " + DailyHealthBandCalculator.FormatDurationMs(SecondsToMs(peakSnapshotWaitSeconds ?? 0));
            }

            if (arms.RatePerHour.HasValue && arms.Rate >= best && (qualifier is null || arms.Rate > best))
            {
                qualifier = DailyHealthBandCalculator.RatePerHourText(arms.RatePerHour.Value) + " waits/hr";
            }

            return qualifier is null ? head : head + " (" + qualifier + ")";
        }

        private static long SecondsToMs(double seconds) => (long)Math.Round(seconds * 1000.0);

        /// <summary>#7444: <see cref="BlockingReason(long, double, TimeSpan, BlockingBandThresholds?, double?)"/> over a
        /// card's metrics, the same values <see cref="MetricSeverities"/> bands. A count the card did not measure reads
        /// as a bare "Blocking" because no arm ran.</summary>
        public static string BlockingReason(ServerHealthMetrics m) =>
            m.BlockingCapturesTaken.HasValue
                ? (m.BlockingCount.HasValue ? PostgresBlockingReason(m.BlockingCount.Value, m.BlockingCapturesTaken.Value) : "Blocking")
                : m.BlockingCount.HasValue
                ? BlockingReason(m.BlockingCount.Value, m.MaxBlockedSeconds, m.BlockingWindow, m.BlockingBandThresholds, m.PeakSnapshotWaitSeconds)
                : "Blocking";

        /// <summary>The one division behind both rate bands: events per hour, or null below the band's own
        /// minimum window (which a zero, negative or undeclared window is). One function rather than two so
        /// the two bands cannot disagree about what "too short to rate" means. The explicit positive-window
        /// guard is belt to the minimum's braces: no minimum this class declares is zero, and if one ever
        /// were, a division by a zero window must still be a null rather than an infinite rate.</summary>
        private static double? RatePerHour(long count, TimeSpan window, TimeSpan minimumWindow) =>
            window > TimeSpan.Zero && window >= minimumWindow ? count / window.TotalHours : null;

        /// <summary>
        /// Deadlocks per hour over <paramref name="window"/>, or <c>null</c> when the window is too short to
        /// normalise honestly (below <see cref="ServerHealthThresholds.DeadlockRateMinimumWindow"/>, which
        /// includes a zero, negative or undeclared one).
        ///
        /// <para>Public because both cards REPORT the rate beside the count: a card that bands on a figure
        /// it does not show leaves an operator reading "Deadlocks 3" against a Critical dot with no way to
        /// see which number crossed which tier.</para>
        ///
        /// <para>The count is a <c>long</c> because the daily classifier's signals carry day-scale
        /// roll-ups as longs (#3525); every <c>int</c> caller widens implicitly.</para>
        /// </summary>
        public static double? DeadlockRatePerHour(long deadlockCount, TimeSpan window) =>
            RatePerHour(deadlockCount, window, ServerHealthThresholds.DeadlockRateMinimumWindow);

        /// <summary>
        /// Deadlock band (#3368): deadlocks per HOUR over the window, Critical at
        /// <see cref="DeadlockRateThresholds.CriticalPerHour"/> and Warning at
        /// <see cref="DeadlockRateThresholds.WarnPerHour"/>; no source Unknown (#3272).
        ///
        /// <para><b>A rate, because the count is window-scoped and the band is not.</b> Measured on a
        /// 43-server production OLTP fleet, the count band <c>&gt; 0</c> read 13.4% of one-hour windows
        /// Critical and 87.9% of 24-hour windows Critical — the same servers, the same code, a 6.5x swing
        /// from the window alone. Normalising removes the window from the answer: one pair of tiers means
        /// the same condition on a one-hour read and a 24-hour read, which is what makes the band
        /// comparable across the surfaces that window differently (the MCP tool's <c>hours_back</c>,
        /// <c>/api/fleet</c>'s, and the viewer card's fixed hour).</para>
        ///
        /// <para><b>A resolved deadlock is not a present-tense state, and the tiers are set accordingly.</b>
        /// By the time the engine wrote the graph it had already chosen a victim and rolled something back;
        /// what the band can honestly claim is that deadlocking is frequent enough to be the server's
        /// problem. On the measured distribution a typical server-hour is 0, 1 or 2 deadlocks (99.1% of
        /// them) and bands Healthy — see the tier constants for the percentiles and the empty interval the
        /// Critical tier sits in. An unthresholded band here makes Critical's most common cause the one
        /// condition that has already resolved itself, at which point the label stops discriminating and an
        /// operator scanning for the server in trouble cannot use it (#3368).
        /// <see cref="MemorySeverity"/> and <see cref="ThreadsSeverity"/> keep their unthresholded booleans
        /// because both read a condition holding NOW.</para>
        ///
        /// <para><b>An unrateable window fails away from Healthy, never into Critical.</b> With no honest
        /// denominator the count is all there is, and banding it is the count band this one exists instead of. A
        /// count above zero reads <see cref="HealthSeverity.Warning"/> — deadlocks demonstrably happened,
        /// which #3368 calls a real finding, and no rate supports a Critical claim. A count of zero reads
        /// <see cref="HealthSeverity.Unknown"/>, not Healthy: a window of no length measured nothing, and a
        /// green dot for an unmeasured metric is the failure <see cref="MemorySeverity"/>'s Unknown arm and
        /// <see cref="CpuSeverity"/>'s exist to avoid.</para>
        ///
        /// <para><b>The null arm is for a path with no source, and since #3539 neither engine's card is
        /// one.</b> #3017 established that a PostgreSQL target's <c>v_deadlocks</c> zero was structural and
        /// gave the CARD <see cref="FleetDeadlockSource"/> plus the fleet total a coverage denominator to
        /// say so; the card then passed null here and banded Unknown. #3539 feeds that card the engine's own
        /// count instead — <c>pg_stat_database.deadlocks</c>, a server-maintained counter differenced per
        /// database over the window and summed — through THIS band and THESE tiers, because a deadlock per
        /// hour is the same quantity whichever engine recorded it and the tiers were set on the
        /// rate, not on the instrument. The null arm remains for the PostgreSQL card whose window held no
        /// two samples to difference (a difference of nothing is not a zero), for any caller that genuinely
        /// reads no source, and for the daily classifier's day cells before a count exists. #3017's own rule
        /// is untouched: no band was added to the FLEET ROLLUP, and a quiet, fully-covered fleet keeps
        /// reading healthy.</para></summary>
        /// <param name="deadlockCount">Deadlocks counted in the window, or null where the caller has no
        /// source behind the reading. A <c>long</c> for <see cref="DeadlockRatePerHour"/>'s reason (#3525):
        /// the shared daily classifier routes its day-scale <c>Deadlocks</c> roll-up through this same band,
        /// so the calendar, <c>get_daily_summary</c>, the fleet sweep and the Overview card cannot disagree
        /// about what the same count over the same window means.</param>
        /// <param name="window">How long that count covers. Required rather than defaulted, for the reason
        /// <see cref="CpuSeverity"/>'s source is: a caller that kept the old single-argument call would
        /// compile and silently band a bare count again, which is the entire defect.</param>
        /// <param name="thresholds">The store's tiers. Required for the same reason — a defaulted parameter
        /// would let a surface band on the shipped pair while <c>get_alert_settings</c> reported the
        /// store's.</param>
        public static HealthSeverity DeadlockSeverity(
            long? deadlockCount,
            TimeSpan window,
            DeadlockRateThresholds thresholds)
        {
            if (!deadlockCount.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            var ratePerHour = DeadlockRatePerHour(deadlockCount.Value, window);
            if (!ratePerHour.HasValue)
            {
                return deadlockCount.Value > 0 ? HealthSeverity.Warning : HealthSeverity.Unknown;
            }

            if (ratePerHour.Value >= thresholds.CriticalPerHour)
            {
                return HealthSeverity.Critical;
            }

            if (ratePerHour.Value >= thresholds.WarnPerHour)
            {
                return HealthSeverity.Warning;
            }

            return HealthSeverity.Healthy;
        }

        /// <summary>
        /// Threads band: a task waiting for a worker (work-queue starvation) Critical; >= 20 runnable tasks waiting for a CPU
        /// Warning. Unknown when there is no scheduler snapshot. How many workers exist is not a band input (#8778): the pool
        /// keeps idle workers after a burst and the workers of system tasks fall outside <c>max_workers_count</c>, so the
        /// worker count can pass the ceiling on a server where nothing waits.
        /// </summary>
        public static HealthSeverity ThreadsSeverity(int? totalThreads, int threadsWaitingForCpu, long requestsWaitingForThreads)
        {
            if (!totalThreads.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            if (requestsWaitingForThreads > 0)
            {
                return HealthSeverity.Critical;
            }

            if (threadsWaitingForCpu >= 20)
            {
                return HealthSeverity.Warning;
            }

            return HealthSeverity.Healthy;
        }

        /// <summary>
        /// The share of a server's banded collectors that are FAILING, in percent, or <c>null</c> when no
        /// denominator was declared (<paramref name="collectorCount"/> at or below zero). Public because the
        /// card reasons name it (#3539 A8d): "3 of 40 collectors failing" is the fact the band read.
        /// </summary>
        public static double? FailingCollectorSharePercent(int failedCollectorCount, int collectorCount) =>
            collectorCount > 0 ? failedCollectorCount * 100.0 / collectorCount : null;

        /// <summary>
        /// Collectors band (#3539 A8d): Unknown when NO collector has been banded for this server at all;
        /// Healthy with collectors banded and nothing FAILING; otherwise Warning, escalating to Critical
        /// when the FAILING share of this server's banded collectors exceeds
        /// <see cref="CollectorHealthClassifier.WarningFailureRatePercent"/>.
        ///
        /// <para><b>Graded on a share, because a count of failing collectors was presence-flat.</b> The arm
        /// this replaces was <c>failing &gt; 0 &rarr; Warning</c>, so one FAILING collector of forty and
        /// forty of forty banded identically — a card whose collection had entirely stopped producing data
        /// read the same amber dot as one with a single permission gap. A FAILING collector is one with no
        /// success in over 24 hours (<see cref="CollectorHealthClassifier"/>'s ladder), so the share of them
        /// is the share of this server's collection that has been dark for a day.</para>
        ///
        /// <para><b>The boundary is the one rate bar the product has already committed to for this
        /// evidence, not a new measurement.</b> The collector-health classifier bands a single collector
        /// WARNING when more than 20% of its runs error; the same fifth, applied to the collectors of a
        /// server rather than the runs of a collector, is where Warning becomes Critical here. Stated
        /// plainly: no fleet distribution of failing-collector shares was measured for this tier, and it is
        /// borrowed by analogy from a bar that WAS chosen for the same "how much of the collection is
        /// failing" question one level down. A measured share distribution would be the evidence to move
        /// it, the way the blocking tiers next door were moved.</para>
        ///
        /// <para><b>Any FAILING collector still reads Warning.</b> One collector dark for a day is a real
        /// gap in what this server's other bands can see, and the count is disclosed beside the band, so
        /// the Healthy arm stays reserved for nothing failing. With no denominator declared the share cannot
        /// be formed and a non-zero count fails away from Healthy into Warning, never into Critical — the
        /// unrateable-window discipline the rate bands above follow.</para>
        ///
        /// <para><b>Zero banded collectors is Unknown, not Healthy (#3539, A6's sibling).</b> The arm this
        /// replaces read <c>failing == 0 → Healthy</c> whatever the denominator, on the argument that the
        /// counts come off a seven-day aggregate that only lacks rows for a server that has collected nothing
        /// in a week, which the freshness axis already paints. That argument covers OFFLINE. It does not
        /// cover a server registered and reachable whose first collection has not landed in the aggregate
        /// yet, or a store whose collector-health read returned no rows for it: both handed this band
        /// <c>(0, 0)</c> and got a green dot for a collection nobody had banded — the same positive claim of
        /// health for an unmeasured metric that <see cref="MemorySeverity"/>'s null arm exists to refuse,
        /// one row down the card. "Nothing failing" is only a health claim when there was something that
        /// could have failed; with no collector banded there was not, and Unknown is the honest reading.
        /// The viewer's offline arm and the web's <c>is_online === false</c> chip stay where they are: they
        /// paint a KNOWN-dark server, and this arm paints one nothing has banded yet, which are different
        /// facts on different axes.</para>
        ///
        /// <para>Unknown here is rank-neutral like every other Unknown on the card: the worst-of fold and the
        /// fleet score skip it, and <see cref="MeasuredMetricCounts"/> stops counting the collectors row as
        /// measured, so a card whose ONLY reading used to be this green dot now reads "0 of 6 measured" and
        /// bands through <see cref="OverallMetricSeverity"/>'s nothing-measured arm rather than as Healthy.
        /// A card with any collector banded is unchanged.</para>
        /// </summary>
        /// <param name="failedCollectorCount">Collectors whose seven-day band is FAILING.</param>
        /// <param name="collectorCount">Collectors banded at all in the same window (every band). Required
        /// rather than defaulted, for the reason the rate bands' windows are: a caller that kept the old
        /// one-argument call would compile and silently band presence-flat again.</param>
        public static HealthSeverity CollectorSeverity(int failedCollectorCount, int collectorCount)
        {
            if (failedCollectorCount <= 0)
            {
                /* Nothing failing is Healthy only when something was banded; (0, 0) is a collection nobody
                   has classified, not a clean one. A non-zero failing count with no denominator still falls
                   through to the Warning arm below: a failure was observed even if the population was not. */
                return collectorCount > 0 ? HealthSeverity.Healthy : HealthSeverity.Unknown;
            }

            var share = FailingCollectorSharePercent(failedCollectorCount, collectorCount);
            return share.HasValue && share.Value > CollectorHealthClassifier.WarningFailureRatePercent
                ? HealthSeverity.Critical
                : HealthSeverity.Warning;
        }

        /// <summary>The six per-metric card severities, in card row order — the reuse surface for scoring / reasons.</summary>
        public static IEnumerable<HealthSeverity> MetricSeverities(ServerHealthMetrics m)
        {
            yield return CpuSeverity(m.CpuPercentForAlert, m.CapacityUtilizationPercent, m.CpuSource);
            yield return ThreadsSeverity(m.TotalThreads, m.ThreadsWaitingForCpu, m.RequestsWaitingForThreads);
            yield return MemorySeverity(m.HasMemoryPressure);
            yield return m.BlockingCapturesTaken.HasValue
                ? PostgresBlockingSeverity(m.BlockingCount, m.BlockingCapturesTaken.Value, m.BlockingBandThresholds)
                : BlockingSeverity(m.BlockingCount, m.MaxBlockedSeconds, m.BlockingWindow, m.BlockingBandThresholds, m.PeakSnapshotWaitSeconds);
            yield return DeadlockSeverity(
                m.DeadlockCount,
                m.DeadlockWindow,
                m.DeadlockRateThresholds ?? DeadlockRateThresholds.Default);
            yield return CollectorSeverity(m.FailedCollectorCount, m.CollectorCount);
        }

        /// <summary>
        /// The card's worst metric band (offline handled separately by the border / overlay). Unknown and Healthy
        /// never escalate — matching <c>ServerHealthStatus.OverallSeverity</c>'s reduce — and a card on which
        /// NO metric was measured folds to <see cref="HealthSeverity.Unknown"/>, not Healthy.
        ///
        /// <para><b>The nothing-measured arm (#3539 A6).</b> The fold skips Unknown so that an unmeasured
        /// metric can never escalate a card, and that is still right: a partially-measured card bands on
        /// what WAS read and <see cref="MeasuredMetricCounts"/> lets every label say how much that was
        /// ("Healthy — 1 of 6 measured", #3528). But a fold over six Unknowns has nothing to fold, and
        /// answering Healthy from it was a positive claim about a server on which not one reading had been
        /// taken — an online server whose collectors had not yet been banded counted in the fleet's healthy
        /// mass and drew a green card, with only a "0 of 6 measured" qualifier to say the green was empty.
        /// Unknown is the reading the fold actually has, and <see cref="ClassifyBand"/> gives it the band
        /// the product already gives a server nothing has measured yet: the awaiting-first-collection
        /// Warning.</para>
        ///
        /// <para>This does not move a partially-measured card. One measured Healthy metric among five
        /// Unknowns still folds to Healthy, exactly as before, so the #3528 rank-neutrality of Unknown holds
        /// wherever there is anything measured to be neutral against; the only cards that move are the ones
        /// on which there was nothing.</para>
        /// </summary>
        public static HealthSeverity OverallMetricSeverity(in ServerHealthMetrics m)
        {
            /* #7561: a column at its critical bar is a failing insert, a Critical whatever the six metrics read (even none). */
            if (m.IdentityCapacityCritical || m.DatabaseStateCritical)
            {
                return HealthSeverity.Critical;
            }

            var worst = HealthSeverity.Unknown;
            foreach (var s in MetricSeverities(m))
            {
                if (s == HealthSeverity.Critical)
                {
                    return HealthSeverity.Critical;
                }

                if (s == HealthSeverity.Warning)
                {
                    worst = HealthSeverity.Warning;
                }
                else if (s == HealthSeverity.Healthy && worst == HealthSeverity.Unknown)
                {
                    /* The first measured reading lifts the fold off Unknown; a Warning already found keeps
                       its place, because Healthy never de-escalates. */
                    worst = HealthSeverity.Healthy;
                }
            }

            /* #10161: an unhealthy AG replica is at least Warning, whatever the six metrics read (even none). Critical already returned above. */
            if (m.AgReplicaUnhealthy && worst < HealthSeverity.Warning)
            {
                worst = HealthSeverity.Warning;
            }

            return worst;
        }

        /// <summary>#7561: the tiles no band reads and that still want a person, by name: an identity capacity column at the warning bar (a column at the
        /// critical bar bands the server instead, see <see cref="ServerHealthMetrics.IdentityCapacityCritical"/>), an Agent alerts setup gap, and an overdue
        /// backup or CHECKDB (Protection). The ONE rule for the web fleet card, <c>get_fleet_overview</c> and the Viewer's Needs attention list, so none keeps its
        /// own copy. Empty when the server has none.</summary>
        public static IReadOnlyList<string> AdvisoryTiles(
            int agentAlertGapCount, int databaseProtectionOverdueCount, int identityColumnsAtBar, bool identityCritical,
            int databaseStateDeviations = 0, bool databaseStateCritical = false)
        {
            var tiles = new List<string>(4);
            /* #7647: a database whose state deviates (OFFLINE, RESTORING, ...) and that the alert does not grade Critical. A Critical state bands the server instead. */
            if (databaseStateDeviations > 0 && !databaseStateCritical)
            {
                tiles.Add("Database state");
            }

            if (identityColumnsAtBar > 0 && !identityCritical)
            {
                tiles.Add("Identity capacity");
            }

            if (agentAlertGapCount > 0)
            {
                tiles.Add("Agent alerts");
            }

            if (databaseProtectionOverdueCount > 0)
            {
                tiles.Add("Protection");
            }

            return tiles;
        }

        /// <summary>#7561: the Needs attention reason clause for the identity tile, said the same on the web, the Viewer, the MCP tool and the email. Only a column with
        /// no values left is at its limit (#8928: a column at the critical bar with values left is near it, like a column at the warning bar), and each count is its
        /// own, so one exhausted column and four near ones read "1 column at its limit, 4 near it" and not "5 columns at the bar". <paramref name="columnsAtBar"/>
        /// counts every column at either bar, <paramref name="criticalColumns"/> those at the critical bar, and <paramref name="exhaustedColumns"/> those with no
        /// values left (a subset of the critical ones).</summary>
        public static string IdentityCapacityReason(int columnsAtBar, int criticalColumns, int exhaustedColumns)
        {
            var critical = Math.Clamp(criticalColumns, 0, columnsAtBar);
            if (critical == 0)
            {
                return string.Create(CultureInfo.InvariantCulture, $"Identity capacity {columnsAtBar} column{(columnsAtBar == 1 ? "" : "s")} at the warning bar");
            }

            var atLimit = Math.Clamp(exhaustedColumns, 0, critical);
            var near = columnsAtBar - atLimit;
            var parts = new List<string>(2);
            if (atLimit > 0)
            {
                parts.Add(string.Create(CultureInfo.InvariantCulture, $"{atLimit} column{(atLimit == 1 ? " at its" : "s at their")} limit"));
            }

            if (near > 0)
            {
                /* "it" needs a limit named first: with none at its limit the clause says whose limit, so it never points at nothing. */
                parts.Add(atLimit == 0
                    ? string.Create(CultureInfo.InvariantCulture, $"{near} column{(near == 1 ? " near its" : "s near their")} limit")
                    : string.Create(CultureInfo.InvariantCulture, $"{near} near it"));
            }

            return "Identity capacity critical (" + string.Join(", ", parts) + ")";
        }

        /// <summary>#7561: the Needs attention reason clause for overdue backups and CHECKDBs, the service's words on every surface that prints it.</summary>
        public static string ProtectionReason(int overdueCount) =>
            string.Create(CultureInfo.InvariantCulture, $"Protection {overdueCount} overdue item{(overdueCount == 1 ? "" : "s")}");

        /// <summary>
        /// How many of the six card metrics carry a real reading (#3528): measured = severities that are
        /// not <see cref="HealthSeverity.Unknown"/>, out of the per-metric total. The worst-of fold above
        /// SKIPS Unknown — deliberately, so an unmeasured metric can never escalate — which means an online
        /// server with five of six metrics structurally Unknown still folds to Healthy. These counts let a
        /// consumer say so ("Healthy — 1 of 6 measured") instead of rendering that fold as an unqualified
        /// green. Rank-neutrality is untouched: nothing here feeds <see cref="FleetHealthScore"/>.
        /// </summary>
        public static (int Measured, int Total) MeasuredMetricCounts(in ServerHealthMetrics m)
        {
            var measured = 0;
            var total = 0;
            foreach (var s in MetricSeverities(m))
            {
                total++;
                if (s != HealthSeverity.Unknown)
                {
                    measured++;
                }
            }

            return (measured, total);
        }

        /// <summary>
        /// Collapses a server's health to one fleet band, mirroring the card border: offline collection -> Offline;
        /// a never-collected (queued-during-bootstrap) server -> Warning (attention-worthy but not the red overlay);
        /// else the card's worst metric band, with a stale collection also Warning, and a card on which nothing
        /// was measured (<see cref="HealthSeverity.Unknown"/> overall) Warning for the same reason the
        /// never-collected server is.
        ///
        /// <para><b>Why Unknown overall is Warning and not a band of its own (#3539 A6).</b> An online server
        /// with no metric measured is in the same epistemic state as one awaiting its first collection — the
        /// product knows nothing about its health — and that state already has a band here: Warning,
        /// "attention-worthy but not the red overlay", chosen after a 24-server bootstrap incident put a
        /// never-collected fleet under the red Offline overlay. A fifth <see cref="FleetHealthBand"/> member
        /// would have been the alternative, and was rejected: it is a wire-visible enum on <c>/api/fleet</c>
        /// and <c>get_fleet_overview</c>, every band consumer (the web tiles, the viewer's brushes, the
        /// worst-first score's rank steps, the sweep's counts) would need an arm, and the reading it would
        /// give — "this needs a look" — is the one Warning already gives. What this arm changes is that such
        /// a server leaves the healthy mass: <c>healthy_count</c> no longer counts it, and it appears in the
        /// worst-first ranking with a reason that says nothing was measured.</para>
        /// </summary>
        public static FleetHealthBand ClassifyBand(bool? isOnline, bool awaitingFirstCollection, bool collectionStale, HealthSeverity overallMetricSeverity)
        {
            if (isOnline == false)
            {
                return FleetHealthBand.Offline;
            }

            if (awaitingFirstCollection)
            {
                return FleetHealthBand.Warning;
            }

            return overallMetricSeverity switch
            {
                HealthSeverity.Critical => FleetHealthBand.Critical,
                HealthSeverity.Warning => FleetHealthBand.Warning,
                HealthSeverity.Unknown => FleetHealthBand.Warning,
                _ => collectionStale ? FleetHealthBand.Warning : FleetHealthBand.Healthy,
            };
        }

        /// <summary>
        /// The worst-first ordering score. Band rank dominates (Offline &gt; Critical &gt; Warning &gt; Healthy) in
        /// steps of 1000; within a band, servers are ranked by how many of the six card metrics are Critical (x100)
        /// or Warning (x10), with the blocking + deadlock counts (capped at 99) as a final tiebreak. The within-band
        /// terms are bounded well under 1000, so they never reorder bands.
        /// </summary>
        public static long FleetHealthScore(FleetHealthBand band, in ServerHealthMetrics m)
        {
            long bandRank = band switch
            {
                FleetHealthBand.Offline => 4000,
                FleetHealthBand.Critical => 3000,
                FleetHealthBand.Warning => 2000,
                _ => 0,
            };

            var criticals = (m.IdentityCapacityCritical ? 1 : 0) + (m.DatabaseStateCritical ? 1 : 0);
            var warnings = m.AgReplicaUnhealthy ? 1 : 0;
            foreach (var sev in MetricSeverities(m))
            {
                if (sev == HealthSeverity.Critical)
                {
                    criticals++;
                }
                else if (sev == HealthSeverity.Warning)
                {
                    warnings++;
                }
            }

            long magnitude = (criticals * 100L) + (warnings * 10L);
            /* An unmeasured count contributes nothing, which is what keeps the whole Unknown arm
               rank-neutral: the magnitude terms above already skip Unknown exactly as they skip Healthy,
               so a card that gained an Unknown where it used to claim Healthy scores identically and
               cannot move in the worst-first ranking. Pinned by
               UnmeasuredMetricsAreNotHealthyTests. */
            long incidents = Math.Min((m.BlockingCount ?? 0) + (m.DeadlockCount ?? 0), 99);
            return bandRank + magnitude + incidents;
        }

        /// <summary>A short human label for a fleet band ("Healthy" / "Warning" / "Critical" / "Offline").</summary>
        public static string BandLabel(FleetHealthBand band) => band switch
        {
            FleetHealthBand.Critical => "Critical",
            FleetHealthBand.Warning => "Warning",
            FleetHealthBand.Offline => "Offline",
            _ => "Healthy",
        };
    }

    /// <summary>
    /// The one, app-agnostic source of truth for the collector-health ROW banding — the per-collector
    /// NEVER_RUN / NO_PERMISSIONS / FAILING / STALE / WARNING / HEALTHY status shown on every Collection
    /// Health surface (Lite's grid, the Darling WPF viewer's grid + Overview "collectors failing" count,
    /// and the service's <c>get_collection_health</c> MCP tool + web fleet failing-count reader). It was
    /// three byte-identical copies (Lite / viewer / service) with FLAT 4h-STALE / 24h-FAILING thresholds;
    /// nothing pinned them together, so they could drift (#1573), and the flat numbers assumed a frequent
    /// (~1-min) collector — a healthy DAILY collector that succeeds every run still read as STALE past 4h
    /// and FAILING past 24h (index_object_stats at a 1440-min cadence, a real field false-positive).
    /// <para>
    /// The fix makes the staleness thresholds RELATIVE to each collector's own cadence, with floors set to
    /// the original flat values so every FREQUENT collector bands byte-for-byte identically — only a slow
    /// collector (cadence past ~2.7h for STALE / 12h for FAILING) relaxes. Pure + static so all three
    /// surfaces band identically and the whole decision table is unit-testable without a store. Each host
    /// keeps its own SQL, row model, and brush/display mapping; only the band DECISION lives here.
    /// </para>
    /// </summary>
    public static class CollectorHealthClassifier
    {
        /* The band strings every surface's brush / display mapping already switches on — unchanged values. */
        public const string NeverRun = "NEVER_RUN";
        public const string NoPermissions = "NO_PERMISSIONS";

        /// <summary>
        /// Every attempt in the window was refused because a PostgreSQL extension the collector DECLARES
        /// (<c>ICollectorSchemaInfo.RequiredPgExtensions</c>) is not installed on the target (#3240). Split
        /// out of <see cref="NoPermissions"/> because the two bands demand opposite actions: NO_PERMISSIONS
        /// sends an operator after a grant, and for these rows a grant fixes nothing — the stored message
        /// names the extension and <c>CREATE EXTENSION</c> is the remedy, or leaving it uninstalled is a
        /// legitimate resting state for an optional module. Matches the <c>EXTENSION_MISSING</c>
        /// collection_log status the PostgreSQL fault mapper writes for exactly these runs.
        /// </summary>
        public const string ExtensionMissing = "EXTENSION_MISSING";
        public const string Stopped = "STOPPED";
        public const string Failing = "FAILING";
        public const string Stale = "STALE";
        public const string Warning = "WARNING";
        public const string Healthy = "HEALTHY";

        /// <summary>
        /// The bands in which the collector read NOTHING over the whole window — so a surface reporting a
        /// total assembled from that collector's rows covers none of the window for a server sitting in one
        /// of them. Named as a set rather than compared band-by-band at each call site so a band added later
        /// gets one decision here instead of N independent omissions, each of which fails silently by
        /// counting an unread server as read.
        ///
        /// <para><b>NO_PERMISSIONS, EXTENSION_MISSING and STOPPED are the ones the field produces.</b>
        /// NO_PERMISSIONS is every attempt refused by a grant; EXTENSION_MISSING is every attempt skipped
        /// because the extension the collector declares is not installed (#3240) — a different remedy, the
        /// same "nothing of this collector's is in any total". STOPPED is this classifier's own "attempted
        /// nothing at all — no success, no error, nothing" past the FAILING cutoff, which an extended outage
        /// or a stalled loop reaches while the server is still enabled.</para>
        ///
        /// <para><b>NEVER_RUN is in the set on MEANING, not on reachability.</b> It is <c>totalRuns == 0</c>,
        /// which a <c>GROUP BY</c> over a run log cannot currently produce — no rows, no group — so today a
        /// caller aggregating that way never sees it. That is a property of the QUERY, not of the band: a
        /// later outer join against the collector catalog or the server registry (the natural way to make a
        /// never-invoked collector visible at all) makes it reachable, and leaving it out would then count
        /// the most completely unread server of all as covered. It cannot mean anything but "nothing was
        /// read", so it belongs here whether or not a caller can reach it.</para>
        ///
        /// <para><b>FAILING, STALE and WARNING are deliberately NOT in the set.</b> Those collectors did
        /// read on some cycles and their rows ARE in the total; excluding them would shrink the denominator
        /// and read as a smaller fleet, which is a new wrong number in place of the old one rather than a
        /// fix. HEALTHY is obviously not in it.</para>
        /// </summary>
        public static readonly IReadOnlySet<string> NothingReadBands =
            new HashSet<string>(StringComparer.Ordinal) { NeverRun, NoPermissions, ExtensionMissing, Stopped };

        /// <summary>
        /// True when <paramref name="band"/> is one of <see cref="NothingReadBands"/> — the collector read
        /// nothing in the window, so nothing of its is in any total built from its rows. A null or unknown
        /// band answers FALSE: absence of a band is not a claim that nothing was read, and a caller with no
        /// band at all has to decide that case for itself rather than have this predicate decide it silently.
        /// </summary>
        public static bool ReadNothing(string? band) =>
            band is not null && NothingReadBands.Contains(band);

        /// <summary>A collector with runs whose error rate exceeds this percent bands WARNING (when not STALE/FAILING).</summary>
        public const double WarningFailureRatePercent = 20.0;

        /// <summary>
        /// #5646. The most runs the failure rate waits for before it bands WARNING. Two errors in the first
        /// eight runs of a new target is 25%, which read WARNING until the tenth run landed even though the
        /// collector had long since recovered. This is the ceiling of the floor, not the floor itself: a
        /// collector that runs less often than this window can hold has a lower one
        /// (<see cref="FailureRateRunFloor"/>).
        /// </summary>
        public const int MinimumRunsForFailureRate = 10;

        /// <summary>
        /// #5646. The length of the trailing window every collection-health read counts runs over: 7 days, in
        /// minutes. Lite's per-server read, the Darling service's per-server read and fleet roll-up, and the
        /// Viewer's reads all cut <c>now - 7 days</c>. <see cref="FailureRateRunFloor"/> divides it by a
        /// collector's frequency to find how many runs a full window holds.
        /// </summary>
        public const int HealthWindowMinutes = 7 * 24 * 60;

        /// <summary>
        /// #5646. How many runs the window must hold before the failure rate alone bands a collector
        /// WARNING: <see cref="MinimumRunsForFailureRate"/>, or fewer when a full health window
        /// (<see cref="HealthWindowMinutes"/>) holds fewer at <paramref name="frequencyMinutes"/>, so the
        /// floor is never one the collector cannot reach. A daily collector (1440 minutes) fills the window
        /// with 7 runs, and a floor of 10 would exempt it from the rate for good. A frequency of 0 or less
        /// (not on a schedule) keeps the full floor. The band (<see cref="Classify"/>) and the "recovered"
        /// sentence (<see cref="FormatRecoveredNote"/>) both read it, so they cannot disagree.
        /// </summary>
        public static long FailureRateRunFloor(int frequencyMinutes)
        {
            if (frequencyMinutes <= 0)
            {
                return MinimumRunsForFailureRate;
            }

            var fullWindowRuns = (HealthWindowMinutes + (long)frequencyMinutes - 1) / frequencyMinutes;
            return Math.Min(MinimumRunsForFailureRate, fullWindowRuns);
        }

        /// <summary>
        /// #5646. How many of a collector's newest runs in a row must have succeeded before the failure rate
        /// alone stops banding WARNING. A collector that alternates between failing and succeeding never has
        /// this many in a row.
        /// </summary>
        public const int RecoveryTrailingSuccessRuns = 3;

        /// <summary>
        /// A collector whose ABANDONED rate exceeds this percent bands WARNING (#2804). An abandoned cycle is
        /// the #2673 whole-server wall-clock budget giving up: it stores nothing and advances no watermark, so
        /// it is guaranteed data loss rather than a retryable fault.
        ///
        /// <para><b>Why abandonment needed its own threshold rather than joining the error rate.</b> An
        /// ABANDONED run increments <c>total_runs</c> and NOTHING else — it is not a success, an error, a
        /// permission denial or a yield. So it grew the failure-rate DENOMINATOR while contributing nothing to
        /// the numerator, and never advanced <c>last_success_time</c>. Total abandonment does eventually trip
        /// STALE then FAILING through the staleness path, because no success lands at all. The gap this closes
        /// is the PARTIAL case: a collector abandoning some cycles while its other cycles still succeed keeps a
        /// fresh last-success, so staleness never fires, its error rate is exactly 0, and it reads HEALTHY
        /// indefinitely while losing cycles.</para>
        ///
        /// <para><b>Why 0.5, from the fleet rather than from taste.</b> Measured across a production store over
        /// 24 hours — 1,639 (server, collector) pairs, 520,455 runs — abandonment is not a continuous rate
        /// phenomenon. Only FOUR pairs abandoned anything at all, 28 runs in total (0.005% fleet-wide), and the
        /// per-pair rate distribution is p50 = p75 = p90 = p95 = <b>p99 = 0.000%</b> with a maximum of 2.157%.
        /// The real population is therefore an empty body and a four-point tail spanning 0.60%–2.16%. 0.5 sits
        /// strictly BELOW that observed floor, so it catches every genuinely-degraded collector on the fleet,
        /// and strictly ABOVE the 99th percentile, so it fires on nobody who is not abandoning. It also keeps a
        /// single isolated abandonment quiet in any window of fewer than ~400 runs, which is the "one in a
        /// thousand is noise, twenty-four is a finding" line. Deliberately far below
        /// <see cref="WarningFailureRatePercent"/>: an error may be transient and is retried, where the 120 s
        /// budget is itself generous (#2673 chose it after measuring a 176 s tail), so reaching it at all means
        /// exceeding a bound already set well above normal.</para>
        ///
        /// <para><b>Why WARNING rather than a new band.</b> WARNING is already the rate-based "degrading but
        /// still running" verdict, which is exactly what partial abandonment is — and a guard firing is not an
        /// ERROR. A new band string would have to be learned by four independent display mappings, and the two
        /// that do not switch on it fail in opposite directions: the web's <c>statusToSev</c> defaults to
        /// "Unknown", while the deprecated Dashboard's brush converter defaults to <c>Transparent</c> — the
        /// same brush it gives HEALTHY. Attribution is not lost by sharing the band, because the ABANDONED
        /// count now sits in the same row as the error count, so a reader can always tell which cause produced
        /// the WARNING.</para>
        /// </summary>
        public const double WarningAbandonRatePercent = 0.5;

        /* Staleness cutoffs are max(floor, multiplier x the collector's own cadence in hours). The floors are
           the original flat thresholds, so a collector with a cadence at/under the floor is unchanged; only a
           slow collector relaxes. Chosen defaults (#1573): FAILING = max(24, 2 x freqHours) — a 1-min
           collector still fails at 24h, a daily (1440-min) collector fails at 48h; STALE = max(4, 1.5 x
           freqHours) — a 1-min collector still goes stale at 4h, a daily collector goes stale at 36h. So
           index_object_stats (1440-min) at 27h since last success reads HEALTHY, not FAILING — the bug. */

        /// <summary>Hours-since-last-success floor for FAILING — the original flat threshold.</summary>
        public const double FailingFloorHours = 24.0;

        /// <summary>FAILING when hours-since-success exceeds this multiple of the collector's cadence (or the floor, whichever is larger).</summary>
        public const double FailingCadenceMultiplier = 2.0;

        /// <summary>Hours-since-last-success floor for STALE — the original flat threshold.</summary>
        public const double StaleFloorHours = 4.0;

        /// <summary>STALE when hours-since-success exceeds this multiple of the collector's cadence (or the floor, whichever is larger).</summary>
        public const double StaleCadenceMultiplier = 1.5;

        /// <summary>
        /// On-load collectors run once per server connect / tab open, NOT on the scheduled loop.
        /// <b>No longer staleness-exempt (#4000):</b> since #3929/#3930 gave every one of them a daily
        /// reschedule on top of the connect-time capture, "hours since last success" is a meaningful signal
        /// again, and <see cref="Classify"/> bands them on the same ladder as any other collector, at their
        /// effective cadence (<c>CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes</c>). The name
        /// set now serves the callers still asking "did this run on connect rather than on a cadence" for a
        /// reason OTHER than staleness — <see cref="ProducedThenStopped"/>'s "three tab opens are not three
        /// consecutive cycles" exclusion is the current one. Centralized here so those callers cannot
        /// disagree on the set. These are exactly the <c>FrequencyMinutes == 0</c> entries in
        /// <c>CollectorScheduleDefaults</c>, kept as an explicit name set so this classifier stays free of a
        /// dependency on the collector catalog.
        /// </summary>
        private static readonly HashSet<string> OnLoadCollectorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "database_config",
            "database_scoped_config",
            "trace_flags",
            "server_properties",
        };

        /// <summary>True for a collector that runs on connect rather than on the scheduled loop.</summary>
        public static bool IsOnLoadCollector(string? collectorName) =>
            collectorName is not null && OnLoadCollectorNames.Contains(collectorName);

        /// <summary>
        /// The collectors whose SOURCE advances once per Query Store INTERVAL rather than once per
        /// collection cycle (#4473) — <c>query_store</c> polls <c>sys.query_store_runtime_stats</c> every
        /// five minutes (<c>CollectorScheduleDefaults</c>), but that view only gains a new row when its
        /// engine-side interval closes, and <c>INTERVAL_LENGTH_MINUTES</c> accepts 1/5/10/15/30/60/1440
        /// (install/09_collect_query_store.sql). So ten or eleven zero-row cycles followed by one
        /// productive cycle is this collector's ORDINARY shape, not a regression — <see cref="ProducedThenStopped"/>
        /// gives it a much longer leash than <see cref="ProductiveZeroRunStreak"/> before it flags, because
        /// the streak count alone cannot tell a normal gap between intervals from a stopped source.
        ///
        /// <para>Kept as an explicit name set for the same reason <see cref="OnLoadCollectorNames"/> is: so
        /// this classifier stays free of a dependency on the collector catalog. No other collector's source
        /// advances per Query Store interval today — <c>plan_correction</c> reads
        /// <c>sys.dm_db_tuning_recommendations</c> joined to <c>sys.query_store_plan</c> by
        /// (query_id, plan_id), a live catalog lookup keyed on the recommendation set rather than a per-
        /// interval aggregate (PerformanceMonitor.Collectors/PlanCorrectionCollector.cs), and
        /// <c>query_store_health</c> is a per-database configuration snapshot
        /// (<c>sys.database_query_store_options</c>), not a runtime-stats read.</para>
        /// </summary>
        private static readonly HashSet<string> IntervalSourcedCollectorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "query_store",
        };

        /// <summary>
        /// True when this collector's source advances once per Query Store interval rather than once per
        /// collection cycle (<see cref="IntervalSourcedCollectorNames"/>, #4473).
        /// </summary>
        public static bool IsIntervalSourcedCollector(string? collectorName) =>
            collectorName is not null && IntervalSourcedCollectorNames.Contains(collectorName);

        /// <summary>
        /// The longest a Query Store interval can legally take to close (#4473): 1440 minutes is the
        /// largest value <c>INTERVAL_LENGTH_MINUTES</c> accepts, and the extra 15 minutes is slack for the
        /// collector's own cadence rather than a second guess at the engine's clock. Named so the reason
        /// travels with the value rather than living only in a comment beside a bare literal.
        /// </summary>
        public static readonly TimeSpan QueryStoreLongestIntervalSlack = TimeSpan.FromMinutes(1440 + 15);

        /// <summary>
        /// The collectors whose rows exist only while the target is DOING something (#4620): a task
        /// waiting (<c>waiting_tasks</c>), a request running (<c>query_snapshots</c>), a job running or
        /// finishing (<c>running_jobs</c>, <c>job_history</c>), a procedure executing since the last cycle
        /// (<c>procedure_stats</c>, a delta read), another backend holding or queueing a lock
        /// (<c>pg_lock_stats</c>), a session holding a transaction open (<c>pg_session_states</c>), a statement
        /// executing in the last ten minutes (<c>query_stats</c>, #6453). On a
        /// target that sits idle for a night or a weekend, each of these correctly returns nothing for hours
        /// at a time, so three zero-row cycles after a productive one is their ordinary shape there rather
        /// than a regression. <see cref="ProducedThenStopped"/> holds them to
        /// <see cref="ActivitySourcedQuietBar"/> as well as the streak.
        ///
        /// <para><b>Deliberately NOT in it:</b> <c>memory_grant_stats</c>, which reads
        /// <c>sys.dm_exec_query_resource_semaphores</c> and so has rows whether or not anything is running.
        /// A zero streak there is a real fault, and it keeps the streak-only rule.</para>
        ///
        /// <para><b><c>query_stats</c> joined the set in #6453.</b> #4620 left it out because it stored rows on
        /// 99.6–100% of its runs on the busy targets measured then. It reads
        /// <c>sys.dm_exec_query_stats</c> for statements whose <c>last_execution_time</c> is in the last ten
        /// minutes, so on a target where nothing executes (an Azure SQL Database serverless or Hyperscale
        /// database nobody is querying) every run is SUCCESS with zero rows and the streak alone banded it
        /// WARNING <c>regressed_from_productive</c>. The classifier has no engine branch: the same history
        /// bands the same way on any engine, and a local SQL Server that read HEALTHY beside it was simply
        /// never idle. The 72 hour bar still flags a stop that outlasts an idle weekend.</para>
        ///
        /// <para><b>Polarity.</b> This list names the collectors to GIVE the longer leash to, so an omission
        /// fails toward the louder answer (the streak-only rule, a WARNING within minutes), never toward a
        /// quieter one. Kept as an explicit name set for the same reason <see cref="OnLoadCollectorNames"/>
        /// is, and pinned by both suites against the catalog's real names so a typo or a rename cannot
        /// silently drop a collector from it.</para>
        /// </summary>
        private static readonly HashSet<string> ActivitySourcedCollectorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "waiting_tasks",
            "query_snapshots",
            "running_jobs",
            "job_history",
            "procedure_stats",
            "pg_lock_stats",
            "pg_session_states",
            "query_stats",
        };

        /// <summary>
        /// True when this collector's rows exist only while the target has activity for it to report
        /// (<see cref="ActivitySourcedCollectorNames"/>, #4620). False for every other collector, and for a
        /// null name — absence of a name is not a claim about category.
        /// </summary>
        public static bool IsActivitySourcedCollector(string? collectorName) =>
            collectorName is not null && ActivitySourcedCollectorNames.Contains(collectorName);

        /// <summary>
        /// The names in <see cref="ActivitySourcedCollectorNames"/>, exposed read-only so both suites can pin
        /// the set against the catalog's real collector names.
        /// </summary>
        public static IReadOnlyCollection<string> ActivitySourcedCollectorNamesForPinning => ActivitySourcedCollectorNames;

        /// <summary>
        /// How long an activity-sourced collector (<see cref="IsActivitySourcedCollector"/>) may go without
        /// storing a row before <see cref="ProducedThenStopped"/> flags its zero-row streak (#4620): 72 hours.
        ///
        /// <para><b>Why a bar in hours at all.</b> Three runs is 3–15 minutes. On a busy target the gaps
        /// between this set's productive runs are minutes too, so the streak alone reads them correctly
        /// there. On an idle target the gaps are hours, and the streak alone banded these collectors
        /// WARNING nearly all the time. Measured over seven days on 5 mostly idle SQL Server test instances
        /// and 1 pgbench PostgreSQL instance, every series of these collectors that stored rows on only some
        /// of its runs sat at WARNING for 81–100% of the time after its first productive run, while it was
        /// working correctly.</para>
        ///
        /// <para><b>Why 72.</b> It clears a target that sits idle over a weekend, Friday evening to Monday
        /// morning being about 60 hours, with slack for the collector's own cadence. On the same fleet it
        /// cut the worst series to 39% and most to 8% or less (the PostgreSQL ones to 0%), where the one-day
        /// slack <see cref="QueryStoreLongestIntervalSlack"/> uses left 72% and 48 hours left 54%.</para>
        ///
        /// <para><b>What the longer bar costs, and why that is cheap.</b> This arm catches exactly one
        /// thing: a SILENT stop, a SUCCESS that stores nothing. Errors, denials, abandons and staleness are
        /// caught at once by the other arms whatever this value is. So on a busy target the only cost is
        /// that a silent stop is flagged 72 hours in rather than minutes in. #3885's measured case, a
        /// fortnight of zero-row successes, is still flagged: from 72 hours after the last productive run
        /// until that run ages out of the read's seven-day window. The comparison is strictly greater, like
        /// the interval arm's, so a target sitting exactly on the bar is still read as quiet.</para>
        ///
        /// <para><b>The bar is observed time, not wall time (#7242).</b> The quiet stretch is the sum over the
        /// trailing zero-row streak of the gap from each run to the next (from the run that broke the streak to
        /// the newest run), a gap counted at most <see cref="ObservedQuietGaps.GapCapMinutes"/>: three intervals,
        /// an hour at least. A gap longer than the cap is a stretch the service was not watching (stopped or
        /// down), so it counts only the cap, while runs spaced out by a saturated sweep add up to the real
        /// elapsed time. A service stopped over a weekend therefore cannot say the server was quiet through
        /// those hours, and counting them read 19 observed hours (1,141 runs at one minute) as 75 quiet hours.
        /// Where a surface cannot read the exact streak, runs times the interval stands in. The wall-clock gap
        /// since the last productive run must also pass the bar, which an observed stretch of that length implies.</para>
        /// </summary>
        public static readonly TimeSpan ActivitySourcedQuietBar = TimeSpan.FromHours(72);

        /// <summary>
        /// The collectors whose enumeration draws its item list from the target's USER DATABASES — exactly
        /// the collectors that override <c>BuildEnumerationQuery</c> today. For these, and only these,
        /// "the enumeration yielded 0 items" is worth qualifying against whether the target has any user
        /// databases at all (#1852): zero items on a server that has none is the ordinary, legitimate case
        /// and must stay quiet, while zero items on a server that HAS them is the interesting one — a login
        /// that cannot enter any of them, an exclusion filter that swallowed everything, or a feature no
        /// database has turned on.
        ///
        /// <para>Kept as an explicit name set for the same reason <see cref="OnLoadCollectorNames"/> is: so
        /// this classifier stays free of a dependency on the collector catalog. Both apps' suites pin the
        /// set against the catalog's actual enumerators, so a collector cannot start enumerating without a
        /// decision landing here.</para>
        /// </summary>
        private static readonly HashSet<string> UserDatabaseEnumeratorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "query_store",
            "database_scoped_config",
            "index_object_stats",
            "plan_correction",
            "query_store_health",
            "query_store_forced_plans",
            "query_store_hints",
            "identity_capacity",
            "object_inventory",
            "object_dependencies",
            // #1119: zero catalogs on a server with user databases is worth the note: the collector is on, and a catalog with another name needs its database list
            "ssrs_execution_log",
        };

        /// <summary>
        /// True when this collector enumerates the target's user databases, so a persistently empty
        /// enumeration can be qualified against whether the target actually has any (#1852). False for every
        /// other collector, which is what keeps an unmapped collector's note unqualified.
        /// </summary>
        public static bool ExpectsUserDatabases(string? collectorName) =>
            collectorName is not null && UserDatabaseEnumeratorNames.Contains(collectorName);

        /// <summary>
        /// The collectors for which "zero rows over the whole window" is the DOCUMENTED resting state
        /// (#3754): a row exists only when the monitored engine recorded an event or is inside a condition -
        /// an XE / trace / ring-buffer / server-log capture (a deadlock, a blocked-process report, a long
        /// completion, a system_health or default-trace event, a memory-pressure notification, a logged
        /// PostgreSQL deadlock, log event or captured plan), or a chain / held horizon that exists only while
        /// something is wrong (the SQL Server and PostgreSQL blocking captures, the xmin horizon). These are
        /// the collectors <see cref="FormatOutputFinding"/>'s event-collector sentence - "zero is the
        /// correct resting state on a well-behaved target and needs no action" - is TRUE of. It used to be
        /// offered to every collector that stored nothing and left no note, and on the issue's Azure server
        /// that put it on <c>database_scoped_config</c>, a configuration snapshot that returns a row per
        /// setting per database and for which zero is never a resting state.
        ///
        /// <para><b>Why a name list here, when #3160 refused one for this exact sentence.</b> #3160's
        /// objection was to a list of the PERIODIC collectors - the ones to withhold the sentence from -
        /// because such a list goes stale in the direction that makes it pass: the next snapshot collector
        /// to break gets the reassuring sentence until somebody remembers to add it. This list has the
        /// opposite polarity. It names the collectors to OFFER the sentence to, so an omission fails loud:
        /// a new event capture left off it gets the non-event sentence, which is not reassuring and says
        /// the zero needs a look, and the operator who reads it is the one who adds the name. Kept as an
        /// explicit set for the same reason <see cref="OnLoadCollectorNames"/> and
        /// <see cref="UserDatabaseEnumeratorNames"/> are - this classifier does not depend on the collector
        /// catalog - and pinned by both suites against the catalog's real names so a typo or a rename
        /// cannot silently drop a collector from it.</para>
        ///
        /// <para><b>Deliberately NOT in it:</b> the polled reads of current activity (waiting_tasks,
        /// query_snapshots, running_jobs, job_history and the rest of
        /// <see cref="ActivitySourcedCollectorNames"/>) whose zero on an idle target is legitimate too. They
        /// are not event captures, and the non-event sentence is worded to
        /// be honest for them without alarm - it says the source returned nothing on every run and that
        /// this needs a look "on a target that has anything for it to report", which an operator reading
        /// an idle development box can answer for themselves. Wrongly OMITTING a collector costs a
        /// non-reassuring sentence; wrongly INCLUDING one costs the reassuring sentence over a broken zero,
        /// which is the defect. So the list stays short.</para>
        /// </summary>
        private static readonly HashSet<string> EventCollectorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "deadlocks",
            "blocked_process_report",
            "long_query_completions",
            "system_health_events",
            "default_trace_events",
            "memory_pressure_events",
            "dmv_blocking_snapshot",
            /* The client-timeout XE capture: a row only when a client times out, so a quiet stretch is the
               normal answer and not a stopped collector (#6828). */
            "attention",
            "pg_deadlocks",
            "pg_log_events",
            "pg_plan_capture",
            "pg_blocking",
            "pg_xmin_horizon",
            /* A row only when AWS reports a new control-plane event (#12144). */
            "pg_instance_events",
        };

        /// <summary>
        /// True when this collector stores a row only when an event occurred or a condition held, so a
        /// zero-row window is its documented resting state (<see cref="EventCollectorNames"/>, #3754). False
        /// for every other collector, and for a null name - absence of a name is not a claim about category.
        /// </summary>
        public static bool IsEventCollector(string? collectorName) =>
            collectorName is not null && EventCollectorNames.Contains(collectorName);

        /// <summary>
        /// The collectors whose source holds nothing UNLESS something is enabled, running or configured (#5644 W13): a
        /// trace-flag list with no flag turned on, a SQL Agent running-job snapshot with no job in flight, a plan-correction
        /// list with no tuning recommendation, a replication-slot or standby list on a primary with none. A zero is the
        /// normal answer for them, so <see cref="FormatOutputFinding"/> must not call a persistent zero "a look" (the
        /// generic snapshot sentence the web audit flagged). Not event captures: nothing "occurred" - there is simply
        /// nothing set up to report - which is why they are not in <see cref="EventCollectorNames"/> and why the
        /// event sentence's "stores a row only when an event occurs" is not said of them. Same polarity rule as the event
        /// list: a name is added only for a source that is genuinely empty by default, so an omission fails loud (the
        /// "needs a look" sentence) rather than reassuring over a broken zero. Pinned against the catalog's real names by
        /// both suites. The AG state collectors are handled separately: a not-applicable row where Always On is off, and
        /// <see cref="EmptyWithoutFeatureCollectorNames"/> where it is on.
        /// </summary>
        private static readonly HashSet<string> ZeroIsNormalCollectorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "trace_flags",
            /* #11009: Darling checks server_config hourly and stores a capture only when a value changed or the newest one is a
               day old, so most hourly runs succeed with 0 rows. That is its normal answer, not a stopped collector. */
            "server_config",
            /* #12302: pg_slru_stats stores a cache's row only on change, after a start or every RefreshHours, so a quiet target logs many successful zero-row runs between rows. */
            "pg_slru_stats",
            "running_jobs",
            "plan_correction",
            "pg_replication_slots",
            "pg_replication_stats",
            /* A target with no logical replication subscription has nothing to store (#12144). */
            "pg_subscription_stats",
        };

        /// <summary>True when a zero-row window is the normal answer for this collector's source (<see cref="ZeroIsNormalCollectorNames"/>, #5644).
        /// False for every other collector and for a null name.</summary>
        public static bool IsZeroNormalCollector(string? collectorName) =>
            collectorName is not null && ZeroIsNormalCollectorNames.Contains(collectorName);

        /// <summary>
        /// #12396: collectors whose source holds no row on a server without the feature (the availability group reads and their distributed links).
        /// Kept out of <see cref="ZeroIsNormalCollectorNames"/> so <see cref="CanProduceThenStop"/> still judges a read that stored rows and then stopped.
        /// Without VIEW ANY DEFINITION the AG views hide their rows instead of failing, so a server that has the feature also reads zero:
        /// a listed collector reads as explained, and its sentence names that grant instead of claiming the feature is absent.
        /// </summary>
        private static readonly HashSet<string> EmptyWithoutFeatureCollectorNames = new(StringComparer.OrdinalIgnoreCase)
        {
            "ag_replica_states",
            "ag_database_replica_states",
            "dag_link_states",
            "dag_link_db_states",
        };

        /// <summary>True when a zero-row window is the normal answer for this collector's source (<see cref="IsZeroNormalCollector"/>
        /// or <see cref="EmptyWithoutFeatureCollectorNames"/>, #12396). False for every other collector and for a null name.</summary>
        public static bool IsZeroAnswerNormal(string? collectorName) =>
            IsZeroNormalCollector(collectorName)
            || IsEmptyWithoutFeatureCollector(collectorName);

        /// <summary>True for a collector in <see cref="EmptyWithoutFeatureCollectorNames"/> (#12396). False for every other collector and for a null name.</summary>
        public static bool IsEmptyWithoutFeatureCollector(string? collectorName) =>
            collectorName is not null && EmptyWithoutFeatureCollectorNames.Contains(collectorName);

        /// <summary>The names in <see cref="EmptyWithoutFeatureCollectorNames"/>, so both suites can pin them against the catalog.</summary>
        public static IReadOnlyCollection<string> EmptyWithoutFeatureCollectorNamesForPinning => EmptyWithoutFeatureCollectorNames;

        /// <summary>
        /// #9086: a HEALTHY row whose only remark is a zero the finding explains - a collector whose zero-row window is its normal answer
        /// (<see cref="IsZeroAnswerNormal"/>, a trace-flag list with no flag set, a job snapshot with no job running) with runs behind
        /// it, no error, denial, missing-session, missing-extension or abandoned run and no recorded note, so <see cref="FormatOutputFinding"/>
        /// says it read and found nothing. It is not "a look": get_collection_health keeps it in the partial_detail shape so its
        /// output_finding still shows, and counts it apart from the collectors that need one. An event collector is not here: it already
        /// compacts. A zero a snapshot collector cannot explain is not here either: that one does need a look.
        /// </summary>
        public static bool IsExplainedZero(
            string? healthStatus, string? collectorName, long rowsStored, long totalRuns, long errorCount, long sessionMissingCount,
            long extensionMissingCount, long permissionDeniedCount, long abandonedCount, long noteCount) =>
            string.Equals(healthStatus, Healthy, StringComparison.Ordinal)
            && IsZeroAnswerNormal(collectorName)
            && rowsStored == 0
            && totalRuns > 0
            && errorCount == 0
            && sessionMissingCount == 0
            && extensionMissingCount == 0
            && permissionDeniedCount == 0
            && abandonedCount == 0
            && noteCount == 0;

        /// <summary>The names in <see cref="ZeroIsNormalCollectorNames"/>, so both suites can pin them against the catalog.</summary>
        public static IReadOnlyCollection<string> ZeroIsNormalCollectorNamesForPinning => ZeroIsNormalCollectorNames;

        /// <summary>
        /// The names in <see cref="EventCollectorNames"/>, exposed read-only so both suites can pin the set
        /// against the catalog's real collector names (every entry must be a collector that exists) and
        /// against the four the <c>get_collection_health</c> description has always named as its examples.
        /// </summary>
        public static IReadOnlyCollection<string> EventCollectorNamesForPinning => EventCollectorNames;

        /// <summary>
        /// The leading text of the shared empty-enumeration note
        /// (<c>EnumeratedCollectorDriver.EmptyEnumerationMessage</c>), matched to tell that note apart from
        /// the probe-failure summary — which names its own cause and needs no inventory qualifier.
        ///
        /// <para>Duplicated here rather than referenced because PerformanceMonitor.Common deliberately does
        /// not depend on PerformanceMonitor.Collectors — the same boundary <see cref="OnLoadCollectorNames"/>
        /// keeps, and inverting it would drag the collector layer into every consumer of Common. Both apps'
        /// suites pin the two strings against each other, so editing one alone fails a build.</para>
        /// </summary>
        public const string EmptyEnumerationMarker = "enumeration yielded 0 items";

        /// <summary>
        /// What the qualifier adds inside the "(all N runs)" parentheses when the inventory says a
        /// persistently empty enumeration is surprising (#1852). Deliberately a statement about the TARGET
        /// rather than a verdict: the row stays HEALTHY and the operator gets the one fact that separates
        /// "nothing to collect" from "collecting nothing".
        /// </summary>
        public const string HasUserDatabasesQualifier = "target has user databases";

        /// <summary>
        /// The words every did-not-look note carries (#12153): a collector that never asked its source this cycle
        /// (an RDS collector on a host that is not an RDS endpoint) says so, and the note is built from this text so the
        /// writer and <see cref="IsDidNotLookNote"/> cannot drift.
        /// </summary>
        public const string DidNotLookNoteWords = "this cycle did not look";

        /// <summary>
        /// True when a collector's note carries the did-not-look words (#12153). A resting collector writes a note on
        /// most runs (counters, "no new events"), so a note alone says nothing: only these words mark a collector whose
        /// health row must keep its note. The words match anywhere in the note, because a later step can merge a second
        /// note after them (the first log run after a hash key rotation).
        /// </summary>
        public static bool IsDidNotLookNote(string? note) =>
            note is not null && note.Contains(DidNotLookNoteWords, StringComparison.Ordinal);

        /// <summary>
        /// Whether a collector's newest DENIAL postdates its newest SUCCESS — the answer to the only
        /// question a reader of <c>last_error</c> actually has: is this the collector's current state, or a
        /// fault from a code path it no longer takes (#3010)?
        ///
        /// <para><b>The field this exists for cannot be read correctly without it.</b> <c>last_error</c> is
        /// a single retained slot holding the newest ERROR/PERMISSIONS message in a seven-day window, and
        /// both MCP <c>get_collection_health</c> tools served it with no timestamp at all. So a message
        /// from six days ago, recorded on a route the collector has since stopped taking, read exactly like
        /// one from the last cycle — and nothing on the surface could contradict the assumption.</para>
        ///
        /// <para><b>Measured, and it produced a filed issue.</b> <c>pg_deadlocks</c> moved from the
        /// in-database <c>pg_read_file</c> route to the RDS log API. Its 15,885 PERMISSIONS runs stop dead
        /// at the cutover; all 50 targets have returned SUCCESS every day since. Six days later
        /// <c>get_collection_health</c> still showed HEALTHY, <c>errors 0</c>, a reassuring note, AND the
        /// stale 42501 — every element individually true, together describing a server being refused right
        /// now, which was false. #2994 was filed on that reading and closed as not-a-defect.</para>
        ///
        /// <para><b>Why a comparison of instants and not a rate.</b> A denial RATE would read 15.9% on
        /// that collector today and call it denied — sending an operator to issue a grant for a route the
        /// collector does not use. Two stored instants out of one aggregate over one window answer the
        /// currency question directly, and the answer flips the moment a success lands.</para>
        ///
        /// <para><b>Deliberately NOT an input to <see cref="Classify"/>.</b> This reports; it does not
        /// band. The banding chain is untouched by #3010, and widening a band on this predicate is a
        /// separate question with its own evidence bar — one nothing measured here clears.</para>
        /// </summary>
        /// <param name="permissionDeniedCount">PERMISSIONS runs in the window (<c>permission_denied_count</c>).</param>
        /// <param name="errorCount">
        /// ERROR runs in the window; any at all makes this false. The precondition lives WITH the
        /// derivation rather than at each caller so relaxing one cannot silently widen the other: with an
        /// ERROR present, "denied since the last success" is no longer the whole story of what went wrong.
        /// </param>
        /// <param name="lastSuccessTimeUtc">
        /// The newest SUCCESS/SKIPPED instant (<c>last_success_time</c>), or null when the window holds no
        /// success — in which case a denial is trivially the newest outcome.
        /// </param>
        /// <param name="lastDeniedTimeUtc">
        /// The newest PERMISSIONS instant (<c>last_denied_time</c>). Null says nothing was denied inside
        /// the window, whatever the count claims, so this returns false.
        /// </param>
        public static bool DeniedSinceLastSuccess(
            long permissionDeniedCount,
            long errorCount,
            DateTime? lastSuccessTimeUtc,
            DateTime? lastDeniedTimeUtc)
        {
            if (permissionDeniedCount <= 0 || errorCount > 0 || lastDeniedTimeUtc is null)
            {
                return false;
            }

            /* Both instants come from ONE aggregate over ONE window, so this compares two stored values
               rather than two clock reads — which is why the decision takes timestamps instead of two
               independently-computed elapsed-hours doubles. Two DateTime.UtcNow subtractions taken
               microseconds apart can order equal instants either way, and this answer has to be stable.

               Strictly greater: equal instants are NOT "denied since". A tie is a window whose newest
               success and newest denial landed in the same cycle, where "which came last" is not a fact
               the store holds, and claiming currency on a coin flip is the defect this reports on. */
            return lastSuccessTimeUtc is null || lastDeniedTimeUtc.Value > lastSuccessTimeUtc.Value;
        }

        /// <summary>
        /// A collector that WAS producing rows and now reports a named skip every cycle has REGRESSED, and
        /// this is the predicate that says so (#3819). Three stored instants out of the one aggregate the
        /// health reads already take, so a caller can never compose it from instants describing different
        /// windows.
        ///
        /// <para><b>The reading this exists to end.</b> The <c>.453</c> install took
        /// <c>pg_statement_stats</c> from 85% productive to <c>EXTENSION_MISSING</c> every cycle on 23 of
        /// 50 PostgreSQL clusters. For the first day after it, the row read HEALTHY — the ladder saw a
        /// recent success (the last productive cycle, hours old), no errors, and rates of zero — and the
        /// install countersign, which reads this surface, accepted that for 24 hours. Only when the success
        /// clock ran past the FAILING cutoff did any band move. A named skip on a collector that had been
        /// producing is a different fact from the same status on one that never has, and nothing here could
        /// tell them apart.</para>
        ///
        /// <para><b>Why the band arms cannot catch it.</b>
        /// <see cref="ExtensionMissing"/> and <see cref="NoPermissions"/> are both gated on
        /// <c>successCount == 0</c> — the window's story has to be nothing but the skip. A regressed
        /// collector's window holds its productive days, so it never reaches either arm; it falls through
        /// to the staleness ladder and reads HEALTHY until the success ages out. The two conditions are
        /// therefore disjoint by construction: the benign band and this predicate cannot both describe one
        /// row, which is what keeps the Aurora optional-extension class honest.</para>
        ///
        /// <para><b>Why it takes instants rather than a status word.</b> The named-skip vocabulary lives in
        /// <c>CollectorRuntimePrecondition</c>, in the collector assembly, and this one deliberately
        /// depends on nothing (the boundary <see cref="OnLoadCollectorNames"/> keeps). The reads resolve
        /// the vocabulary at the STORE — where the question is asked of every row anyway — and hand back
        /// two instants: when this collector last did something that was NOT a named skip, and when it
        /// last stored a row. Both are plain aggregates over the window the read already takes, so the
        /// fleet rollup and the per-server grid compute the identical predicate without the fleet read
        /// growing a window function.</para>
        ///
        /// <para><b>What it is bounded by, stated rather than implied.</b> Both reads window seven days,
        /// so this can only see productivity that is still inside that window. A skip older than the
        /// window leaves no productive row to find and the collector reverts to its ordinary band — which
        /// is the honest answer, because at that point the read holds no evidence of a regression, and a
        /// WARNING that never expires is a mute nobody tracks. The install countersign this serves reads
        /// the surface within hours of an install, which is well inside that bound.</para>
        /// </summary>
        /// <param name="lastRunTimeUtc">The newest run of ANY status (<c>last_run_time</c>). Null means the
        /// collector left no row in the window at all, which is NEVER_RUN's question, not this one.</param>
        /// <param name="lastNonSkipTimeUtc">
        /// The newest run whose status was NOT a named skip (<c>last_non_skip_time</c>) — the instant the
        /// current skip streak began after. Null means every run in the window was a skip, which is the
        /// never-produced-here case the benign band already describes correctly.
        /// </param>
        /// <param name="lastProductiveTimeUtc">The newest run that stored rows
        /// (<c>last_productive_time</c>). Null means the window holds no productivity to have regressed
        /// from.</param>
        public static bool RegressedFromProductive(
            DateTime? lastRunTimeUtc,
            DateTime? lastNonSkipTimeUtc,
            DateTime? lastProductiveTimeUtc)
        {
            if (lastRunTimeUtc is null || lastNonSkipTimeUtc is null || lastProductiveTimeUtc is null)
            {
                return false;
            }

            /* Currently skipping: the newest run postdates the newest non-skip, so every run since that
               instant was a named skip. Strictly greater, for the reason DeniedSinceLastSuccess is strict —
               equal instants mean the newest run IS the non-skip one, and a tie decided the other way
               would claim a streak that has not started. */
            if (lastNonSkipTimeUtc.Value >= lastRunTimeUtc.Value)
            {
                return false;
            }

            /* And the productivity has to sit BEFORE the streak rather than inside it. A named skip stores
               nothing, so this holds on every row the store can currently produce; asserted anyway, because
               what makes this a regression is the ORDER of the two facts, and a predicate that assumed the
               order would be reporting its own assumption. */
            return lastProductiveTimeUtc.Value <= lastNonSkipTimeUtc.Value;
        }

        /// <summary>
        /// How many consecutive SUCCESS-with-zero-rows runs make a productive collector's silence a
        /// REGRESSION rather than a quiet cycle (#3885) — three.
        ///
        /// <para><b>Justified from the collectors' own cadence, not picked.</b> Every scheduled collector
        /// in <c>CollectorScheduleDefaults</c> that stores rows on a periodic loop runs at 1–5 minutes, so
        /// three consecutive runs is 3–15 minutes of a source returning nothing. A single empty cycle is
        /// ordinary on nearly all of them; two is ordinary on a quiet target at 3 a.m. Three in a row on a
        /// collector that was producing earlier in the SAME window is the shape that does not happen by
        /// accident on a source that always has something to return, and 3–15 minutes is far below any
        /// window an operator would call a gap.</para>
        ///
        /// <para><b>The exception #4620 measured.</b> A collector whose source is current ACTIVITY
        /// (<c>job_history</c>, <c>running_jobs</c>, <c>waiting_tasks</c> and the rest of
        /// <see cref="IsActivitySourcedCollector"/>'s set) goes quiet for hours, not minutes, on an idle
        /// target, so three zero-row runs there DOES happen by accident, every night.
        /// <see cref="ProducedThenStopped"/> holds those to <see cref="ActivitySourcedQuietBar"/> as well as
        /// this streak.</para>
        ///
        /// <para><b>Why not higher.</b> The measured case ran 1,900+ consecutive zero-row successes over a
        /// fortnight, so any N from 3 upward would have caught it; N is therefore chosen for the FALSE
        /// POSITIVE floor rather than for detection, and the cost of a larger N is paid entirely in
        /// time-to-notice on the next occurrence. Three is the smallest value that cannot be reached by one
        /// idle minute plus a retry.</para>
        /// </summary>
        public const long ProductiveZeroRunStreak = 3;

        /// <summary>
        /// A collector that WAS producing rows and is now recording SUCCESS with ZERO rows, run after run,
        /// has regressed just as surely as one reporting a named skip (#3885) — and until this arm existed
        /// nothing on any health surface could say so.
        ///
        /// <para><b>The reading this exists to end.</b> <c>job_history</c> dedups on a numeric high-water
        /// mark taken from the target's <c>sysjobhistory</c> identity. A weekly cleanup window on the
        /// largest production store purges that table and regresses the identity, so the stored watermark
        /// (millions) outlived the identity it was taken from (thousands) and the collector's filter matched
        /// nothing, forever. The query was VALID and returned zero rows, so every run recorded SUCCESS:
        /// 41 of 43 servers stopped storing job history for up to two weeks and the health surface banded
        /// every one of them HEALTHY the whole time. #3819's regression arm could not see it, because that
        /// one keys on the STATUS — a skip word — and this collector's status was the most reassuring word
        /// the vocabulary has.</para>
        ///
        /// <para><b>Why a streak and not just "zero rows now".</b> Zero rows on one cycle is the ordinary
        /// resting state of most polled snapshots: nothing ran, nothing blocked, nothing waited. What is
        /// not ordinary is zero rows on EVERY cycle for <see cref="ProductiveZeroRunStreak"/> runs on a
        /// collector that produced earlier in the same window — that is a reader whose source went away or
        /// whose filter stopped matching, and it is a different fact from a collector that never produced
        /// here. The one place a streak that short IS ordinary is a collector whose source is current
        /// activity on an idle target (#4620), which is why those are also held to
        /// <see cref="ActivitySourcedQuietBar"/>.</para>
        ///
        /// <para><b>What stays benign, deliberately.</b> An event collector
        /// (<see cref="IsEventCollector"/>) stores a row only when the monitored engine recorded an event,
        /// so a fortnight of zeros is its DOCUMENTED resting state and it can never reach this arm however
        /// long the streak runs — the same closed, fail-loud list <see cref="FormatOutputFinding"/> already
        /// uses, reused rather than re-invented so one decision governs both sentences. An on-load
        /// collector (<see cref="IsOnLoadCollector"/>) is excluded too: it runs on connect, not on a loop,
        /// so three of its runs are three tab opens spanning any amount of time and "consecutive" carries
        /// no cadence to read it against. And a collector that never produced inside the window has no
        /// productivity to have regressed FROM, which is the null case the ordinary bands describe
        /// correctly today.</para>
        ///
        /// <para><b>Bounded by the read's own window</b>, like <see cref="RegressedFromProductive"/>: the
        /// productive history has to still be inside the seven days both reads take. Once the last
        /// productive run ages out there is no evidence of a regression left to report, the collector
        /// reverts to its ordinary band, and the persistent zero is then the OUTPUT FINDING's story
        /// ("not an event-triggered collector … needs a look") rather than a WARNING that never expires.
        /// The <c>last_productive_at</c> the surfaces already publish is the same instant this reads, so a
        /// reader can always see how close to that bound the answer sits.</para>
        ///
        /// <para><b>Disjoint from <see cref="RegressedFromProductive"/> by construction.</b> That one
        /// requires the newest run to be a named SKIP; this one requires the newest runs to be SUCCESSES
        /// that stored nothing. One row cannot satisfy both, which is why the two can share the WARNING
        /// floor, the <c>regressed_from_productive</c> flag and the fleet's one regressed count without
        /// either double-counting or masking the other.</para>
        /// </summary>
        /// <param name="collectorName">
        /// The collector's name, for the two exclusions above. Null is treated as neither event nor
        /// on-load — absence of a name is not a claim about category — so an unnamed row is judged on its
        /// numbers alone.
        /// </param>
        /// <param name="trailingZeroRowSuccessRuns">
        /// How many runs, counting back from the newest, were SUCCESS with <c>rows_collected = 0</c> and
        /// nothing else (<c>trailing_zero_row_success_runs</c>). A streak broken by an error, a denial, a
        /// skip or a productive run counts zero, because what this measures is the collector's CURRENT
        /// state and any of those is a different current state.
        /// </param>
        /// <param name="lastProductiveTimeUtc">
        /// The newest run that stored rows (<c>last_productive_time</c>) — the same instant
        /// <see cref="RegressedFromProductive"/> reads. Null means the window holds no productivity to
        /// have regressed from, which is the never-produced-here case that stays benign.
        /// </param>
        /// <param name="frequencyMinutes">
        /// The collector's effective interval on this server, in minutes (#7242). Only the activity-sourced
        /// arm reads it, to turn the trailing run count into observed time. Zero or less means the cadence
        /// is unknown, and that arm then falls back to the wall clock alone.
        /// </param>
        /// <param name="observedQuietMinutes">
        /// The observed quiet time of the streak in minutes (<see cref="ObservedQuietGaps.Minutes"/>), or null
        /// where the exact streak was not read, which falls back to runs times the interval.
        /// </param>
        public static bool ProducedThenStopped(
            string? collectorName,
            long trailingZeroRowSuccessRuns,
            DateTime? lastProductiveTimeUtc,
            int frequencyMinutes,
            double? observedQuietMinutes = null) =>
            ProducedThenStopped(collectorName, trailingZeroRowSuccessRuns, lastProductiveTimeUtc, DateTime.UtcNow, frequencyMinutes, observedQuietMinutes);

        /// <summary>
        /// The clock-aware overload (#4473): for an interval-sourced collector
        /// (<see cref="IsIntervalSourcedCollector"/>) — one whose source only advances once per Query
        /// Store interval rather than once per collection cycle — the streak count alone cannot tell a
        /// normal gap between intervals from a stopped source, because <c>query_store</c> runs every five
        /// minutes while its interval can be up to a day wide. So for that collector the flag also requires
        /// <paramref name="nowUtc"/> to be more than <see cref="QueryStoreLongestIntervalSlack"/> PAST
        /// <paramref name="lastProductiveTimeUtc"/> — strictly greater, so a target sitting exactly at the
        /// slack boundary is still read as within its normal cadence. An activity-sourced collector
        /// (<see cref="IsActivitySourcedCollector"/>, #4620) gets the same shape with
        /// <see cref="ActivitySourcedQuietBar"/> as its bound. Every other collector keeps the streak-only
        /// rule unchanged.
        /// </summary>
        /// <param name="nowUtc">
        /// The instant to measure the gap against, in UTC. Every caller passes <see cref="DateTime.UtcNow"/>
        /// — this parameter exists so a pin can hold the clock still rather than to change any caller's
        /// semantics.
        /// </param>
        /// <param name="frequencyMinutes">
        /// The collector's effective interval on this server, in minutes (#7242). Zero or less means the
        /// cadence is unknown, and the activity-sourced arm then falls back to the wall clock alone, as it
        /// read before #7242.
        /// </param>
        /// <param name="observedQuietMinutes">
        /// The time the service actually observed the server quiet, in minutes: the sum over the zero-row
        /// streak of each gap between runs, a gap counted at most <see cref="ObservedQuietGaps.GapCapMinutes"/>
        /// (<see cref="ObservedQuietGaps.Minutes"/>). Null where the surface did not read the exact streak (the
        /// estimate path), which falls back to <paramref name="trailingZeroRowSuccessRuns"/> times the interval.
        /// </param>
        public static bool ProducedThenStopped(
            string? collectorName,
            long trailingZeroRowSuccessRuns,
            DateTime? lastProductiveTimeUtc,
            DateTime nowUtc,
            int frequencyMinutes,
            double? observedQuietMinutes = null)
        {
            if (lastProductiveTimeUtc is null || trailingZeroRowSuccessRuns < ProductiveZeroRunStreak)
            {
                return false;
            }

            /* The two categories for which a zero-row run says nothing about health: an event capture at
               rest, and an on-load read whose "consecutive runs" are tab opens rather than cycles. Both
               are resolved through the existing predicates rather than a third name list, so a collector
               cannot be an event capture for one sentence and a regression for another.
               #10167: a collector whose source is empty unless something is running (ZeroIsNormalCollectorNames) can store a
               stray row by chance, such as running_jobs catching one job mid-run in a five-minute snapshot. Every empty run after
               it is the normal reading, not a stop. A run that failed is no part of this streak and still shows through the
               failure paths. */
            if (!CanProduceThenStop(collectorName))
            {
                return false;
            }

            /* An interval-sourced collector's normal cadence is ten or eleven zero-row cycles between
               productive ones, so the streak alone would flag it every day. It still needs the ~1-day-plus
               backstop, both for a real stop (Query Store going READ_ONLY) and because get_query_store_health
               already catches the common case earlier — this arm is the fallback for whatever that state
               check misses. */
            if (IsIntervalSourcedCollector(collectorName))
            {
                return nowUtc - lastProductiveTimeUtc.Value > QueryStoreLongestIntervalSlack;
            }

            /* An activity-sourced collector on an idle target returns nothing for hours at a time, which
               the streak alone read as a stop every night (#4620). Same shape as the interval arm: the
               streak AND a quiet longer than anything an idle weekend explains. The quiet is OBSERVED time
               (#7242): the gaps between the zero-row runs the service made, each counted at most
               ObservedQuietGaps.GapCapMinutes. A stretch longer than the cap is time the service was not
               watching (stopped or down), so only the cap of it counts, while runs spaced out by a
               saturated sweep still add up to the real elapsed time. Where the exact streak was not read,
               runs times the interval stands in. The wall-clock gap stays a second condition: a streak
               cannot be longer in observed time than the wall time it sits in, so it only guards a run
               count that is larger than the elapsed time allows. */
            if (IsActivitySourcedCollector(collectorName))
            {
                if (nowUtc - lastProductiveTimeUtc.Value <= ActivitySourcedQuietBar)
                {
                    return false;
                }

                return frequencyMinutes <= 0
                    || (observedQuietMinutes ?? trailingZeroRowSuccessRuns * (double)frequencyMinutes) > ActivitySourcedQuietBar.TotalMinutes;
            }

            return true;
        }

        /// <summary>
        /// Whether a run of empty successes can mean this collector stopped producing (#12147): false for an event
        /// capture, an on-load read and a collector whose source is empty unless something is running, the three
        /// kinds <see cref="ProducedThenStopped(string?, long, DateTime?, DateTime, int, double?)"/> never flags.
        /// A read uses it to skip counting a streak nothing would judge.
        /// </summary>
        public static bool CanProduceThenStop(string? collectorName) =>
            !IsEventCollector(collectorName) && !IsOnLoadCollector(collectorName) && !IsZeroNormalCollector(collectorName);

        /// <summary>
        /// Whether the activity-sourced quiet bar (#7242) is the deciding question for this row: an
        /// activity-sourced collector that produced once and whose last productive run is older than
        /// <see cref="ActivitySourcedQuietBar"/> on the wall clock. Only such a row needs the EXACT count of
        /// zero-row runs, because <see cref="EstimateTrailingZeroRowSuccessRuns"/> divides elapsed time by the
        /// cadence and so hands the wall clock back, hours the service was stopped included. A surface that
        /// estimates (the fleet card, the Viewer's overview) reads the exact count for just these rows.
        /// </summary>
        public static bool NeedsObservedQuietRuns(string? collectorName, DateTime? lastProductiveTimeUtc, DateTime nowUtc) =>
            lastProductiveTimeUtc is not null
            && IsActivitySourcedCollector(collectorName)
            && nowUtc - lastProductiveTimeUtc.Value > ActivitySourcedQuietBar;

        /// <summary>
        /// The width of the trailing zero-row-success streak ESTIMATED from two instants and the
        /// collector's cadence (#3885) — for the one surface that cannot count the runs.
        ///
        /// <para><b>Why an estimate exists at all.</b> The per-server health read resolves the exact width
        /// off a ranked subquery it already has. The fleet rollup has no subquery, groups the whole fleet's
        /// seven days of <c>collection_log</c> with a hash aggregate, and #3735 memoized it precisely
        /// because three concurrent copies crossed the store role's 15 s statement timeout — putting a
        /// fleet-wide sort in front of that GROUP BY to buy one integer would spend the headroom that fix
        /// bought. Two MAX()es are free there, and elapsed time over cadence converts them into the run
        /// count the predicate needs.</para>
        ///
        /// <para><b>What it can get wrong, stated rather than hidden.</b> It assumes the collector ran on
        /// its shipped cadence across the gap, so a server whose sweep was saturated (or whose service was
        /// down) for part of it will read HIGH by however many cycles were skipped. That direction is the
        /// deliberate one for a COUNT ON A CARD: the error is bounded by the gap itself, the per-server
        /// read beside it is exact, and a fleet number that under-read would put this class back under
        /// HEALTHY, which is the defect. At the N=3 boundary the two surfaces can therefore disagree for
        /// one cadence; the card's own detail rows are where the disagreement is resolved, and they are
        /// exact.</para>
        ///
        /// <para>Returns 0 for a cadence of 0 — an on-load or unknown collector, where elapsed time over
        /// cadence is undefined and where <see cref="ProducedThenStopped"/> excludes the row anyway.</para>
        /// </summary>
        /// <param name="lastRunTimeUtc">The newest run of ANY status (<c>last_run_time</c>).</param>
        /// <param name="lastStreakBreakTimeUtc">
        /// The newest run that was NOT a zero-row success (<c>last_zero_row_streak_break_time</c>) — the
        /// instant the current streak began after. Null means no run in the window breaks it, so every run
        /// in the window is one, and the caller's own total is the answer.
        /// </param>
        /// <param name="totalRuns">Runs in the window — the answer when nothing breaks the streak.</param>
        /// <param name="frequencyMinutes">The collector's shipped cadence in minutes.</param>
        public static long EstimateTrailingZeroRowSuccessRuns(
            DateTime? lastRunTimeUtc,
            DateTime? lastStreakBreakTimeUtc,
            long totalRuns,
            int frequencyMinutes)
        {
            if (lastRunTimeUtc is null)
            {
                return 0;
            }

            /* Nothing in the window broke the streak, so the window IS the streak and no arithmetic is
               needed -- this arm is also the only one that answers correctly for a collector whose cadence
               is unknown. */
            if (lastStreakBreakTimeUtc is null)
            {
                return totalRuns;
            }

            if (frequencyMinutes <= 0 || lastStreakBreakTimeUtc.Value >= lastRunTimeUtc.Value)
            {
                return 0;
            }

            /* Runs strictly AFTER the break: the elapsed span divided by the cadence counts the intervals
               between the break and the newest run, and each of those intervals is closed by exactly one
               run. No +1 - the interval count already excludes the breaking run and includes the newest
               one, and adding one would count the break itself as part of the streak it ends. Floor rather
               than round, so a partial interval cannot manufacture a run that has not happened. */
            var elapsedMinutes = (lastRunTimeUtc.Value - lastStreakBreakTimeUtc.Value).TotalMinutes;
            return (long)Math.Floor(elapsedMinutes / frequencyMinutes);
        }

        /// <summary>
        /// The sentence a produced-then-stopped collector carries (#3885), or null when the row is not one.
        /// States the same three facts in the same order <see cref="FormatRegressedFromProductiveFinding"/>
        /// does — how much it produced, when it stopped, what it has said since — with the last of those
        /// being the shape that makes this class invisible today: the runs since are SUCCESSES.
        ///
        /// <para>The closing clause is the general lesson rather than the measured cause, because the
        /// causes are several and all of them present identically here: a dedup watermark whose source
        /// identity regressed, a filter that stopped matching, a renamed or dropped source object, a
        /// registration re-pointed at a different instance. What an operator needs from the sentence is
        /// that the zero is not rest.</para>
        ///
        /// <para><paramref name="rowsInPriorWindow"/> is the row's <c>rows_stored</c> over the read's own
        /// window. Unlike the skip case, that figure is NOT entirely pre-regression here in principle — a
        /// zero-row SUCCESS adds nothing to it, so in practice it is, and it is taken from the same window
        /// total for the same reason: a count from a second, differently-bounded aggregate could describe
        /// different runs.</para>
        /// </summary>
        /// <param name="rowsInPriorWindow">Rows stored over the window (<c>rows_stored</c>).</param>
        /// <param name="lastProductiveTimeUtc">When it last stored anything
        /// (<c>last_productive_time</c>) — the instant it stopped producing.</param>
        /// <param name="trailingZeroRowSuccessRuns">The streak's width
        /// (<c>trailing_zero_row_success_runs</c>) — how many SUCCESS runs have stored nothing since.</param>
        public static string? FormatProducedThenStoppedFinding(
            long rowsInPriorWindow,
            DateTime? lastProductiveTimeUtc,
            long trailingZeroRowSuccessRuns)
        {
            if (lastProductiveTimeUtc is null || trailingZeroRowSuccessRuns <= 0)
            {
                return null;
            }

            return string.Format(
                CultureInfo.InvariantCulture,
                "produced {0:N0} rows until {1} and has recorded SUCCESS with zero rows on {2:N0} runs "
                + "since. A collector that stops producing is a different fact from one that never "
                + "produced",
                rowsInPriorWindow,
                DateTime.SpecifyKind(lastProductiveTimeUtc.Value, DateTimeKind.Utc)
                    .ToString("u", CultureInfo.InvariantCulture),
                trailingZeroRowSuccessRuns);
        }

        /// <summary>
        /// The band a row carries once <see cref="RegressedFromProductive"/> is known: WARNING where the
        /// ladder said HEALTHY, and the ladder's own answer everywhere else (#3819).
        ///
        /// <para>#3885 widened what reaches this from the skip predicate alone to either regression class —
        /// callers pass the OR of the two — so the floor, the flag and the fleet count stayed one decision
        /// instead of growing a second parallel set. The parameter name is unchanged because the question
        /// it asks is unchanged: has this collector stopped doing what it used to do.</para>
        ///
        /// <para><b>It can only ever make a row louder.</b> HEALTHY is the only band a regressed collector
        /// reaches that is quieter than WARNING — the two benign skip bands are unreachable for it (see
        /// <see cref="RegressedFromProductive"/>), and STALE, FAILING and STOPPED all already say more than
        /// WARNING would. So this is a floor, not a re-banding: nothing that was alarming becomes less so,
        /// and the attribution a louder band carries is not traded away for a flag. A row that keeps its
        /// louder band still reports <c>regressed_from_productive</c> and still counts in the fleet's
        /// regressed total, because the flag and the band answer different questions.</para>
        ///
        /// <para><b>WARNING rather than a new band string</b>, for the reason
        /// <see cref="WarningAbandonRatePercent"/> gives: WARNING is already the "degrading but still
        /// running" verdict, and a new string would have to be learned by four independent display
        /// mappings, two of which default in opposite directions — one to "Unknown" and one to the brush it
        /// gives HEALTHY. Attribution is not lost by sharing the band, because the regression flag and its
        /// finding sit on the same row.</para>
        /// </summary>
        public static string BandWithRegression(string band, bool regressedFromProductive) =>
            regressedFromProductive && string.Equals(band, Healthy, StringComparison.Ordinal)
                ? Warning
                : band;

        /// <summary>
        /// Whether the window's successes all stored nothing and every run since the newest of them is
        /// <see cref="ExtensionMissing"/> (#9101). Such a window is the absent extension alone: the collector
        /// has never read anything here, and the successes are runs that found nothing to read.
        ///
        /// <para><b>The reading this ends.</b> A collector can record SUCCESS with zero rows while its extension
        /// is absent, and later record the named skip for the same state. Its window then holds successes, so the
        /// <see cref="ExtensionMissing"/> arm of <see cref="Classify"/> (gated on no success) is unreachable, and
        /// the success clock bands it FAILING once the newest of them is a day old, until they leave the
        /// window.</para>
        ///
        /// <para><b>Exact from what every health read already selects.</b> Three counts and three instants:
        /// the window holds nothing but successes and extension-missing runs
        /// (<paramref name="totalRuns"/> is their sum), no run stored a row
        /// (<paramref name="lastProductiveTimeUtc"/> is null), and the newest run is later than the newest run
        /// that was not a named skip. With only those two kinds in the window the newest non-skip run is the
        /// newest success, so every run after it is extension-missing. A window that also holds an error, a
        /// refusal, an abandoned or a yielded run keeps the ordinary ladder.</para>
        ///
        /// <para><b>Disjoint from both regressions.</b> <see cref="RegressedFromProductive"/> and
        /// <see cref="ProducedThenStopped"/> need a productive run inside the window and this needs none, so a
        /// collector that stored rows and then lost its extension keeps its band. The exception is a Performance Insights collector (#11926, #12431,
        /// <see cref="IsPerformanceInsightsCollector"/>): Performance Insights off is the operator's setting,
        /// so once its last success is past the STALE cutoff the stored rows no longer keep the band. A success after the skips is
        /// the newest non-skip run, so it counts as a success.</para>
        /// </summary>
        /// <param name="totalRuns">Every run in the window.</param>
        /// <param name="successCount">Runs recorded SUCCESS.</param>
        /// <param name="extensionMissingCount">Runs recorded <c>EXTENSION_MISSING</c>.</param>
        /// <param name="lastRunTimeUtc">The newest run of any status (<c>last_run_time</c>).</param>
        /// <param name="lastNonSkipTimeUtc">The newest run that was not a named skip (<c>last_non_skip_time</c>).</param>
        /// <param name="lastProductiveTimeUtc">The newest run that stored rows (<c>last_productive_time</c>).</param>
        /// <param name="collectorName">The collector the window belongs to. Only a Performance Insights collector
        /// reads it (#11926, #12431).</param>
        /// <param name="hoursSinceLastSuccess">The caller's elapsed hours since the newest success, read only for
        /// a Performance Insights collector.</param>
        /// <param name="frequencyMinutes">The collector's cadence, read only for a Performance Insights collector.</param>
        public static bool EmptySuccessesBeforeExtensionMissing(
            long totalRuns,
            long successCount,
            long extensionMissingCount,
            DateTime? lastRunTimeUtc,
            DateTime? lastNonSkipTimeUtc,
            DateTime? lastProductiveTimeUtc,
            string? collectorName,
            double hoursSinceLastSuccess,
            int frequencyMinutes)
        {
            if (successCount <= 0 || extensionMissingCount <= 0 || totalRuns != successCount + extensionMissingCount)
            {
                return false;
            }

            if (lastRunTimeUtc is null || lastNonSkipTimeUtc is null)
            {
                return false;
            }

            /* #11926, #12431. The collectors whose setting the skip message names: Performance Insights off is an operator's
               choice, so a window of successes (stored rows or not) then only EXTENSION_MISSING is the setup state once the
               last success is stale. Within the stale threshold the ordinary ladder keeps its WARNING regression floor.
               Every other collector keeps #9101: a lost extension after stored rows is a regression that stays loud. */
            var productiveAllowed = IsPerformanceInsightsCollector(collectorName)
                && hoursSinceLastSuccess > StaleThresholdHours(frequencyMinutes);
            if (lastProductiveTimeUtc is not null && !productiveAllowed)
            {
                return false;
            }

            /* Strictly later, as RegressedFromProductive is: equal instants mean the newest run is the success. */
            return lastRunTimeUtc.Value > lastNonSkipTimeUtc.Value;
        }

        /// <summary>The first collector #11926 reads as a setup state when its last success is stale: Performance Insights off.</summary>
        public const string PgCpuUtilizationCollectorName = "pg_cpu_utilization";

        /// <summary>The second collector whose <c>EXTENSION_MISSING</c> run means Performance Insights is off (#12407, #12431).</summary>
        public const string PgWaitInsightsCollectorName = "pg_wait_insights";

        /// <summary>True for the collectors that record <c>EXTENSION_MISSING</c> when Performance Insights is off (#12407).</summary>
        public static bool IsPerformanceInsightsCollector(string? collectorName) =>
            string.Equals(collectorName, PgCpuUtilizationCollectorName, StringComparison.Ordinal)
            || string.Equals(collectorName, PgWaitInsightsCollectorName, StringComparison.Ordinal);

        /// <summary>
        /// The success count <see cref="Classify"/> is given (#9101): zero when
        /// <see cref="EmptySuccessesBeforeExtensionMissing"/> holds, so the ladder reads the window as the skip
        /// alone and returns <see cref="ExtensionMissing"/>, and <paramref name="successCount"/> otherwise.
        /// Resolved by the caller, like the cadence, so the ladder stays a function of run-class counts. Every
        /// surface passes this to <see cref="Classify"/> and <see cref="RecoveryCouldChangeBand"/>, and keeps
        /// reporting the raw count. The collector name, hours and cadence are the #11926 collector rule, see
        /// <see cref="EmptySuccessesBeforeExtensionMissing"/>, and the error count is the #12407 one, see <see cref="SetupStateAfterErrors"/>.
        /// </summary>
        public static long SuccessCountForLadder(
            long totalRuns,
            long successCount,
            long extensionMissingCount,
            DateTime? lastRunTimeUtc,
            DateTime? lastNonSkipTimeUtc,
            DateTime? lastProductiveTimeUtc,
            string? collectorName,
            double hoursSinceLastSuccess,
            int frequencyMinutes = 0,
            long errorCount = 0,
            double hoursSinceLastNonSkip = 0) =>
            EmptySuccessesBeforeExtensionMissing(
                totalRuns, successCount, extensionMissingCount, lastRunTimeUtc, lastNonSkipTimeUtc, lastProductiveTimeUtc,
                collectorName, hoursSinceLastSuccess, frequencyMinutes)
                || SetupStateAfterErrors(
                    collectorName, totalRuns, successCount, errorCount, extensionMissingCount, lastRunTimeUtc, lastNonSkipTimeUtc,
                    hoursSinceLastNonSkip, frequencyMinutes)
                ? 0
                : successCount;

        /// <summary>
        /// The error count <see cref="Classify"/> is given: zero when <see cref="SetupStateAfterErrors"/> holds, so the
        /// errors left in the window do not keep the setup state off the band, and <paramref name="errorCount"/> otherwise (#12407).
        /// </summary>
        public static long ErrorCountForLadder(
            long totalRuns,
            long successCount,
            long errorCount,
            long extensionMissingCount,
            DateTime? lastRunTimeUtc,
            DateTime? lastNonSkipTimeUtc,
            string? collectorName,
            double hoursSinceLastNonSkip,
            int frequencyMinutes = 0) =>
            SetupStateAfterErrors(
                collectorName, totalRuns, successCount, errorCount, extensionMissingCount, lastRunTimeUtc, lastNonSkipTimeUtc,
                hoursSinceLastNonSkip, frequencyMinutes)
                ? 0
                : errorCount;

        /// <summary>
        /// Whether a window of successes, errors and <c>EXTENSION_MISSING</c> runs for a Performance Insights collector
        /// (<see cref="IsPerformanceInsightsCollector"/>) ends in the setup state (#12407). The newest run is the named skip and the newest
        /// error or success is past the STALE cutoff, so no error is recent and the collector is not failing now. A window that also
        /// holds a refusal, an abandoned or a yielded run keeps the ordinary ladder, and so does one with an error inside the cutoff.
        /// </summary>
        public static bool SetupStateAfterErrors(
            string? collectorName,
            long totalRuns,
            long successCount,
            long errorCount,
            long extensionMissingCount,
            DateTime? lastRunTimeUtc,
            DateTime? lastNonSkipTimeUtc,
            double hoursSinceLastNonSkip,
            int frequencyMinutes)
        {
            if (!IsPerformanceInsightsCollector(collectorName)
                || errorCount <= 0
                || extensionMissingCount <= 0
                || totalRuns != successCount + errorCount + extensionMissingCount
                || lastRunTimeUtc is null
                || lastNonSkipTimeUtc is null)
            {
                return false;
            }

            return lastRunTimeUtc.Value > lastNonSkipTimeUtc.Value
                && hoursSinceLastNonSkip > StaleThresholdHours(frequencyMinutes);
        }

        /// <summary>True for the Always On collectors (the two ordinary AG ones and the two distributed AG link ones, #12342). On a SQL Server without Always On they run, find nothing and log HEALTHY
        /// with zero rows (#6828, click-through 5).</summary>
        public static bool IsAlwaysOnCollector(string? collectorName) =>
            string.Equals(collectorName, "ag_database_replica_states", StringComparison.Ordinal)
            || string.Equals(collectorName, "ag_replica_states", StringComparison.Ordinal)
            || string.Equals(collectorName, "dag_link_states", StringComparison.Ordinal)
            || string.Equals(collectorName, "dag_link_db_states", StringComparison.Ordinal);

        /// <summary>The sentence on an Always On collector row that a server without Always On reports as not collected (#6828, #7375). One
        /// text for <c>get_collection_health</c> in Darling and in Lite.</summary>
        public const string AlwaysOnOffMessage = "Always On availability groups are not enabled on this server, so there is nothing for this collector to read.";

        /// <summary>
        /// True when the server's newest <c>server_properties</c> row says Always On (HADR) is off (#6828, #7375). A server with no row yet
        /// makes no claim, so the log-driven rows stand. A row whose flag is NULL reads as off, the way both stores' property reads map
        /// it (#6838): Darling's <c>GetLatestServerPropertiesAsync</c> and Lite's both turn a NULL into false, and the fleet read answers
        /// the same, so every surface agrees on a NULL.
        /// </summary>
        public static bool IsAlwaysOnOff(bool hasPropertiesRow, bool isHadrEnabled) => hasPropertiesRow && !isHadrEnabled;

        /// <summary>
        /// True for a collector row that a server with Always On OFF reports as not collected rather than healthy (#6828): an Always On
        /// collector whose own band is HEALTHY. One that is FAILING keeps its band, because a failing collector is a real problem on a
        /// server without Always On too.
        /// </summary>
        public static bool IsNotCollectedWhenAlwaysOnOff(string? collectorName, string band, bool alwaysOnOff) =>
            alwaysOnOff && IsAlwaysOnCollector(collectorName) && string.Equals(band, Healthy, StringComparison.Ordinal);

        /// <summary>
        /// One server's collector counts by band (#6828, #6932), the one tally every count surface reads: the fleet card and its web header and
        /// footer, and the Viewer's card and status bar. <c>get_collection_health</c> lists the same rows one by one, so counting its rows by
        /// status gives these numbers. The five buckets always add up to <see cref="Total"/>, because every banded row lands in exactly one:
        /// <list type="bullet">
        /// <item><see cref="Healthy"/>: HEALTHY rows only, so a WARNING collector is never counted as healthy.</item>
        /// <item><see cref="Warning"/>: WARNING, and STALE (it read recently enough to still be running, but has no success inside its cadence,
        /// which is the same "degrading, not yet failing" verdict).</item>
        /// <item><see cref="Failing"/>: FAILING only. The card's severity grades this count, so it stays exactly FAILING.</item>
        /// <item><see cref="NoPermission"/>: NO_PERMISSIONS and EXTENSION_MISSING, the two bands a person has to fix at the monitored server
        /// (a grant, or CREATE EXTENSION). Counting them does not move the card's severity.</item>
        /// <item><see cref="NotCollected"/>: NEVER_RUN and STOPPED (nothing is being collected and nothing is refused), a row the engine does
        /// not run (#6912), and a HEALTHY Always On collector on a server with Always On off.</item>
        /// </list>
        /// </summary>
        public readonly record struct BandTally(int Healthy, int Warning, int Failing, int NotCollected, int NoPermission, int Total)
        {
            /// <summary>This tally plus one collector row, banded by the caller through the shared ladder.</summary>
            /// <param name="engineGated">#6912: the collector does not run on this server's engine. Whatever band the logged runs left it, it is
            /// not collected and counts as neither healthy, warning nor failing.</param>
            public BandTally Add(string? collectorName, string band, bool alwaysOnOff, bool engineGated)
            {
                if (engineGated || IsNotCollectedWhenAlwaysOnOff(collectorName, band, alwaysOnOff))
                {
                    return this with { NotCollected = NotCollected + 1, Total = Total + 1 };
                }

                return band switch
                {
                    CollectorHealthClassifier.Healthy => this with { Healthy = Healthy + 1, Total = Total + 1 },
                    CollectorHealthClassifier.Warning or CollectorHealthClassifier.Stale => this with { Warning = Warning + 1, Total = Total + 1 },
                    CollectorHealthClassifier.Failing => this with { Failing = Failing + 1, Total = Total + 1 },
                    CollectorHealthClassifier.NoPermissions or CollectorHealthClassifier.ExtensionMissing => this with { NoPermission = NoPermission + 1, Total = Total + 1 },
                    /* NEVER_RUN, STOPPED, and any band this ladder does not know: nothing is being collected, and counting it here keeps the
                       buckets adding up to Total. */
                    _ => this with { NotCollected = NotCollected + 1, Total = Total + 1 },
                };
            }
        }

        /// <summary>
        /// The sentence a regressed collector carries (#3819), or null when the row is not one. States the
        /// three facts an operator needs in the order they happened: how much it was producing, when it
        /// stopped, and what it has said since.
        ///
        /// <para>The closing clause names a restart or an upgrade because that is what the measured case
        /// was, and because it is the one cause an operator reading a collection-health surface would not
        /// otherwise consider: nothing about the monitored server changed, so the natural reading is that
        /// the target lost something, when in fact the monitoring build did.</para>
        ///
        /// <para><paramref name="rowsInPriorWindow"/> is the row's <c>rows_stored</c> over the read's own
        /// seven-day window. On a regressed row that is entirely pre-regression, because a named skip
        /// stores nothing — which is why the count can be taken from the window total instead of needing a
        /// second, differently-bounded aggregate that could describe different runs.</para>
        /// </summary>
        /// <param name="rowsInPriorWindow">Rows stored over the window (<c>rows_stored</c>).</param>
        /// <param name="lastNonSkipTimeUtc">The instant the skip streak began after
        /// (<c>last_non_skip_time</c>) — the newest run that was not a named skip.</param>
        /// <param name="currentStatus">The status the collector has been reporting since
        /// (<c>current_status</c>). Null on a surface that does not read it, which answers null rather than
        /// composing a sentence with a hole in it.</param>
        public static string? FormatRegressedFromProductiveFinding(
            long rowsInPriorWindow,
            DateTime? lastNonSkipTimeUtc,
            string? currentStatus)
        {
            if (lastNonSkipTimeUtc is null || string.IsNullOrWhiteSpace(currentStatus))
            {
                return null;
            }

            return string.Format(
                CultureInfo.InvariantCulture,
                "produced {0:N0} rows in the seven days before {1}; has reported {2} since. A restart or "
                + "upgrade changed what this collector can read",
                rowsInPriorWindow,
                DateTime.SpecifyKind(lastNonSkipTimeUtc.Value, DateTimeKind.Utc)
                    .ToString("u", CultureInfo.InvariantCulture),
                currentStatus);
        }

        /// <summary>The FAILING cutoff (hours since last success) for a collector of the given cadence.</summary>
        public static double FailingThresholdHours(int frequencyMinutes) =>
            Math.Max(FailingFloorHours, FailingCadenceMultiplier * (frequencyMinutes / 60.0));

        /// <summary>The STALE cutoff (hours since last success) for a collector of the given cadence.</summary>
        public static double StaleThresholdHours(int frequencyMinutes) =>
            Math.Max(StaleFloorHours, StaleCadenceMultiplier * (frequencyMinutes / 60.0));

        /// <summary>
        /// Band one collector's trailing-window roll-up. Order is fixed: NEVER_RUN (no runs at all) ->
        /// EXTENSION_MISSING (a declared extension absent, #3240) -> NO_PERMISSIONS (only permission
        /// denials) -> STOPPED (no attempt of ANY kind recently, despite a history of runs) -> FAILING ->
        /// STALE -> WARNING (failure rate OR abandon rate over its own threshold, OR the newest run's note
        /// says half or more of its databases failed - #4748) -> HEALTHY.
        /// <paramref name="latestRunNote"/> is the collection-log note of the collector's NEWEST run in the
        /// window, or null when that run left none. It is the one text input: a cycle that lost some databases
        /// still records SUCCESS, so the note (<see cref="PartialDatabaseFailureNote"/>) is the only record of
        /// the loss. It is read only where the ladder would otherwise return HEALTHY, and it must be the
        /// NEWEST run's note - a clean latest run must not band on an older run's.
        /// <paramref name="extensionMissingCount"/> is runs recorded <c>EXTENSION_MISSING</c> — the
        /// PostgreSQL fault mapper's named skip for a source whose DECLARED extension is not installed
        /// (#3240); like the permission count, any success or error makes the window's story bigger than
        /// the skip and the row falls through to the ordinary ladder.
        /// <paramref name="abandonedCount"/> is runs the #2673 wall-clock budget gave up on; see
        /// <see cref="WarningAbandonRatePercent"/> for why it bands WARNING on its own much lower rate and
        /// why it needed a band at all when a partially-abandoning collector reaches neither STALE nor FAILING.
        /// <paramref name="hoursSinceLastSuccess"/> is the caller's elapsed-hours value — its 999 sentinel
        /// for "ran but never a success" flows straight through to FAILING, exactly as before.
        /// <paramref name="hoursSinceLastRun"/> is hours since the newest run of ANY status (success,
        /// error, or permissions) — see <see cref="Stopped"/> below for why this is a separate input from
        /// <paramref name="hoursSinceLastSuccess"/>. <paramref name="frequencyMinutes"/> is the collector's
        /// cadence (callers resolve it from <c>CollectorScheduleDefaults</c>, routed through
        /// <c>EffectiveRecurringIntervalMinutes</c>; 0 only reaches here for a collector unknown to the
        /// catalog, which yields the floor thresholds = the old flat behavior).
        ///
        /// <para><b>On-load collectors are no longer a special case (#4000).</b> Before #3929/#3930 gave
        /// them a daily reschedule, an on-load collector's only capture was the last connect, so "hours
        /// since last success" could be weeks old on a healthy server and this method exempted them from
        /// every staleness band, reading them by failure/abandon rate alone. Now that they also run on
        /// <c>CollectorScheduleDefaults.OnLoadRecaptureMinutes</c> (1440), a caller resolving
        /// <paramref name="frequencyMinutes"/> through <c>EffectiveRecurringIntervalMinutes</c> passes 1440
        /// for them too, and they fall through this SAME ladder like any other collector — a daily config
        /// capture whose reschedule silently breaks now goes STALE/FAILING/STOPPED instead of reading
        /// HEALTHY forever, closing the exact blind spot that let #3930's field defect go unnoticed.</para>
        /// </summary>
        public static string Classify(
            long totalRuns,
            long successCount,
            long errorCount,
            long permissionDeniedCount,
            long extensionMissingCount,
            long abandonedCount,
            double hoursSinceLastSuccess,
            double hoursSinceLastRun,
            int frequencyMinutes,
            string? latestRunNote,
            long trailingSuccessRuns)
        {
            if (totalRuns == 0)
            {
                return NeverRun;
            }

            /* #3240, and BEFORE the permission arm on purpose. The only population that carries both
               counts with no success and no error is one condition recorded under two vocabularies: a
               window straddling the upgrade that split this status out of PERMISSIONS holds the same
               absent-extension fault under both names, and banding it NO_PERMISSIONS for the seven days
               the old rows take to age out would keep the wrong hint alive for exactly the deployments
               the split is for. The two SQLSTATEs describe the same read, so one collector cannot be
               grant-refused and extension-absent in the same cycle; a target that moved between the two
               states lands successes or newer rows that resolve the tie as the window slides. */
            if (extensionMissingCount > 0 && errorCount == 0 && successCount == 0)
            {
                return ExtensionMissing;
            }

            if (permissionDeniedCount > 0 && errorCount == 0 && successCount == 0)
            {
                return NoPermissions;
            }

            var failureRatePercent = totalRuns > 0 ? (double)errorCount / totalRuns * 100 : 0;

            /* #2804. Kept as its own rate rather than folded into failureRatePercent: the two have very
               different thresholds (0.5 against 20) precisely because they mean different things, and adding
               abandonment to the error numerator would have made a 2%-abandoning collector read as a 2%-erroring
               one — a number no run actually produced. Both counts reach the surface, so the reader can always
               attribute the band. */
            var abandonRatePercent = totalRuns > 0 ? (double)abandonedCount / totalRuns * 100 : 0;

            /* STOPPED: a collector whose LAST ATTEMPT OF ANY KIND — success, error, or
               permissions, not just success — is older than the FAILING cutoff has not been invoked at
               all, which is a different fact from "it runs and keeps failing". A collector that is still
               being invoked and erroring every cycle has a RECENT hoursSinceLastRun (the failure itself
               is a run), so it falls through to FAILING below exactly as before; this branch only catches
               genuine silence. hoursSinceLastRun can never exceed hoursSinceLastSuccess (every success is
               a run), so this is strictly a subset of what would otherwise read FAILING — it recategorizes
               rather than suppresses. The house case: a collector whose AppliesTo gate flipped off for a
               target (an RDS instance where SQL Agent job/status collection is not applicable) stops being
               invoked entirely; its last historical success sits inside the health window and ages past
               the FAILING cutoff, reading as an alarming "this keeps failing" when nothing has been
               attempted in either direction. Reusing FailingThresholdHours rather than a new constant: the
               question here is the same one FAILING already asks ("has this collector gone dark for too
               long"), just asked of attempts instead of successes. */
            if (hoursSinceLastRun > FailingThresholdHours(frequencyMinutes))
            {
                return Stopped;
            }

            if (hoursSinceLastSuccess > FailingThresholdHours(frequencyMinutes))
            {
                return Failing;
            }

            if (hoursSinceLastSuccess > StaleThresholdHours(frequencyMinutes))
            {
                return Stale;
            }

            /* Below STALE/FAILING deliberately. A collector that has not succeeded in far too long is the
               louder fact and keeps its band; abandonment is the one that would otherwise have NO band at all,
               because a partially-abandoning collector still lands successes and so never ages into either. */
            if (FailureRateBandsWarning(
                    totalRuns, errorCount, failureRatePercent, trailingSuccessRuns, frequencyMinutes)
                || abandonRatePercent > WarningAbandonRatePercent)
            {
                return Warning;
            }

            /* #4748. A cycle that lost some of its databases still records SUCCESS (tolerating one unreachable
               database must not cost the other twenty-nine), so its run counts read clean and the note is the
               only place the loss is written. Reached only where the ladder would otherwise say HEALTHY, so a
               louder band above keeps its word and no new status appears. */
            if (LostHalfOrMoreOfItsDatabases(latestRunNote))
            {
                return Warning;
            }

            /* #6441. A ring-buffer read whose XML SQL Server truncated still records SUCCESS (often with 0 rows,
               because the cut drops the NEWEST events and the watermark filters the rest), so the run's counts are
               the only record that the read is blind. Same rule as the partial-database note: the NEWEST run's
               note, read only where the ladder would otherwise say HEALTHY. */
            if (RingBufferTruncationNote.TryParse(latestRunNote, out _, out _))
            {
                return Warning;
            }

            /* #8146. A ring-buffer collector that lost events (evicted before the read, or dropped by the session)
               still records SUCCESS, so the counts on the newest run's note are the only record. An unknown-only
               loss (the session restarted, nothing countable) is explained in the note but does not band. */
            if (RingBufferLossNote.TryParse(latestRunNote, out var loss) && (loss.Evicted > 0 || loss.Dropped > 0))
            {
                return Warning;
            }

            return Healthy;
        }

        /// <summary>
        /// #5646. Whether the 7-day failure rate alone bands WARNING. Three rules, each only ever quieter than
        /// the plain rate: a MINIMUM-RUNS floor (<see cref="FailureRateRunFloor"/>: 10 runs, or fewer for a
        /// collector that runs so rarely a full window holds fewer, such as 7 for a daily one), a RECOVERY rule
        /// (<see cref="RecoveryTrailingSuccessRuns"/> successes in a row), and the exception to the floor: a
        /// collector whose newest run did not succeed (<paramref name="trailingSuccessRuns"/> is 0) keeps the
        /// plain rate, so a few-run collector whose runs all failed is never read as healthy by the floor.
        /// <paramref name="trailingSuccessRuns"/> 0 is also what a row passes where no streak can exist (a
        /// collector with no runs). The fleet roll-ups' plain aggregates cannot see the newest runs, so they
        /// ask <see cref="RecoveryCouldChangeBand"/> which rows need the streak and read it for those alone
        /// (#5666).
        /// </summary>
        private static bool FailureRateBandsWarning(
            long totalRuns, long errorCount, double failureRatePercent, long trailingSuccessRuns, int frequencyMinutes)
        {
            if (failureRatePercent <= WarningFailureRatePercent)
            {
                return false;
            }

            if (trailingSuccessRuns >= RecoveryTrailingSuccessRuns)
            {
                return false;
            }

            return totalRuns >= FailureRateRunFloor(frequencyMinutes) || (trailingSuccessRuns <= 0 && errorCount > 0);
        }

        /// <summary>
        /// #5666. Whether the newest-runs streak could move this row's band: the ladder says WARNING with no
        /// streak and does not say WARNING with a full one. The fleet roll-ups band from aggregates alone, so they
        /// read the streak only for the rows this returns true for, and none at all when no row does. Decided by
        /// running <see cref="Classify"/> both ways rather than by restating its rules, so a later rule cannot
        /// make this disagree with it. A row it returns true for may still band WARNING once the streak is
        /// known (an alternating collector); it is never wrong in the other direction.
        /// </summary>
        public static bool RecoveryCouldChangeBand(
            long totalRuns,
            long successCount,
            long errorCount,
            long permissionDeniedCount,
            long extensionMissingCount,
            long abandonedCount,
            double hoursSinceLastSuccess,
            double hoursSinceLastRun,
            int frequencyMinutes,
            string? latestRunNote) =>
            Classify(
                totalRuns, successCount, errorCount, permissionDeniedCount, extensionMissingCount, abandonedCount,
                hoursSinceLastSuccess, hoursSinceLastRun, frequencyMinutes, latestRunNote,
                trailingSuccessRuns: 0) == Warning
            && Classify(
                totalRuns, successCount, errorCount, permissionDeniedCount, extensionMissingCount, abandonedCount,
                hoursSinceLastSuccess, hoursSinceLastRun, frequencyMinutes, latestRunNote,
                trailingSuccessRuns: RecoveryTrailingSuccessRuns) != Warning;

        /// <summary>
        /// #5646. The sentence a collector that RECOVERED carries beside its HEALTHY band, or null. Present
        /// only where the recovery rule is what kept the band off WARNING: the row's band
        /// (<paramref name="healthStatus"/>, the one it displays) is HEALTHY, the window holds enough runs for
        /// the rate to count (<see cref="FailureRateRunFloor"/> at <paramref name="frequencyMinutes"/>, the same
        /// floor the band uses), the rate is over the threshold, and the newest
        /// <see cref="RecoveryTrailingSuccessRuns"/> runs all succeeded. A row any other rung bands (the abandon
        /// rate, the lost-databases note, a stale or stopped collector, a regression) carries no such sentence,
        /// because its band is not one the streak decided. <paramref name="lastFailureTime"/> is the newest
        /// failure of the window (naive UTC).
        /// </summary>
        public static string? FormatRecoveredNote(
            string healthStatus, long totalRuns, long errorCount, long trailingSuccessRuns, DateTime? lastFailureTime,
            int frequencyMinutes)
        {
            if (!string.Equals(healthStatus, Healthy, StringComparison.Ordinal)
                || totalRuns < FailureRateRunFloor(frequencyMinutes)
                || errorCount <= 0
                || trailingSuccessRuns < RecoveryTrailingSuccessRuns
                || (double)errorCount / totalRuns * 100 <= WarningFailureRatePercent)
            {
                return null;
            }

            return lastFailureTime.HasValue
                ? string.Format(
                    CultureInfo.InvariantCulture,
                    "recovered: the last {0} runs succeeded; last failure {1:yyyy-MM-dd HH:mm:ss} UTC",
                    RecoveryTrailingSuccessRuns, lastFailureTime.Value)
                : string.Format(
                    CultureInfo.InvariantCulture,
                    "recovered: the last {0} runs succeeded", RecoveryTrailingSuccessRuns);
        }

        /// <summary>
        /// Whether the collector's newest run wrote a partial-failure note (#4748) saying half or more of the
        /// databases it attempted failed. Half is the line: one lost database in ten is the ordinary flap the
        /// per-database log line already reports, while a cycle whose rows come from a minority of its
        /// databases is not evidence the server is quiet.
        /// </summary>
        private static bool LostHalfOrMoreOfItsDatabases(string? latestRunNote) =>
            PartialDatabaseFailureNote.TryParse(latestRunNote, out var failed, out var total)
            && total > 0
            && (long)failed * 2 >= total;

        /// <summary>
        /// Renders the informational note a collector's NON-failing runs left behind (#1837) — an
        /// enumeration that yielded 0 items, items whose enumeration probe failed — qualified by how much
        /// of the window carried it. Empty string when there is nothing to say, which is the overwhelmingly
        /// common case and keeps the column blank for a plainly healthy collector.
        ///
        /// <para>
        /// Deliberately NOT a band and deliberately not an input to <see cref="Classify"/> - with one
        /// exception (#4748): the newest run's partial-database-failure note, which <see cref="Classify"/>
        /// reads through its own <c>latestRunNote</c> parameter. That note says the run lost databases, not
        /// that it found nothing. A target with
        /// no user databases, no AGs, or nothing matching a collector's filter is legitimately empty and
        /// must keep reading HEALTHY; making "empty" a band would cry wolf on exactly those installs. What
        /// an operator actually needs is the DISTINCTION — "this collector has been coming back with
        /// nothing" as a fact next to the green band, so a zero-row week is a thing you can see instead of
        /// something you have to already suspect. The qualifier carries that: <c>all N runs</c> means every
        /// run in the window came back empty, which is the persistently-empty signal; a fraction means it
        /// happens sometimes, which is normal for a collector whose databases go quiet.
        /// </para>
        ///
        /// <para>
        /// Both counts come from the collection_log aggregate the health grid already reads, so the
        /// qualifier itself adds no signal and no query. #1852 adds ONE more input —
        /// <paramref name="targetHasUserDatabases"/> — and only to the per-server reads, which is what
        /// turns "this collector has been coming back with nothing" into "…on a target that HAS user
        /// databases". Still not a band: <see cref="Classify"/> reads none of this.
        /// </para>
        /// </summary>
        /// <param name="lastNote">
        /// The note text (health SQL's <c>last_note</c>); null/blank = nothing to render. Since #1855 it
        /// is the message from the NEWEST run in the window that left one, so a probe note whose count
        /// moves cycle to cycle shows the latest number rather than the greatest string.
        /// </param>
        /// <param name="noteCount">Runs in the window that carried a note (<c>note_count</c>).</param>
        /// <param name="totalRuns">Runs in the window (<c>total_runs</c>).</param>
        /// <param name="collectorName">
        /// The collector the row describes, used only to decide whether an empty enumeration is worth
        /// qualifying (<see cref="ExpectsUserDatabases"/>). Omitted = unmapped = never qualified.
        /// </param>
        /// <param name="targetHasUserDatabases">
        /// Whether the store observed user databases on this target inside the health read's own window
        /// (health SQL's <c>has_user_databases</c>). Defaults to FALSE, and false means silence: an
        /// inventory that is absent, stale past the window, or simply not collected says nothing about
        /// whether the emptiness is surprising, and a false alarm on a legitimately empty install is
        /// worse than a missing hint. The fleet rollup passes nothing at all, by design.
        /// </param>
        /// <param name="readSource">
        /// #6254: where the collector's newest run read its rows from, for a Query Store run that read a replica
        /// (<c>replica 12, primary 2</c>). Null or blank, the default and every server with the setting off, adds
        /// nothing, so the note is the one it was before.
        /// </param>
        public static string FormatCollectionNote(
            string? lastNote,
            long noteCount,
            long totalRuns,
            string? collectorName = null,
            bool targetHasUserDatabases = false,
            string? recoveredNote = null,
            string? readSource = null)
        {
            /* #5646: the recovery sentence rides beside the run note, in the same column on every surface. */
            var runNote = FormatRunNote(lastNote, noteCount, totalRuns, collectorName, targetHasUserDatabases);
            var note = string.IsNullOrEmpty(recoveredNote)
                ? runNote
                : runNote.Length == 0 ? recoveredNote : recoveredNote + "; " + runNote;
            return AppendReadSource(note, readSource);
        }

        /// <summary>
        /// #7670: <see cref="FormatCollectionNote"/> as the two desktop apps' health grids show it. A measuring collector's counts
        /// (<c>shred_gated=1 events_read=0</c>) read as words, the way the web page words them (<c>shred gated: 1 (no new events since
        /// the last run, so the XML was not read), events read: 0</c>). <see cref="FormatCollectionNote"/> itself keeps the raw
        /// counts, because the MCP <c>note_summary</c> and the health bands are built on that text.
        /// </summary>
        public static string FormatCollectionNoteForDisplay(
            string? lastNote,
            long noteCount,
            long totalRuns,
            string? collectorName = null,
            bool targetHasUserDatabases = false,
            string? recoveredNote = null,
            string? readSource = null)
        {
            var text = FormatCollectionNote(lastNote, noteCount, totalRuns, collectorName, targetHasUserDatabases, recoveredNote, readSource);
            if (!HasMeasurements(lastNote))
            {
                return text;
            }

            var cut = lastNote!.LastIndexOf("; ", StringComparison.Ordinal);
            var counts = cut >= 0 ? lastNote[(cut + 2)..] : lastNote;
            return text.Replace(counts, CountsInWords(counts), StringComparison.Ordinal);
        }

        /// <summary>The meaning of a count a reader cannot work out from its label, worded as the web page words it (plain-text.js COUNT_MEANINGS).</summary>
        private static string CountMeaning(string label, string value) => (label, value) switch
        {
            ("shred_gated", "1") => " (no new events since the last run, so the XML was not read)",
            ("shred_gated", "0") => " (the XML was read)",
            ("relation_scan_skipped", "1") => " (the pool is over the cap, so the per-relation scan was not run)",
            /* #9518: the run read the setting and not the session. It states the setting and asks for nothing: a threshold of 0 can be deliberate. */
            (BlockedProcessThresholdOffNote.Label, "1") => " (" + BlockedProcessThresholdOffNote.CountMeaning + ")",
            _ => string.Empty,
        };

        /// <summary><c>shred_gated=1 events_read=0</c> as <c>shred gated: 1 (...), events read: 0</c>. The input is a run of counts that passed <see cref="HasMeasurements"/>.</summary>
        private static string CountsInWords(string counts)
        {
            var words = new List<string>();
            foreach (var token in counts.Split(' '))
            {
                var eq = token.IndexOf('=', StringComparison.Ordinal);
                var label = token[..eq];
                var value = token[(eq + 1)..];
                words.Add(label.Replace('_', ' ') + ": " + value + CountMeaning(label, value));
            }

            return string.Join(", ", words);
        }

        /// <summary>
        /// #6254: the per-run Collection Log grids' message cell. A run's own message (its error, or the note it left) with the run's
        /// <c>read_source</c> after it, worded as the health views word it (<c>read source: replica 12, primary 2</c>). A run with no
        /// read source (every run of a server with the replica setting off, every collector but Query Store, every run stored before the
        /// column existed) returns the message exactly as it was, blank for none.
        /// </summary>
        public static string FormatRunMessage(string? message, string? readSource) =>
            AppendReadSource(message ?? string.Empty, readSource);

        /// <summary>
        /// #7416: the store keeps ONE text column per log row (<c>error_message</c>) and the collectors write their run notes into it on
        /// SUCCESS rows ("shred gated: 1", "plans rendered: 0, ..."). On a row that did not succeed the same column holds the error. A
        /// SUCCESS row therefore has no error, only a note, and the Error column of a log grid must not show it.
        /// #7690: the same holds for an ANALYZED row, the scheduled analysis pass that finished ("Scheduled analysis pass ran in 4.3s, ...").
        /// ABANDONED, ERROR and the rest keep their text under Error.
        /// </summary>
        public static bool IsRunNote(string? status)
        {
            var word = status?.Trim();
            return string.Equals(word, "SUCCESS", StringComparison.OrdinalIgnoreCase)
                || string.Equals(word, "ANALYZED", StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>#7416: the row's error text: its stored message unless the row succeeded (then the message is a note, see <see cref="IsRunNote"/>). Null for none.</summary>
        public static string? RunError(string? status, string? message) =>
            IsRunNote(status) || string.IsNullOrEmpty(message) ? null : message;

        /// <summary>#7416: the row's run note: its stored message when the row succeeded, null otherwise.</summary>
        public static string? RunNote(string? status, string? message) =>
            IsRunNote(status) && !string.IsNullOrEmpty(message) ? message : null;

        /// <summary>#7416: the grids' Error cell: the error text only, blank for a row that has none.</summary>
        public static string FormatRunError(string? status, string? message) =>
            RunError(status, message) ?? string.Empty;

        /// <summary>#7416: the grids' Note cell: the run note with the run's read source after it (<see cref="FormatRunMessage"/>'s wording).
        /// A failed row's message is its error, so only its read source can appear here.</summary>
        public static string FormatRunNoteCell(string? status, string? message, string? readSource) =>
            AppendReadSource(RunNote(status, message) ?? string.Empty, readSource);

        private static string AppendReadSource(string note, string? readSource)
        {
            if (string.IsNullOrWhiteSpace(readSource))
            {
                return note;
            }

            var source = "read source: " + readSource.Trim();
            return note.Length == 0 ? source : note + "; " + source;
        }

        private static string FormatRunNote(
            string? lastNote,
            long noteCount,
            long totalRuns,
            string? collectorName,
            bool targetHasUserDatabases)
        {
            if (string.IsNullOrWhiteSpace(lastNote) || noteCount <= 0)
            {
                return string.Empty;
            }

            /* A measuring collector leaves label=value counts on every run, and this note is only the NEWEST
               run's. "(all N runs)" beside them reads as though the counts covered the window, so they are
               labelled as the latest run's and carry no run-count qualifier at all. */
            if (HasMeasurements(lastNote))
            {
                /* #9107: the default trace is turned off on the server. The run is a SUCCESS (so the row bands by its runs, not as a
                   failure or a denial) and the count alone does not say what to do, so the sentence names the setup step. */
                if (DefaultTraceOffNote.TryParse(lastNote))
                {
                    return noteCount >= totalRuns && totalRuns > 0
                        ? "latest run: " + DefaultTraceOffNote.Sentence + " (" + lastNote + ")"
                        : string.Format(CultureInfo.InvariantCulture, "latest noted run: {0} ({1}; {2} of {3} runs)", DefaultTraceOffNote.Sentence, lastNote, noteCount, totalRuns);
                }

                /* #6441: a truncated ring buffer bands WARNING, and the counts alone do not say why. */
                /* #8146: the same for ring-buffer loss; when a note carries both, truncation reads first. */
                var truncationSentence = RingBufferTruncationNote.Describe(lastNote);
                var lossSentence = RingBufferLossNote.Describe(lastNote);
                if (truncationSentence is not null || lossSentence is not null)
                {
                    var sentence = truncationSentence is not null && lossSentence is not null
                        ? truncationSentence + "; " + lossSentence
                        : truncationSentence ?? lossSentence;
                    return noteCount >= totalRuns && totalRuns > 0
                        ? "latest run: " + sentence + " (" + lastNote + ")"
                        : string.Format(CultureInfo.InvariantCulture, "latest noted run: {0} ({1}; {2} of {3} runs)", sentence, lastNote, noteCount, totalRuns);
                }

                /* The note is the newest run that CARRIED one, and some measurers write counts only when
                   something happened. Only when every run carried it is it the newest run's. */
                return noteCount >= totalRuns && totalRuns > 0
                    ? "latest run: " + lastNote
                    : string.Format(CultureInfo.InvariantCulture, "latest noted run: {0} ({1} of {2} runs)", lastNote, noteCount, totalRuns);
            }

            /* >= rather than ==: the counts come from one GROUP BY over the same window, so they cannot
               disagree, but "all" must never be the branch that a future off-by-one turns into "97 of 96". */
            if (noteCount < totalRuns || totalRuns <= 0)
            {
                return string.Format(CultureInfo.InvariantCulture, "{0} ({1} of {2} runs)", lastNote, noteCount, totalRuns);
            }

            /* #1852, all three conditions load-bearing:
               - PERSISTENCE is the "all N runs" branch itself. A sometimes-empty collector is normal and
                 gets no qualifier, however much inventory the target has.
               - The note must be the EMPTY-ENUMERATION one. A probe-failure note already says why the
                 enumeration came back short, and appending "target has user databases" to it would restate
                 what the operator just read.
               - The collector must actually enumerate user databases. Everything else — a note from a
                 collector with no inventory to compare against — stays exactly as it read before. */
            var qualified =
                targetHasUserDatabases
                && ExpectsUserDatabases(collectorName)
                && lastNote.Contains(EmptyEnumerationMarker, StringComparison.Ordinal);

            return qualified
                ? string.Format(CultureInfo.InvariantCulture, "{0} (all {1} runs, {2})", lastNote, totalRuns, HasUserDatabasesQualifier)
                : string.Format(CultureInfo.InvariantCulture, "{0} (all {1} runs)", lastNote, totalRuns);
        }

        /// <summary>
        /// Whether a run note ends in the <c>label=value</c> counts a collector definition's measurements
        /// render to (<c>CollectorMeasurementNote.Compose</c>): the text after the last <c>"; "</c> (or the
        /// whole note when there is no host note) is nothing but single-space-separated pairs, each a
        /// snake_case label of up to 40 characters and a run of ASCII digits. Common cannot reference the
        /// Collectors assembly that writes the notes, so this restates that grammar, and a test composes
        /// real notes and checks that the two agree. Counts are non-negative by convention (nothing emits a
        /// negative), so a leading <c>-</c> is not accepted.
        /// </summary>
        public static bool HasMeasurements(string? note)
        {
            if (string.IsNullOrWhiteSpace(note))
            {
                return false;
            }

            var cut = note.LastIndexOf("; ", StringComparison.Ordinal);
            var tail = cut >= 0 ? note[(cut + 2)..] : note;
            foreach (var token in tail.Split(' '))
            {
                var eq = token.IndexOf('=', StringComparison.Ordinal);
                if (eq <= 0 || eq == token.Length - 1 || eq > 40 || token[0] is < 'a' or > 'z')
                {
                    return false;
                }

                for (var i = 0; i < eq; i++)
                {
                    if (token[i] is (< 'a' or > 'z') and (< '0' or > '9') and not '_')
                    {
                        return false;
                    }
                }

                for (var i = eq + 1; i < token.Length; i++)
                {
                    if (!char.IsAsciiDigit(token[i]))
                    {
                        return false;
                    }
                }
            }

            return true;
        }

        /// <summary>
        /// What <c>get_collection_health</c>'s output figures are measured over, and — the load-bearing
        /// half — what they are NOT (#3017).
        ///
        /// <para><b>Both windows named, because only one of them was read here.</b> <c>rows_stored</c> and
        /// <c>runs_with_rows</c> come out of the SAME aggregate over the SAME fixed trailing seven days as
        /// <c>total_runs</c> and the duration statistics beside them, so cost and output on one row always
        /// describe one set of runs. <c>get_collector_cost</c>'s <c>total_rows</c> is a different
        /// measurement entirely — a separate hourly series, summed over the caller's own <c>days_back</c>,
        /// across every server at once — and this note disclaims it outright rather than letting a reader
        /// assume the two reconcile. That is #3027's discipline one level down: a surface must not assert a
        /// scope it did not measure.</para>
        ///
        /// <para><b>The disclaimed tool is attributed to Darling on purpose.</b> One note serves both SKUs
        /// (the whole reason it lives here), but <c>get_collector_cost</c> is Darling-ONLY by architecture —
        /// it reads the central store's own hourly self-metric, which a single-instance Lite install has no
        /// twin of. Unattributed, the sentence would point a Lite caller at a tool that SKU does not expose.
        /// Naming the SKU keeps one string honest on both rather than splitting it per SKU, which is the
        /// drift this class lives in Common to prevent.</para>
        ///
        /// <para><b>And the third thing it is not.</b> <c>rows_stored</c> counts what a run STORED. Nothing on
        /// this surface reads what the monitored engine COUNTED, so a zero here cannot separate a
        /// genuinely quiet source from a reader that is capturing nothing off a busy one. Engine-counter
        /// against rows-stored is a YIELD instrument and a different piece of work; saying so is what
        /// stops this figure being read as one.</para>
        /// </summary>
        public const string OutputWindowNote =
            "rows_stored and runs_with_rows are counted over the SAME fixed trailing seven days as total_runs "
            + "and the duration statistics beside them - one aggregate over one window, so cost and output on "
            + "a collector row always describe the same runs. They are NOT the hourly per-collector series "
            + "Darling's get_collector_cost reports as total_rows, which is summed over that caller's own "
            + "days_back and across every server at once; these figures make no claim about it. rows_stored "
            + "is also what a run STORED, never what the monitored engine counted - so a zero cannot tell a "
            + "genuinely quiet source apart from a reader capturing nothing off a busy one, and nothing on "
            + "this surface measures that.";

        /// <summary>
        /// The closing sentence every ZERO-OUTPUT reading ends on. One copy, because the branches differ in
        /// what they claim about the row and agree only here — and a sentence that exists twice is the one
        /// that gets reworded once, which is why <see cref="OutputWindowNote"/> is a constant too.
        /// </summary>
        private const string ZeroOutputCaveat =
            "What this cannot tell you is whether the source really was empty: it counts rows stored, never "
            + "what the monitored engine counted.";

        /// <summary>
        /// The sentence a collector that SPENT and STORED NOTHING gets, and the readings it has to keep
        /// apart (#3017, #3160).
        ///
        /// <para><b>Why this is a sentence and not a band.</b> <c>pg_deadlocks</c> was the dearest collector
        /// on a managed store — 49,258,335 ms over 79,333 runs in seven days — and stored zero rows. That
        /// zero was CORRECT: the reader was working on all 50 targets and there were no deadlocks to find.
        /// A verdict keyed on cost-plus-zero-rows fires on the healthy quiet install, which is the
        /// cry-wolf failure <see cref="HasUserDatabasesQualifier"/> (#1852) exists to prevent. So this puts
        /// the fact beside the cost and names what would tell the two apart, exactly as #1852 states a fact
        /// about the TARGET beside a persistently empty enumeration instead of banding it.</para>
        ///
        /// <para><b>The third term, and the one thing it must not become.</b> Zero output WITH a current
        /// denial is a collector that could not read; zero output alone is one that read and found nothing.
        /// <see cref="DeniedSinceLastSuccess"/> is what separates them, and it is READ here in exactly the
        /// way its own doc comment permits — reported, never banded. This method returns display text and
        /// <see cref="Classify"/> never calls it, so consuming the predicate here cannot widen a band.</para>
        ///
        /// <para><b>Empty on the productive case, deliberately.</b> Like
        /// <see cref="SweepPressureClassifier.FormatPeakCycleNote"/>: a note that fires when nothing is
        /// wrong is how a signal teaches people to ignore it. The numbers on the row already say
        /// "expensive and productive" when <paramref name="rowsStored"/> is positive.</para>
        ///
        /// <para><b>Scoped to zero output, also deliberately.</b> A collector that stored rows earlier in
        /// the window and is being denied right now gets no finding from here — that is
        /// <c>denied_since_last_success</c>'s own job on the same row, and firing a second time for it
        /// would make this a duplicate denial alarm rather than a cost/output instrument.</para>
        ///
        /// <para><b>The fourth term, and why it is a COUNT rather than a collector name (#3160).</b> The
        /// event-collector reading is the right one for <c>deadlocks</c> and <c>blocked_process_report</c>
        /// and wrong for <c>query_store</c>, which is not an event collector and stored zero rows on 11,728
        /// consecutive runs on a read-replica fleet — every one of them carrying an empty-enumeration note.
        /// Asserting the category there reaches the right conclusion by a rationale that does not hold, and
        /// the identical sentence over a <c>query_store</c> that had genuinely stopped would read as
        /// reassurance. <paramref name="noteCount"/> answers it from the row: runs that recorded what they
        /// found get a finding that DEFERS to the note, and runs that recorded nothing keep the category
        /// reading with its precondition stated out loud.</para>
        ///
        /// <para>A name list was the other option and it is the one #2511 exists to refuse — it would go
        /// stale in the direction that makes it pass, because the next periodic collector to break gets the
        /// event-collector sentence until somebody remembers to add it. The property being kept is that a
        /// deliberate zero and a broken zero stay DISTINGUISHABLE, and neither branch is quieter than the
        /// text it replaces: the "SUCCESS with zero rows" sweep that surfaced #3030, #3109 and #3154 reads
        /// <c>rows_stored</c>, which nothing here touches.</para>
        ///
        /// <para><b>The fifth and sixth terms (#3754), and the case that showed the fourth was not
        /// enough.</b> On an Azure SQL DB target two collectors failed on every monitored database every
        /// sweep, the runners swallowed the per-item failures into <c>SUCCESS</c> rows with no note (the
        /// runner-side half of #3754), and this method - seeing zero rows, no denial and no note - told the
        /// reader they had "read and found nothing rather than being unable to read", that this "needs no
        /// action", and that the reading rested on "no run recorded a note". Every clause was false, and
        /// the last one named the bug as its own evidence. The runners now record those failures - as
        /// <c>ERROR</c> / <c>PERMISSIONS</c> when every item fails, as a note when some do, as
        /// <c>SESSION_MISSING</c> when an XE session could not be created - and this method has to READ
        /// them, or the honest run record would sit beside the same false sentence.</para>
        ///
        /// <para><paramref name="faultedRuns"/> is the fifth term: runs in the window that recorded a
        /// fault rather than a result - <c>ERROR</c> and <c>SESSION_MISSING</c>, the two statuses that mean
        /// "could not read" and are not already a term here. PERMISSIONS is deliberately excluded because
        /// its currency is the THIRD term's job (#3010): a denial that predates a later success is history,
        /// and a collector that has read fine since must keep its resting-state reading (pg_deadlocks with
        /// 15,885 old denials off a retired route is the measured case). EXTENSION_MISSING is excluded
        /// because a Darling row in that band already suppresses this finding outright (#3240). ABANDONED
        /// and YIELDED are excluded because each is a guard doing its job with its own count and, for
        /// abandonment, its own WARNING band. Any fault at all withholds the resting-state reading: "read
        /// and found nothing" is a claim about every run in the window, and one run that could not read
        /// falsifies it - the sentence says how many, and what the rest did.</para>
        ///
        /// <para><paramref name="isEventCollector"/> is the sixth: whether the category sentence is TRUE of
        /// this collector at all (<see cref="IsEventCollector"/>). Zero rows, no denial, no fault and no
        /// note from a collector that stores a row only when an event occurs is that collector at rest;
        /// the same four facts from a configuration or snapshot collector mean its source returned nothing
        /// on every run, and the sentence says that instead. A bool computed by the caller from the name,
        /// on <see cref="IsEventCollector"/>'s own name-list pattern, so this method still takes no string
        /// and the note-text property above is preserved.</para>
        /// </summary>
        /// <param name="faultedRuns">
        /// <c>error_count + session_missing_count</c> for the same row - the fifth term. Runs that recorded
        /// a fault rather than a result; see the remarks for which statuses count and why the rest do not.
        /// </param>
        /// <param name="isEventCollector">
        /// <see cref="IsEventCollector"/> for the row's collector - the sixth term, deciding whether the
        /// resting-state sentence may be offered when nothing else on the row explains the zero.
        /// </param>
        /// <param name="rowsStored">Rows the window's runs stored (<c>rows_stored</c>). Positive = silent.</param>
        /// <param name="totalRuns">Runs in the window (<c>total_runs</c>) — the spend this qualifies.</param>
        /// <param name="deniedSinceLastSuccess">
        /// <see cref="DeniedSinceLastSuccess"/> for the same row. The third term: it is what turns "stored
        /// nothing" from an ambiguity into a named reading.
        /// </param>
        /// <param name="noteCount">
        /// <c>note_count</c> for the same row — how many of these runs recorded a note about what the run
        /// itself found. The FOURTH term, and the one that stops the event-collector reading being asserted
        /// over a collector that already said why (#3160).
        /// </param>
        /// <param name="newestRunDidNotLook">
        /// <see cref="IsDidNotLookNote"/> of the newest run's own note (#12153). Such a collector never asked its source,
        /// so the finding says that and does not claim it read and found nothing, which the note arm would otherwise say.
        /// </param>
        public static string FormatOutputFinding(
            long rowsStored,
            long totalRuns,
            bool deniedSinceLastSuccess,
            long noteCount,
            long faultedRuns,
            bool isEventCollector,
            bool isZeroNormal = false,
            bool bandedNoPermissions = false,
            bool newestRunDidNotLook = false) =>
            FormatOutputFindingCore(
                rowsStored, totalRuns, deniedSinceLastSuccess, noteCount, faultedRuns, isEventCollector, isZeroNormal,
                bandedNoPermissions, newestRunDidNotLook, isEmptyWithoutFeature: false);

        /// <summary>
        /// <see cref="FormatOutputFinding"/> for a named collector (#12396): the event, zero-is-normal and empty-without-feature readings
        /// come from the collector's name, so the availability group and link reads get the sentence that names the VIEW ANY DEFINITION grant.
        /// </summary>
        public static string FormatOutputFindingForCollector(
            string? collectorName,
            long rowsStored,
            long totalRuns,
            bool deniedSinceLastSuccess,
            long noteCount,
            long faultedRuns,
            bool bandedNoPermissions = false,
            bool newestRunDidNotLook = false) =>
            FormatOutputFindingCore(
                rowsStored, totalRuns, deniedSinceLastSuccess, noteCount, faultedRuns, IsEventCollector(collectorName),
                IsZeroAnswerNormal(collectorName), bandedNoPermissions, newestRunDidNotLook, IsEmptyWithoutFeatureCollector(collectorName));

        private static string FormatOutputFindingCore(
            long rowsStored,
            long totalRuns,
            bool deniedSinceLastSuccess,
            long noteCount,
            long faultedRuns,
            bool isEventCollector,
            bool isZeroNormal,
            bool bandedNoPermissions,
            bool newestRunDidNotLook,
            bool isEmptyWithoutFeature)
        {
            if (rowsStored > 0 || totalRuns <= 0)
            {
                return string.Empty;
            }

            /* #6177: a row banded NO_PERMISSIONS had every attempt in the window refused (no success, no error),
               so it could not read, whatever the denial-currency flag below says. Without this arm a window
               whose newest instants tied or whose notes counted fell through to "read rather than being unable
               to read", the opposite of the band beside it. */
            if (bandedNoPermissions)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Stored 0 rows across {0:N0} runs because every attempt in the window was refused for lack of "
                    + "permission (status NO_PERMISSIONS), so this collector was unable to read. last_error carries "
                    + "what the monitored server said and the grant or setup step that answers it.",
                    totalRuns);
            }

            if (deniedSinceLastSuccess)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Stored 0 rows across {0:N0} runs, and denied_since_last_success is true - the newest "
                    + "denial postdates the newest success, so this collector is being refused NOW and the "
                    + "spend bought nothing because nothing could be read. That is a grant, not a collector "
                    + "repair.",
                    totalRuns);
            }

            /* #3754: runs that recorded a FAULT. Ahead of the note branch because a fault is the louder
               fact - a window can hold both (some cycles lost every database and classified ERROR, others
               lost some and noted it), and the sentence then names both. Like the note branch it points at
               the fields rather than restating them: errors and session_missing count the runs, last_error
               carries the newest ERROR message, last_note the newest note. It does NOT restate the message,
               for the reason the note branch does not - the copy that drifts is never the one being read.
               Two shapes: every run faulted (nothing was read, action needed) and some did (the survivors
               read and found nothing, but the resting-state reading is not offered over a window in which
               any run could not read, because that reading is a claim about every run). */
            if (faultedRuns > 0)
            {
                var allFaulted = faultedRuns >= totalRuns;
                var noted = noteCount > 0
                    ? string.Format(
                        CultureInfo.InvariantCulture,
                        " {0:N0} of the runs also recorded a note about what they found - last_note carries it.",
                        noteCount)
                    : string.Empty;

                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Stored 0 rows across {0:N0} runs with no current denial (denied_since_last_success is "
                    + "false), but {1:N0} of those runs recorded a fault - an ERROR or SESSION_MISSING status; "
                    + "errors and session_missing on this row count them and last_error carries the newest "
                    + "ERROR message - so on those runs this collector was UNABLE to read rather than idle. "
                    + "{2}{3} The event-collector resting-state reading is not offered over a window in which "
                    + "any run could not read. "
                    + ZeroOutputCaveat,
                    totalRuns,
                    faultedRuns,
                    allFaulted
                        ? "Every run in the window faulted: nothing was read at all, and this needs action - "
                          + "read last_error (or the collection_log rows for a SESSION_MISSING run) for what "
                          + "refused it."
                        : string.Format(
                            CultureInfo.InvariantCulture,
                            "The other {0:N0} runs completed and stored nothing.",
                            totalRuns - faultedRuns),
                    noted);
            }

            /* #12153: the newest run never asked its source, so "read rather than being unable to read" below would be
               false of it. Short enough for the 200-character partial-row preview to hold whole. */
            if (newestRunDidNotLook)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Stored 0 rows across {0:N0} runs, and the newest run never asked its source (last_note says why), "
                    + "so the newest run is not one that read and found nothing.",
                    totalRuns);
            }

            /* #3160: the runs accounted for themselves, so this defers instead of categorising. It reports
               the COUNT and names where the reason is; it does not restate the note, which
               FormatCollectionNote already renders and which would then exist twice. */
            if (noteCount > 0)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Stored 0 rows across {0:N0} runs with no current denial (denied_since_last_success is "
                    + "false), so this collector read rather than being unable to read. {1:N0} of those runs "
                    + "recorded a note about what the run itself found - last_note carries what they said, "
                    + "and note_count against total_runs says how many. Read that note for why this zero "
                    + "happened. It is deliberately NOT claimed here that this is a collector storing a row "
                    + "only when an event occurs, which is the reading that applies only when no run "
                    + "recorded anything. "
                    + ZeroOutputCaveat,
                    totalRuns,
                    noteCount);
            }

            /* #3754: the category sentence, offered ONLY to a collector it is true of. Same tokens as before
               ("read and found nothing", "correct resting state", "needs no action", "No run recorded a
               note") so the reading an operator has learned keeps its shape; the precondition it states
               now includes the fault term, because that is what it rests on too. */
            if (isEventCollector)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Stored 0 rows across {0:N0} runs with no current denial (denied_since_last_success is "
                    + "false), so this collector read and found nothing rather than being unable to read. "
                    + "It stores a row only when an event occurs - a deadlock, a blocked-process report, a "
                    + "long completion, a blocking chain, a held xmin - so zero is the correct resting state "
                    + "on a well-behaved target and needs no action. No run recorded a note or a fault, "
                    + "which is what that reading rests on. "
                    + ZeroOutputCaveat,
                    totalRuns);
            }

            /* #12396: the availability group and distributed link reads (EmptyWithoutFeatureCollectorNames). Without VIEW ANY
               DEFINITION the AG views hide rows instead of failing, so a zero can mean no group or a login that cannot see
               one. The sentence leads with the reason, names the grant, claims no certainty and fits the 200-character
               partial-row preview whole at any run count a 7-day window holds. */
            if (isEmptyWithoutFeature)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Zero needs no action if the server has no availability group or distributed link, but a login without "
                    + "VIEW ANY DEFINITION sees none even where they exist. {0:N0} runs read and found nothing.",
                    totalRuns);
            }

            /* #5644 W13: a source that is empty unless something is enabled or running (ZeroIsNormalCollectorNames). Same
               preconditions as the event sentence above (no denial, no fault, no note), so the reading rests on the same
               facts; what differs is the reason a zero is fine - there is nothing set up to report - and it does not
               claim the collector waits for an event. Each member has an example: a flag (trace_flags), a job (running_jobs),
               a slot (pg_replication_slots), a standby (pg_replication_stats), a subscription (pg_subscription_stats), a
               recommendation (plan_correction) and a change (server_config, pg_slru_stats, #11009). The reason and the run
               count lead, ahead of the shared caveat, so the 200-character partial-row preview keeps them and cuts inside it. */
            if (isZeroNormal)
            {
                return string.Format(
                    CultureInfo.InvariantCulture,
                    "Zero is a normal answer and needs no action: a row is stored only when one exists "
                    + "(a flag, a job, a slot, a standby, a subscription, a recommendation, a change). {0:N0} runs read and found nothing. "
                    + ZeroOutputCaveat,
                    totalRuns);
            }

            /* #3754: NOT an event collector, and nothing on the row explains the zero. A configuration or
               snapshot read returns rows whenever its source has any, so every run returning nothing is
               not a resting state - it is the source coming back empty, and the sentence says so. Worded
               without alarm on purpose: the polled activity snapshots (waiting_tasks, query_snapshots and
               their kin) legitimately read zero on an idle target, and "on a target that has anything for
               it to report" is the clause that lets the operator who knows the box is idle move on. What
               it must not do is offer the reassurance it replaced: this branch exists because
               database_scoped_config, a per-database configuration snapshot, was told its zero was the
               correct resting state of an event capture. */
            return string.Format(
                CultureInfo.InvariantCulture,
                "Stored 0 rows across {0:N0} runs with no current denial (denied_since_last_success is "
                + "false), no recorded fault and no note, so every run completed and its source returned no "
                + "rows. This is not an event-triggered collector - it is a snapshot or configuration read "
                + "that returns rows whenever its source has any - so a persistent zero here is not a resting "
                + "state: the source came back empty on every run, which on a target that has anything for "
                + "it to report needs a look. "
                + ZeroOutputCaveat,
                totalRuns);
        }
    }

    /// <summary>
    /// #7242: the gaps between the runs of one zero-row streak, in the form every store can hand over without knowing the collector's
    /// interval. The activity quiet bar is OBSERVED time: the sum over the streak of each gap between consecutive runs (starting at the
    /// run that broke the streak, ending at the newest run), a gap counted at most <see cref="GapCapMinutes"/>. A gap longer than the
    /// cap is a stretch the service was not watching (stopped or down), so only the cap of it counts, while runs spaced out by a
    /// saturated sweep still add up to the real elapsed time. Every gap of <see cref="GapFloorMinutes"/> or less is below any cap, so
    /// the store sums those and lists only the longer ones.
    /// </summary>
    /// <param name="Runs">How many runs came after the run that broke the streak.</param>
    /// <param name="ShortGapMinutes">The sum of the gaps that are <see cref="GapFloorMinutes"/> or shorter.</param>
    /// <param name="LongGapMinutes">Each gap longer than <see cref="GapFloorMinutes"/>, in minutes.</param>
    public sealed record ObservedQuietGaps(long Runs, double ShortGapMinutes, IReadOnlyList<double> LongGapMinutes)
    {
        /// <summary>No gap is capped below this, so a store sums gaps up to it and lists the longer ones.</summary>
        public const double GapFloorMinutes = 60;

        /// <summary>The longest a single gap counts for a collector run every <paramref name="frequencyMinutes"/>: three intervals, at least an hour.</summary>
        public static double GapCapMinutes(int frequencyMinutes) => Math.Max(3.0 * frequencyMinutes, GapFloorMinutes);

        /// <summary>The observed quiet time in minutes for a collector run every <paramref name="frequencyMinutes"/>.</summary>
        public double Minutes(int frequencyMinutes)
        {
            var cap = GapCapMinutes(frequencyMinutes);
            var total = ShortGapMinutes;
            foreach (var gap in LongGapMinutes)
            {
                total += Math.Min(gap, cap);
            }

            return total;
        }
    }

    /// <summary>
    /// Sweep-pressure verdict for get_collection_health (#2296): does the collection body's own execution
    /// demand fit inside its fastest cadence?
    ///
    /// <para><b>Why this number and not delivered-gap statistics:</b> at fleet scale the delivered cadence
    /// stretches for a benign reason — bounded sweep concurrency queues bodies, and the fleet-wide median
    /// gap runs a multiple of the configured minute — so measuring gaps flags every server and drowns the
    /// two that matter. What isolates a SATURATED server is the arithmetic behind its own watchdog line
    /// ("collection body has not completed after Ns of EXECUTION — skipping relaunch"): the collectors'
    /// summed average durations, amortized by cadence, exceed the sweep budget itself. Queueing cannot
    /// inflate this number, because it is built from the collectors' own execution times.</para>
    ///
    /// <para><b>The consequence it names:</b> a body that cannot fit its cadence finishes after the next
    /// due time, every relaunch is skipped, and the server collects at a multiple of its configured
    /// interval — while every collector, from its own point of view, is HEALTHY. That is precisely why
    /// this signal exists: before it, half-rate collection was only visible by reading service-log
    /// warnings (#2296 measured two servers at ~50 skip-warnings/hour with 40 of 40 collectors green).</para>
    ///
    /// <para><b>The second dimension (#2446), and why it is not the verdict:</b> amortizing answers "can
    /// this server's total demand fit inside its cadence on average", and an operator reading a skipped
    /// relaunch is asking "did THIS sweep overrun". Those diverge exactly when one collector's single run
    /// approaches the budget while its amortized cost is negligible — the signature of an infrequent heavy
    /// collector. prod-sql-use2-multi-49 is the measured case: index_object_stats averages 37,207 ms of a
    /// 60,000 ms body, and at a 1440-minute cadence contributes 26 ms/min to a 12,250 ms/min total that
    /// reads OK at 20.4%. So <see cref="SweepPressure.PeakCycleMs"/> adds the collectors' single-run costs
    /// WITHOUT amortizing: the body's cost on the cycle where every cadence comes due together. That cycle
    /// is not a hypothetical worst case. Any set of positive integer cadences coincides on their LCM, so
    /// the aligned body is a periodic certainty for ANY schedule, including one hand-edited in Lite's
    /// schedule editor — the shipped defaults (1 | 5 | 60 | 1440) merely make it frequent, every 1440
    /// minutes, rather than rare.</para>
    ///
    /// <para><b>Which single-run cost, and why not the mean (#2460):</b> #2446 built that cycle out of each
    /// collector's AVERAGE duration, which is a contradiction whenever a collector's run cost is bimodal —
    /// and on this fleet one of them plainly is. <c>query_store</c> on prod-sql-use2-multi-49 reported an
    /// average of 13,834 ms over 1,155 runs, but 958 of those runs carried the empty-enumeration note and
    /// cost about 36 ms each (measured on prod-sql-use2-alpha-01, which yields nothing on all 1,551 of its
    /// runs and pays 36 ms for it). Back that out and the 197 PRODUCTIVE runs cost ~80,900 ms EACH — more
    /// than the entire 60,000 ms budget, on their own, once each. 13,834 ms describes neither population;
    /// it is an 83/17 blend that happens to land in a range that reads like a plausible single number, and
    /// a "worst scheduled cycle" built from it understated that server's worst body by ~67,000 ms.
    ///
    /// So the caller now measures each collector's TAIL run cost as well as its mean — p95 of the same
    /// window's <c>duration_ms</c> values, a statistic the store has always held per run and nothing has
    /// ever read — and the peak cycle is built from <see cref="PeakRunMs"/>. p95 rather than the maximum
    /// because a max is one run: a single pathological cycle would make a collector look permanently
    /// terrible and every server on the fleet read BODY_OVERRUN, which is exactly how a second signal
    /// teaches operators to skip it. p95 also degrades gracefully with sample size — over 3,500 runs it
    /// discards the one bad cycle, and over the six runs a daily collector gets in a week there is no
    /// outlier anyone can afford to discard, so it lands on the max by construction. The maximum is served
    /// beside it as a fact rather than fed into a decision, because comparing a p95 to a max is what tells
    /// a routine cost from a one-off.</para>
    ///
    /// <para>It is reported as its own field with its own vocabulary rather than folded into the verdict,
    /// because a once-daily 37-second collector is not saturation and calling it SATURATED would spend the
    /// word on a case where the capacity lever it recommends is the wrong lever. The verdict keeps meaning
    /// sustained demand; BODY_OVERRUN means one scheduled body does not fit. A fleet scan can filter on
    /// either, which a prose-only footnote would not allow — measured across the dogfood fleet, the two
    /// servers that logged skipped relaunches read OK/BODY_OVERRUN (122% and 109% of budget) while a quiet
    /// one read OK/FITS at 19%, so the dimensions are genuinely orthogonal and the new one discriminates.</para>
    ///
    /// <para>Pure and static like <see cref="CollectorHealthClassifier"/>: the caller resolves each
    /// collector's cadence (from the shared schedule defaults, matching the banding's parity choice) and
    /// only the DECISION lives here, pinned by the same table in both suites.</para>
    /// </summary>
    public static class SweepPressureClassifier
    {
        /* The verdict strings, same switch-friendly shape as the banding's. */
        public const string Ok = "OK";
        public const string AtRisk = "AT_RISK";
        public const string Saturated = "SATURATED";

        /* #2446, the peak-cycle risk strings. Deliberately a SEPARATE vocabulary from the verdict's,
           because the two answer different questions and a reader who meets BODY_OVERRUN sitting beside
           OK must not be able to read it as a fourth saturation band. BODY_OVERRUN is the watchdog's own
           wording ("collection body has not completed after Ns of execution - skipping relaunch"), so the
           field an operator filters on and the service-log line they grep for say the same thing. */
        public const string PeakCycleFits = "FITS";
        public const string PeakCycleBodyOverrun = "BODY_OVERRUN";

        /// <summary>
        /// AT_RISK at 75% of budget: the amortized average leaves no headroom for variance — the slow
        /// collectors on a busy hour are what push a 75% body over its cadence intermittently, which is
        /// how saturation looks before it is constant. Chosen against the #2296 measurements: the two
        /// saturated servers computed ~101%, the in-region fleet sits far below.
        /// </summary>
        public const double AtRiskBusyPercent = 75.0;

        /// <summary>SATURATED at 100%: the body mathematically cannot fit its cadence, so every cycle skips.</summary>
        public const double SaturatedBusyPercent = 100.0;

        /// <summary>
        /// The sweep budget one body has to finish in: the 60,000 ms the fastest shipped cadence holds.
        /// Both dimensions are measured against this same minute, which is the point — the amortized
        /// verdict asks whether the AVERAGE minute's demand fits inside it, and the peak cycle asks
        /// whether the WORST scheduled minute's does.
        /// </summary>
        public const double SweepBudgetMs = 60_000.0;

        /// <summary>
        /// BODY_OVERRUN at 100% of the budget, with no warning band beneath it. The amortized bands need
        /// one because an average smooths spikes and 75% is where variance starts pushing a body over; the
        /// peak cycle is already the worst scheduled case, and a headroom band on top of a worst case
        /// would be a band on a band.
        /// </summary>
        public const double BodyOverrunPercent = 100.0;

        /// <summary>
        /// #2460: how far a collector's tail run has to stand above its mean before the peak-cycle note
        /// says so out loud — twice the mean. For a two-mode population (an empty run costing <i>a</i>, a
        /// productive one costing <i>b</i>, in an 83/17 mix) that fires once <i>b</i> is about 2.5x
        /// <i>a</i>, which is comfortably past anything ordinary run-to-run variance produces and well
        /// short of the 2,000x this was found on. A ratio rather than a millisecond gap so it means the
        /// same thing for a 30 ms collector and a 30-second one.
        /// </summary>
        public const double BimodalTailRatio = 2.0;

        /// <summary>
        /// The single-run cost one scheduled body is charged for a collector: its p95, floored at its mean.
        ///
        /// <para>The floor is load-bearing, not defensive. p95 is not guaranteed to sit above the mean —
        /// a collector with 99 runs at 10 ms and one at 1,000,000 ms has a mean of 10,009 ms and a p95 of
        /// 10 ms — so taking the p95 unconditionally could compute a SMALLER aligned cycle than the
        /// mean-based one #2446 shipped and make a BODY_OVERRUN it already caught disappear. Flooring
        /// makes this change monotonic: the aligned cycle can only ever go up, so #2460 refines #2446's
        /// answer and can never retract it.</para>
        ///
        /// <para>Lives here, public, because both SKUs' get_collection_health also render a per-collector
        /// "% of the sweep budget per run" from the same rule, and a hand-copied floor in two tools is the
        /// drift <see cref="FormatPeakCycleNote"/> exists to avoid.</para>
        /// </summary>
        public static double PeakRunMs(double avgDurationMs, double p95DurationMs) =>
            Math.Max(avgDurationMs, p95DurationMs);

        /// <summary>
        /// Both answers in one pass, over one population of collectors.
        ///
        /// <para><b>Amortized execution demand and its verdict.</b> Each scheduled collector contributes
        /// its average duration divided by its cadence in minutes — milliseconds of work demanded per
        /// minute of wall time for a body that runs collectors serially. Percent is against the 60,000 ms
        /// one minute holds; the fastest shipped cadence is one minute, which is what makes the minute the
        /// budget. This half deliberately keeps using the MEAN even though #2460 hands the method a tail
        /// statistic as well: sustained demand over a window IS the mean, and amortizing a p95 would claim
        /// a rate of work the server never sustains.</para>
        ///
        /// <para><b>The peak cycle and its risk (#2446, #2460).</b> The same collectors' single-run costs
        /// added WITHOUT being divided: what the body costs when every cadence comes due together, which
        /// the nested shipped cadences make a periodic certainty rather than a hypothetical. Each
        /// collector is charged <see cref="PeakRunMs"/> — its p95 floored at its mean — rather than its
        /// mean, because a mean over a bimodal collector describes neither of its populations. Reported
        /// separately from the verdict, never folded into it — see the type's remarks for why.</para>
        ///
        /// <para>A non-recurring collector (<paramref name="collectors"/> entry with frequency &lt;= 0:
        /// on-load, unknown) contributes to NEITHER — it runs on connect, not in the recurring body, so it
        /// does not compete for the sweep and is not part of any scheduled cycle. Nor can it become the
        /// peak collector, which would otherwise name a collector that never shares a body with the ones
        /// it is being compared against.</para>
        /// </summary>
        public static SweepPressure Compute(
            IEnumerable<(string CollectorName, double AvgDurationMs, double P95DurationMs, int FrequencyMinutes)> collectors)
        {
            double busyMsPerMinute = 0;
            double peakCycleMs = 0;
            string? peakCollectorName = null;
            double peakCollectorPeakRunMs = 0;
            double peakCollectorAvgDurationMs = 0;
            int peakCollectorFrequencyMinutes = 0;

            foreach (var (collectorName, avgDurationMs, p95DurationMs, frequencyMinutes) in collectors)
            {
                /* "Nothing measured" is BOTH statistics being empty, not the mean alone: a collector whose
                   mean rounds to nothing is still allowed to contribute a tail, which is the whole shape
                   #2460 is about. */
                if (frequencyMinutes <= 0 || (avgDurationMs <= 0 && p95DurationMs <= 0))
                {
                    continue;
                }

                busyMsPerMinute += avgDurationMs / frequencyMinutes;

                /* The same population as the amortized sum, added WITHOUT being divided: what the body
                   costs on the cycle where every cadence comes due together. Excluding the on-load
                   collectors here is the same choice for the same reason — they run on connect, not in
                   the recurring body, so they are not part of any scheduled cycle. */
                var peakRunMs = PeakRunMs(avgDurationMs, p95DurationMs);
                peakCycleMs += peakRunMs;

                /* Ranked on the SINGLE-RUN cost, which is the question this field answers — and on the
                   tail rather than the mean, so the collector named is the one that actually owns the
                   body. On multi-49 that changes the answer: index_object_stats has the larger mean
                   (37,207 ms against query_store's 13,834) but query_store's heavy run is ~80,900 ms, so
                   it, not the daily collector, is what puts that body over the budget.

                   Strict >, so an exact tie keeps the first collector the caller enumerated rather than
                   letting the answer wobble with the row order of whatever query produced it. */
                if (peakRunMs > peakCollectorPeakRunMs)
                {
                    peakCollectorName = collectorName;
                    peakCollectorPeakRunMs = peakRunMs;
                    peakCollectorAvgDurationMs = avgDurationMs;
                    peakCollectorFrequencyMinutes = frequencyMinutes;
                }
            }

            var busyPercent = busyMsPerMinute / SweepBudgetMs * 100.0;
            var verdict = busyPercent >= SaturatedBusyPercent ? Saturated
                : busyPercent >= AtRiskBusyPercent ? AtRisk
                : Ok;

            var peakCyclePercent = peakCycleMs / SweepBudgetMs * 100.0;
            var peakCycleRisk = peakCyclePercent >= BodyOverrunPercent ? PeakCycleBodyOverrun : PeakCycleFits;

            return new SweepPressure(
                busyMsPerMinute,
                busyPercent,
                verdict,
                peakCycleMs,
                peakCyclePercent,
                peakCycleRisk,
                peakCollectorName,
                peakCollectorPeakRunMs,
                peakCollectorAvgDurationMs,
                peakCollectorFrequencyMinutes);
        }

        /// <summary>
        /// The sentence a BODY_OVERRUN needs, composed HERE rather than at each SKU's tool the way
        /// <see cref="CollectorHealthClassifier.FormatCollectionNote"/> is, because it interpolates the
        /// numbers: two hand-copied format strings would drift the moment one of them was tuned, and the
        /// whole point of this note is that the operator is reading it instead of the amortized figure.
        /// Empty string when the peak cycle fits — a note that fires on the healthy case is how a signal
        /// teaches people to ignore it.
        /// </summary>
        public static string FormatPeakCycleNote(SweepPressure pressure)
        {
            if (pressure is null
                || !string.Equals(pressure.PeakCycleRisk, PeakCycleBodyOverrun, StringComparison.Ordinal)
                || string.IsNullOrWhiteSpace(pressure.PeakCollectorName))
            {
                return string.Empty;
            }

            /* #2460: the bimodal clause, appended only when this collector's tail really does stand above
               its mean. On a collector whose runs all cost about the same the two numbers are the same
               number, and "its mean run is 37,207 ms, so the mean understates one body by 0 ms" is the
               kind of sentence that trains a reader to stop reading the note. */
            var bimodalClause = pressure.PeakCollectorAvgDurationMs > 0
                && pressure.PeakCollectorPeakRunMs >= pressure.PeakCollectorAvgDurationMs * BimodalTailRatio
                ? string.Format(
                    CultureInfo.InvariantCulture,
                    " Its MEAN run is only {0:N0} ms, so its cost is bimodal and any figure built from that mean (the sustained verdict, the heaviest_collectors ranking, and the cycle's own cost) understates one body by {1:N0} ms.",
                    Math.Round(pressure.PeakCollectorAvgDurationMs),
                    Math.Round(pressure.PeakCollectorPeakRunMs - pressure.PeakCollectorAvgDurationMs))
                : string.Empty;

            return string.Format(
                CultureInfo.InvariantCulture,
                "On the cycle where every scheduled cadence comes due together this body costs {0:N0} ms ({1:N1}% of the {2:N0} ms sweep budget), so that body cannot finish inside its cadence and its relaunch is skipped, however much headroom the sustained {3:N1}% reports. Its largest single contributor is {4}, {5:N0} ms on a heavy run and {6:N1}% of the budget on its own, every {7} minutes. Amortized over that cadence it is worth {8:N0} ms per minute, so the sustained figure and the heaviest_collectors ranked by it both understate what this collector does to one body.{9} The lever here is the schedule's shape: moving or splitting that collector so it stops sharing a cycle, not the capacity answer a SATURATED verdict calls for.",
                Math.Round(pressure.PeakCycleMs),
                pressure.PeakCyclePercent,
                SweepBudgetMs,
                pressure.BusyPercent,
                pressure.PeakCollectorName,
                Math.Round(pressure.PeakCollectorPeakRunMs),
                pressure.PeakCollectorPeakRunMs / SweepBudgetMs * 100.0,
                pressure.PeakCollectorFrequencyMinutes,
                Math.Round(pressure.PeakCollectorAvgDurationMs / pressure.PeakCollectorFrequencyMinutes),
                bimodalClause);
        }
    }

    /// <summary>
    /// One server's sweep-pressure answer, as a single value so a caller cannot drop the verdict from its
    /// numbers — or, since #2446, drop the second dimension from the verdict.
    /// </summary>
    /// <param name="BusyMsPerMinute">Amortized execution demand: milliseconds of collector work per minute of wall time.</param>
    /// <param name="BusyPercent"><paramref name="BusyMsPerMinute"/> against <see cref="SweepPressureClassifier.SweepBudgetMs"/>.</param>
    /// <param name="Verdict">OK / AT_RISK / SATURATED — the SUSTAINED answer, and only that.</param>
    /// <param name="PeakCycleMs">What the body costs on the cycle where every scheduled cadence coincides.</param>
    /// <param name="PeakCyclePercent"><paramref name="PeakCycleMs"/> against the same budget.</param>
    /// <param name="PeakCycleRisk">FITS / BODY_OVERRUN — the SINGLE-SWEEP answer. Never a verdict value.</param>
    /// <param name="PeakCollectorName">The largest single contributor to that cycle, or null when nothing is scheduled.</param>
    /// <param name="PeakCollectorPeakRunMs">
    /// That collector's HEAVY single-run cost — <see cref="SweepPressureClassifier.PeakRunMs"/>, its p95
    /// floored at its mean (#2460). What one aligned body is actually charged for it.
    /// </param>
    /// <param name="PeakCollectorAvgDurationMs">
    /// That same collector's MEAN single-run cost. Carried beside the tail rather than replaced by it for
    /// two reasons: the amortized line in the note has to be computed from the mean (that is what
    /// amortization means), and the gap between the two IS the finding whenever the collector is bimodal.
    /// </param>
    /// <param name="PeakCollectorFrequencyMinutes">That collector's cadence — the number that makes its amortized share small.</param>
    public sealed record SweepPressure(
        double BusyMsPerMinute,
        double BusyPercent,
        string Verdict,
        double PeakCycleMs,
        double PeakCyclePercent,
        string PeakCycleRisk,
        string? PeakCollectorName,
        double PeakCollectorPeakRunMs,
        double PeakCollectorAvgDurationMs,
        int PeakCollectorFrequencyMinutes);
}
