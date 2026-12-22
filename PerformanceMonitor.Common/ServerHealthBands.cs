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
    /// The collection-freshness bands a server's connection status derives from (see
    /// <see cref="ServerHealthClassifier.ClassifyFreshness"/>). The viewer has no live ping to a monitored server.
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
        /// No collection has EVER landed. Rendered amber "Awaiting first collection", not the red overlay, unlike
        /// <see cref="Offline"/> (#3967).
        /// </summary>
        NeverCollected,
    }

    /// <summary>
    /// One server's COLLECTION status, the one ladder every surface renders (#2473, in Common for the headless
    /// service). Lite's <c>ServerCardStatus</c> is a live connection check, not this (#2457,
    /// <see cref="Models.ServerConnectionStatus"/>).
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
    /// The status flags a freshness band explodes into, derived in one place so no surface drops one (#2473).
    /// </summary>
    /// <param name="IsOnline">Reachability: true = fresh or stale, false = offline, null = not reached yet.</param>
    /// <param name="CollectionStale">Newest collection lagged past <see cref="ServerHealthThresholds.StaleThreshold"/>
    /// but not dark (<see cref="ServerFreshness.Stale"/> only). Failing collectors are reported separately (#3098).</param>
    /// <param name="AwaitingFirstCollection">No collection has EVER landed (a bootstrap state, not an outage).</param>
    public readonly record struct ServerCollectionFlags(
        bool? IsOnline,
        bool CollectionStale,
        bool AwaitingFirstCollection);

    /// <summary>
    /// The collection-status ladder in ONE function, plus three renderings of its result: <see cref="Word"/> for
    /// humans, <see cref="McpToken"/> for MCP clients and <see cref="Headline"/> for tooltips. Nothing else may turn
    /// a freshness band into a status word (#2473, #2429).
    /// </summary>
    public static class ServerCollectionStatusRules
    {
        /// <summary>
        /// The (<c>IsOnline</c>, <c>CollectionStale</c>, <c>AwaitingFirstCollection</c>) triple, resolved.
        /// An online server's flags win over an awaiting marker (#2429).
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
        /// A freshness band exploded into the three flags. <see cref="ServerFreshness.NeverCollected"/> leaves
        /// <c>IsOnline</c> null: unknown, not "was up and died".
        /// </summary>
        public static ServerCollectionFlags FlagsFor(ServerFreshness freshness) => freshness switch
        {
            ServerFreshness.NeverCollected => new ServerCollectionFlags(null, false, true),
            ServerFreshness.Offline => new ServerCollectionFlags(false, false, false),
            ServerFreshness.Stale => new ServerCollectionFlags(true, true, false),
            _ => new ServerCollectionFlags(true, false, false),
        };

        /// <summary>
        /// Freshness straight to the discriminant, composed from <see cref="FlagsFor"/> and <see cref="Classify"/>
        /// so there is no second ladder (#2470).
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
        /// <see cref="Word"/> in one arm, because MCP status values are a consumer API that cannot be re-spelled.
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
    /// Per-metric health bands for an Overview card's severity dots, a mirror of the Dashboard's
    /// <c>HealthSeverity</c>. <see cref="Unknown"/> is a metric with no collected data and never escalates the band.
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
    /// The one place for the per-server health thresholds shared by the web dashboard, <c>get_fleet_overview</c>
    /// and the WPF Overview cards (#1562).
    /// </summary>
    public static class ServerHealthThresholds
    {
        /// <summary>
        /// The fastest scheduled collector's cadence. Freshness bands are multiples of it.
        /// </summary>
        public static readonly TimeSpan CollectorCadence = TimeSpan.FromMinutes(1);

        /// <summary>Older than twice the cadence = the collection has visibly lagged (Warning).</summary>
        public static readonly TimeSpan StaleThreshold = TimeSpan.FromTicks(CollectorCadence.Ticks * 2);

        /// <summary>
        /// The one default for "collection has stopped", shared by the Offline band and the Collection Stopped alert
        /// (#2794). A long <c>query_store</c> cycle can quiet a healthy server for a while.
        /// <c>AlertsConfig.CollectionStaleMinutes</c> widens only the alert window.
        /// </summary>
        public const int CollectionStoppedMinutesDefault = 30;

        /// <summary>
        /// Older than this (or no collection at all) = Offline. Derived from
        /// <see cref="CollectionStoppedMinutesDefault"/> so the display and the alert engine make the same claim (#2794).
        /// </summary>
        public static readonly TimeSpan OfflineThreshold = TimeSpan.FromMinutes(CollectionStoppedMinutesDefault);

        /* ── the CPU band's two cutoffs ── */

        /// <summary>
        /// The CPU band's Warning bar, in percent of a FIXED capacity (see
        /// <see cref="ServerHealthClassifier.CpuSeverity"/>). Named because the Performance Calendar's high-CPU sample
        /// count in both SKUs (<c>DailySummarySql.RangeSql</c>, <c>LocalDataService.DailySummary</c>) uses the same
        /// bar, and tests pin that literal against this constant (#3539 A2).
        /// Deliberately NOT the alert engine's configurable CPU threshold: the calendar re-counts at read time, so
        /// binding it to that knob would recolour every past day when the knob moved.
        /// </summary>
        public const double CpuWarningPercent = 80.0;

        /// <summary>The CPU band's Critical bar, percent of a fixed capacity — see
        /// <see cref="CpuWarningPercent"/> for why the pair is named.</summary>
        public const double CpuCriticalPercent = 95.0;

        /* ── the blocking RATE band (#3539 A3) ── */

        /// <summary>
        /// The shortest window a blocking rate is computed over. Not an alias of <see cref="DeadlockRateMinimumWindow"/>:
        /// static readonly fields initialise in textual order, so the alias would read zero.
        /// </summary>
        public static readonly TimeSpan BlockingRateMinimumWindow = TimeSpan.FromHours(1);

        /// <summary>
        /// WARNING tier of the blocking COUNT arm, per hour (#3539): blocked WAITS in Darling (#7028), blocked-process
        /// REPORTS in Lite. The value was measured in reports.
        /// </summary>
        public const double BlockingWarnPerHour = 5.0;

        /// <summary>
        /// CRITICAL tier of the blocking COUNT arm, per hour (#3539): waits in Darling (#7028), reports in Lite.
        /// </summary>
        public const double BlockingCriticalPerHour = 20.0;

        /// <summary>
        /// The WAIT arm's Critical bar, seconds: the longest single block in the window. Rate-independent, since a
        /// block's length does not depend on the window (#3539).
        /// </summary>
        public const double BlockingCriticalWaitSeconds = 60.0;

        /// <summary>
        /// The WAIT arm's Warning bar, seconds. Not re-derived from the count tiers' measurement, which was a
        /// frequency distribution where this arm bands on magnitude (#3539).
        /// </summary>
        public const double BlockingWarnWaitSeconds = 10.0;

        /* ── the deadlock RATE band (#3368) ── */

        /// <summary>
        /// The shortest window a deadlock rate is computed over, so a single sample is never multiplied into a rate.
        /// </summary>
        public static readonly TimeSpan DeadlockRateMinimumWindow = TimeSpan.FromHours(1);

        /// <summary>
        /// WARNING tier, shipped default: deadlocks per hour, normalised over the window.
        /// Set at the 99.94th percentile of a measured server-hour distribution (#3368), so a typical server-hour
        /// bands Healthy and the band finds the server in trouble.
        /// </summary>
        public const double DeadlockWarnPerHourDefault = 5.0;

        /// <summary>
        /// CRITICAL tier, shipped default: deadlocks per hour.
        /// Placed in the measured empty interval between the routine mode and the storm mode (#3368): 4x the warning
        /// tier and above every routine hour, so it catches a storm while it builds.
        /// </summary>
        public const double DeadlockCriticalPerHourDefault = 20.0;

        /// <summary>
        /// The FLOOR both deadlock-rate knobs clamp to. One per hour is the tightest threshold that is still a rate,
        /// so no setting restores an "any deadlock in the window is Critical" reading (#3368).
        /// </summary>
        public const double DeadlockRatePerHourFloor = 1.0;

        /// <summary>
        /// The CEILING both deadlock-rate knobs clamp to, so the knob stays a threshold and not an undisclosed off
        /// switch. <c>create_mute_rule</c> is the visible, scoped, expiring way to silence a signal.
        /// </summary>
        public const double DeadlockRatePerHourCeiling = 1000.0;

        /* ── the settable blocking band (#6927) ── */

        /// <summary>
        /// The FLOOR the settable blocking rate tiers clamp to (#6927), for the reason
        /// <see cref="DeadlockRatePerHourFloor"/> gives. It also keeps zero and negative values out of the classifier.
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
    /// The settable tiers of the blocking band (#6927): waits per hour and longest block seconds, Warning and Critical.
    /// Clamped on read like <see cref="DeadlockRateThresholds"/>, so a <c>default</c> struct reads the floors. Writers
    /// refuse critical below warn. Lite has no store and keeps the <see cref="ServerHealthThresholds"/> defaults.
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
    /// The settable tiers of the deadlock RATE band (#3368), per hour. Accessors clamp on read between
    /// <see cref="ServerHealthThresholds.DeadlockRatePerHourFloor"/> and
    /// <see cref="ServerHealthThresholds.DeadlockRatePerHourCeiling"/>, including a <c>default</c> struct. A critical
    /// tier below the warning tier makes every fire Critical.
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
    /// The raw per-metric inputs a server card bands on, with no brushes, store or display strings.
    /// <see cref="ServerHealthClassifier"/> reduces them to the per-metric bands, the overall band and the fleet
    /// score for both the service reader and the WPF viewer's <c>ServerSummaryItem</c>.
    /// </summary>
    public readonly record struct ServerHealthMetrics
    {
        /// <summary>Total non-idle CPU (SQL + other-process, or the Performance Insights instance total),
        /// or null with no snapshot. It is what the CPU band evaluates only where its denominator is FIXED
        /// — see <see cref="CapacityUtilizationPercent"/>.</summary>
        public double? CpuPercentForAlert { get; init; }

        /// <summary>Percent of the CONFIGURED capacity ceiling in use (#3281), Aurora Serverless v2's
        /// <c>os.general.acuUtilization.avg</c>. The CPU band evaluates it when
        /// <see cref="CpuPercentForAlert"/>'s denominator is an allocation that MOVES. Null bands Unknown, not
        /// Healthy.</summary>
        public double? CapacityUtilizationPercent { get; init; }

        /// <summary>Which collector produced <see cref="CpuPercentForAlert"/> — the fact that decides
        /// whether its denominator moves, and so which of the two percentages above the band may read
        /// (#3281). Its default arm is <see cref="FleetCpuSource.NotCollected"/>, so a bundle built by a
        /// path that sets no reading cannot land on an arm meaning "measured".</summary>
        public FleetCpuSource CpuSource { get; init; }

        /// <summary>True when the resource semaphore shows grant waiters, timeouts, or forced grants. Null when the
        /// target has no resource-semaphore source (#3272, every PostgreSQL target): <c>false</c> is a measurement,
        /// so a target with nothing to read must not produce it.</summary>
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
        /// The window <see cref="BlockingCount"/> was counted over (#3539). Zero means none declared, and
        /// <see cref="ServerHealthClassifier.BlockingSeverity"/> computes no rate.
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
        /// The window <see cref="DeadlockCount"/> was counted over (#3368). Zero means none declared, and
        /// <see cref="ServerHealthClassifier.DeadlockSeverity"/> computes no rate rather than painting green.
        /// </summary>
        public TimeSpan DeadlockWindow { get; init; }

        /// <summary>
        /// The store's deadlock-rate tiers (#3368), or <c>null</c> to band on the shipped pair.
        /// <c>DeadlockRateBandRungTests.EveryProductionMetricBundleDeclaresTheWindowAndTheTiers</c> keeps a production
        /// path off that fallback, which would band on numbers <c>get_alert_settings</c> does not report.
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
        /// How many collectors were banded for this server in the same health window (#3539 A8d), the denominator
        /// for <see cref="FailedCollectorCount"/>. Zero means none was declared: <see cref="ServerHealthClassifier.CollectorSeverity"/>
        /// then bands a non-zero failing count Warning, never Critical, and a zero count Unknown (#3539 A6).
        /// </summary>
        public int CollectorCount { get; init; }
    }

    /// <summary>
    /// Whether a card's DMV-sourced readings are measurements at all for this target's engine (#3272): a PostgreSQL
    /// target has no <c>v_memory_grant_stats</c> rows, so zero is not calm. Deadlocks have their own test (#3539).
    /// Blocking is excluded (#7616, #7654): <see cref="ServerHealthClassifier.PostgresBlockingSeverity"/> bands it.
    /// It keys on engine, not collector state (#3017).
    /// </summary>
    public static class ServerMetricSources
    {
        /// <summary>
        /// The reading, or <c>null</c> when this target's engine has no source behind it.
        /// </summary>
        /// <param name="reading">What the SQL Server metric read produced (a zero, for a target with no rows).</param>
        /// <param name="isPostgres">Whether the store says this target is PostgreSQL. A missing engine token is false,
        /// so it keeps the SQL Server reading.</param>
        public static T? DmvSourced<T>(T reading, bool isPostgres)
            where T : struct =>
            isPostgres ? null : reading;
    }

    /// <summary>
    /// The app-agnostic source of truth for a server's per-metric health bands, overall card band, freshness band
    /// and fleet-ranking score. Reproduces the Dashboard's <c>ServerHealthStatus</c> CASE logic. Pure and static so
    /// every host bands identically and the decision table is testable without a store (#1562).
    /// </summary>
    public static class ServerHealthClassifier
    {
        /// <summary>
        /// Classify how fresh the newest collection is. Both instants are UTC (the store is naive UTC), so the
        /// subtraction is a true elapsed time regardless of Kind.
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
        /// Freshness from a read that only sees collections from <paramref name="searchedFromUtc"/> on (#3935, #3967).
        /// With no collection, a server registered before that instant is Offline, otherwise never-collected. No
        /// registration keeps the ladder's reading. The <c>attempted</c> overload tells all-failing servers apart (#8464).
        /// </summary>
        /// <param name="lastCollectionUtc">The newest collection the read found, or null when it found none.</param>
        /// <param name="registeredAtUtc">When the server was registered for collection, or null when unknown.</param>
        /// <param name="searchedFromUtc">The earliest instant the read could have found a collection at.</param>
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
        /// The freshness ladder with the connect answer folded in (#7590): a failed connect
        /// (<paramref name="connectDownSinceUtc"/>) is <see cref="ServerFreshness.Offline"/> at once, else the age rule.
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
        /// The registration rule with failed rows folded in (#8464): <paramref name="attempted"/> with no successful
        /// collection is <see cref="ServerFreshness.Offline"/> at once.
        /// </summary>
        /// <param name="attempted">Whether the log holds any collector row for the server, a failed one included.
        /// Cycle and analysis-pass rows do not count.</param>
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
        /// The failed-connect flag, or null once a newer collection proves a later connect (#7590), since the clearing
        /// write can be lost. Every reader passes <c>connect_down_since</c> through here.
        /// </summary>
        public static DateTime? EffectiveConnectDownSince(DateTime? lastCollectionUtc, DateTime? connectDownSinceUtc) =>
            connectDownSinceUtc.HasValue && lastCollectionUtc.HasValue && lastCollectionUtc.Value > connectDownSinceUtc.Value
                ? null
                : connectDownSinceUtc;

        /// <summary>
        /// The reason a failed connect puts on a card in place of "collection stale" (#7590): "Server unreachable since"
        /// a UTC time, then the last connect error when one is stored.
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
        /// What Collection Health says while a server's connect has failed (#7590): since when, the last error
        /// (<see cref="UnreachableReason"/>) and when the service retries. A retry time already past reads
        /// <c>due now</c>. No stored time says nothing about the retry.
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
        /// The <c>server_connection</c> block <c>get_collection_health</c> carries while a server is unreachable (#7590),
        /// one shape for both SKUs. <paramref name="nextAttemptUtc"/> is null where no retry time exists (Lite stores
        /// none). The collector rows beside it are the last runs before the connection failed.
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
        /// CPU band: &gt;= 95% Critical, &gt;= 80% Warning, no bandable percentage Unknown, never Healthy (#3271).
        /// The percentage must be of a capacity that does not move (#3267). PI's <c>os.cpuUtilization.total.avg</c> is
        /// of currently allocated capacity, so serverless reads 100 early: that arm bands on
        /// <c>os.general.acuUtilization.avg</c> (#3281). <see cref="FleetCpuProvenance.CpuBandInputPercent"/> picks it.
        /// </summary>
        /// <param name="cpuPercentForAlert">Total non-idle CPU, from whichever collector has it.</param>
        /// <param name="capacityUtilizationPercent">Percent of the capacity ceiling in use, or null.</param>
        /// <param name="cpuSource">Which collector produced the reading. Required, so a serverless percent-of-allocated
        /// is never banded as saturation.</param>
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

        /// <summary>Memory band: Critical on any resource-semaphore pressure, else Healthy, no source Unknown (#3272).
        /// The Unknown arm matters: a PostgreSQL target's zero counters would otherwise return Healthy for a metric
        /// nothing measured, the failure <see cref="CpuSeverity"/> and <see cref="ThreadsSeverity"/> avoid with a
        /// nullable input.</summary>
        public static HealthSeverity MemorySeverity(bool? hasMemoryPressure)
        {
            if (!hasMemoryPressure.HasValue)
            {
                return HealthSeverity.Unknown;
            }

            return hasMemoryPressure.Value ? HealthSeverity.Critical : HealthSeverity.Healthy;
        }

        /// <summary>
        /// Blocking waits per hour, or <c>null</c> below <see cref="ServerHealthThresholds.BlockingRateMinimumWindow"/>
        /// (#3539).
        /// </summary>
        public static double? BlockingRatePerHour(long blockingCount, TimeSpan window) =>
            RatePerHour(blockingCount, window, ServerHealthThresholds.BlockingRateMinimumWindow);

        /// <summary>
        /// Blocking band (#3539): the longest single block, then blocking events per HOUR
        /// (<see cref="ServerHealthThresholds.BlockingCriticalPerHour"/> /
        /// <see cref="ServerHealthThresholds.BlockingWarnPerHour"/>), then the wait arm's Warning. No source is Unknown
        /// (#3272). The wait arms are not rate-normalised. An unrateable window (#3368) reads Warning for a non-zero
        /// count and Unknown for zero. The tiers suit <c>blocked_process_reports</c>: DMV snapshot counts are coarser.
        /// </summary>
        /// <param name="blockingCountOrNullWhenUnmeasured">Blocking events in the window, or null with no blocking
        /// source (a max wait means nothing without a population, see <see cref="MemorySeverity"/>).</param>
        /// <param name="maxBlockedSeconds">The longest single block in the window.</param>
        /// <param name="peakSnapshotWaitSeconds">#7028: the largest gated snapshot total in seconds, or null (Lite).
        /// The arm runs only when this is not null and a snapshot tier is above 0.</param>
        /// <param name="window">How long the count covers. Required, so a bare count is never banded.</param>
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
        /// #7616: PostgreSQL blocking captures per hour at one capture a minute, a share of time blocked whatever the
        /// cadence (#3695). <c>null</c> below <see cref="PostgresBlockingMinimumCaptures"/> captures or with no count.
        /// </summary>
        public static double? PostgresBlockingRatePerHour(long? capturesWithBlocking, long capturesTaken) =>
            capturesWithBlocking.HasValue && capturesTaken >= PostgresBlockingMinimumCaptures
                ? (double)capturesWithBlocking.Value / capturesTaken * PostgresBlockingNominalCapturesPerHour
                : null;

        /// <summary>
        /// #7616: the PostgreSQL blocking band, from the captures that saw blocking over
        /// <paramref name="capturesTaken"/> (<see cref="PostgresBlockingRatePerHour"/>), against the store's tiers
        /// (#6927), each capped at 60. Below <see cref="PostgresBlockingMinimumCaptures"/> is Unknown. No wait arm.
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

        /// <summary>#7444: what each of the band's three arms read, so the band and the reason text come from ONE
        /// evaluation. Rate is the count arm: on an unrateable window Warning for a non-zero count and Unknown for
        /// zero (#3368), and <c>RatePerHour</c> is null.</summary>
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

        /// <summary>#7444: the blocking reason a fleet card prints, naming the arm of <see cref="BlockingSeverity"/> that
        /// fired, from the same arms (<c>BlockingArmsFor</c>). Highest severity wins, then longest block, snapshot,
        /// rate. Durations use <see cref="DailyHealthBandCalculator"/>'s format.</summary>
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

        /// <summary>The one division behind both rate bands: events per hour, or null below the band's own minimum
        /// window (a zero, negative or undeclared window included). One function so the bands agree on what "too
        /// short to rate" means. The positive-window guard keeps a zero window a null rather than an infinite rate.</summary>
        private static double? RatePerHour(long count, TimeSpan window, TimeSpan minimumWindow) =>
            window > TimeSpan.Zero && window >= minimumWindow ? count / window.TotalHours : null;

        /// <summary>
        /// Deadlocks per hour, or <c>null</c> below <see cref="ServerHealthThresholds.DeadlockRateMinimumWindow"/>
        /// (#3525).
        /// </summary>
        public static double? DeadlockRatePerHour(long deadlockCount, TimeSpan window) =>
            RatePerHour(deadlockCount, window, ServerHealthThresholds.DeadlockRateMinimumWindow);

        /// <summary>
        /// Deadlock band (#3368): deadlocks per HOUR, Critical at <see cref="DeadlockRateThresholds.CriticalPerHour"/>,
        /// Warning at <see cref="DeadlockRateThresholds.WarnPerHour"/>. No source is Unknown (#3272). An unrateable
        /// window reads Warning above zero and Unknown at zero, never Critical.
        /// </summary>
        /// <param name="deadlockCount">Deadlocks in the window, or null with no source (#3525). The PostgreSQL card
        /// differences <c>pg_stat_database.deadlocks</c> (#3539), so it is null below two samples.</param>
        /// <param name="window">How long that count covers. Required, so a bare count is never banded.</param>
        /// <param name="thresholds">The store's tiers. Required, so surfaces match <c>get_alert_settings</c>.</param>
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
        /// Threads band: a task waiting for a worker (work-queue starvation) Critical, >= 20 runnable tasks waiting
        /// for a CPU Warning, no scheduler snapshot Unknown. The worker count is not an input (#8778): the pool keeps
        /// idle workers and system-task workers fall outside <c>max_workers_count</c>.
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
        /// The share of a server's banded collectors that are FAILING, in percent, or <c>null</c> when no denominator
        /// was declared (<paramref name="collectorCount"/> at or below zero). Public because card reasons name it
        /// (#3539 A8d).
        /// </summary>
        public static double? FailingCollectorSharePercent(int failedCollectorCount, int collectorCount) =>
            collectorCount > 0 ? failedCollectorCount * 100.0 / collectorCount : null;

        /// <summary>
        /// Collectors band (#3539): Unknown with no collector banded, Healthy with none FAILING, otherwise Warning, and
        /// Critical when the FAILING share exceeds <see cref="CollectorHealthClassifier.WarningFailureRatePercent"/>.
        /// With no denominator a non-zero count reads Warning. <see cref="MeasuredMetricCounts"/> ignores Unknown.
        /// </summary>
        /// <param name="failedCollectorCount">Collectors whose seven-day band is FAILING.</param>
        /// <param name="collectorCount">Collectors banded at all in the same window. Required, so presence is never
        /// banded flat.</param>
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
        /// The card's worst metric band. Unknown and Healthy never escalate. No metric measured folds to
        /// <see cref="HealthSeverity.Unknown"/> (#3539), a partial card folds on what was read (#3528).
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

        /// <summary>#7561: the Needs attention reason clause for the identity tile, said the same on the web, the Viewer,
        /// the MCP tool and the email. Only a column with no values left is at its limit (#8928), and each count is its
        /// own, so one exhausted column and four near ones read "1 column at its limit, 4 near it".
        /// <paramref name="columnsAtBar"/> counts columns at either bar, <paramref name="criticalColumns"/> those at the
        /// critical bar and <paramref name="exhaustedColumns"/> those with no values left (a subset of the critical).</summary>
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
        /// How many of the six card metrics are not <see cref="HealthSeverity.Unknown"/>, so a consumer can say
        /// "Healthy, 1 of 6 measured" (#3528).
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
        /// Collapses a server's health to one fleet band: offline is Offline, never-collected and nothing-measured
        /// (#3539) are Warning, else the worst metric band, with stale also Warning. No fifth band: it is wire-visible on
        /// <c>/api/fleet</c> and <c>get_fleet_overview</c>.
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
        /// The worst-first ordering score. Band rank dominates in steps of 1000 (Offline &gt; Critical &gt; Warning &gt;
        /// Healthy). Within a band, servers rank by Critical (x100) then Warning (x10) metric count, with the blocking +
        /// deadlock counts (capped at 99) as the tiebreak, all bounded under 1000 so they never reorder bands.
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
    /// The one source of truth for collector-health row banding across every surface (#1573). Staleness thresholds
    /// scale with each collector's cadence, floored at 4h STALE / 24h FAILING.
    /// </summary>
    public static class CollectorHealthClassifier
    {
        /* The band strings every surface's brush / display mapping already switches on — unchanged values. */
        public const string NeverRun = "NEVER_RUN";
        public const string NoPermissions = "NO_PERMISSIONS";

        /// <summary>
        /// Every attempt was refused because a required PostgreSQL extension is missing (#3240,
        /// <c>ICollectorSchemaInfo.RequiredPgExtensions</c>). Separate from <see cref="NoPermissions"/> because a grant
        /// fixes nothing.
        /// </summary>
        public const string ExtensionMissing = "EXTENSION_MISSING";
        public const string Stopped = "STOPPED";
        public const string Failing = "FAILING";
        public const string Stale = "STALE";
        public const string Warning = "WARNING";
        public const string Healthy = "HEALTHY";

        /// <summary>
        /// Bands in which the collector read NOTHING all window, so totals cover none of it. NEVER_RUN is in although a
        /// run-log <c>GROUP BY</c> cannot produce it today. FAILING, STALE and WARNING read on some cycles.
        /// </summary>
        public static readonly IReadOnlySet<string> NothingReadBands =
            new HashSet<string>(StringComparer.Ordinal) { NeverRun, NoPermissions, ExtensionMissing, Stopped };

        /// <summary>
        /// True when <paramref name="band"/> is one of <see cref="NothingReadBands"/>. A null or unknown band answers
        /// FALSE, so a caller with no band decides that case itself.
        /// </summary>
        public static bool ReadNothing(string? band) =>
            band is not null && NothingReadBands.Contains(band);

        /// <summary>A collector with runs whose error rate exceeds this percent bands WARNING (when not STALE/FAILING).</summary>
        public const double WarningFailureRatePercent = 20.0;

        /// <summary>
        /// #5646. The most runs the failure rate waits for before it bands WARNING, so two errors in a new target's
        /// first eight runs do not read WARNING until the tenth. It is the ceiling of the floor: a collector that runs
        /// less often than a window can hold has a lower one (<see cref="FailureRateRunFloor"/>).
        /// </summary>
        public const int MinimumRunsForFailureRate = 10;

        /// <summary>
        /// #5646. The trailing window every collection-health read counts runs over (7 days, in minutes), shared by
        /// Lite, the service and the Viewer. <see cref="FailureRateRunFloor"/> divides it by a collector's frequency.
        /// </summary>
        public const int HealthWindowMinutes = 7 * 24 * 60;

        /// <summary>
        /// #5646: runs the window needs before the failure rate alone bands WARNING:
        /// <see cref="MinimumRunsForFailureRate"/>, or fewer when <see cref="HealthWindowMinutes"/> cannot hold that
        /// many at <paramref name="frequencyMinutes"/>. Zero or less keeps the full floor.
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
        /// #5646. How many of a collector's newest runs in a row must have succeeded before the failure rate alone
        /// stops banding WARNING. A collector alternating between failing and succeeding never has this many.
        /// </summary>
        public const int RecoveryTrailingSuccessRuns = 3;

        /// <summary>
        /// ABANDONED rate over this percent bands WARNING (#2804): an abandoned cycle (#2673 budget) is data loss that
        /// shows in neither the last success nor the error rate. Not a new band, which four display mappings would
        /// have to learn.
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
        /// On-load collectors run per connect or tab open. They are not staleness-exempt (#4000). The set equals the
        /// <c>FrequencyMinutes == 0</c> entries of <c>CollectorScheduleDefaults</c>, kept explicit so this class does not
        /// depend on the catalog. <see cref="ProducedThenStopped"/> excludes them.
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
        /// Collectors whose SOURCE advances once per Query Store interval, not per cycle (#4473), so
        /// <see cref="ProducedThenStopped"/> gives them a longer leash. <c>plan_correction</c> and
        /// <c>query_store_health</c> do not advance per interval.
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
        /// The longest a Query Store interval can take to close (#4473): 1440 minutes is the largest
        /// <c>INTERVAL_LENGTH_MINUTES</c>, plus 15 minutes of slack for the collector's own cadence.
        /// </summary>
        public static readonly TimeSpan QueryStoreLongestIntervalSlack = TimeSpan.FromMinutes(1440 + 15);

        /// <summary>
        /// Collectors whose rows exist only while the target is busy (#4620, #6453), held to
        /// <see cref="ActivitySourcedQuietBar"/> as well as the streak. <c>memory_grant_stats</c> is not one: its DMV has
        /// rows regardless. An omission fails toward the louder answer. Pinned by both suites against the catalog.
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
        /// (<see cref="ActivitySourcedCollectorNames"/>, #4620). False for every other collector and for a null name.
        /// </summary>
        public static bool IsActivitySourcedCollector(string? collectorName) =>
            collectorName is not null && ActivitySourcedCollectorNames.Contains(collectorName);

        /// <summary>
        /// The names in <see cref="ActivitySourcedCollectorNames"/>, exposed read-only so both suites can pin
        /// the set against the catalog's real collector names.
        /// </summary>
        public static IReadOnlyCollection<string> ActivitySourcedCollectorNamesForPinning => ActivitySourcedCollectorNames;

        /// <summary>
        /// How long an activity-sourced collector may store no row before <see cref="ProducedThenStopped"/> flags its
        /// streak (#4620): 72 hours clears an idle weekend. Only silent stops wait this long. Strictly greater, and
        /// measured as observed time (#7242, <see cref="ObservedQuietGaps.GapCapMinutes"/> per gap), with the
        /// wall-clock gap required too.
        /// </summary>
        public static readonly TimeSpan ActivitySourcedQuietBar = TimeSpan.FromHours(72);

        /// <summary>
        /// Collectors that enumerate the target's USER DATABASES, so a zero-item enumeration is qualified by whether
        /// any exist (#1852). Pinned by both suites against the catalog.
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
        /// True when this collector enumerates the target's user databases, so a persistently empty enumeration can be
        /// qualified (#1852). False for every other collector, which keeps an unmapped collector's note unqualified.
        /// </summary>
        public static bool ExpectsUserDatabases(string? collectorName) =>
            collectorName is not null && UserDatabaseEnumeratorNames.Contains(collectorName);

        /// <summary>
        /// Collectors for which zero rows all window is the normal resting state (#3754): event-driven sources, where
        /// <see cref="FormatOutputFinding"/>'s reassuring event sentence is true. A name list is safe here because an
        /// omission fails loud (unlike #3160). Polled activity reads (<see cref="ActivitySourcedCollectorNames"/>) stay
        /// out. Pinned by both suites against the catalog.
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
        /// True when this collector stores a row only when an event occurred or a condition held, so a zero-row window
        /// is its documented resting state (<see cref="EventCollectorNames"/>, #3754). False for every other collector
        /// and for a null name.
        /// </summary>
        public static bool IsEventCollector(string? collectorName) =>
            collectorName is not null && EventCollectorNames.Contains(collectorName);

        /// <summary>
        /// Collectors whose source is empty unless something is enabled or running (#5644), so
        /// <see cref="FormatOutputFinding"/> must not flag a persistent zero. Add only sources empty by default, so an
        /// omission fails loud. Pinned by both suites. AG state collectors use
        /// <see cref="EmptyWithoutFeatureCollectorNames"/>.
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
        /// #12396: collectors with no rows without the feature (availability groups). Separate so
        /// <see cref="CanProduceThenStop"/> still judges them. Without VIEW ANY DEFINITION the AG views hide rows, so
        /// the sentence names that grant.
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
        /// #9086: a HEALTHY row whose only remark is a normal zero (<see cref="IsZeroAnswerNormal"/>).
        /// <c>get_collection_health</c> keeps it in <c>partial_detail</c> shape and counts it apart from collectors
        /// that need a look.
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
        /// The names in <see cref="EventCollectorNames"/>, exposed read-only so both suites can pin the set against the
        /// catalog's real collector names and the four the <c>get_collection_health</c> description names as examples.
        /// </summary>
        public static IReadOnlyCollection<string> EventCollectorNamesForPinning => EventCollectorNames;

        /// <summary>
        /// The leading text of <c>EnumeratedCollectorDriver.EmptyEnumerationMessage</c>, duplicated because Common does
        /// not depend on Collectors. Both suites pin the two against each other.
        /// </summary>
        public const string EmptyEnumerationMarker = "enumeration yielded 0 items";

        /// <summary>
        /// What the qualifier adds inside "(all N runs)" when a persistently empty enumeration is surprising (#1852).
        /// A statement about the TARGET, not a verdict: the row stays HEALTHY.
        /// </summary>
        public const string HasUserDatabasesQualifier = "target has user databases";

        /// <summary>
        /// The words every did-not-look note carries (#12153): a collector that never asked its source this cycle (an
        /// RDS collector on a non-RDS host). The writer builds the note from this text so it and
        /// <see cref="IsDidNotLookNote"/> cannot drift.
        /// </summary>
        public const string DidNotLookNoteWords = "this cycle did not look";

        /// <summary>
        /// True when a collector's note carries the did-not-look words (#12153). A resting collector writes a note on
        /// most runs, so only these words mark a health row that must keep its note. They match anywhere in the note
        /// because a later step can merge a second note after them.
        /// </summary>
        public static bool IsDidNotLookNote(string? note) =>
            note is not null && note.Contains(DidNotLookNoteWords, StringComparison.Ordinal);

        /// <summary>
        /// Whether a collector's newest DENIAL postdates its newest SUCCESS, so <c>last_error</c> is its current state
        /// (#3010). <c>last_error</c> is one retained, undated slot. Not an input to <see cref="Classify"/>.
        /// </summary>
        /// <param name="permissionDeniedCount">PERMISSIONS runs in the window (<c>permission_denied_count</c>).</param>
        /// <param name="errorCount">
        /// ERROR runs in the window. Any makes this false.
        /// </param>
        /// <param name="lastSuccessTimeUtc">
        /// Newest SUCCESS/SKIPPED (<c>last_success_time</c>), or null when none, so any denial is newest.
        /// </param>
        /// <param name="lastDeniedTimeUtc">
        /// Newest PERMISSIONS (<c>last_denied_time</c>). Null returns false.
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
        /// A collector that stored rows and now reports a named skip every cycle has regressed (#3819).
        /// <see cref="ExtensionMissing"/> and <see cref="NoPermissions"/> require <c>successCount == 0</c>, so they never
        /// catch it. It takes instants, not a status word, because the skip vocabulary lives in the collector assembly
        /// (see <see cref="OnLoadCollectorNames"/>). Bounded by the reads' seven-day window.
        /// </summary>
        /// <param name="lastRunTimeUtc">The newest run of ANY status (<c>last_run_time</c>). Null means no row in the
        /// window.</param>
        /// <param name="lastNonSkipTimeUtc">
        /// The newest run that was not a named skip (<c>last_non_skip_time</c>). Null means every run was a skip.
        /// </param>
        /// <param name="lastProductiveTimeUtc">The newest run that stored rows (<c>last_productive_time</c>). Null
        /// means nothing to have regressed from.</param>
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
        /// Consecutive zero-row SUCCESS runs that make a productive collector's silence a regression (#3885).
        /// Three is the smallest one idle minute plus a retry cannot reach.
        /// Activity-sourced collectors also need <see cref="ActivitySourcedQuietBar"/> (#4620).
        /// </summary>
        public const long ProductiveZeroRunStreak = 3;

        /// <summary>
        /// A collector that stored rows and now records SUCCESS with zero rows run after run has regressed (#3885).
        /// <see cref="RegressedFromProductive"/> cannot see it (it needs a skip status), and the two are disjoint.
        /// It takes <see cref="ProductiveZeroRunStreak"/> zero-row runs after a productive one in the seven-day window.
        /// Activity-sourced collectors are also held to <see cref="ActivitySourcedQuietBar"/> (#4620). Event
        /// (<see cref="IsEventCollector"/>) and on-load collectors are excluded.
        /// </summary>
        /// <param name="collectorName">
        /// The collector's name, for the two exclusions. Null is neither event nor on-load.
        /// </param>
        /// <param name="trailingZeroRowSuccessRuns">
        /// SUCCESS runs with <c>rows_collected = 0</c>, counting back from the newest
        /// (<c>trailing_zero_row_success_runs</c>). Any other outcome resets it.
        /// </param>
        /// <param name="lastProductiveTimeUtc">
        /// The newest run that stored rows (<c>last_productive_time</c>). Null means nothing to regress from.
        /// </param>
        /// <param name="frequencyMinutes">
        /// Effective interval in minutes (#7242), activity-sourced arm only. Zero or less: wall clock alone.
        /// </param>
        /// <param name="observedQuietMinutes">
        /// Observed quiet minutes of the streak (<see cref="ObservedQuietGaps.Minutes"/>), or null to use runs times
        /// the interval.
        /// </param>
        public static bool ProducedThenStopped(
            string? collectorName,
            long trailingZeroRowSuccessRuns,
            DateTime? lastProductiveTimeUtc,
            int frequencyMinutes,
            double? observedQuietMinutes = null) =>
            ProducedThenStopped(collectorName, trailingZeroRowSuccessRuns, lastProductiveTimeUtc, DateTime.UtcNow, frequencyMinutes, observedQuietMinutes);

        /// <summary>
        /// The clock-aware overload (#4473). Interval-sourced collectors (<see cref="IsIntervalSourcedCollector"/>) can
        /// gap longer than their cadence, so the flag also needs <paramref name="nowUtc"/> strictly more than
        /// <see cref="QueryStoreLongestIntervalSlack"/> past <paramref name="lastProductiveTimeUtc"/>. Activity-sourced
        /// collectors (<see cref="IsActivitySourcedCollector"/>, #4620) use <see cref="ActivitySourcedQuietBar"/>.
        /// </summary>
        /// <param name="nowUtc">
        /// The UTC instant to measure the gap against, a parameter so tests can hold the clock still.
        /// </param>
        /// <param name="frequencyMinutes">
        /// Effective interval in minutes (#7242). Zero or less: the activity-sourced arm uses the wall clock alone.
        /// </param>
        /// <param name="observedQuietMinutes">
        /// Observed quiet minutes of the streak (<see cref="ObservedQuietGaps.Minutes"/>, gaps capped at
        /// <see cref="ObservedQuietGaps.GapCapMinutes"/>), or null to use <paramref name="trailingZeroRowSuccessRuns"/>
        /// times the interval.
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
        /// Whether empty successes can mean this collector stopped producing (#12147): false for event, on-load and
        /// empty-unless-running collectors, which <see cref="ProducedThenStopped(string?, long, DateTime?, DateTime, int, double?)"/> never flags.
        /// </summary>
        public static bool CanProduceThenStop(string? collectorName) =>
            !IsEventCollector(collectorName) && !IsOnLoadCollector(collectorName) && !IsZeroNormalCollector(collectorName);

        /// <summary>
        /// Whether the #7242 activity quiet bar decides this row, so it needs the EXACT zero-row run count:
        /// <see cref="EstimateTrailingZeroRowSuccessRuns"/> would count stopped-service hours.
        /// </summary>
        public static bool NeedsObservedQuietRuns(string? collectorName, DateTime? lastProductiveTimeUtc, DateTime nowUtc) =>
            lastProductiveTimeUtc is not null
            && IsActivitySourcedCollector(collectorName)
            && nowUtc - lastProductiveTimeUtc.Value > ActivitySourcedQuietBar;

        /// <summary>
        /// The trailing zero-row-success streak ESTIMATED from two instants and the cadence (#3885), for the fleet
        /// rollup: counting the runs would cost a fleet-wide sort (#3735). It assumes the shipped cadence, so a stall
        /// reads high on purpose. Returns 0 for cadence 0, which <see cref="ProducedThenStopped"/> excludes.
        /// </summary>
        /// <param name="lastRunTimeUtc">The newest run of ANY status (<c>last_run_time</c>).</param>
        /// <param name="lastStreakBreakTimeUtc">
        /// The newest run that was NOT a zero-row success (<c>last_zero_row_streak_break_time</c>). Null means none
        /// breaks the streak, so the total is the answer.
        /// </param>
        /// <param name="totalRuns">Runs in the window, the answer when nothing breaks the streak.</param>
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
        /// The finding for a produced-then-stopped collector (#3885), or null when the row is not one. Same three facts,
        /// in order, as <see cref="FormatRegressedFromProductiveFinding"/>.
        /// </summary>
        /// <param name="rowsInPriorWindow">Rows stored over the window (<c>rows_stored</c>).</param>
        /// <param name="lastProductiveTimeUtc">When it last stored anything (<c>last_productive_time</c>).</param>
        /// <param name="trailingZeroRowSuccessRuns">How many SUCCESS runs have stored nothing since
        /// (<c>trailing_zero_row_success_runs</c>).</param>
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
        /// The band a row carries once <see cref="RegressedFromProductive"/> is known: WARNING where the ladder said HEALTHY,
        /// the ladder's own answer elsewhere (#3819). Callers pass the OR of both regression classes (#3885).
        /// Only ever louder: every other band a regressed collector reaches already says at least WARNING, and the row still reports
        /// <c>regressed_from_productive</c>. WARNING rather than a new band string, so no display mapping has to learn one.
        /// </summary>
        public static string BandWithRegression(string band, bool regressedFromProductive) =>
            regressedFromProductive && string.Equals(band, Healthy, StringComparison.Ordinal)
                ? Warning
                : band;

        /// <summary>
        /// Whether the window's successes all stored nothing and every run since the newest of them is
        /// <see cref="ExtensionMissing"/> (#9101). Without it, <see cref="Classify"/>'s extension-missing arm (no success)
        /// is unreachable and the row bands FAILING after a day. Any other run kind keeps the ordinary ladder. A
        /// Performance Insights collector (<see cref="IsPerformanceInsightsCollector"/>) past the STALE cutoff also
        /// qualifies with stored rows, since PI off is the operator's setting (#11926, #12431).
        /// </summary>
        /// <param name="totalRuns">Every run in the window.</param>
        /// <param name="successCount">Runs recorded SUCCESS.</param>
        /// <param name="extensionMissingCount">Runs recorded <c>EXTENSION_MISSING</c>.</param>
        /// <param name="lastRunTimeUtc">The newest run of any status (<c>last_run_time</c>).</param>
        /// <param name="lastNonSkipTimeUtc">The newest run that was not a named skip (<c>last_non_skip_time</c>).</param>
        /// <param name="lastProductiveTimeUtc">The newest run that stored rows (<c>last_productive_time</c>).</param>
        /// <param name="collectorName">Only a Performance Insights collector reads it (#11926, #12431).</param>
        /// <param name="hoursSinceLastSuccess">Hours since the newest success, Performance Insights only.</param>
        /// <param name="frequencyMinutes">The collector's cadence, Performance Insights only.</param>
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
        /// The success count <see cref="Classify"/> is given (#9101): zero when <see cref="EmptySuccessesBeforeExtensionMissing"/> holds,
        /// <paramref name="successCount"/> otherwise. Every surface passes it to <see cref="Classify"/> and
        /// <see cref="RecoveryCouldChangeBand"/> and keeps reporting the raw count. The collector name, hours and cadence are the
        /// #11926 rule, the error count is the #12407 rule (<see cref="SetupStateAfterErrors"/>).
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
        /// Whether a Performance Insights collector's window (<see cref="IsPerformanceInsightsCollector"/>) of successes, errors and
        /// <c>EXTENSION_MISSING</c> runs ends in the setup state (#12407): the newest run is the named skip and the newest error or
        /// success is past the STALE cutoff. A refusal, an abandoned or a yielded run, or an error inside the cutoff, keeps the ordinary ladder.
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
        /// True when the server's newest <c>server_properties</c> row says Always On (HADR) is off (#6828, #7375). No row makes no claim.
        /// A NULL flag reads as off, as both stores' property reads map it (#6838).
        /// </summary>
        public static bool IsAlwaysOnOff(bool hasPropertiesRow, bool isHadrEnabled) => hasPropertiesRow && !isHadrEnabled;

        /// <summary>
        /// True for a HEALTHY Always On collector row on a server with Always On off, reported as not collected (#6828).
        /// A FAILING one keeps its band.
        /// </summary>
        public static bool IsNotCollectedWhenAlwaysOnOff(string? collectorName, string band, bool alwaysOnOff) =>
            alwaysOnOff && IsAlwaysOnCollector(collectorName) && string.Equals(band, Healthy, StringComparison.Ordinal);

        /// <summary>
        /// One server's collector counts by band (#6828, #6932), the buckets adding up to <see cref="Total"/>:
        /// <list type="bullet">
        /// <item><see cref="Healthy"/>: HEALTHY only.</item>
        /// <item><see cref="Warning"/>: WARNING and STALE.</item>
        /// <item><see cref="Failing"/>: FAILING only, because the card's severity grades this count.</item>
        /// <item><see cref="NoPermission"/>: NO_PERMISSIONS and EXTENSION_MISSING, fixed at the monitored server.</item>
        /// <item><see cref="NotCollected"/>: NEVER_RUN, STOPPED, engine-gated (#6912) and Always On off.</item>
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
        /// The sentence a regressed collector carries (#3819), or null when the row is not one. It names a restart or
        /// upgrade because nothing changed on the monitored server. A skip stores nothing, so
        /// <paramref name="rowsInPriorWindow"/> is all pre-regression.
        /// </summary>
        /// <param name="rowsInPriorWindow">Rows stored over the window (<c>rows_stored</c>).</param>
        /// <param name="lastNonSkipTimeUtc">The newest run that was not a named skip
        /// (<c>last_non_skip_time</c>).</param>
        /// <param name="currentStatus">The status reported since (<c>current_status</c>). Null on a surface that does
        /// not read it, which answers null.</param>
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
        /// Bands one collector's trailing-window roll-up. Order is fixed: NEVER_RUN, EXTENSION_MISSING (#3240),
        /// NO_PERMISSIONS, STOPPED, FAILING, STALE, WARNING (failure or abandon rate, or the newest run's note says
        /// half or more databases failed, #4748), HEALTHY. <paramref name="latestRunNote"/> is read only where the
        /// ladder would return HEALTHY. <paramref name="abandonedCount"/> counts #2673 budget give-ups
        /// (<see cref="WarningAbandonRatePercent"/>). <paramref name="hoursSinceLastSuccess"/> is 999 for never
        /// succeeded. <paramref name="hoursSinceLastRun"/> counts any status (<see cref="Stopped"/>). On-load
        /// collectors pass a 1440 <paramref name="frequencyMinutes"/> (#4000, #3929).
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
        /// #5646. Whether the 7-day failure rate alone bands WARNING. Three rules, each only quieter than the plain rate: a minimum-runs
        /// floor (<see cref="FailureRateRunFloor"/>), a recovery rule (<see cref="RecoveryTrailingSuccessRuns"/> successes in a row), and the
        /// exception to the floor: <paramref name="trailingSuccessRuns"/> 0 (the newest run did not succeed, or no streak can exist) keeps
        /// the plain rate. Fleet roll-ups read the streak only for rows <see cref="RecoveryCouldChangeBand"/> flags (#5666).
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
        /// #5666. Whether the newest-runs streak could move this row's band: the ladder says WARNING with no streak and not with a
        /// full one. Runs <see cref="Classify"/> both ways rather than restating its rules. True may still band WARNING once the
        /// streak is known (an alternating collector).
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
        /// #5646: the sentence beside a recovered collector's HEALTHY band, or null. Only where recovery kept the band
        /// off WARNING: rate over threshold with <see cref="RecoveryTrailingSuccessRuns"/> newest runs successful.
        /// <paramref name="lastFailureTime"/> is naive UTC.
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
        /// Whether the newest run's partial-failure note (#4748) says half or more of the attempted databases failed. One lost database
        /// in ten is the ordinary flap the per-database log line already reports.
        /// </summary>
        private static bool LostHalfOrMoreOfItsDatabases(string? latestRunNote) =>
            PartialDatabaseFailureNote.TryParse(latestRunNote, out var failed, out var total)
            && total > 0
            && (long)failed * 2 >= total;

        /// <summary>
        /// Renders the note a collector's non-failing runs left behind (#1837), qualified by how much of the window
        /// carried it. Empty when there is nothing to say. Not a band: <see cref="Classify"/> reads only the newest
        /// run's partial-failure note (#4748), since an empty target must read HEALTHY.
        /// <paramref name="targetHasUserDatabases"/> (#1852) adds "on a target that HAS user databases".
        /// </summary>
        /// <param name="lastNote">
        /// The NEWEST run's note (<c>last_note</c>, #1855); null/blank = nothing to render.
        /// </param>
        /// <param name="noteCount">Runs in the window that carried a note (<c>note_count</c>).</param>
        /// <param name="totalRuns">Runs in the window (<c>total_runs</c>).</param>
        /// <param name="collectorName">
        /// Used only to decide whether an empty enumeration is worth qualifying (<see cref="ExpectsUserDatabases"/>).
        /// </param>
        /// <param name="targetHasUserDatabases">
        /// Whether user databases were observed inside the window (<c>has_user_databases</c>). False is silent, and the
        /// fleet rollup passes nothing.
        /// </param>
        /// <param name="readSource">
        /// #6254: where the newest run read its rows from (<c>replica 12, primary 2</c>). Null or blank adds nothing.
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
        /// (<c>shred_gated=1 events_read=0</c>) read as words, as the web page words them. <see cref="FormatCollectionNote"/> keeps the
        /// raw counts, because the MCP <c>note_summary</c> and the health bands are built on that text.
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
        /// read source returns the message unchanged, blank for none.
        /// </summary>
        public static string FormatRunMessage(string? message, string? readSource) =>
            AppendReadSource(message ?? string.Empty, readSource);

        /// <summary>
        /// #7416: the store keeps ONE text column per log row (<c>error_message</c>), and collectors write their run notes into it on
        /// SUCCESS rows. A SUCCESS row has no error, only a note, so the Error column of a log grid must not show it.
        /// #7690: the same holds for an ANALYZED row, the scheduled analysis pass that finished. ABANDONED, ERROR and the rest keep
        /// their text under Error.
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
        /// Whether a run note ends in <c>label=value</c> counts (<c>CollectorMeasurementNote.Compose</c>) after the
        /// last <c>"; "</c>. Restates that grammar (Common cannot reference Collectors), and a test keeps them equal.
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
        /// What <c>get_collection_health</c>'s output figures cover (#3017): the same seven-day aggregate as
        /// <c>total_runs</c>, not <c>get_collector_cost</c>'s <c>total_rows</c> (#3027, Darling only). A zero in
        /// <c>rows_stored</c> cannot tell a quiet source from a capture that fails.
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
        /// The closing sentence every ZERO-OUTPUT reading ends on. One copy, so it is not reworded in one branch only
        /// (<see cref="OutputWindowNote"/> is a constant for the same reason).
        /// </summary>
        private const string ZeroOutputCaveat =
            "What this cannot tell you is whether the source really was empty: it counts rows stored, never "
            + "what the monitored engine counted.";

        /// <summary>
        /// The sentence for a collector that spent time and stored nothing (#3017, #3160). A sentence, not a band: a
        /// zero can be correct (#1852). <see cref="Classify"/> never calls it, so a band cannot widen. Empty when
        /// <paramref name="rowsStored"/> is positive.
        ///
        /// <para>Runs with a note defer to the note (#2511: <c>query_store</c> can store zero rows with a note on every
        /// run, so a count, not a name list). Any <paramref name="faultedRuns"/> withholds the "read and found nothing"
        /// reading (#3754). PERMISSIONS (#3010), EXTENSION_MISSING (#3240), ABANDONED and YIELDED are not counted.</para>
        /// </summary>
        /// <param name="faultedRuns">
        /// <c>error_count + session_missing_count</c> for the same row: runs that recorded a fault rather than a result.
        /// </param>
        /// <param name="isEventCollector">
        /// <see cref="IsEventCollector"/> for the row's collector. Without it the resting-state sentence says the
        /// source returned nothing on every run.
        /// </param>
        /// <param name="rowsStored">Rows the window's runs stored (<c>rows_stored</c>). Positive = silent.</param>
        /// <param name="totalRuns">Runs in the window (<c>total_runs</c>), the spend this qualifies.</param>
        /// <param name="deniedSinceLastSuccess">
        /// <see cref="DeniedSinceLastSuccess"/> for the same row.
        /// </param>
        /// <param name="noteCount">
        /// <c>note_count</c> for the same row: how many runs recorded a note about what the run itself found (#3160).
        /// </param>
        /// <param name="newestRunDidNotLook">
        /// <see cref="IsDidNotLookNote"/> of the newest run's note (#12153): the finding must not claim it read.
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
    /// #7242: the gaps between runs of one zero-row streak, without needing the collector's interval. Quiet time sums
    /// each gap, capped at <see cref="GapCapMinutes"/> so service downtime counts only the cap. A store sums gaps of
    /// <see cref="GapFloorMinutes"/> or less and lists longer ones.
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
    /// Sweep-pressure verdict for get_collection_health (#2296): does one collection body fit inside its fastest
    /// cadence? Built from amortized average durations, not delivered gaps, which queueing inflates.
    ///
    /// <para><see cref="SweepPressure.PeakCycleMs"/> (#2446) adds single-run costs without amortizing, for the cycle
    /// where every cadence coincides. Each collector is charged <see cref="PeakRunMs"/> (#2460) at p95, not a mean or
    /// max. It is a separate field from the verdict, which means sustained demand.</para>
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
        /// AT_RISK at 75% of budget: the amortized average leaves no headroom, so slow collectors on a busy hour push the body over
        /// its cadence intermittently (#2296).
        /// </summary>
        public const double AtRiskBusyPercent = 75.0;

        /// <summary>SATURATED at 100%: the body mathematically cannot fit its cadence, so every cycle skips.</summary>
        public const double SaturatedBusyPercent = 100.0;

        /// <summary>
        /// The sweep budget one body has to finish in: the minute the fastest shipped cadence holds, shared by the amortized verdict and
        /// the peak cycle.
        /// </summary>
        public const double SweepBudgetMs = 60_000.0;

        /// <summary>
        /// BODY_OVERRUN at 100% of the budget, with no warning band beneath it: the peak cycle is already the worst scheduled case.
        /// </summary>
        public const double BodyOverrunPercent = 100.0;

        /// <summary>
        /// #2460: how far a collector's tail run has to stand above its mean before the peak-cycle note says so. A ratio rather than a
        /// millisecond gap, so it means the same thing for a 30 ms collector and a 30-second one.
        /// </summary>
        public const double BimodalTailRatio = 2.0;

        /// <summary>
        /// The single-run cost charged per scheduled body: p95 floored at the mean, since p95 can sit below the mean and
        /// hide a BODY_OVERRUN (#2446, #2460). Public because both SKUs render a per-run budget percent from it.
        /// </summary>
        public static double PeakRunMs(double avgDurationMs, double p95DurationMs) =>
            Math.Max(avgDurationMs, p95DurationMs);

        /// <summary>
        /// Both answers in one pass. Amortized demand is each collector's MEAN duration over its cadence, as a percent
        /// of the one-minute budget. The peak cycle (#2446, #2460) adds <see cref="PeakRunMs"/> without dividing.
        /// Non-recurring collectors (frequency &lt;= 0) count toward neither.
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
        /// The sentence a BODY_OVERRUN needs, composed here rather than at each SKU's tool because it interpolates the numbers and two
        /// copies would drift. Empty string when the peak cycle fits.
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
    /// One server's sweep-pressure answer as one value, so the verdict, its numbers and the #2446 peak travel together.
    /// </summary>
    /// <param name="BusyMsPerMinute">Amortized milliseconds of collector work per minute of wall time.</param>
    /// <param name="BusyPercent"><paramref name="BusyMsPerMinute"/> against <see cref="SweepPressureClassifier.SweepBudgetMs"/>.</param>
    /// <param name="Verdict">OK / AT_RISK / SATURATED, the SUSTAINED answer only.</param>
    /// <param name="PeakCycleMs">Body cost on the cycle where every cadence coincides.</param>
    /// <param name="PeakCyclePercent"><paramref name="PeakCycleMs"/> against the same budget.</param>
    /// <param name="PeakCycleRisk">FITS / BODY_OVERRUN, the SINGLE-SWEEP answer. Never a verdict value.</param>
    /// <param name="PeakCollectorName">The largest contributor to that cycle, or null when nothing is scheduled.</param>
    /// <param name="PeakCollectorPeakRunMs">
    /// That collector's HEAVY single-run cost, <see cref="SweepPressureClassifier.PeakRunMs"/> (#2460).
    /// </param>
    /// <param name="PeakCollectorAvgDurationMs">
    /// That collector's MEAN single-run cost, which the amortized line uses. A gap from the tail means bimodal.
    /// </param>
    /// <param name="PeakCollectorFrequencyMinutes">That collector's cadence, which makes its amortized share small.</param>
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
