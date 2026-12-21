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
        /// No collection has EVER landed for this server. Distinct from <see cref="Offline"/> (data stopped), and
        /// rendered as amber "Awaiting first collection", never the red overlay. A read that cannot see all of
        /// history tells the two apart through <see cref="ServerHealthClassifier"/>'s registration overload of
        /// <c>ClassifyFreshness</c> (#3967).
        /// </summary>
        NeverCollected,
    }

    /// <summary>
    /// One server's COLLECTION status as a value. The Overview card, sidebar dot, fleet roll-up and
    /// <c>list_servers</c> all render this one ladder (#2473). It lives in Common because the headless service
    /// cannot reference WPF.
    /// Not named "card status": Lite's <c>ServerCardStatus</c> comes from a live connection check, this from the
    /// age of the newest collection (#2457). <see cref="Models.ServerConnectionStatus"/> is the connection answer.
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
    /// The three status flags a freshness band explodes into. Surfaces bind them individually, so they are derived
    /// in one place and returned together: a surface cannot silently drop one (#2473).
    /// </summary>
    /// <param name="IsOnline">Reachability: true = fresh or stale, false = offline, null = not reached yet.</param>
    /// <param name="CollectionStale">The amber warning flag: the newest collection lagged past
    /// <see cref="ServerHealthThresholds.StaleThreshold"/> but the server is not dark. It means
    /// <see cref="ServerFreshness.Stale"/> and nothing else. Lite's same-shape flag comes from failing collectors
    /// (#3098), so failure is reported by <c>failed_collector_count</c> and
    /// <see cref="ServerHealthClassifier.CollectorSeverity"/> instead.</param>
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
        /// The ONE default for "collection has stopped", shared by the display's Offline band and the alert engine's
        /// Collection Stopped window (#2794). A long <c>query_store</c> cycle holds the whole sweep body, so a healthy
        /// server can go quiet for a stretch, while genuine dark events run hours.
        /// <c>AlertsConfig.CollectionStaleMinutes</c> can widen only the alert window, so the display band is never
        /// looser than the alert.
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
        /// The shortest window a blocking rate is computed over, the same hour the deadlock band uses
        /// (<see cref="DeadlockRateMinimumWindow"/>).
        /// Its own literal, NOT an alias: static readonly fields initialise in textual order and this one is declared
        /// above the deadlock constant, so an alias would read <see cref="TimeSpan.Zero"/> and make every window rateable.
        /// </summary>
        public static readonly TimeSpan BlockingRateMinimumWindow = TimeSpan.FromHours(1);

        /// <summary>
        /// WARNING tier of the blocking COUNT arm, per hour. Unit: Darling reads blocked WAITS per hour (#7028), Lite
        /// reads blocked-process REPORTS per hour. The stored value was measured in reports.
        /// Set at the top of the measured quiet mode, so routine hours band Healthy and only rare server-hours fire
        /// (#3539 A3).
        /// </summary>
        public const double BlockingWarnPerHour = 5.0;

        /// <summary>
        /// CRITICAL tier of the blocking COUNT arm. Unit: blocked WAITS per hour in Darling (#7028), blocked-process
        /// REPORTS per hour in Lite.
        /// Placed in the measured trough (the #3368 method): 4x the warning tier and above the quiet mode. A flat
        /// count of 5 would flip Critical on the window length alone (#3539 A3).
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
        /// The shortest window a deadlock rate is computed over. <see cref="ServerHealthClassifier.DeadlockSeverity"/>
        /// declines to band on a shorter one, so a single sample is never multiplied into a rate.
        /// Every surface windows in whole hours with a floor of one (<c>McpHelpers.ValidateHoursBack</c>,
        /// <c>/api/fleet</c>, the viewer's fixed hour), so no window the product produces is excluded.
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
    /// The settable tiers of the blocking band (#6927): blocking waits per hour and the longest single block in
    /// seconds, each with a Warning and a Critical bar. Same shape as <see cref="DeadlockRateThresholds"/>: the
    /// accessors clamp on read, and a <c>default</c> struct (every field zero) clamps to the floors.
    /// Defaults are the <see cref="ServerHealthThresholds"/> constants, and Lite has no store so it keeps them. The
    /// critical bar is not floored at the warning bar, so a hand-edited pair reads as written. Writers refuse a pair
    /// with critical below warn.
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
    /// The two settable tiers of the deadlock RATE band (#3368), deadlocks per hour normalised over the count's window.
    /// The store holds the raw value and the accessors clamp to
    /// <see cref="ServerHealthThresholds.DeadlockRatePerHourFloor"/> ..
    /// <see cref="ServerHealthThresholds.DeadlockRatePerHourCeiling"/> on read, so a hand-edited row cannot drive a
    /// nonsense threshold and a <c>default</c> struct clamps to the floor. The critical tier is not floored at the
    /// warning tier: set below it, every fire is Critical.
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
        /// How long the window <see cref="BlockingCount"/> was counted over (#3539 A3), the denominator of the
        /// blocking rate. <see cref="TimeSpan.Zero"/> means no window was declared and
        /// <see cref="ServerHealthClassifier.BlockingSeverity"/> refuses to compute a rate. Its own property so a
        /// surface that windows the two counts differently cannot band one over the other's span.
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
        /// How long the window <see cref="DeadlockCount"/> was counted over (#3368), the denominator of the deadlock
        /// rate. <see cref="TimeSpan.Zero"/> means no window was declared, and
        /// <see cref="ServerHealthClassifier.DeadlockSeverity"/> refuses to compute a rate instead of reading it as
        /// "none per hour" and painting a green dot on a server that deadlocked.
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
    /// Whether a card's SQL-Server-DMV-sourced readings are measurements at all for this target's engine (#3272), so
    /// the fleet card and the viewer's Overview card agree on whether a zero means anything.
    /// The memory-pressure reading comes from SQL Server captures (<c>v_memory_grant_stats</c>) a PostgreSQL target
    /// has no row in, so the read hands the card a zero indistinguishable from a calm server. Deadlocks carry their
    /// own measured test (#3539). Blocking is not in this set (#7616): PostgreSQL <c>pg_blocking</c> is per-minute
    /// SAMPLES of <c>pg_stat_activity</c>, a different unit from blocked-process reports, so
    /// <see cref="ServerHealthClassifier.PostgresBlockingSeverity"/> bands the count of captures that saw blocking per
    /// hour, and a target with no capture in the window is Unknown, never 0 (#7654).
    /// It names the ENGINE, not the collector state: a permission-denied collector also reads zero and stays Healthy
    /// here, because #3017 routes it to <c>failed_collector_count</c> and
    /// <see cref="ServerHealthClassifier.CollectorSeverity"/>.
    /// </summary>
    public static class ServerMetricSources
    {
        /// <summary>
        /// The reading as measured, or <c>null</c> when this target's engine has no source behind it. Generic because
        /// the metrics are a <c>bool</c> and an <c>int</c> and the decision is one function.
        /// </summary>
        /// <param name="reading">What the SQL Server metric read produced (a zero, for a target with no rows).</param>
        /// <param name="isPostgres">Whether the store SAYS this target is PostgreSQL. An absent engine token is false
        /// (<c>MonitoredEngineKind.IsPostgres</c>), so a row no connect has stamped keeps the SQL Server reading.</param>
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
        /// Classify freshness from a newest-collection read that could only see collections from
        /// <paramref name="searchedFromUtc"/> on (#3935, #3967). The plain ladder reads that read's null as
        /// <see cref="ServerFreshness.NeverCollected"/>, which called a server dark for longer than the read could see
        /// "Awaiting first collection".
        /// With no collection the registration decides: registered before <paramref name="searchedFromUtc"/> is
        /// Offline, at or after it the never-collected reading stands. No registration keeps the ladder's reading, so
        /// absence of evidence never becomes a red Offline. The overload that takes <c>attempted</c> tells a server
        /// whose collectors all fail (#8464) from one not yet tried.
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
        /// The freshness ladder with the service's own connection answer folded in (#7590). A server whose connect has
        /// failed (<paramref name="connectDownSinceUtc"/>, the first failure of the current outage, stored on the
        /// registry) is <see cref="ServerFreshness.Offline"/> at once, since no collector can run. A server with no
        /// failed connect keeps the age rule (#2794).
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
        /// The registration rule with the log's failed rows folded in (#8464). With <paramref name="attempted"/> true
        /// and no successful collection the server is <see cref="ServerFreshness.Offline"/> at once, whatever its
        /// registration's age: a login that lacks VIEW SERVER STATE writes a PERMISSIONS row per collector per cycle.
        /// With no row at all the rule above stands. A newest collection bands as the ladder bands it.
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
        /// The stored failed-connect flag, or null once a collection newer than it proves a later connect worked
        /// (#7590). The clearing write can be lost, and a collecting server must not read Offline for the rest of the
        /// session. Every reader passes the registry's <c>connect_down_since</c> through here with its newest
        /// collection, or is sent the resolved value (the web reads the fleet card).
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
        /// CPU band: &gt;= 95% Critical, &gt;= 80% Warning, nothing bandable Unknown. One ladder over whichever
        /// percentage is a fraction of a capacity that does not move (#3267).
        /// SQL Server's arm is <c>100 - SystemIdle</c> from the <c>SCHEDULER_MONITOR</c> ring buffer, percent of a fixed
        /// host. The Performance Insights arm bands on <c>os.general.acuUtilization.avg</c> instead (#3281): PI's
        /// <c>os.cpuUtilization.total.avg</c> is percent of the capacity currently allocated, which serverless instances
        /// re-size continuously, so one busy core reads 100.0 at a fraction of the ceiling. The raw reading stays
        /// collected and shown.
        /// With no capacity reading the band is Unknown, never Healthy (#3271), so a provisioned instance without an ACU
        /// sample also bands Unknown. <see cref="FleetCpuProvenance.CpuBandInputPercent"/> picks the bandable
        /// percentage because both cards report the figure that decided. CloudWatch <c>CPUUtilization</c> is not the
        /// source (see <c>PgCpuUtilizationCollector</c>).
        /// </summary>
        /// <param name="cpuPercentForAlert">Total non-idle CPU, from whichever collector has it.</param>
        /// <param name="capacityUtilizationPercent">Percent of the configured capacity ceiling in use, or
        /// null where none was recorded.</param>
        /// <param name="cpuSource">Which collector produced the reading. Required, so a single-argument caller cannot
        /// silently band a serverless instance's percent-of-allocated as saturation.</param>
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
        /// Blocking waits per hour over <paramref name="window"/>, or <c>null</c> when the window is too short to
        /// normalise (below <see cref="ServerHealthThresholds.BlockingRateMinimumWindow"/>, including zero, negative or
        /// undeclared): <see cref="DeadlockRatePerHour"/>'s arithmetic over the blocking count (#3539 A3). Public so
        /// both cards and the day cell REPORT the rate beside the count.
        /// </summary>
        public static double? BlockingRatePerHour(long blockingCount, TimeSpan window) =>
            RatePerHour(blockingCount, window, ServerHealthThresholds.BlockingRateMinimumWindow);

        /// <summary>
        /// Blocking band (#3539 A3), three arms in order: the longest single block's magnitude, blocking waits per HOUR
        /// against <see cref="ServerHealthThresholds.BlockingCriticalPerHour"/> /
        /// <see cref="ServerHealthThresholds.BlockingWarnPerHour"/>, then the wait arm's Warning bar. No source is
        /// Unknown (#3272).
        /// The count is a rate because it was window-scoped and the band was not: one pair of tiers means the same
        /// condition on <c>hours_back</c>, <c>/api/fleet</c>, the viewer's fixed hour, a calendar day and a sweep span.
        /// The wait arms are NOT normalised: a block's length is a claim about one event, so the 60 s Critical and 10 s
        /// Warning arms fire whatever the rate.
        /// An unrateable window fails away from Healthy, never into Critical (#3368): the wait arms still apply, a
        /// non-zero count reads Warning and a zero count reads Unknown.
        /// The tiers were measured on <c>blocked_process_reports</c>. A card on DMV blocking snapshots counts
        /// blocked-session snapshots, a coarser unit where the same numbers are conservative and the wait arms
        /// carry the band.
        /// </summary>
        /// <param name="blockingCountOrNullWhenUnmeasured">Blocking events counted in the window, or null where
        /// the engine has no blocking source behind the reading. The COUNT carries the measured/not-measured
        /// distinction because a max wait means nothing without a population (see
        /// <see cref="MemorySeverity"/>). A <c>long</c> for the daily classifier's day-scale roll-ups.</param>
        /// <param name="maxBlockedSeconds">The longest single block in the window.</param>
        /// <param name="peakSnapshotWaitSeconds">#7028: the snapshot arm's value, the largest gated snapshot total
        /// in the window in seconds, or null when the caller has none (Lite never passes it). The arm runs only
        /// when this is not null and a snapshot tier is above 0.</param>
        /// <param name="window">How long the count covers. Required, so a caller on the old two-argument call cannot
        /// silently band a bare count (see <see cref="DeadlockSeverity"/>).</param>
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
        /// <c>capturesWithBlocking / capturesTaken * 60</c>. A capture is a snapshot, so the share of captures that saw
        /// blocking estimates the share of time blocked whatever the cadence or coverage (#3695). <c>null</c> below
        /// <see cref="PostgresBlockingMinimumCaptures"/> captures and when there is no count.
        /// </summary>
        public static double? PostgresBlockingRatePerHour(long? capturesWithBlocking, long capturesTaken) =>
            capturesWithBlocking.HasValue && capturesTaken >= PostgresBlockingMinimumCaptures
                ? (double)capturesWithBlocking.Value / capturesTaken * PostgresBlockingNominalCapturesPerHour
                : null;

        /// <summary>
        /// #7616: the PostgreSQL blocking band. The count is how many of the window's per-minute captures saw any
        /// blocking (<c>get_pg_blocking</c>), over <paramref name="capturesTaken"/>. It bands
        /// <see cref="PostgresBlockingRatePerHour"/> against the store's per-hour tiers (<see cref="BlockingBandThresholds"/>,
        /// #6927), each read as at most 60 so a tier above 60 means every capture. No count, no capture, or fewer than
        /// <see cref="PostgresBlockingMinimumCaptures"/> captures is Unknown, never a Healthy zero. There is no
        /// longest-wait arm: a capture records who waits behind whom at one instant, not how long.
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

        /// <summary>#7444: the blocking reason a fleet card prints, naming the arm of <see cref="BlockingSeverity"/>
        /// that fired the band: <c>Blocking 1 (longest block 19.4 s)</c>, <c>Blocking 1 (peak snapshot 2.0 min)</c> or
        /// <c>Blocking 40 (12.5 waits/hr)</c>. It reads the same arms (<c>BlockingArmsFor</c>) against the same tiers,
        /// so the two cannot drift. With several arms fired it names the highest severity, longest block before
        /// snapshot before rate on a tie. A window too short to rate with no wait arm fired prints the count alone.
        /// Durations use <see cref="DailyHealthBandCalculator"/>'s format.</summary>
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
        /// Deadlocks per hour over <paramref name="window"/>, or <c>null</c> when the window is too short to normalise
        /// (below <see cref="ServerHealthThresholds.DeadlockRateMinimumWindow"/>, including zero, negative or
        /// undeclared). Public because both cards REPORT the rate beside the count. The count is a <c>long</c> for the
        /// daily classifier's day-scale roll-ups (#3525).
        /// </summary>
        public static double? DeadlockRatePerHour(long deadlockCount, TimeSpan window) =>
            RatePerHour(deadlockCount, window, ServerHealthThresholds.DeadlockRateMinimumWindow);

        /// <summary>
        /// Deadlock band (#3368): deadlocks per HOUR over the window, Critical at
        /// <see cref="DeadlockRateThresholds.CriticalPerHour"/> and Warning at
        /// <see cref="DeadlockRateThresholds.WarnPerHour"/>; no source Unknown (#3272).
        /// A rate because the count is window-scoped and the band is not: one pair of tiers means the same condition
        /// on every surface that windows differently. A resolved deadlock is not a present-tense state, so the tiers mark
        /// deadlocking frequent enough to be the server's problem. <see cref="MemorySeverity"/> and
        /// <see cref="ThreadsSeverity"/> stay unthresholded booleans because they read a condition holding NOW.
        /// An unrateable window fails away from Healthy, never into Critical: a count above zero reads
        /// <see cref="HealthSeverity.Warning"/>, zero reads <see cref="HealthSeverity.Unknown"/>.
        /// The null arm is for a path with no source. Since #3539 the PostgreSQL card passes
        /// <c>pg_stat_database.deadlocks</c> differenced over the window, so null remains for a window with fewer than
        /// two samples, a caller with no source, and the daily classifier's cells before a count exists. #3017 added
        /// no band to the fleet rollup.
        /// </summary>
        /// <param name="deadlockCount">Deadlocks counted in the window, or null where the caller has no source. A
        /// <c>long</c> for <see cref="DeadlockRatePerHour"/>'s reason (#3525), so the calendar, <c>get_daily_summary</c>,
        /// the fleet sweep and the Overview card agree.</param>
        /// <param name="window">How long that count covers. Required, so a caller on an old single-argument call
        /// cannot silently band a bare count.</param>
        /// <param name="thresholds">The store's tiers. Required, so a surface cannot band on the shipped pair while
        /// <c>get_alert_settings</c> reports the store's.</param>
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
        /// Collectors band (#3539 A8d): Unknown when NO collector has been banded for this server, Healthy with
        /// collectors banded and none FAILING, otherwise Warning, Critical when the FAILING share exceeds
        /// <see cref="CollectorHealthClassifier.WarningFailureRatePercent"/>. A FAILING collector has no success in
        /// over 24 hours.
        /// The Critical boundary borrows, by analogy, the fifth the collector-health classifier uses per collector, and
        /// no fleet distribution was measured for it. Any FAILING collector reads Warning, and with no denominator a
        /// non-zero count reads Warning, never Critical.
        /// Zero banded collectors is Unknown, not Healthy (#3539, A6's sibling): a reachable server whose first
        /// collection has not landed, or whose read returned no rows, would otherwise get a green dot for a collection
        /// nobody banded. Unknown is rank-neutral, and <see cref="MeasuredMetricCounts"/> does not count the row.
        /// </summary>
        /// <param name="failedCollectorCount">Collectors whose seven-day band is FAILING.</param>
        /// <param name="collectorCount">Collectors banded at all in the same window (every band). Required, so a
        /// one-argument caller cannot silently band presence-flat.</param>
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
        /// The card's worst metric band (offline is handled by the border / overlay). Unknown and Healthy never
        /// escalate, matching <c>ServerHealthStatus.OverallSeverity</c>'s reduce.
        /// A card on which NO metric was measured folds to <see cref="HealthSeverity.Unknown"/>, not Healthy (#3539 A6),
        /// and <see cref="ClassifyBand"/> gives it the awaiting-first-collection Warning. A partially-measured card
        /// still folds on what was read (#3528).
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
        /// How many of the six card metrics carry a real reading (#3528): severities that are not
        /// <see cref="HealthSeverity.Unknown"/>, out of the per-metric total. The worst-of fold skips Unknown, so a
        /// server with five of six metrics Unknown still folds to Healthy, and these counts let a consumer say
        /// "Healthy, 1 of 6 measured". Nothing here feeds <see cref="FleetHealthScore"/>.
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
        /// Collapses a server's health to one fleet band, mirroring the card border: offline collection is Offline, a
        /// never-collected server is Warning (attention-worthy but not the red overlay), else the card's worst metric
        /// band, with a stale collection also Warning.
        /// A card with nothing measured (<see cref="HealthSeverity.Unknown"/> overall) is Warning for the same reason
        /// (#3539 A6). A fifth <see cref="FleetHealthBand"/> member was rejected: it is wire-visible on
        /// <c>/api/fleet</c> and <c>get_fleet_overview</c> and every band consumer would need an arm. Such a server
        /// leaves the healthy mass: <c>healthy_count</c> excludes it and the worst-first ranking says nothing was measured.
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
    /// The app-agnostic source of truth for the collector-health ROW banding (NEVER_RUN / NO_PERMISSIONS / FAILING /
    /// STALE / WARNING / HEALTHY) on every Collection Health surface: Lite's grid, the Darling viewer's grid and
    /// Overview count, the service's <c>get_collection_health</c> and the web fleet failing-count reader. Pure and
    /// static so all surfaces band identically (#1573). Each host keeps its own SQL, row model and brushes.
    /// Staleness thresholds are RELATIVE to each collector's own cadence, with floors at the flat 4h STALE / 24h
    /// FAILING values, so a healthy slow collector (a daily <c>index_object_stats</c>) is not read STALE or FAILING.
    /// </summary>
    public static class CollectorHealthClassifier
    {
        /* The band strings every surface's brush / display mapping already switches on — unchanged values. */
        public const string NeverRun = "NEVER_RUN";
        public const string NoPermissions = "NO_PERMISSIONS";

        /// <summary>
        /// Every attempt in the window was refused because a PostgreSQL extension the collector declares
        /// (<c>ICollectorSchemaInfo.RequiredPgExtensions</c>) is not installed (#3240). Split from
        /// <see cref="NoPermissions"/> because a grant fixes nothing here: the stored message names the extension, and
        /// <c>CREATE EXTENSION</c> or leaving an optional module uninstalled is the remedy. Matches the
        /// <c>EXTENSION_MISSING</c> collection_log status the PostgreSQL fault mapper writes.
        /// </summary>
        public const string ExtensionMissing = "EXTENSION_MISSING";
        public const string Stopped = "STOPPED";
        public const string Failing = "FAILING";
        public const string Stale = "STALE";
        public const string Warning = "WARNING";
        public const string Healthy = "HEALTHY";

        /// <summary>
        /// The bands in which the collector read NOTHING over the whole window, so a total assembled from its rows
        /// covers none of the window for a server in one. A set rather than a per-call-site comparison so a band added
        /// later gets one decision here.
        /// NO_PERMISSIONS, EXTENSION_MISSING (#3240) and STOPPED (attempted nothing past the FAILING cutoff) are the
        /// reachable ones. NEVER_RUN is in on meaning: a <c>GROUP BY</c> over a run log cannot produce
        /// <c>totalRuns == 0</c> today, but an outer join against the collector catalog would, and leaving it out would
        /// count the most unread server as covered. FAILING, STALE and WARNING are not in it: those collectors read on
        /// some cycles and their rows are in the total.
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
        /// #5646. How many runs the window must hold before the failure rate alone bands a collector WARNING:
        /// <see cref="MinimumRunsForFailureRate"/>, or fewer when a full health window
        /// (<see cref="HealthWindowMinutes"/>) holds fewer at <paramref name="frequencyMinutes"/>, so the floor is
        /// reachable (a daily collector fills the window with 7 runs). A frequency of 0 or less keeps the full floor.
        /// <see cref="Classify"/> and <see cref="FormatRecoveredNote"/> both read it.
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
        /// A collector whose ABANDONED rate exceeds this percent bands WARNING (#2804). An abandoned cycle is the #2673
        /// wall-clock budget giving up: it stores nothing and advances no watermark, so it is data loss.
        /// Its own threshold because an ABANDONED run raises <c>total_runs</c> and nothing else, so a collector that
        /// abandons some cycles while others succeed keeps a fresh last-success and a zero error rate and reads HEALTHY.
        /// 0.5 sits below the lowest rate seen on abandoning collectors and above the 99th percentile, and far below
        /// <see cref="WarningFailureRatePercent"/> because the budget is itself generous (#2673).
        /// WARNING rather than a new band: a new band string must be learned by four display mappings, two of which
        /// default to Unknown or Transparent. The ABANDONED count sits beside the error count in the row.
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
        /// On-load collectors run once per server connect / tab open, not on the scheduled loop. They are not
        /// staleness-exempt (#4000): each has a daily reschedule, so <see cref="Classify"/> bands them on the same
        /// ladder at their effective cadence (<c>CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes</c>). The
        /// set serves callers asking "did this run on connect" for another reason, such as
        /// <see cref="ProducedThenStopped"/>'s exclusion of tab opens from consecutive cycles. It equals the
        /// <c>FrequencyMinutes == 0</c> entries in <c>CollectorScheduleDefaults</c>, kept explicit so this classifier
        /// does not depend on the collector catalog.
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
        /// The collectors whose SOURCE advances once per Query Store INTERVAL rather than per collection cycle (#4473).
        /// <c>query_store</c> polls every five minutes but <c>sys.query_store_runtime_stats</c> gains a row only when
        /// the engine-side interval closes (<c>INTERVAL_LENGTH_MINUTES</c> accepts 1 to 1440), so many zero-row cycles
        /// between productive ones are ordinary. <see cref="ProducedThenStopped"/> gives it a longer leash than
        /// <see cref="ProductiveZeroRunStreak"/>.
        /// An explicit name set for the reason <see cref="OnLoadCollectorNames"/> is. <c>plan_correction</c> (a live
        /// catalog lookup) and <c>query_store_health</c> (a configuration snapshot) do not advance per interval.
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
        /// The collectors whose rows exist only while the target is DOING something (#4620): <c>waiting_tasks</c>,
        /// <c>query_snapshots</c>, <c>running_jobs</c>, <c>job_history</c>, <c>procedure_stats</c> (a delta read),
        /// <c>pg_lock_stats</c>, <c>pg_session_states</c> and <c>query_stats</c> (#6453, statements executed in the last
        /// ten minutes). On an idle target each correctly returns nothing for hours, so
        /// <see cref="ProducedThenStopped"/> holds them to <see cref="ActivitySourcedQuietBar"/> as well as the streak,
        /// and the 72 hour bar still flags a stop that outlasts an idle weekend.
        /// NOT in it: <c>memory_grant_stats</c>, which reads <c>sys.dm_exec_query_resource_semaphores</c> and has rows
        /// whether or not anything runs. The classifier has no engine branch.
        /// An omission fails toward the louder answer (the streak-only rule), never a quieter one. Kept explicit for
        /// <see cref="OnLoadCollectorNames"/>'s reason, and pinned by both suites against the catalog's names.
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
        /// How long an activity-sourced collector (<see cref="IsActivitySourcedCollector"/>) may go without storing a
        /// row before <see cref="ProducedThenStopped"/> flags its zero-row streak (#4620). The three-run streak alone
        /// banded these collectors WARNING nearly all the time on idle targets, where gaps between productive runs are
        /// hours. 72 hours clears an idle weekend (about 60 hours) with slack for the collector's cadence.
        /// This arm catches only a SILENT stop (a SUCCESS that stores nothing), so the longer bar costs a silent stop
        /// flagged 72 hours in. Errors, denials, abandons and staleness are caught at once by other arms. The comparison
        /// is strictly greater, so a target exactly on the bar reads quiet.
        /// The bar is observed time, not wall time (#7242): the quiet stretch sums the gaps in the trailing zero-row
        /// streak, each counted at most <see cref="ObservedQuietGaps.GapCapMinutes"/>, so a stretch the service was not
        /// watching cannot count as quiet. Where a surface cannot read the exact streak, runs times the interval stands
        /// in. The wall-clock gap since the last productive run must also pass the bar.
        /// </summary>
        public static readonly TimeSpan ActivitySourcedQuietBar = TimeSpan.FromHours(72);

        /// <summary>
        /// The collectors whose enumeration draws its item list from the target's USER DATABASES (those that override
        /// <c>BuildEnumerationQuery</c>). For these, "the enumeration yielded 0 items" is qualified against whether the
        /// target has any user databases (#1852): zero on a server with none is ordinary, zero on one that has them is
        /// the interesting case. An explicit set for <see cref="OnLoadCollectorNames"/>'s reason, pinned by both suites
        /// against the catalog's enumerators.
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
        /// The collectors for which "zero rows over the whole window" is the DOCUMENTED resting state (#3754): a row
        /// exists only when the engine recorded an event or is inside a condition (an XE / trace / ring-buffer /
        /// server-log capture, a logged PostgreSQL event, a blocking chain or a held xmin horizon). These are the
        /// collectors <see cref="FormatOutputFinding"/>'s reassuring event sentence is true of.
        /// A name list despite #3160 refusing one: that objection was to a list of PERIODIC collectors to withhold the
        /// sentence from, which goes stale in the direction that passes. This list has the opposite polarity. It names
        /// the collectors to OFFER the sentence to, so an omission fails loud with the non-event sentence. Explicit for
        /// <see cref="OnLoadCollectorNames"/>'s reason and pinned by both suites against the catalog's names.
        /// NOT in it: the polled reads of current activity (<see cref="ActivitySourcedCollectorNames"/>), for which the
        /// non-event sentence is honest without alarm. Wrongly omitting costs a non-reassuring sentence, wrongly
        /// including costs the reassuring one over a broken zero, so the list stays short.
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
        /// The collectors whose source holds nothing UNLESS something is enabled, running or configured (#5644 W13): a
        /// trace-flag list with no flag on, a SQL Agent running-job snapshot with no job in flight, a plan-correction
        /// list with no recommendation, a replication-slot or standby list on a primary with none. A zero is normal, so
        /// <see cref="FormatOutputFinding"/> must not call a persistent zero "a look". Not event captures, so not in
        /// <see cref="EventCollectorNames"/>. Same polarity as the event list: add a name only for a source empty by
        /// default, so an omission fails loud. Pinned by both suites. The AG state collectors are separate: a
        /// not-applicable row where Always On is off, and <see cref="EmptyWithoutFeatureCollectorNames"/> where it is on.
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
        /// #12396: collectors whose source holds no row on a server without the feature (the availability group reads
        /// and their distributed links). Kept out of <see cref="ZeroIsNormalCollectorNames"/> so
        /// <see cref="CanProduceThenStop"/> still judges a read that stored rows and then stopped. Without VIEW ANY
        /// DEFINITION the AG views hide their rows instead of failing, so the sentence names that grant instead of
        /// claiming the feature is absent.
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
        /// #9086: a HEALTHY row whose only remark is a zero the finding explains: a collector whose zero-row window is
        /// its normal answer (<see cref="IsZeroAnswerNormal"/>) with runs behind it, no error, denial, missing-session,
        /// missing-extension or abandoned run and no recorded note. <c>get_collection_health</c> keeps it in the
        /// <c>partial_detail</c> shape so its <c>output_finding</c> shows, and counts it apart from collectors that need
        /// a look. An event collector is not here (it already compacts), nor is a zero a snapshot collector cannot explain.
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
        /// The leading text of the shared empty-enumeration note (<c>EnumeratedCollectorDriver.EmptyEnumerationMessage</c>),
        /// matched to tell it apart from the probe-failure summary, which names its own cause.
        /// Duplicated because PerformanceMonitor.Common does not depend on PerformanceMonitor.Collectors (the boundary
        /// <see cref="OnLoadCollectorNames"/> keeps). Both suites pin the two strings against each other.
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
        /// Whether a collector's newest DENIAL postdates its newest SUCCESS: is <c>last_error</c> the collector's
        /// current state, or a fault from a code path the collector has left (#3010)?
        /// <c>last_error</c> is a single retained slot holding the newest ERROR/PERMISSIONS message in a seven-day
        /// window, served with no timestamp, so an old message from a route the collector has left reads like one
        /// from the last cycle. A denial RATE would call such a collector denied and send an operator to issue a needless
        /// grant, where two stored instants answer the currency question directly.
        /// Not an input to <see cref="Classify"/>: this reports and does not band.
        /// </summary>
        /// <param name="permissionDeniedCount">PERMISSIONS runs in the window (<c>permission_denied_count</c>).</param>
        /// <param name="errorCount">
        /// ERROR runs in the window, any at all makes this false: with an ERROR present, "denied since the last
        /// success" leaves part of the story out.
        /// </param>
        /// <param name="lastSuccessTimeUtc">
        /// The newest SUCCESS/SKIPPED instant (<c>last_success_time</c>), or null when the window holds no success, in
        /// which case a denial is trivially the newest outcome.
        /// </param>
        /// <param name="lastDeniedTimeUtc">
        /// The newest PERMISSIONS instant (<c>last_denied_time</c>). Null says nothing was denied inside the window,
        /// whatever the count claims, so this returns false.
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
        /// A collector that WAS producing rows and now reports a named skip every cycle has REGRESSED (#3819). Three
        /// stored instants out of the one aggregate the health reads already take, so a caller cannot compose it from
        /// instants describing different windows.
        /// A named skip on a producing collector differs from the same status on one that never produced, yet the
        /// ladder read it HEALTHY while the last success was recent. <see cref="ExtensionMissing"/> and
        /// <see cref="NoPermissions"/> are gated on <c>successCount == 0</c>, so a regressed collector whose window holds
        /// productive days never reaches them: the two are disjoint by construction.
        /// It takes instants rather than a status word because the named-skip vocabulary
        /// (<c>CollectorRuntimePrecondition</c>) lives in the collector assembly and this class depends on nothing (the
        /// boundary <see cref="OnLoadCollectorNames"/> keeps). The reads resolve it at the store, so the fleet rollup and
        /// the per-server grid compute the identical predicate.
        /// Bounded by the seven-day window both reads take: a skip older than it leaves no productive row to find and
        /// the collector reverts to its ordinary band, not a WARNING that never expires.
        /// </summary>
        /// <param name="lastRunTimeUtc">The newest run of ANY status (<c>last_run_time</c>). Null means the
        /// collector left no row in the window, which is NEVER_RUN's question, not this one.</param>
        /// <param name="lastNonSkipTimeUtc">
        /// The newest run whose status was NOT a named skip (<c>last_non_skip_time</c>). Null means every run in the
        /// window was a skip, the never-produced-here case the benign band already describes.
        /// </param>
        /// <param name="lastProductiveTimeUtc">The newest run that stored rows (<c>last_productive_time</c>). Null
        /// means the window holds no productivity to have regressed from.</param>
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
        /// How many consecutive SUCCESS-with-zero-rows runs make a productive collector's silence a REGRESSION rather
        /// than a quiet cycle (#3885).
        /// Periodic collectors in <c>CollectorScheduleDefaults</c> run at 1 to 5 minutes, so three in a row is 3 to 15
        /// minutes of nothing, and three is the smallest value one idle minute plus a retry cannot reach. N is chosen
        /// for the false positive floor, not detection: the measured case ran over a thousand consecutive zero-row
        /// successes, so a larger N only delays notice.
        /// Activity-sourced collectors go quiet for hours on an idle target (#4620), so
        /// <see cref="ProducedThenStopped"/> also holds them to <see cref="ActivitySourcedQuietBar"/>.
        /// </summary>
        public const long ProductiveZeroRunStreak = 3;

        /// <summary>
        /// A collector that WAS producing rows and now records SUCCESS with ZERO rows run after run has regressed as
        /// surely as one reporting a named skip (#3885).
        /// Seen when <c>job_history</c> deduped on a high-water mark from the target's <c>sysjobhistory</c> identity: a
        /// cleanup purged the table and regressed the identity, the stored watermark outlived it, the filter matched
        /// nothing and every run recorded SUCCESS while the row banded HEALTHY. <see cref="RegressedFromProductive"/>
        /// missed it because it keys on a skip STATUS.
        /// A streak, not "zero rows now": one empty cycle is the ordinary resting state of polled snapshots, so it takes
        /// <see cref="ProductiveZeroRunStreak"/> consecutive zero-row runs on a collector that produced earlier in the
        /// window. Activity-sourced collectors on an idle target are also held to <see cref="ActivitySourcedQuietBar"/> (#4620).
        /// Stays benign: an event collector (<see cref="IsEventCollector"/>, the list <see cref="FormatOutputFinding"/>
        /// uses), an on-load collector (three runs are three tab opens, not a cadence), and a collector that never
        /// produced in the window (nothing to regress FROM).
        /// Bounded by the read's seven-day window like <see cref="RegressedFromProductive"/>: once the last productive
        /// run ages out the zero is the output finding's story, and <c>last_productive_at</c> shows how close to that
        /// bound the answer sits. Disjoint from <see cref="RegressedFromProductive"/> (that needs the newest run to be a
        /// named SKIP, this needs SUCCESSES that stored nothing), so they share the WARNING floor, the
        /// <c>regressed_from_productive</c> flag and the fleet count without double-counting.
        /// </summary>
        /// <param name="collectorName">
        /// The collector's name, for the two exclusions. Null is neither event nor on-load, so an unnamed row is judged
        /// on its numbers alone.
        /// </param>
        /// <param name="trailingZeroRowSuccessRuns">
        /// How many runs, counting back from the newest, were SUCCESS with <c>rows_collected = 0</c> and nothing else
        /// (<c>trailing_zero_row_success_runs</c>). An error, denial, skip or productive run breaks the streak to zero.
        /// </param>
        /// <param name="lastProductiveTimeUtc">
        /// The newest run that stored rows (<c>last_productive_time</c>), the instant
        /// <see cref="RegressedFromProductive"/> reads. Null means no productivity to have regressed from.
        /// </param>
        /// <param name="frequencyMinutes">
        /// The collector's effective interval in minutes (#7242), read only by the activity-sourced arm to turn the run
        /// count into observed time. Zero or less means the cadence is unknown and that arm uses the wall clock alone.
        /// </param>
        /// <param name="observedQuietMinutes">
        /// The observed quiet time of the streak in minutes (<see cref="ObservedQuietGaps.Minutes"/>), or null where the
        /// exact streak was not read, which falls back to runs times the interval.
        /// </param>
        public static bool ProducedThenStopped(
            string? collectorName,
            long trailingZeroRowSuccessRuns,
            DateTime? lastProductiveTimeUtc,
            int frequencyMinutes,
            double? observedQuietMinutes = null) =>
            ProducedThenStopped(collectorName, trailingZeroRowSuccessRuns, lastProductiveTimeUtc, DateTime.UtcNow, frequencyMinutes, observedQuietMinutes);

        /// <summary>
        /// The clock-aware overload (#4473). For an interval-sourced collector
        /// (<see cref="IsIntervalSourcedCollector"/>) the streak count alone cannot tell a normal gap between intervals
        /// from a stopped source, because <c>query_store</c> runs every five minutes while its interval can be a day
        /// wide. The flag also requires <paramref name="nowUtc"/> to be strictly more than
        /// <see cref="QueryStoreLongestIntervalSlack"/> past <paramref name="lastProductiveTimeUtc"/>. An
        /// activity-sourced collector (<see cref="IsActivitySourcedCollector"/>, #4620) gets the same shape with
        /// <see cref="ActivitySourcedQuietBar"/>. Every other collector keeps the streak-only rule.
        /// </summary>
        /// <param name="nowUtc">
        /// The instant to measure the gap against, in UTC. Callers pass <see cref="DateTime.UtcNow"/>, and the parameter
        /// exists so a test can hold the clock still.
        /// </param>
        /// <param name="frequencyMinutes">
        /// The collector's effective interval in minutes (#7242). Zero or less means the cadence is unknown and the
        /// activity-sourced arm uses the wall clock alone.
        /// </param>
        /// <param name="observedQuietMinutes">
        /// The observed quiet time of the zero-row streak in minutes (<see cref="ObservedQuietGaps.Minutes"/>), each gap
        /// counted at most <see cref="ObservedQuietGaps.GapCapMinutes"/>. Null where the surface did not read the exact
        /// streak, which falls back to <paramref name="trailingZeroRowSuccessRuns"/> times the interval.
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
        /// capture, an on-load read and a collector whose source is empty unless something is running, the three kinds
        /// <see cref="ProducedThenStopped(string?, long, DateTime?, DateTime, int, double?)"/> never flags. A read uses
        /// it to skip counting a streak nothing would judge.
        /// </summary>
        public static bool CanProduceThenStop(string? collectorName) =>
            !IsEventCollector(collectorName) && !IsOnLoadCollector(collectorName) && !IsZeroNormalCollector(collectorName);

        /// <summary>
        /// Whether the activity-sourced quiet bar (#7242) decides this row: an activity-sourced collector that produced
        /// once and whose last productive run is older than <see cref="ActivitySourcedQuietBar"/> on the wall clock.
        /// Only such a row needs the EXACT zero-row run count, because
        /// <see cref="EstimateTrailingZeroRowSuccessRuns"/> divides elapsed time by cadence and so hands the wall clock
        /// back, stopped-service hours included. Estimating surfaces (the fleet card, the Viewer's overview) read the
        /// exact count for just these rows.
        /// </summary>
        public static bool NeedsObservedQuietRuns(string? collectorName, DateTime? lastProductiveTimeUtc, DateTime nowUtc) =>
            lastProductiveTimeUtc is not null
            && IsActivitySourcedCollector(collectorName)
            && nowUtc - lastProductiveTimeUtc.Value > ActivitySourcedQuietBar;

        /// <summary>
        /// The width of the trailing zero-row-success streak ESTIMATED from two instants and the collector's cadence
        /// (#3885), for the surface that cannot count the runs.
        /// The fleet rollup groups seven days of <c>collection_log</c> with a hash aggregate, and #3735 memoized it
        /// because concurrent copies crossed the store role's statement timeout, so a fleet-wide sort for one integer
        /// would spend that headroom. Two MAX()es are free, and elapsed time over cadence turns them into a run count.
        /// It assumes the shipped cadence across the gap, so a saturated sweep or a stopped service reads HIGH. That
        /// direction is deliberate for a count on a card: the error is bounded by the gap, the per-server read is exact,
        /// and under-reading would put this class back under HEALTHY. Returns 0 for a cadence of 0 (on-load or unknown),
        /// which <see cref="ProducedThenStopped"/> excludes anyway.
        /// </summary>
        /// <param name="lastRunTimeUtc">The newest run of ANY status (<c>last_run_time</c>).</param>
        /// <param name="lastStreakBreakTimeUtc">
        /// The newest run that was NOT a zero-row success (<c>last_zero_row_streak_break_time</c>). Null means no run in
        /// the window breaks the streak, so the caller's own total is the answer.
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
        /// The sentence a produced-then-stopped collector carries (#3885), or null when the row is not one. It states
        /// the same three facts in the same order as <see cref="FormatRegressedFromProductiveFinding"/>: how much it
        /// produced, when it stopped, and what it has said since (SUCCESSES that stored nothing, the shape that hid
        /// this class).
        /// The closing clause is the general lesson, because the causes (a regressed dedup watermark, a filter that
        /// stopped matching, a dropped source object, a registration re-pointed at another instance) all present
        /// identically: the zero is not rest.
        /// <paramref name="rowsInPriorWindow"/> is the row's <c>rows_stored</c> over the read's own window, taken from
        /// the same window total so it cannot describe different runs.
        /// </summary>
        /// <param name="rowsInPriorWindow">Rows stored over the window (<c>rows_stored</c>).</param>
        /// <param name="lastProductiveTimeUtc">When it last stored anything (<c>last_productive_time</c>), the instant
        /// it stopped producing.</param>
        /// <param name="trailingZeroRowSuccessRuns">The streak's width (<c>trailing_zero_row_success_runs</c>): how
        /// many SUCCESS runs have stored nothing since.</param>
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
