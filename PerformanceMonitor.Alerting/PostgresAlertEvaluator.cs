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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Turns the Tier 0 PostgreSQL outage predictors into fired alerts.
/// <para>Separate from <see cref="AlertEngine"/>, which carries SQL Server alerting. A pure function of (rows, settings): the
/// host keeps delivery and dedup.</para>
/// <para>Thresholds are constants from <see cref="PostgresOutagePredictorThresholds"/> (shared with the analysis scorer,
/// #3542) and <see cref="PoisonWaitEvaluator"/>. Making them configurable needs <c>config_alert_settings</c> columns.</para>
/// </summary>
public static class PostgresAlertEvaluator
{
    /* #3542 D9: the wraparound, xmin and slot bars below are ALIASES of PostgresOutagePredictorThresholds
       (PerformanceMonitor.Analysis), the one definition both this evaluator and the PostgreSQL-target
       analysis scorer grade on — so the surface that pages and the surface that narrates cannot disagree by
       construction. Each constant's derivation (why 1.0x / 2x the setting, why 74.5% of the ceiling, why 50
       million and a majority over at least five observations, why 10 GB) moved with the definition; the
       names are kept here so the read adapter, the host, the MCP wraparound tool and the tests that cite
       them keep compiling — the same shape the poison-wait constants take from PoisonWaitEvaluator. A
       source pin holds that this file carries none of those literals itself. */

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.WraparoundWarningFractionOfFreezeMaxAge"/>.</summary>
    public const double WraparoundWarningFractionOfFreezeMaxAge = PostgresOutagePredictorThresholds.WraparoundWarningFractionOfFreezeMaxAge;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes"/>.</summary>
    public const int WraparoundWarningSustainedMinutes = PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.WraparoundCriticalMultipleOfFreezeMaxAge"/>.</summary>
    public const double WraparoundCriticalMultipleOfFreezeMaxAge = PostgresOutagePredictorThresholds.WraparoundCriticalMultipleOfFreezeMaxAge;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.WraparoundCeiling"/>.</summary>
    public const long WraparoundCeiling = PostgresOutagePredictorThresholds.WraparoundCeiling;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.WraparoundCriticalFractionOfCeiling"/>.</summary>
    public const double WraparoundCriticalFractionOfCeiling = PostgresOutagePredictorThresholds.WraparoundCriticalFractionOfCeiling;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.WraparoundWarningFractionOfCeiling"/>.</summary>
    public const double WraparoundWarningFractionOfCeiling = PostgresOutagePredictorThresholds.WraparoundWarningFractionOfCeiling;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/>.</summary>
    public const long XminAgeWarningThreshold = PostgresOutagePredictorThresholds.XminAgeWarningThreshold;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.XminPersistenceFraction"/>.</summary>
    public const double XminPersistenceFraction = PostgresOutagePredictorThresholds.XminPersistenceFraction;

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.XminMinimumObservations"/>.</summary>
    public const int XminMinimumObservations = PostgresOutagePredictorThresholds.XminMinimumObservations;

    /// <summary>
    /// The stable subject a horizon-arm fire carries when no single holder owns the incident (#3537). A constant,
    /// because the host's per-subject cooldown and history dedup key on it: subjecting each parade member in turn would
    /// page once per member for one continuously pinned horizon.
    /// </summary>
    public const string XminRotatingHoldersSubject = "rotating holders";

    /// <summary>Alias of <see cref="PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes"/>.</summary>
    public const long SlotRetainedWalWarningBytes = PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes;

    /* Poison waits (#2711). SQL Server's Poison Wait alert fires on THREADPOOL / RESOURCE_SEMAPHORE /
       RESOURCE_SEMAPHORE_QUERY_COMPILE because all three share one defining trait: near-zero in healthy
       operation, so any sustained accumulation is inherently abnormal. The Postgres analogue chosen here is
       the IPC pair — BtreePage (waiting for a B-tree index page another backend holds) and BufferIo
       (waiting on another backend's in-flight page read) — from the fleet research on #2711: exactly zero
       on 4 of 5 production servers over 24h, and a structural inter-backend contention signal on the fifth
       that no other alert covers. The other candidate there, Lock/Relation, was rejected because a
       relation-level lock wait IS blocking and the #2713 Blocking alert already owns that ground.

       The THRESHOLD SHAPE was deliberately not the SQL Server one of the time. That research also showed
       why: these events average 1-2 ms per wait at six-figure volumes, so the avg-ms-per-wait bar SQL
       Server then used (PoisonWaitThresholdMs) is meaningless against them — high-volume tiny waits never
       move an average. What identifies the poison state is TOTAL accumulated wait time crossing a bar,
       normalized to the window so the number reads as "how many backends were continuously stuck, on
       average".

       #3539 A4 ported this shape BACK to SQL Server — the per-wait average had the mirror-image failure
       there (one 600 ms wait paged, a storm of short waits slept) — and the three constants below are now
       ALIASES of the shared definitions on PoisonWaitEvaluator, kept under their old names so the read
       adapter, the host and the tests that cite them keep compiling. One alert name under one mute key
       means one thing on both engines; both engines' calibration margins are documented on the shared
       constants. */

    /// <summary>
    /// The evaluation window — shared with SQL Server; see <see cref="PoisonWaitEvaluator.WindowMinutes"/>
    /// for the coverage/under-fire reasoning. The read side sums deltas whose collection_time falls inside it.
    /// </summary>
    public const int PoisonWaitWindowMinutes = PoisonWaitEvaluator.WindowMinutes;

    /// <summary>
    /// Warning at one backend continuously stuck across the whole window (600 seconds of wait per 10 minutes), shared
    /// with SQL Server (see <see cref="PoisonWaitEvaluator.WarningAvgWaiters"/>).
    /// </summary>
    public const double PoisonWaitWarningAvgWaiters = PoisonWaitEvaluator.WarningAvgWaiters;

    /// <summary>
    /// Critical at ten backends continuously stuck on average — shared with SQL Server; see
    /// <see cref="PoisonWaitEvaluator.CriticalAvgWaiters"/>.
    /// </summary>
    public const double PoisonWaitCriticalAvgWaiters = PoisonWaitEvaluator.CriticalAvgWaiters;

    /// <summary>
    /// #3444 (V122): default for <c>deadlocks.pg_count_threshold</c>, distinct deadlocks in the rolling window that fire the alert.
    /// <para>Separate from <c>deadlocks.count_threshold</c>: SQL Server counts captured graphs, this counts deadlocks parsed from
    /// the server log. The <c>health_bands.deadlock_warn_per_hour</c> tiers (#3539) still apply to the PostgreSQL card, and the
    /// <c>enabled</c> switch is shared.</para>
    /// </summary>
    public const int DeadlockCountThresholdDefault = 1;

    /// <summary>
    /// #3444 (V122): default for <c>blocking.pg_count_threshold</c>, distinct root blockers in the rolling window, with the same
    /// 15-second worst-wait floor and one-event bar as SQL Server (<see cref="BlockingPageRule"/>, #7083).
    /// <para>Separate from <c>blocking.count_threshold</c>, which counts blocked-process reports and DMV rows, not sampled
    /// <c>pg_stat_activity</c> blockers.</para>
    /// </summary>
    public const int BlockingCountThresholdDefault = 3;

    /// <summary>
    /// The floor both #3444 count knobs clamp to on read, and <c>update_alert_settings</c>' lower write bound. At 0 the gate
    /// <c>count &gt;= threshold</c> fires on a count of zero. The SQL Server twins have no read floor (<c>DarlingAlertSettings</c>).
    /// </summary>
    public const int CountThresholdFloor = 1;

    /// <summary>Metric names, kept as constants because mute rules and history filtering match on them.</summary>
    public const string WraparoundMetric = "PostgreSQL Wraparound Risk";
    public const string XminHorizonMetric = "PostgreSQL Vacuum Horizon Blocked";
    public const string SlotRetentionMetric = "PostgreSQL Replication Slot Retention";

    /// <summary>#12052: a sequence, or the integer key column it feeds, in the critical band.</summary>
    public const string SequenceExhaustionMetric = "PostgreSQL Sequence Exhaustion";

    /// <summary>#12096: the WAL archiver failed since the last snapshot, or the <c>.ready</c> backlog is over <see cref="ArchiveBacklogReadyFiles"/>.</summary>
    public const string WalArchivingMetric = "PostgreSQL WAL Archiving Failing";

    /// <summary>
    /// #12096: the <c>.ready</c> files in <c>archive_status</c> at or over which the backlog alerts. Each file is one
    /// 16 MB WAL segment (the default) the archiver has not shipped, so 100 is about 1.6 GB piling up in <c>pg_wal</c>.
    /// A shipped constant and not a knob: the failure count since the last snapshot needs no tuning, and the backlog
    /// backstops a stuck archiver that stops counting failures.
    /// </summary>
    public const int ArchiveBacklogReadyFiles = 100;

    /// <summary>#12103: a pg_cron job had a failed run inside the alert's lookback. One finding per job, keyed on the job's newest failure.</summary>
    public const string CronJobFailedMetric = "PostgreSQL pg_cron Job Failed";

    /// <summary>#12274: the connection count at the newest sample is at or over <see cref="ConnectionWarningPercent"/> of the usable ceiling.</summary>
    public const string ConnectionSaturationMetric = "PostgreSQL Connection Saturation";

    /// <summary>#12274: the percent of the usable ceiling (max_connections less the reserved slots) at which connections warn. Shipped constants like the other PostgreSQL predictors, not knobs.</summary>
    public const double ConnectionWarningPercent = 80;

    /// <summary>#12274: the percent of the usable ceiling at which connections are Critical: a new connection is minutes from being refused.</summary>
    public const double ConnectionCriticalPercent = 90;

    /// <summary>
    /// #12287: consecutive <c>pg_database_stats</c> collections at or over <see cref="ConnectionWarningPercent"/> before
    /// connection saturation is an incident. Three, as for the other presence-shaped alerts on a one-minute collector
    /// (<see cref="AlertEngine.TempDbSpaceBreachSamples"/>, <see cref="AlertEngine.BlockingWaitBreachSamples"/>), so a pool
    /// reconnect storm that crosses the line for one minute is not a flap (#3692). Counted per collection, not per sweep.
    /// </summary>
    public const int ConnectionSaturationBreachSamples = AlertEngine.TempDbSpaceBreachSamples;

    /// <summary>
    /// #12287: consecutive collections under <see cref="ConnectionWarningPercent"/> that close an open connection saturation incident. Two, the High CPU count
    /// (<see cref="AlertEngine.CpuClearSamples"/>): a count that hovers around the line dips under it for one sample inside a real incident, and a cleared notice on that dip closes a page the next sample reopens.
    /// </summary>
    public const int ConnectionSaturationClearSamples = AlertEngine.CpuClearSamples;

    /// <summary>#12274: a session idle in a transaction that holds back the vacuum horizon, for at least <see cref="IdleInTransactionMinutes"/>.</summary>
    public const string IdleInTransactionMetric = "PostgreSQL Idle In Transaction";

    /// <summary>#12274: how long a session sits idle in its transaction before it warns, and only when it holds the vacuum horizon back. A session that only read under READ COMMITTED holds nothing back and is no finding.</summary>
    public const int IdleInTransactionMinutes = 15;

    /// <summary>#12274: a standby is behind on WAL bytes AND replay age, or has dropped out of the newest samples. One finding per standby.</summary>
    public const string ReplicationLagMetric = "PostgreSQL Replication Lag";

    /// <summary>#12274: consecutive collections a standby must stand over the bars (or stay missing) before the alert pages: the <c>PG_STANDBY_STALLED</c> fact's samples (an alias of <see cref="PostgresOutagePredictorThresholds.StandbyPersistSamples"/>), so one sample
    /// that catches a few bytes of in-flight WAL pages nothing.</summary>
    public const int ReplicationLagBreachSamples = PostgresOutagePredictorThresholds.StandbyPersistSamples;

    /// <summary>#12274: consecutive collections without the condition before a standing replication lag alert closes: one catch-up between two bad samples closes nothing.</summary>
    public const int ReplicationLagClearSamples = 2;

    /// <summary>#12274: the title of the notice that closes <see cref="ReplicationLagMetric"/> for a standby.</summary>
    public const string ReplicationLagClearedTitle = ReplicationLagMetric + " Cleared";

    /// <summary>#12875: no member of a Patroni cluster holds a leader role. Critical, one finding per cluster scope.</summary>
    public const string PatroniNoLeaderMetric = "PostgreSQL Cluster No Leader";

    public const string PatroniNoLeaderClearedTitle = PatroniNoLeaderMetric + " Cleared";

    /// <summary>#12875: a Patroni member is in a failed state or gone from the cluster. Warning, one finding per member.</summary>
    public const string PatroniMemberDownMetric = "PostgreSQL Cluster Member Down";

    public const string PatroniMemberDownClearedTitle = PatroniMemberDownMetric + " Cleared";

    public const int PatroniNoLeaderBreachSamples = 2;
    public const int PatroniMemberDownBreachSamples = 5;
    public const int PatroniClearSamples = 2;

    private const string PatroniPausedText = " Failover is paused, so Patroni will not promote a replica.";

    private static readonly HashSet<string> s_patroniUpStates = new(StringComparer.Ordinal)
    {
        "", "running", "streaming", "in archive recovery", "creating replica", "initializing new cluster",
        "running custom bootstrap script", "starting after custom bootstrap",
    };

    /// <summary>#12844: clients of a PgBouncer pool wait for a server connection. One finding per pool.</summary>
    public const string PgBouncerWaitingMetric = "PgBouncer Clients Waiting";

    public const string PgBouncerWaitingClearedTitle = PgBouncerWaitingMetric + " Cleared";

    public const long PgBouncerWaitMicroseconds = 10_000_000;

    /// <summary>Half of PgBouncer's default <c>query_wait_timeout</c>.</summary>
    public const long PgBouncerCriticalWaitMicroseconds = 60_000_000;

    public const int PgBouncerBreachSamples = 2;
    public const int PgBouncerClearSamples = 2;

    /// <summary>#12274: the bytes bar of the <c>PG_REPLICATION_LAG</c> fact (the slot alert's retained WAL bar, by reference): unreplayed WAL on a standby is WAL its primary keeps.</summary>
    public const long ReplicationLagBytes = PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes;

    /// <summary>#12274: the replay age bar, in seconds, of <c>StandbyStalledFinding.ReplayLagSecondsThreshold</c> (an alias of <see cref="PostgresOutagePredictorThresholds.StandbyReplayLagSeconds"/>, which the fact aliases too).
    /// A standby's <c>recovery_min_apply_delay</c> is added to it, as the stalled fact does.</summary>
    public const double ReplicationLagSeconds = PostgresOutagePredictorThresholds.StandbyReplayLagSeconds;

    /// <summary>#12303: the lag, in seconds, at or over which an Aurora reader (or the most-lagged reader of a cluster) warns, on its age alone. Aurora replica lag is normally under 100 ms and is
    /// measured on storage apply, so an idle writer does not grow it and it needs no byte figure; 30 s of stale reads is a real problem.</summary>
    public const double AuroraReplicaLagSeconds = 30;

    /// <summary>#12274: a volume low on free space, judged on the shared Low Disk bars. One finding per volume.</summary>
    public const string StorageLowMetric = "PostgreSQL Low Storage";

    /// <summary>#12274: consecutive collections a volume must stand under the bars before the alert pages, so one sample while a vacuum full or an index build holds its temporary files pages nothing.</summary>
    public const int StorageBreachSamples = 3;

    /// <summary>#12274: consecutive collections over the bars before a standing low storage alert closes.</summary>
    public const int StorageClearSamples = 2;

    /// <summary>#12274: the title of the notice that closes <see cref="StorageLowMetric"/> for a volume.</summary>
    public const string StorageLowClearedTitle = StorageLowMetric + " Cleared";

    /// <summary>#12274: the free-space floor, in GB, of an RDS, Aurora or Azure volume. It replaces the shared GB knob there because the managed volume is not a disk the operator sized against that knob: 10 GB is
    /// the free space at which RDS storage autoscaling itself starts to grow a volume, so an instance that sits under it has not been able to grow (storage autoscaling is off, or the instance is at its maximum) and
    /// is close to a read-only database. It is the only bar for an instance with storage autoscaling on and for Aurora's instance-local storage, neither of which has a fixed size to take a percent of.</summary>
    public const int CloudStorageFloorGb = 10;

    /// <summary>The free-space floor, in GB, of a Cloud SQL disk (#13213). A new instance has 10 GB in all, so the floor of the other clouds would always be met.</summary>
    public const int CloudSqlStorageFloorGb = 5;

    /// <summary>The percent free at which an Azure server goes read-only. Its warning bar is never under this, so a lower or zero <c>lowDiskThresholdPercent</c> cannot hide it.
    /// The other read-only point, 5 GiB free, is under <see cref="CloudStorageFloorGb"/>.</summary>
    public const int AzureReadOnlyFreePercent = 5;

    /// <summary>#12274: the title of the notice that closes <see cref="ConnectionSaturationMetric"/> when the count falls under the warning line.</summary>
    public const string ConnectionSaturationClearedTitle = ConnectionSaturationMetric + " Cleared";

    /// <summary>#12274: the title of the notice that closes <see cref="IdleInTransactionMetric"/> for a database once no session there holds the horizon back past the line.</summary>
    public const string IdleInTransactionClearedTitle = IdleInTransactionMetric + " Cleared";

    /// <summary>
    /// #12052: the one band that pages, spelled as <c>PgSequenceHeadroom.BandCritical</c> spells it (95 percent used, or
    /// under 7 days at the recent rate). The warning band is the analysis result and the read, not a page. Shipped bands,
    /// not a knob.
    /// </summary>
    public const string SequenceCriticalBand = "critical";

    /// <summary>
    /// The exact SQL Server metric string, not a "PostgreSQL "-prefixed one, so a mute rule, history filter or dashboard
    /// built against "Poison Wait" need not know the engine (the #2711 parity reasoning). The shared PoisonWaitEnabled
    /// switch governs both.
    /// </summary>
    public const string PoisonWaitMetric = "Poison Wait";

    /// <summary>
    /// One evaluated finding for the host to turn into an <see cref="AlertOutcome"/>, keeping mute and dedup in the host.
    /// </summary>
    /// <param name="MetricName">Mute-rule and history key.</param>
    /// <param name="Severity">Graded per condition.</param>
    /// <param name="Subject">The database / holder / slot, for the dedup fingerprint.</param>
    /// <param name="CurrentValue">Human-readable current value.</param>
    /// <param name="ThresholdValue">Human-readable threshold breached.</param>
    /// <param name="ShortMessage">One-line body without the server-name prefix, matching the engine's contract.</param>
    /// <param name="NumericCurrentValue">For history charting.</param>
    /// <param name="NumericThresholdValue">Numeric twin.</param>
    /// <param name="Database">The one database the finding is about, null when it is about none.</param>
    public sealed record Finding(
        string MetricName,
        AlertSeverityLevel Severity,
        string Subject,
        string CurrentValue,
        string ThresholdValue,
        string ShortMessage,
        double? NumericCurrentValue,
        double? NumericThresholdValue,
        string? Database = null)
    {
        /// <summary>The alert's detail text: the short message, and the line a mute form reads the database (#14626), or the slot, holder
        /// or job of an alert without one (#14637), from.</summary>
        public string DetailText =>
            !string.IsNullOrEmpty(Database) ? ShortMessage + "\n  Database: " + Database
            : MetricName is SlotRetentionMetric or XminHorizonMetric or CronJobFailedMetric ? ShortMessage + "\n  Subject: " + Subject
            : ShortMessage;
    }

    /// <summary>
    /// Evaluates every predictor. Returns findings worst-first so a host that caps delivery keeps the ones
    /// that matter. An empty list is the healthy case and must not be confused with "not evaluated".
    /// </summary>
    public static List<Finding> Evaluate(
        IReadOnlyList<PostgresWraparoundAlertInfo>? wraparound,
        PostgresXminHorizonAlertInfo? xmin,
        IReadOnlyList<PostgresSlotAlertInfo>? slots,
        IReadOnlyList<PostgresSequenceAlertInfo>? sequences = null,
        PostgresArchiverAlertInfo? archiver = null,
        IReadOnlyList<PostgresCronFailureAlertInfo>? cronFailures = null)
    {
        var findings = new List<Finding>();

        if (wraparound is not null)
        {
            foreach (var db in wraparound)
            {
                var finding = EvaluateWraparound(db);
                if (finding is not null)
                {
                    findings.Add(finding);
                }
            }
        }

        var xminFinding = EvaluateXmin(xmin);
        if (xminFinding is not null)
        {
            findings.Add(xminFinding);
        }

        if (slots is not null)
        {
            foreach (var slot in slots)
            {
                var finding = EvaluateSlot(slot);
                if (finding is not null)
                {
                    findings.Add(finding);
                }
            }
        }

        if (sequences is not null)
        {
            foreach (var sequence in sequences)
            {
                var finding = EvaluateSequence(sequence);
                if (finding is not null)
                {
                    findings.Add(finding);
                }
            }
        }

        var archiverFinding = EvaluateArchiver(archiver);
        if (archiverFinding is not null)
        {
            findings.Add(archiverFinding);
        }

        if (cronFailures is not null)
        {
            foreach (var job in cronFailures)
            {
                findings.Add(EvaluateCronFailure(job));
            }
        }

        findings.Sort((a, b) => b.Severity.CompareTo(a.Severity));
        return findings;
    }

    /// <summary>
    /// #12096: a WAL archiver that failed since the last snapshot, or a <c>.ready</c> backlog over the line on two snapshots.
    /// Critical when both, since failing with WAL piling up fills the volume and stops the server. Either alone is Warning. A
    /// backlog on the newest snapshot alone is a write burst and neither pages nor escalates.
    /// </summary>
    public static Finding? EvaluateArchiver(PostgresArchiverAlertInfo? archiver)
    {
        if (archiver is null)
        {
            return null;
        }

        var failing = archiver.FailuresSinceLast > 0;
        var backlogged = archiver.ReadyFiles is long ready && ready >= ArchiveBacklogReadyFiles
            && archiver.PreviousReadyFiles is long previous && previous >= ArchiveBacklogReadyFiles;
        if (!failing && !backlogged)
        {
            return null;
        }

        var severity = failing && backlogged ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
        var failedWal = archiver.LastFailedWal is { Length: > 0 } wal ? $" Last failed segment {wal}." : "";
        var backlogText = archiver.ReadyFiles is long r
            ? $"{r.ToString("N0", CultureInfo.InvariantCulture)} WAL files wait to be archived"
            : "the archive backlog could not be read";
        var failureText = failing
            ? $"failed {archiver.FailuresSinceLast.ToString("N0", CultureInfo.InvariantCulture)} time(s) since the last snapshot"
            : "has not failed since the last snapshot";
        var body = $"The WAL archiver {failureText}, and {backlogText}.{failedWal} "
            + "WAL that is not archived stays in pg_wal, which fills the volume and stops the server. Check the archive_command's own output and the destination it writes to. "
            + PgWalFileText.NeverDelete;

        return new Finding(
            WalArchivingMetric,
            severity,
            "archiver",
            string.Create(CultureInfo.InvariantCulture,
                $"{archiver.FailuresSinceLast:N0} failures since the last snapshot, {(archiver.ReadyFiles is long rf ? rf.ToString("N0", CultureInfo.InvariantCulture) : "unknown")} files waiting"),
            string.Create(CultureInfo.InvariantCulture, $"any failure, or {ArchiveBacklogReadyFiles:N0} files waiting on two snapshots in a row"),
            body,
            archiver.ReadyFiles ?? archiver.FailuresSinceLast,
            ArchiveBacklogReadyFiles);
    }

    /// <summary>
    /// #12274: connections at the newest sample against the usable ceiling. Warning from <see cref="ConnectionWarningPercent"/>, Critical from <see cref="ConnectionCriticalPercent"/>.
    /// Null for a read that did not answer (the host freezes a standing alert on that, see <see cref="PostgresReadStatus"/>) and for a ceiling that is not positive, which describes no running server.
    /// </summary>
    public static Finding? EvaluateConnectionSaturation(PostgresConnectionSaturationRead? read)
    {
        if (read is null || read.Status != PostgresReadStatus.Ok || read.UsableCeiling <= 0 || read.Percent < ConnectionWarningPercent)
        {
            return null;
        }

        var critical = read.Percent >= ConnectionCriticalPercent;
        var threshold = critical ? ConnectionCriticalPercent : ConnectionWarningPercent;
        var percentText = read.Percent.ToString("0.#", CultureInfo.InvariantCulture);
        var body = string.Create(CultureInfo.InvariantCulture,
            $"{read.Backends:N0} backends of {read.UsableCeiling:N0} usable connections ({percentText}%), where usable is {read.CeilingSource}. ")
            + "At the ceiling the server refuses new connections from every role that is not reserved. Find what holds the connections (idle sessions, a pool sized past the limit) or raise max_connections, which takes a restart.";
        return new Finding(
            ConnectionSaturationMetric,
            critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
            "connections",
            string.Create(CultureInfo.InvariantCulture, $"{percentText}% ({read.Backends:N0} of {read.UsableCeiling:N0})"),
            string.Create(CultureInfo.InvariantCulture, $"{threshold:0}%"),
            body,
            read.Percent,
            threshold);
    }

    /// <summary>
    /// #12274: one Warning per database that has a session idle in a transaction for <see cref="IdleInTransactionMinutes"/> or more AND holding back the vacuum horizon (a positive horizon age;
    /// -1 means the session pins nothing). The finding names the database's worst holder and how many there are. Empty for a read that did not answer.
    /// </summary>
    public static List<Finding> EvaluateIdleInTransaction(PostgresIdleInTransactionRead? read)
    {
        var findings = new List<Finding>();
        if (read is null || read.Status != PostgresReadStatus.Ok)
        {
            return findings;
        }

        foreach (var holder in read.Holders)
        {
            if (holder.IdleMinutes < IdleInTransactionMinutes || holder.HorizonAge <= 0 || holder.HolderCount <= 0)
            {
                continue;
            }

            var who = string.Create(CultureInfo.InvariantCulture,
                $"pid {holder.Pid} ({(string.IsNullOrEmpty(holder.User) ? "unknown login" : holder.User)}, {(string.IsNullOrEmpty(holder.App) ? "no application name" : holder.App)})");
            var more = holder.HolderCount > 1 ? string.Create(CultureInfo.InvariantCulture, $" {holder.HolderCount - 1:N0} more session(s) in this database hold it back too.") : "";
            var body = string.Create(CultureInfo.InvariantCulture,
                $"{who} has been idle in a transaction for {holder.IdleMinutes:N0} minutes in {holder.Database} and holds back the vacuum horizon ({holder.HorizonAge:N0} transactions behind).{more} ")
                + "Vacuum cannot remove rows newer than its snapshot, so tables bloat until the transaction ends. Have the application commit or roll back, or end the session with pg_terminate_backend, and set idle_in_transaction_session_timeout.";
            findings.Add(new Finding(
                IdleInTransactionMetric,
                AlertSeverityLevel.Warning,
                holder.Database,
                string.Create(CultureInfo.InvariantCulture, $"{holder.IdleMinutes:N0} min, pid {holder.Pid}, {holder.HolderCount:N0} holder(s)"),
                string.Create(CultureInfo.InvariantCulture, $"{IdleInTransactionMinutes} min"),
                body,
                holder.IdleMinutes,
                IdleInTransactionMinutes,
                holder.Database));
        }

        return findings;
    }

    /// <summary>
    /// #12274: one Warning per standby behind on bytes and age, or missing from the newest samples. Primary and CloudWatch use
    /// <see cref="ReplicationLagBytes"/> and <see cref="ReplicationLagSeconds"/> plus apply delay. On the standby itself any bytes
    /// plus the age fire. Age alone is silent there: an idle primary leaves a replay age that only grows. Aurora (#12303) is judged
    /// on apply lag age alone (<see cref="AuroraReplicaLagSeconds"/>). No Critical band. Empty when the read did not answer.
    /// </summary>
    public static List<Finding> EvaluateReplicationLag(PostgresReplicationLagRead? read)
    {
        var findings = new List<Finding>();
        if (read is null || read.Status != PostgresReadStatus.Ok)
        {
            return findings;
        }

        foreach (var standby in read.Standbys)
        {
            if (standby.Missing)
            {
                findings.Add(new Finding(
                    ReplicationLagMetric,
                    AlertSeverityLevel.Warning,
                    standby.Standby,
                    "missing from the newest samples",
                    "present",
                    $"{standby.Standby} was seen on this primary recently and is absent from most of the newest samples, so it is stalled or disconnected. Check the standby's WAL receiver and the network between the servers, then pg_stat_replication on the primary. Its replication slot, if it has one, keeps WAL on the primary while it is away.",
                    1,
                    0));
                continue;
            }

            /* #12303: Aurora's lag is storage apply, which does not grow on an idle writer, and its replicas are not in the writer's pg_replication_stats, so no byte figure exists to pair with. */
            if (standby.Source is PostgresReplicationLagSources.Aurora or PostgresReplicationLagSources.AuroraCluster)
            {
                if (standby.Seconds is { } auroraSeconds && auroraSeconds >= AuroraReplicaLagSeconds)
                {
                    var who = string.Equals(standby.Source, PostgresReplicationLagSources.AuroraCluster, StringComparison.Ordinal)
                        ? $"the most-lagged reader of cluster {standby.Standby}"
                        : $"Aurora reader {standby.Standby}";
                    findings.Add(new Finding(
                        ReplicationLagMetric,
                        AlertSeverityLevel.Warning,
                        standby.Standby,
                        string.Create(CultureInfo.InvariantCulture, $"{auroraSeconds:N0} s replica lag"),
                        string.Create(CultureInfo.InvariantCulture, $"{AuroraReplicaLagSeconds:0} s"),
                        string.Create(CultureInfo.InvariantCulture,
                            $"{who} is {auroraSeconds:N0} s behind the writer on each of the newest samples (from the cloud provider's Aurora replica lag, which is normally under 100 ms). ")
                        + "Reads from a lagging reader are stale by that much. Check the reader's load and long-running queries on it, and the writer's write volume.",
                        auroraSeconds,
                        AuroraReplicaLagSeconds));
                }

                continue;
            }

            var bytesBar = string.Equals(standby.Source, PostgresReplicationLagSources.Standby, StringComparison.Ordinal) ? 1 : ReplicationLagBytes;
            var secondsBar = ReplicationLagSeconds + Math.Max(0, standby.ApplyDelaySeconds);
            if (standby.Bytes is not { } bytes || standby.Seconds is not { } seconds || bytes < bytesBar || seconds <= secondsBar)
            {
                continue;
            }

            var gb = bytes / 1024.0 / 1024.0 / 1024.0;
            var sourceText = standby.Source switch
            {
                PostgresReplicationLagSources.Standby => "from the standby's own replay state",
                PostgresReplicationLagSources.CloudWatch => "from the cloud provider's replica lag, with the primary's WAL bytes behind as the byte figure",
                _ => "from the primary's replication view",
            };
            findings.Add(new Finding(
                ReplicationLagMetric,
                AlertSeverityLevel.Warning,
                standby.Standby,
                string.Create(CultureInfo.InvariantCulture, $"{gb:0.#} GB behind, {seconds:N0} s replay age"),
                string.Create(CultureInfo.InvariantCulture, $"{bytesBar / 1024.0 / 1024.0 / 1024.0:0.#} GB and {secondsBar:0} s"),
                string.Create(CultureInfo.InvariantCulture,
                    $"{standby.Standby} is at least {gb:0.#} GB of WAL behind and its last replayed transaction is {seconds:N0} s old on each of the newest samples ({sourceText}). ")
                + "Unreplayed WAL is held on the primary, so a standby that stays behind fills its disk, and it cannot serve reads or be promoted without waiting. Check the standby's replay (a long query holding back replay, a paused replay, a slow disk) and the network.",
                bytes,
                bytesBar));
        }

        return findings;
    }

    /// <summary>#12875: one Critical when no member of the newest snapshot is a leader. Empty when the read did not answer.</summary>
    public static List<Finding> EvaluatePatroniNoLeader(PostgresPatroniRead? read)
    {
        if (read is null || read.Status != PostgresReadStatus.Ok
            || read.Members.Any(m => !m.Gone && m.Role is "leader" or "standby_leader" or "promoted"))
        {
            return [];
        }

        var body = $"No member of cluster {read.Scope} is the leader. Run patronictl list, then check the members' services and logs, and the DCS."
            + (read.Paused ? PatroniPausedText : "");
        return [new Finding(PatroniNoLeaderMetric, AlertSeverityLevel.Critical, read.Scope, "no leader", "a leader", body, 0, 1)];
    }

    /// <summary>#12875: one Warning per member that is in a failed state or gone. Empty when the read did not answer.</summary>
    public static List<Finding> EvaluatePatroniMemberDown(PostgresPatroniRead? read)
    {
        var findings = new List<Finding>();
        if (read is null || read.Status != PostgresReadStatus.Ok)
        {
            return findings;
        }

        foreach (var member in read.Members)
        {
            if (!member.Gone && s_patroniUpStates.Contains(member.State ?? ""))
            {
                continue;
            }

            var seen = member.Gone ? "is no longer listed" : $"is in state '{member.State}'";
            var body = $"{member.Name} {seen} in cluster {read.Scope}. Run patronictl list, then check the member's service and log, and the DCS."
                + (read.Paused ? PatroniPausedText : "");
            findings.Add(new Finding(
                PatroniMemberDownMetric, AlertSeverityLevel.Warning, member.Name,
                member.Gone ? "not listed" : member.State!, "running", body, 1, 0));
        }

        return findings;
    }

    /// <summary>#12844: the subject of a pool. With more than one address set it names the address, so two pools never share a key.</summary>
    public static string PgBouncerSubject(string database, string user, string address, bool manyAddresses) =>
        $"{database} for {user}" + (manyAddresses ? $" on {address}" : "");

    /// <summary>#12844: one finding per pool with a client waiting 10 seconds or more, Critical from 60. Empty when the read did not answer.</summary>
    public static List<Finding> EvaluatePgBouncerWaiting(PostgresPgBouncerRead? read)
    {
        var findings = new List<Finding>();
        if (read is null || read.Status != PostgresReadStatus.Ok)
        {
            return findings;
        }

        foreach (var pool in read.Pools)
        {
            if (pool.ClientsWaiting is not { } waiting || waiting < 1 || pool.MaxWaitUs is not { } waitUs || waitUs < PgBouncerWaitMicroseconds)
            {
                continue;
            }

            var seconds = waitUs / 1_000_000;
            var clients = string.Create(CultureInfo.InvariantCulture, $"{waiting:N0} {(waiting == 1 ? "client waits" : "clients wait")}");
            var body = string.Create(CultureInfo.InvariantCulture,
                $"{clients} for a server connection in pool {pool.Database} for {pool.User}, the longest for {seconds:N0} s.");
            if (read.ManyAddresses)
            {
                body += $" PgBouncer address: {pool.Address}.";
            }

            if (pool.ServersInUse is { } inUse && pool.PoolSize is { } size)
            {
                body += string.Create(CultureInfo.InvariantCulture, $" {inUse:N0} of {size:N0} server connections are in use.");
            }

            if (pool.SharesPort)
            {
                body += " These figures are of one of several PgBouncer processes on this port (so_reuseport).";
            }

            if (pool.Paused == true)
            {
                body += " The database is paused, so no query runs until RESUME.";
            }

            body += " Look for long transactions that hold connections, or raise pool_size.";
            findings.Add(new Finding(
                PgBouncerWaitingMetric,
                waitUs >= PgBouncerCriticalWaitMicroseconds ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                PgBouncerSubject(pool.Database, pool.User, pool.Address, read.ManyAddresses),
                string.Create(CultureInfo.InvariantCulture, $"{waiting:N0} waiting, longest {seconds:N0} s"),
                string.Create(CultureInfo.InvariantCulture, $"{PgBouncerWaitMicroseconds / 1_000_000} s"),
                body,
                seconds,
                PgBouncerWaitMicroseconds / 1_000_000));
        }

        return findings;
    }

    /// <summary>
    /// #12274: one finding per volume under the Low Disk bars (<see cref="PostgresStorageBars"/>), after the excluded-volumes list.
    /// Low when free percent or free GB is under its bar. A volume with no percent (RDS autoscaling, Aurora local storage) is
    /// judged on GB alone. RDS, Aurora and Azure use <see cref="CloudStorageFloorGb"/>, Cloud SQL <see cref="CloudSqlStorageFloorGb"/>, and Azure also <see cref="AzureReadOnlyFreePercent"/>.
    /// </summary>
    public static List<Finding> EvaluateStorage(PostgresStorageRead? read, PostgresStorageBars bars)
    {
        var findings = new List<Finding>();
        if (read is null || read.Status != PostgresReadStatus.Ok)
        {
            return findings;
        }

        foreach (var volume in read.Volumes)
        {
            if (VolumeExclusions.IsExcluded(volume.Volume, bars.ExcludedVolumes))
            {
                continue;
            }

            var azure = volume.Source == PostgresStorageSources.Azure;
            var cloudSql = volume.Source == PostgresStorageSources.CloudSql;
            var cloud = azure || cloudSql || volume.Source is PostgresStorageSources.Rds or PostgresStorageSources.AuroraLocal;
            var freeGb = volume.FreeBytes / 1024.0 / 1024.0 / 1024.0;
            /* A managed volume's warning bar is the fixed floor, but a critical GB bar set above it must still page: the bar is the larger of the two, and a managed volume at or under the critical
               bars is low whether or not it is under the warning bar, so Critical never needs Warning first (#12314). */
            var gbBar = cloud ? Math.Max(cloudSql ? CloudSqlStorageFloorGb : CloudStorageFloorGb, bars.CriticalGb) : bars.WarningGb;
            var percentBar = azure ? Math.Max(AzureReadOnlyFreePercent, bars.WarningPercent) : bars.WarningPercent;
            var critical = (volume.FreePercent is { } cp && bars.CriticalPercent > 0 && cp <= bars.CriticalPercent)
                || (bars.CriticalGb > 0 && freeGb <= bars.CriticalGb);
            var low = (volume.FreePercent is { } p && percentBar > 0 && p < percentBar) || (gbBar > 0 && freeGb < gbBar) || (cloud && critical)
                || (azure && volume.FreePercent <= AzureReadOnlyFreePercent);
            if (!low)
            {
                continue;
            }

            var thresholdText = volume.FreePercent is null
                ? string.Create(CultureInfo.InvariantCulture, $"{gbBar} GB")
                : AlertContextBuilders.FormatLowDiskThreshold(percentBar, gbBar);
            var valueText = volume.FreePercent is { } pct
                ? string.Create(CultureInfo.InvariantCulture, $"{volume.Volume} {pct:F0}% free ({freeGb:F1} GB)")
                : string.Create(CultureInfo.InvariantCulture, $"{volume.Volume} {freeGb:F1} GB free");
            var what = volume.Source switch
            {
                PostgresStorageSources.AuroraLocal =>
                    "This is the instance's local storage, the temporary space sorts, hash spills and temporary tables use, not the cluster volume, which grows by itself. Running out of it fails the queries that spill, and can restart the instance. ",
                PostgresStorageSources.Rds =>
                    "An RDS instance that runs out of storage goes read-only. ",
                PostgresStorageSources.Azure =>
                    "An Azure server goes read-only at 95 percent used or under 5 GiB free, whichever comes first. ",
                PostgresStorageSources.CloudSql =>
                    "Cloud SQL adds storage by itself when automatic storage increase is on. When it is off, or its limit is reached, an instance that runs out of storage is stopped and goes offline. ",
                _ => "A PostgreSQL volume that fills stops writes and can crash the server when it is the WAL volume. ",
            };
            /* Only a self-hosted server lets a person reach the files. */
            var byHand = volume.Source == PostgresStorageSources.HostStats ? " " + PgWalFileText.NeverDelete : "";
            findings.Add(new Finding(
                StorageLowMetric,
                critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                volume.Volume,
                valueText,
                thresholdText,
                what + $"{valueText}, under the {thresholdText} bar on each of the newest samples. Find what is growing (the largest tables and indexes, WAL held by a slot or a failing archiver, temporary files) or add space." + byHand,
                volume.FreePercent ?? freeGb,
                volume.FreePercent is null ? gbBar : percentBar));
        }

        return findings;
    }

    /// <summary>
    /// #12103: a pg_cron job whose run failed. Always a Warning: pg_cron has no retry and a failed run is a missed occurrence, which for a job that keeps something
    /// maintained (a vacuum, a partition roll, a purge) is the start of a problem and not yet an outage. The message is the first line pg_cron stored, which the collector has already cut to 200 characters.
    /// </summary>
    public static Finding EvaluateCronFailure(PostgresCronFailureAlertInfo job)
    {
        ArgumentNullException.ThrowIfNull(job);

        var subject = job.Subject;
        var message = string.IsNullOrWhiteSpace(job.LastMessage) ? "" : $" Last error: {job.LastMessage}";
        var count = job.Failures.ToString("N0", CultureInfo.InvariantCulture);
        return new Finding(
            CronJobFailedMetric,
            AlertSeverityLevel.Warning,
            subject,
            string.Create(CultureInfo.InvariantCulture, $"{count} failed run(s) of [{subject}], the newest ended {job.LastFailureEndUtc:yyyy-MM-dd HH:mm:ss} UTC"),
            "any failed run",
            $"pg_cron job [{subject}] had {count} failed run(s) in the lookback.{message} Read cron.job_run_details on the server for the full error, and the job's command for what it was doing.",
            job.Failures,
            1);
    }

    /// <summary>
    /// #12052: pages on the critical band only, always at Critical: a key that is 95 percent used, or runs out within a week at its
    /// recent rate, is a write outage on a date, and the fix (a wider column) is a rewrite that needs the lead time.
    /// </summary>
    public static Finding? EvaluateSequence(PostgresSequenceAlertInfo sequence)
    {
        ArgumentNullException.ThrowIfNull(sequence);

        if (!string.Equals(sequence.Band, SequenceCriticalBand, StringComparison.Ordinal))
        {
            return null;
        }

        var subject = string.Create(CultureInfo.InvariantCulture,
            $"{sequence.DatabaseName}.{sequence.SchemaName}.{sequence.SequenceName}");
        var owner = sequence.OwnerTable is null
            ? "no owning column"
            : string.Create(CultureInfo.InvariantCulture, $"feeds {sequence.OwnerTable}.{sequence.OwnerColumn}");
        var days = sequence.DaysToExhaustion is { } d
            ? string.Create(CultureInfo.InvariantCulture, $"about {d:N1} days to exhaustion at the recent rate")
            : "no recent rate to project from";
        /* #12052: a tie between an int sequence and its int column is both limits, and widening one alone leaves the other as the end. */
        var limit = sequence.LimitedBy switch
        {
            "column" => "The key column's type ends before the sequence does: widen the column to bigint.",
            "both" => "The sequence and the key column end at the same value: widen the column to bigint and move the sequence with ALTER SEQUENCE ... AS bigint.",
            _ => "The sequence itself is the limit: ALTER SEQUENCE ... AS bigint moves it, then ALTER SEQUENCE ... MAXVALUE raises it if the type change leaves it at the old bound.",
        };

        return new Finding(
            SequenceExhaustionMetric,
            AlertSeverityLevel.Critical,
            subject,
            string.Create(CultureInfo.InvariantCulture, $"{sequence.PercentUsed:N1}% of [{subject}] used"),
            string.Create(CultureInfo.InvariantCulture, $"{PgSequenceCriticalPercent:N0}% used or under {PgSequenceCriticalDays:N0} days left"),
            string.Create(CultureInfo.InvariantCulture,
                $"Sequence [{subject}] ({owner}) is {sequence.PercentUsed:N1}% used, {days}. {limit}"),
            sequence.PercentUsed,
            PgSequenceCriticalPercent,
            sequence.DatabaseName);
    }

    public const double PgSequenceCriticalPercent = 95;
    public const double PgSequenceCriticalDays = 7;

    public static Finding? EvaluateWraparound(PostgresWraparoundAlertInfo db)
    {
        ArgumentNullException.ThrowIfNull(db);

        /* A non-positive setting would make every derived threshold zero and fire on every database forever,
           so a missing or nonsensical value means "cannot judge" rather than "everything is critical". Judged
           per counter now: a server can have a sane autovacuum_freeze_max_age and a broken multixact one. */
        var xidJudgeable = db.AutovacuumFreezeMaxAge > 0;
        var multiJudgeable = db.AutovacuumMultixactFreezeMaxAge > 0;
        if (!xidJudgeable && !multiJudgeable)
        {
            return null;
        }

        /* Each counter against ITS OWN governing setting. Defaults differ by 2x (200M vs 400M), so grading
           MultiXact age against the XID setting warned 2.2x premature. Each also carries its OWN
           FreezingIsKeepingUp (#2689) - a database can have a healthy XID sawtooth and a stuck MultiXact, or
           the reverse, and gating one counter's Warning off the other's recovery would be exactly backwards. */
        var xid = xidJudgeable
            ? Grade(db.XidAge, db.AutovacuumFreezeMaxAge, db.XidFreezingIsKeepingUp, db.XidOverLineIsSustained)
            : null;
        var multi = multiJudgeable
            ? Grade(
                db.MultiXactAge, db.AutovacuumMultixactFreezeMaxAge,
                db.MultiXactFreezingIsKeepingUp, db.MultiXactOverLineIsSustained)
            : null;

        /* The worse breach wins, and "worse" is the relative position, not the raw age — the only comparison
           that means anything when the denominators differ. Severity first so a Critical MultiXact cannot be
           hidden behind a merely-warning XID that happens to have a bigger number. */
        var multiWins = multi is not null
            && (xid is null
                || multi.Value.Severity > xid.Value.Severity
                || (multi.Value.Severity == xid.Value.Severity
                    && db.MultiXactFractionOfSetting > db.XidFractionOfSetting));

        var winner = multiWins ? multi : xid;
        if (winner is null)
        {
            return null;
        }

        var counter = multiWins ? "MultiXact" : "XID";
        var setting = multiWins ? db.AutovacuumMultixactFreezeMaxAge : db.AutovacuumFreezeMaxAge;
        var settingName = multiWins ? "autovacuum_multixact_freeze_max_age" : "autovacuum_freeze_max_age";
        var age = multiWins ? db.MultiXactAge : db.XidAge;
        var (severity, breached, viaCeiling) = winner.Value;
        var critical = severity == AlertSeverityLevel.Critical;
        var pctOfCeiling = 100.0 * age / WraparoundCeiling;

        /* #2689: viaCeiling now applies to BOTH severities (the absolute early-Warning arm as well as the
           absolute Critical arm), so the ceiling fraction quoted has to match whichever one actually fired -
           quoting the Critical fraction on a Warning message would contradict the severity right next to it. */
        var ceilingFraction = critical ? WraparoundCriticalFractionOfCeiling : WraparoundWarningFractionOfCeiling;

        /* #10136: the relative Warning only fires on a sustained run over the line, so its text says how long
           the counter has been there and how far the database still is from the wall (percent of the way and
           the IDs left against the same ceiling the absolute arms use, named for the counter that won: XIDs
           for the XID counter, MultiXact IDs for the MultiXact counter). That is what lets a reader tell a
           counter that stayed over its setting from a routine crossing. The absolute arms and Critical keep
           their text. */
        var unitLabel = multiWins ? "MultiXact IDs" : "XIDs";
        var relativeWarning = !critical && !viaCeiling;
        var overLineFor = multiWins ? db.MultiXactOverLineFor : db.XidOverLineFor;
        var runText = overLineFor is { } run ? FormatRun(run) : "the sustained time";
        var untilWall = Math.Max(0, WraparoundCeiling - age);

        var thresholdValue = viaCeiling
            ? $"{breached:N0} ({ceilingFraction * 100:0.#}% of the 2^31 wraparound space)"
            : critical
                ? $"{breached:N0} (2x {settingName} {setting:N0})"
                : $"{breached:N0} (at {settingName} {setting:N0}, over it for {runText} and not recovering)";

        var currentValue = relativeWarning
            ? $"{counter} age {age:N0} in [{db.DatabaseName}], {pctOfCeiling:0.#}% of the way to wraparound, {untilWall:N0} {unitLabel} left"
            : $"{counter} age {age:N0} in [{db.DatabaseName}]";

        string shortMessage;
        if (critical)
        {
            shortMessage = $"[{db.DatabaseName}] {counter} age {age:N0} is {pctOfCeiling:0.#}% of the way to the "
                + "wraparound wall"
                + (viaCeiling
                    ? ". Past vacuum_failsafe_age, where PostgreSQL abandons its cost limits and skips "
                      + "index cleanup trying to catch up."
                    : $" and past twice {settingName} ({setting:N0}). Autovacuum's own wraparound defence "
                      + "is not keeping up.")
                + " At the wall the server stops accepting writes, and the remedy is hours of vacuuming, so act now.";
        }
        else if (viaCeiling)
        {
            shortMessage = $"[{db.DatabaseName}] {counter} age {age:N0} is {pctOfCeiling:0.#}% of the way to the "
                + "wraparound wall. Already well past the routine vacuum-forcing point on this cluster's own "
                + $"{settingName}. Vacuum now rather than waiting to see if autovacuum keeps pace.";
        }
        else
        {
            shortMessage = $"[{db.DatabaseName}] {counter} age {age:N0} has stayed at or over {settingName} ({setting:N0}), "
                + $"the point where autovacuum forces a wraparound-prevention vacuum, for {runText} and has not come back down "
                + $"since. It is {pctOfCeiling:0.#}% of the way to the wraparound wall with {untilWall:N0} {unitLabel} left. "
                + "Confirm autovacuum is actually keeping up rather than merely running.";
        }

        /* #12133: the database's age says how close, not which table to vacuum. The detail names the oldest relation from the newest
           pg_wraparound_tables capture, or says the list is not collected yet. It is text only: nothing above reads it. */
        shortMessage += " " + WraparoundTopTableDetail(db.TopTable, db.DatabaseName);

        return new Finding(
            WraparoundMetric,
            severity,
            db.DatabaseName,
            currentValue,
            thresholdValue,
            shortMessage,
            age,
            breached,
            db.DatabaseName);
    }

    /// <summary>
    /// #12133: the sentence that names the relation holding a database's wraparound floor: schema.relation, its ages, a temporary relation or the table a TOAST
    /// relation belongs to when set. Never blank: a missing capture reads as not collected yet.
    /// </summary>
    internal static string WraparoundTopTableDetail(PostgresWraparoundTopTable? top, string databaseName)
    {
        if (top is null)
        {
            return $"The tables holding [{databaseName}]'s oldest id are not collected yet (no pg_wraparound_tables capture covers this database), so the culprit list is not available.";
        }

        var name = string.IsNullOrEmpty(top.SchemaName) ? top.RelationName : $"{top.SchemaName}.{top.RelationName}";
        var ages = new List<string>();
        if (top.XidAge is { } xid)
        {
            ages.Add($"XID age {xid:N0}");
        }

        if (top.MultiXactAge is { } multi)
        {
            ages.Add($"MultiXact age {multi:N0}");
        }

        var detail = $"Oldest table: {name}" + (ages.Count > 0 ? $" ({string.Join(", ", ages)})" : "");
        if (top.IsTemp)
        {
            detail += ", a temporary table that autovacuum cannot clean (a crashed session's leftover is the usual cause)";
        }

        if (!string.IsNullOrEmpty(top.OwnerTable))
        {
            detail += $", the TOAST table of {(string.IsNullOrEmpty(top.OwnerSchema) ? top.OwnerTable : top.OwnerSchema + "." + top.OwnerTable)}";
        }

        return detail + $", captured {top.CapturedAtUtc:yyyy-MM-dd HH:mm} UTC.";
    }

    /// <summary>
    /// Grades one counter against its own setting, then ORs in the absolute arms. Returns severity, the breached threshold and
    /// whether it was absolute.
    /// </summary>
    /// <param name="freezingIsKeepingUp">#2689: the counter has come down from its recent peak. Gates the relative Warning only,
    /// since above-setting-but-resetting is the routine sawtooth.</param>
    /// <param name="overLineSustained">#10136: the counter has stayed at or over its setting for the sustained time. Gates the
    /// relative Warning only, so autovacuum has time to win.</param>
    private static (AlertSeverityLevel Severity, long Breached, bool ViaCeiling)? Grade(
        long age, long setting, bool freezingIsKeepingUp, bool overLineSustained)
    {
        var warnAt = (long)(setting * WraparoundWarningFractionOfFreezeMaxAge);
        var criticalAt = (long)(setting * WraparoundCriticalMultipleOfFreezeMaxAge);
        var ceilingCriticalAt = (long)(WraparoundCeiling * WraparoundCriticalFractionOfCeiling);
        var ceilingWarnAt = (long)(WraparoundCeiling * WraparoundWarningFractionOfCeiling);

        /* The absolute arms are checked FIRST and independently: on a cluster tuned past ~1.07B the relative
           arms sit beyond the wall and can never be reached, which is precisely where an alert is needed
           most. Unconditional on FreezingIsKeepingUp - see the constant doc comments for why. */
        if (age >= ceilingCriticalAt)
        {
            return (AlertSeverityLevel.Critical, ceilingCriticalAt, true);
        }

        if (age >= criticalAt)
        {
            return (AlertSeverityLevel.Critical, criticalAt, false);
        }

        if (age >= ceilingWarnAt)
        {
            return (AlertSeverityLevel.Warning, ceilingWarnAt, true);
        }

        return age >= warnAt && overLineSustained && !freezingIsKeepingUp
            ? (AlertSeverityLevel.Warning, warnAt, false)
            : null;
    }

    /// <summary>How long a run over the line has lasted, as "1h 5m" or "45m", for the Warning's text.</summary>
    private static string FormatRun(TimeSpan run)
    {
        var minutes = (long)Math.Floor(run.TotalMinutes);
        return minutes >= 60 ? $"{minutes / 60}h {minutes % 60}m" : $"{minutes}m";
    }

    public static Finding? EvaluateXmin(PostgresXminHorizonAlertInfo? xmin)
    {
        if (xmin is null || xmin.XminAge < XminAgeWarningThreshold)
        {
            return null;
        }

        /* The persistence gate, two arms (#3537). Without any gate this fires on any long-running report,
           which is how an alert earns a mute rule instead of a response.

           The IDENTITY arm is the original: THIS holder won a majority of the collections that recorded
           any holder — the chronic-holder shape, and the arm that can name the thing to kill. Its
           denominator counts holder-bearing collections only (deliberately: see the read adapter), which
           is why it also needs the observation floor — the first holder after quiet hours is 1 win in 1
           observation, and 100% of one sample is not "chronic" however the fraction reads.

           The HORIZON arm covers what the identity fraction structurally cannot see: a horizon pinned
           past the age threshold in a majority of the window's REAL captures while the holder identity
           rotates. Each parade member is individually transient, so no identity fraction ever accumulates
           — but the alert's own claim ("vacuum is reclaiming nothing cluster-wide") is about the horizon,
           not the holder, and it is continuously true. Same majority standard, honest denominator for
           each claim: the identity claim is about the collections that had a holder, the horizon claim is
           about every time the collector looked. A capture count of 0 — an adapter that supplied none, or
           a log write that failed — floors the arm out rather than firing, the conservative default. */
        var identityFractionHolds = xmin.ObservationsTotal > 0
            && (double)xmin.ObservationsHeld / xmin.ObservationsTotal >= XminPersistenceFraction;

        var identityArm = identityFractionHolds && xmin.ObservationsTotal >= XminMinimumObservations;

        var horizonArm = xmin.CapturesInWindow >= XminMinimumObservations
            && (double)xmin.ObservationsAboveThreshold / xmin.CapturesInWindow >= XminPersistenceFraction;

        if (!identityArm && !horizonArm)
        {
            return null;
        }

        var holder = string.IsNullOrWhiteSpace(xmin.Identifier)
            ? xmin.Source
            : $"{xmin.Source}:{xmin.Identifier}";

        if (identityArm)
        {
            return new Finding(
                XminHorizonMetric,
                AlertSeverityLevel.Warning,
                holder,
                $"{xmin.XminAge:N0} transactions held by {holder}",
                $"{XminAgeWarningThreshold:N0} transactions, held in at least "
                    + $"{PercentText.Of(XminPersistenceFraction)} of observations",
                $"Vacuum is reclaiming nothing cluster-wide: {holder} is holding the xmin horizon "
                    + $"{xmin.XminAge:N0} transactions back, in {xmin.ObservationsHeld} of "
                    + $"{xmin.ObservationsTotal} observations. {RemedyFor(xmin.Source)}"
                    + (string.IsNullOrWhiteSpace(xmin.Detail) ? string.Empty : $" ({xmin.Detail})"),
                xmin.XminAge,
                XminAgeWarningThreshold);
        }

        /* Horizon-arm fire. Two shapes reach here, told apart by the identity FRACTION alone (the floor
           is what a freshly-started window cannot yet satisfy): when the fraction holds, the latest
           holder has won the collections that recorded one — a chronic holder observed through a window
           still too young for the identity arm, so it keeps the subject and the naming. When it does not,
           the holders are rotating, and the subject must NOT be the latest member: the incident is the
           horizon, and a per-member subject would sidestep the host's per-subject cooldown to page once
           per parade member. The remedy still names the latest holder's cause — it is the one thing
           currently actionable either way. */
        var rotating = !identityFractionHolds;
        var subject = rotating ? XminRotatingHoldersSubject : holder;
        var holderClause = rotating
            ? $"by a succession of different holders rather than one chronic one. The latest is {holder}"
            : $"by {holder}, the winner in {xmin.ObservationsHeld} of the {xmin.ObservationsTotal} "
                + "collections that recorded a holder";

        return new Finding(
            XminHorizonMetric,
            AlertSeverityLevel.Warning,
            subject,
            $"{xmin.XminAge:N0} transactions held by {subject}",
            $"{XminAgeWarningThreshold:N0} transactions, behind in at least "
                + $"{PercentText.Of(XminPersistenceFraction)} of the window's captures",
            $"Vacuum is reclaiming nothing cluster-wide: the xmin horizon has been at least "
                + $"{XminAgeWarningThreshold:N0} transactions behind in {xmin.ObservationsAboveThreshold} of "
                + $"the window's {xmin.CapturesInWindow} collections, held {holderClause}; it currently "
                + $"stands {xmin.XminAge:N0} back. {RemedyFor(xmin.Source)}"
                + (string.IsNullOrWhiteSpace(xmin.Detail) ? string.Empty : $" ({xmin.Detail})"),
            xmin.XminAge,
            XminAgeWarningThreshold);
    }

    /// <summary>
    /// The four causes look identical by symptom and need completely different fixes, so the alert carries
    /// the fix rather than making the reader go and find out which one it is.
    /// </summary>
    public static string RemedyFor(string? source) => source switch
    {
        "session" => "A backend is idle in transaction. End it, and look at why the application left it open.",
        "replication_slot" => "An inactive replication slot is pinning it. If its consumer is gone, the slot must be dropped.",
        "replication_slot_catalog" => "A logical slot's catalog_xmin is pinning it. Its consumer is not confirming; check the CDC/logical pipeline.",
        "standby_feedback" => "A standby's hot_standby_feedback is pinning it. A long query on the replica, or the feedback setting itself.",
        "prepared_transaction" => "An orphaned prepared transaction is pinning it. COMMIT PREPARED or ROLLBACK PREPARED it.",
        _ => "Unrecognized holder: read pg_stat_activity, pg_replication_slots and pg_prepared_xacts directly.",
    };

    public static Finding? EvaluateSlot(PostgresSlotAlertInfo slot)
    {
        var terminal = slot.WalStatus is "lost" or "unreserved";
        var growing = slot.RetainedWalGrowthBytes > 0;
        var overBytes = slot.RetainedWalBytes >= SlotRetainedWalWarningBytes;

        if (!terminal && !overBytes)
        {
            return null;
        }

        /* Grading. A lost slot has failed, and an unreserved one fails at the next checkpoint. An inactive slot over the byte line and still
           growing is the disk-fill emergency — unbounded by default, so nothing will stop it. Anything
           else over the line is a warning. */
        var severity = terminal || (!slot.IsActive && growing && overBytes)
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

        var gb = slot.RetainedWalBytes / 1024.0 / 1024.0 / 1024.0;
        var growthGb = slot.RetainedWalGrowthBytes / 1024.0 / 1024.0 / 1024.0;

        var body = slot.WalStatus switch
        {
            "lost" => $"Slot [{slot.SlotName}] is LOST. The WAL its consumer needs is gone and the slot "
                    + "cannot resume. It has to be recreated, and its consumer resynchronised.",
            "unreserved" => $"Slot [{slot.SlotName}] is UNRESERVED. The WAL its consumer needs is due for removal "
                          + "at the next checkpoint. A consumer that catches up before then can go on.",
            _ when severity == AlertSeverityLevel.Critical =>
                $"Slot [{slot.SlotName}] is inactive and still accumulating: {gb:N1} GB retained, "
                + $"up {growthGb:N1} GB. WAL retention is unbounded by default "
                + "(max_slot_wal_keep_size = -1), so this fills the volume and stops the server. If the "
                + "consumer is gone, drop the slot.",
            _ => $"Slot [{slot.SlotName}] is retaining {gb:N1} GB of WAL"
               + (growing ? $" and growing ({growthGb:N1} GB this window)" : " (not growing)")
               + $", status {slot.WalStatus ?? "unknown"}, "
               + (slot.IsActive ? "consumer active." : "consumer INACTIVE."),
        };

        return new Finding(
            SlotRetentionMetric,
            severity,
            slot.SlotName,
            terminal
                ? $"wal_status = {slot.WalStatus} on [{slot.SlotName}]"
                : string.Create(CultureInfo.InvariantCulture, $"{gb:N1} GB retained by [{slot.SlotName}]"),
            terminal
                ? "any (wal_status lost: the WAL is gone, unreserved: due for removal at the next checkpoint)"
                : string.Create(CultureInfo.InvariantCulture,
                    $"{SlotRetainedWalWarningBytes / 1024.0 / 1024.0 / 1024.0:N0} GB retained"),
            body,
            slot.RetainedWalBytes,
            terminal ? null : SlotRetainedWalWarningBytes);
    }

    /// <summary>
    /// The PostgreSQL Poison Wait analogue (#2711), one finding per wait event over the bar, worst first.
    /// <para>Outside <see cref="Evaluate"/>: this is an accumulation check whose host holds the Detected/Cleared flag and the #2704
    /// unrefreshed-source-row guard. Per event and not summed: the events have different remedies and the #1140 per-subject
    /// cooldown needs one finding each.</para>
    /// </summary>
    public static List<Finding> EvaluatePoisonWaits(IReadOnlyList<PostgresPoisonWaitAlertInfo>? waits)
    {
        var findings = new List<Finding>();
        if (waits is null)
        {
            return findings;
        }

        foreach (var wait in waits)
        {
            var finding = EvaluatePoisonWait(wait);
            if (finding is not null)
            {
                findings.Add(finding);
            }
        }

        findings.Sort((a, b) =>
        {
            var bySeverity = b.Severity.CompareTo(a.Severity);
            return bySeverity != 0
                ? bySeverity
                : Comparer<double?>.Default.Compare(b.NumericCurrentValue, a.NumericCurrentValue);
        });
        return findings;
    }

    public static Finding? EvaluatePoisonWait(PostgresPoisonWaitAlertInfo wait)
    {
        ArgumentNullException.ThrowIfNull(wait);

        /* Accumulated wait time, normalized to the window: "how many backends were continuously stuck,
           on average". NOT avg-ms-per-wait — the #2711 fleet data shows these events averaging 1-2 ms at
           six-figure volumes, a shape a per-wait average can never see (see the constants block above). */
        var windowMs = PoisonWaitWindowMinutes * 60_000.0;
        var avgWaiters = wait.AccumulatedWaitMs / windowMs;
        if (avgWaiters < PoisonWaitWarningAvgWaiters)
        {
            return null;
        }

        var critical = avgWaiters >= PoisonWaitCriticalAvgWaiters;

        /* #7082: a Warning pages only once the episode has held for two back-to-back windows, 20 minutes
           (PostgreSQL only; SQL Server's THREADPOOL and RESOURCE_SEMAPHORE keep the fast page). The field
           data was an Aurora store where a job on a two-hour schedule produced 8 minute episodes of 1.0 to
           2.4 average backends on IPC:BtreePage and IPC:BufferIo that ended on their own. Two windows are
           measured on the collector's clock (the prior window rides on the read), not counted in sweeps, so
           a sliding window evaluated every sweep cannot satisfy it in 11 minutes. Critical keeps today's rule. */
        if (!critical && wait.PriorWindowAccumulatedWaitMs < PoisonWaitWarningAvgWaiters * windowMs)
        {
            return null;
        }

        return BuildPoisonWaitFinding(wait, avgWaiters, critical);
    }

    /// <summary>
    /// The Warning-level Poison Wait the two-window hold (#7082) is holding back: at or over the Warning bar in the
    /// current window, under the Critical bar, and the earlier window under the Warning bar. The host writes one held
    /// (digest) row per episode and pages nothing. Null otherwise, so a finding <see cref="EvaluatePoisonWait"/> pages is
    /// never also held.
    /// </summary>
    public static Finding? EvaluateHeldPoisonWait(PostgresPoisonWaitAlertInfo wait)
    {
        ArgumentNullException.ThrowIfNull(wait);
        var windowMs = PoisonWaitWindowMinutes * 60_000.0;
        var avgWaiters = wait.AccumulatedWaitMs / windowMs;
        if (avgWaiters < PoisonWaitWarningAvgWaiters
            || avgWaiters >= PoisonWaitCriticalAvgWaiters
            || wait.PriorWindowAccumulatedWaitMs >= PoisonWaitWarningAvgWaiters * windowMs)
        {
            return null;
        }

        return BuildPoisonWaitFinding(wait, avgWaiters, critical: false);
    }

    private static Finding BuildPoisonWaitFinding(PostgresPoisonWaitAlertInfo wait, double avgWaiters, bool critical)
    {
        var windowMs = PoisonWaitWindowMinutes * 60_000.0;
        var breachedAvg = critical ? PoisonWaitCriticalAvgWaiters : PoisonWaitWarningAvgWaiters;
        var subject = PoisonWaitSubject(wait);
        var accumulatedSeconds = wait.AccumulatedWaitMs / 1000;

        return new Finding(
            PoisonWaitMetric,
            critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
            subject,
            string.Create(CultureInfo.InvariantCulture,
                $"{accumulatedSeconds:N0}s of {subject} wait in {PoisonWaitWindowMinutes}m"),
            string.Create(CultureInfo.InvariantCulture,
                $"{breachedAvg * PoisonWaitWindowMinutes * 60:N0}s accumulated over {PoisonWaitWindowMinutes}m "
                + $"(an average of {breachedAvg:0.#} {(breachedAvg == 1 ? "backend" : "backends")} continuously waiting)"),
            string.Create(CultureInfo.InvariantCulture,
                $"[{subject}] {accumulatedSeconds:N0}s of wait accumulated in the last "
                + $"{PoisonWaitWindowMinutes} minutes across {wait.AccumulatedWaits:N0} waits. On average "
                + $"{avgWaiters:N1} {(avgWaiters == 1 ? "backend" : "backends")} continuously stuck. {PoisonWaitRemedyFor(wait.WaitEvent)}"),
            wait.AccumulatedWaitMs,
            breachedAvg * windowMs);
    }

    /// <summary>
    /// The subject string a poison row alerts under: PostgreSQL's own <c>type:event</c> convention, in the stored casing.
    /// One definition, because the host matches read rows back to findings by this exact string for the #2704
    /// collection-time guard, and a drifted twin would disconnect the guard from its findings.
    /// </summary>
    public static string PoisonWaitSubject(PostgresPoisonWaitAlertInfo wait) =>
        $"{wait.WaitType}:{wait.WaitEvent}";

    /// <summary>
    /// The Poison Wait detail text (#7082): the wait type on the line a mute form reads it from, the top three wait events by average
    /// waiting backends, then the top three statements on the alerting event. Without a detail read the short message stands in for
    /// both lists, since an empty section would claim a quiet window.
    /// <para>Statement text arrives at the <c>mcp.dataDetail</c> level and is cut with
    /// <see cref="AlertContextBuilders.TruncateStatement"/>.</para>
    /// </summary>
    public static string BuildPoisonWaitDetailText(PostgresPoisonWaitDetail? detail, string subject, string shortMessage)
    {
        var sb = new System.Text.StringBuilder();
        sb.Append("  Wait Type: ").Append(subject).Append('\n');
        if (detail is null)
        {
            return sb.Append(shortMessage).ToString();
        }

        sb.Append(CultureInfo.InvariantCulture,
            $"  Top wait events, average backends waiting over {PoisonWaitWindowMinutes}m:\n");
        if (detail.TopEvents.Count == 0)
        {
            sb.Append("    none recorded in the window\n");
        }

        foreach (var top in detail.TopEvents)
        {
            sb.Append(CultureInfo.InvariantCulture, $"    {top.WaitType}:{top.WaitEvent}  {top.AvgWaiters:N1}\n");
        }

        if (detail.Statements.Count == 0)
        {
            sb.Append(CultureInfo.InvariantCulture,
                $"  Statements waiting on {subject}: none recorded in the window");
            return sb.ToString();
        }

        sb.Append(CultureInfo.InvariantCulture, $"  Top statements waiting on {subject}:");
        foreach (var statement in detail.Statements)
        {
            var unit = string.Equals(statement.Source, "pg_wait_sampling", StringComparison.Ordinal)
                ? "samples"
                : "captures";
            sb.Append(CultureInfo.InvariantCulture, $"\n    queryid {statement.QueryId} ({statement.Count:N0} {unit})");
            if (!string.IsNullOrWhiteSpace(statement.QueryText))
            {
                sb.Append(": ").Append(AlertContextBuilders.TruncateStatement(statement.QueryText!, 200));
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// The two poison events both present as "everything got slow at once" with different fixes, so the alert carries
    /// the fix, as <see cref="RemedyFor"/> does. Matched case-insensitively because wait-event casing differs between
    /// Aurora majors.
    /// </summary>
    public static string PoisonWaitRemedyFor(string? waitEvent) => waitEvent?.ToLowerInvariant() switch
    {
        "btreepage" => "Backends are queueing on individual B-tree index pages. A hot index insert point "
            + "is serializing them. Sample pg_stat_activity for the statements waiting on this event and "
            + "look at the indexes their writes converge on.",
        "bufferio" => "Backends are stacked behind one another's in-flight page reads. The same pages are "
            + "being demanded faster than storage returns them. Look for a working set outgrowing "
            + "shared_buffers, or a storage latency shift in the I/O statistics.",
        _ => "Sample pg_stat_activity for the statements waiting on this event.",
    };
}
