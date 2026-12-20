/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// #12133: the relation that holds a database's wraparound floor, as the newest <c>pg_wraparound_tables</c> capture ranked it by the counter the alert is about
/// (the XID age or the MultiXact age, not the older of the two raw ages). <paramref name="OwnerSchema"/> and <paramref name="OwnerTable"/> name the table a TOAST relation belongs to.
/// </summary>
public sealed record PostgresWraparoundTopTable(
    string? SchemaName,
    string RelationName,
    long? XidAge,
    long? MultiXactAge,
    bool IsTemp,
    string? OwnerSchema,
    string? OwnerTable,
    DateTime CapturedAtUtc);

/// <summary>
/// Freeze headroom for one database. <paramref name="AutovacuumFreezeMaxAge"/> travels with the row
/// because the threshold that matters is the SERVER's own setting, not a constant: a cluster tuned to
/// 1.5 billion is in a very different place at an age of 400 million than a stock one at 200 million.
/// </summary>
/// <param name="DatabaseName">The database this headroom belongs to.</param>
/// <param name="XidAge">Age of the oldest unfrozen XID (datfrozenxid).</param>
/// <param name="MultiXactAge">Age of the oldest unfrozen MultiXact (datminmxid).</param>
/// <param name="AutovacuumFreezeMaxAge">The server's autovacuum_freeze_max_age — the age at which
/// autovacuum force-starts a wraparound-prevention vacuum whether or not the table is otherwise due.</param>
/// <param name="WindowPeakXidAge">The highest XID age observed in the same freshness window this reading
/// came from. 0 means no window data was supplied, which <see cref="XidFreezingIsKeepingUp"/> treats
/// conservatively as "not recovering" rather than silently assuming health (see #2689).</param>
/// <param name="WindowPeakMultiXactAge">The same for MultiXact age.</param>
/// <param name="NewestSampleUtc">#5642: the collection time (UTC) of the row this reading came from, so the alert
/// can say how old its evidence was when it fired. Null when the reader did not supply one.</param>
/// <param name="XidOverLineSinceUtc">When the XID counter's current run at or over its setting began: the
/// collection time of the first sample over the line after the last sample under it, or the window's first sample
/// when every sample in the window is over the line. Null means no run (the counter is under the line, or the
/// reader supplied none), which never counts as sustained.</param>
/// <param name="MultiXactOverLineSinceUtc">The same for the MultiXact counter.</param>
/// <param name="TopTable">#12133: the relation with the oldest unfrozen id of <c>WorstCounter</c> (the counter the alert is about) in this
/// database, from the newest <c>pg_wraparound_tables</c> capture. Null when the server has no capture yet or the capture has no row for this database, and the alert detail then says the
/// culprit list is not collected yet. It never changes whether the alert fires.</param>
public sealed record PostgresWraparoundAlertInfo(
    string DatabaseName,
    long XidAge,
    long MultiXactAge,
    long AutovacuumFreezeMaxAge,
    long AutovacuumMultixactFreezeMaxAge,
    long WindowPeakXidAge = 0,
    long WindowPeakMultiXactAge = 0,
    DateTime? NewestSampleUtc = null,
    DateTime? XidOverLineSinceUtc = null,
    DateTime? MultiXactOverLineSinceUtc = null,
    PostgresWraparoundTopTable? TopTable = null)
{
    /* WorstAge/WorstCounter used to pick by raw age and the evaluator graded the winner against
       autovacuum_freeze_max_age whichever counter it was. That is wrong: the two counters have DIFFERENT
       governing settings — 200,000,000 versus 400,000,000 by default — so a MultiXact age was graded against
       a threshold half the size of its own and warned 2.2x premature, while the alert body printed
       "autovacuum_freeze_max_age N" next to a WorstCounter saying MultiXact. Each counter is now graded
       against its own setting and the worse RELATIVE breach wins, which is the only comparison that means
       anything when the denominators differ. */

    /// <summary>How far this database's XID age has gone toward its own freeze threshold, as a fraction.</summary>
    public double XidFractionOfSetting =>
        AutovacuumFreezeMaxAge > 0 ? (double)XidAge / AutovacuumFreezeMaxAge : 0;

    /// <summary>The same for MultiXacts, against <c>autovacuum_multixact_freeze_max_age</c>.</summary>
    public double MultiXactFractionOfSetting =>
        AutovacuumMultixactFreezeMaxAge > 0 ? (double)MultiXactAge / AutovacuumMultixactFreezeMaxAge : 0;

    /// <summary>Which counter is in the worse position RELATIVE to its own governing setting.</summary>
    public bool MultiXactIsWorse => MultiXactFractionOfSetting > XidFractionOfSetting;

    /// <summary>The age of whichever counter is relatively worse.</summary>
    public long WorstAge => MultiXactIsWorse ? MultiXactAge : XidAge;

    /// <summary>Which counter that is, so the message names the right remedy.</summary>
    public string WorstCounter => MultiXactIsWorse ? "MultiXact" : "XID";

    /// <summary>The setting that governs the relatively-worse counter — the one the message must quote.</summary>
    public long WorstSetting => MultiXactIsWorse ? AutovacuumMultixactFreezeMaxAge : AutovacuumFreezeMaxAge;

    /// <summary>The name of that setting, so the body cannot contradict itself.</summary>
    public string WorstSettingName =>
        MultiXactIsWorse ? "autovacuum_multixact_freeze_max_age" : "autovacuum_freeze_max_age";

    /* #2689: whether autovacuum has actually brought the age back down from its own recent peak, the
       signal that separates a healthy sawtooth (routine, resets every cycle) from a stuck climb (autovacuum
       losing the race). Mirrors DarlingMcpPgWraparoundTools' own derivation (r.FrozenXidAge <
       r.WindowPeakFrozenXidAge) so the alert and the read tool can never disagree about what "keeping up"
       means. A peak of 0 (no window supplied) makes this false — conservative, not optimistic. */

    /// <summary>Whether the XID age has come down from its own peak within the window.</summary>
    public bool XidFreezingIsKeepingUp => XidAge < WindowPeakXidAge;

    /// <summary>The same for MultiXact age.</summary>
    public bool MultiXactFreezingIsKeepingUp => MultiXactAge < WindowPeakMultiXactAge;

    /* #10136: the routine forced vacuum starts when the age reaches the setting, so the first sample over the
       line is normal work. The relative Warning waits for the counter to stay over the line for the shared
       sustained time, measured on the collector's own clock from the first sample of the current run to the
       newest sample. No run start or no newest sample reads as not sustained, the quiet direction. */

    /// <summary>How long the XID counter has been at or over its setting, or null when it is not in a run.</summary>
    public TimeSpan? XidOverLineFor => OverLineFor(XidOverLineSinceUtc);

    /// <summary>The same for the MultiXact counter.</summary>
    public TimeSpan? MultiXactOverLineFor => OverLineFor(MultiXactOverLineSinceUtc);

    /// <summary>Whether the XID counter has stayed over its setting for the shared sustained time.</summary>
    public bool XidOverLineIsSustained => IsSustained(XidOverLineFor);

    /// <summary>The same for the MultiXact counter.</summary>
    public bool MultiXactOverLineIsSustained => IsSustained(MultiXactOverLineFor);

    /// <summary>Whether a run of this length is long enough for the relative Warning.</summary>
    public static bool IsSustained(TimeSpan? overLineFor) =>
        overLineFor is { } run
        && run >= TimeSpan.FromMinutes(PostgresAlertEvaluator.WraparoundWarningSustainedMinutes);

    private TimeSpan? OverLineFor(DateTime? since) =>
        since is { } start && NewestSampleUtc is { } newest && newest >= start ? newest - start : null;
}

/// <summary>
/// The current xmin-horizon holder, with how persistent it has been.
/// </summary>
/// <param name="Source">Which of the four causes wins — session, replication_slot,
/// replication_slot_catalog, standby_feedback or prepared_transaction. They are indistinguishable by
/// symptom and need completely different fixes, so the alert must name it.</param>
/// <param name="Identifier">The specific holder (pid, slot name, gid, replica).</param>
/// <param name="XminAge">How far behind the horizon this holder is holding, in transactions.</param>
/// <param name="ObservationsHeld">How many collections in the window showed this source winning — the
/// chronic-versus-transient discriminator.</param>
/// <param name="ObservationsTotal">Collections in the window that recorded ANY holder — the identity
/// fraction's denominator. The collector emits no rows when the horizon is unheld, so this counts
/// holder-bearing collections only, which is what makes held/total mean "of the times something held it,
/// how often was it this one" — and also why it cannot serve as "collections in the window" for the
/// horizon arm (#3537).</param>
/// <param name="Detail">Free-text state the collector captured (e.g. "state=idle in transaction").</param>
/// <param name="ObservationsAboveThreshold">#3537: collections in the window whose WINNING xmin_age sat at
/// or above the evaluator's warning threshold, holder identity ignored — the horizon arm's numerator. 0
/// (the default) means no window data was supplied and keeps that arm quiet, the conservative
/// fail-direction <see cref="PostgresWraparoundAlertInfo.WindowPeakXidAge"/> already established.</param>
/// <param name="CapturesInWindow">#3537: how many times the collector actually captured in the window —
/// the horizon arm's denominator, sourced from the collection log rather than from the holder table, so
/// quiet (zero-row, healthy) captures count. 0 (the default) reads as "no capture count supplied" and
/// floors the horizon arm out rather than firing.</param>
/// <param name="NewestSampleUtc">#5642: the collection time (UTC) of the winning row this reading came from.</param>
public sealed record PostgresXminHorizonAlertInfo(
    string Source,
    string? Identifier,
    long XminAge,
    int ObservationsHeld,
    int ObservationsTotal,
    string? Detail,
    int ObservationsAboveThreshold = 0,
    int CapturesInWindow = 0,
    DateTime? NewestSampleUtc = null);

/// <summary>
/// Accumulated pressure for one poison wait event over the alert's evaluation window (#2711).
/// <para>Deltas rather than levels, unlike the three Tier 0 records above: the question this alert asks is
/// "how much wait time did this event accrue recently", which only the summed per-interval deltas can
/// answer — the cumulative counters never reset and a level read of them means "since instance start".</para>
/// </summary>
/// <param name="WaitType">The wait class as the collector stored it (e.g. "IPC") — kept for display in the
/// server's own casing, which differs between Aurora majors.</param>
/// <param name="WaitEvent">The wait event within that class (e.g. "BtreePage").</param>
/// <param name="AccumulatedWaitMs">Total wait time accrued across the window, from summed
/// <c>delta_wait_time_us</c>. Safe against instance restarts and counter resets:
/// <c>CollectorDeltaCalculator</c> returns 0 for first sightings, resets and gap re-baselines, so this sum
/// can undercount after a disruption but can never spike from one.</param>
/// <param name="AccumulatedWaits">Total completed waits across the window — context for the message, not a
/// threshold input; the per-wait average is exactly the number this alert must NOT judge by.</param>
/// <param name="NewestCollectionTime">The newest contributing store row's own collection_time — the
/// collector's clock, not the alert sweep's, so the host can refuse to re-fire on a row it has already
/// reported (the #2704 unrefreshed-source-row guard).</param>
/// <param name="PriorWindowAccumulatedWaitMs">The same accumulation over the window BEFORE this one (the
/// ten minutes ending where this window starts), #7082. A Warning pages only when this one also averages at
/// least the Warning bar, so an episode has to hold for two back-to-back windows (20 minutes) on the
/// collector's own clock. It rides on the read, so it needs no memory in the host and a service restart cannot
/// reset it. 0 when nothing was stored in that window, which never confirms a Warning.</param>
public sealed record PostgresPoisonWaitAlertInfo(
    string WaitType,
    string WaitEvent,
    long AccumulatedWaitMs,
    long AccumulatedWaits,
    DateTime NewestCollectionTime,
    long PriorWindowAccumulatedWaitMs = 0);

/// <summary>One wait event in the Poison Wait detail text: its average waiting backends over the window (#7082).</summary>
public sealed record PostgresPoisonWaitTopEvent(string WaitType, string WaitEvent, double AvgWaiters);

/// <summary>
/// One statement seen waiting on the alerting event in the window (#7082). <paramref name="QueryText"/> is
/// ALREADY at the <c>mcp.dataDetail</c> level: the statement as stored, with literals replaced, or null when the
/// level withholds statements or the store has no text for the id.
/// </summary>
/// <param name="Source">Where the count came from: <c>pg_wait_sampling</c> (samples) or
/// <c>pg_session_states</c> (captures).</param>
public sealed record PostgresPoisonWaitStatement(long QueryId, string? QueryText, long Count, string Source);

/// <summary>What the Poison Wait detail text is built from: the top events and the statements for the finding's event.</summary>
public sealed record PostgresPoisonWaitDetail(
    IReadOnlyList<PostgresPoisonWaitTopEvent> TopEvents,
    IReadOnlyList<PostgresPoisonWaitStatement> Statements);

/// <summary>
/// What the poison-wait read hands the PostgreSQL host: the per-event accumulations over the window, AND
/// whether the window was OBSERVED at all — the SQL Server engine's #3593 distinction (unwatched is not
/// quiet), carried on the PostgreSQL side by a witness the rows themselves cannot supply (#3653).
/// <para><b>Why the rows are not their own witness here.</b> On SQL Server an empty poison read is
/// collector silence by construction: <c>wait_stats</c> lands a THREADPOOL row every cycle on any server
/// old enough to fire the alert, so <c>AlertEngine.CheckPoisonWaitsAsync</c> can hold on "zero rows" and
/// clear on "rows, all under the bar". <c>pg_wait_stats</c> does not work that way: since #2694 the
/// collector SKIPS a wait event whose waits delta is zero over a real interval — an idle event writes no
/// row — so a poison event that genuinely went quiet for ten minutes and a collector that stopped
/// delivering both read as "no rows for that subject". Holding on that would never clear a finished storm;
/// clearing on it (the pre-#3653 host) announced "Cleared" on collector silence. The witness has to come
/// from somewhere that records a cycle whether or not it stored a row.</para>
/// <para><b>The witness is the collector's own <c>collection_log</c> SUCCESS rows inside the window</b>
/// (<paramref name="CapturesInWindow"/>) — the same source and the same reasoning the xmin-horizon read
/// took for its denominator in #3537: the log gets a row per run INCLUDING a zero-row run, so a cycle that
/// looked and stored nothing still counts as a look. A run that could not look (ERROR / ABANDONED /
/// PERMISSIONS / YIELDED) is not evidence the event was quiet and is not counted. The log write is
/// failure-isolated and can skip a row, so the count may UNDERCOUNT — which can only turn a clear into a
/// hold for one more sweep, the conservative direction — and any accumulation row is itself proof the
/// collector ran, so <see cref="Observed"/> accepts either.</para>
/// </summary>
/// <param name="Waits">One accumulation per poison event that wrote at least one row inside the window.
/// Empty is the normal healthy read on any target (and the only possible read on a non-Aurora target,
/// whose engine never populates the source).</param>
/// <param name="CapturesInWindow">How many times the <c>pg_wait_stats</c> collector logged a SUCCESS run
/// inside the window. 0 with no rows is an UNOBSERVED window: the host holds every standing poison alert
/// where it is rather than announcing a recovery nobody measured.</param>
public sealed record PostgresPoisonWaitWindow(
    IReadOnlyList<PostgresPoisonWaitAlertInfo> Waits,
    int CapturesInWindow)
{
    /// <summary>The read nothing came back from — what a fake or a failed adapter hands the host.</summary>
    public static PostgresPoisonWaitWindow Unobserved { get; } = new(Array.Empty<PostgresPoisonWaitAlertInfo>(), 0);

    /// <summary>
    /// True when the collector demonstrably ran inside the window — it logged a run, or it stored a row —
    /// so a subject with no row over the bar can honestly be called quiet. False is collector silence: the
    /// host's clear arm must not fire on it (the #3282 rule for a CPU reading that stops arriving; the
    /// SQL Server engine's <c>accumulated.Count > 0</c> arm since #3593).
    /// </summary>
    public bool Observed => CapturesInWindow > 0 || Waits.Count > 0;
}

/// <summary>
/// One replication slot's retention risk.
/// </summary>
/// <param name="SlotName">The slot.</param>
/// <param name="WalStatus">reserved / extended / unreserved / lost — the single most diagnostic column.</param>
/// <param name="IsActive">Whether anything is currently consuming it.</param>
/// <param name="RetainedWalBytes">WAL held because of this slot.</param>
/// <param name="RetainedWalGrowthBytes">Change across the window. Growth is what turns a large figure into
/// an emergency; a flat figure is a consumer that is behind but keeping pace.</param>
/// <param name="InactiveSince">When it went quiet, when the server reports it (PG17+).</param>
/// <param name="NewestSampleUtc">#5642: the collection time (UTC) of this slot's latest row.</param>
public sealed record PostgresSlotAlertInfo(
    string SlotName,
    string? WalStatus,
    bool IsActive,
    long RetainedWalBytes,
    long RetainedWalGrowthBytes,
    DateTime? InactiveSince,
    DateTime? NewestSampleUtc = null);

/// <summary>
/// #12052: one PostgreSQL sequence (and the key column it feeds) that the store graded with its own headroom bands.
/// The grading is done by the host on the stored captures, because the bands live with the read
/// <c>get_pg_sequence_capacity</c> and the analysis result; the alert only decides whether the band pages. A cycling sequence,
/// one the monitoring login cannot read and one with no bounded range have no band and are never handed here.
/// </summary>
/// <param name="DatabaseName">The database the sequence lives in.</param>
/// <param name="SchemaName">The sequence's schema.</param>
/// <param name="SequenceName">The sequence.</param>
/// <param name="OwnerTable">The table whose column the sequence feeds (schema qualified), null for a sequence nothing owns.</param>
/// <param name="OwnerColumn">The owning column, null with no owner.</param>
/// <param name="Band"><c>warning</c> or <c>critical</c>, as <c>PgSequenceHeadroom.Evaluate</c> grades it.</param>
/// <param name="PercentUsed">Percent of the range used, against the nearer end of the sequence and the column type.</param>
/// <param name="DaysToExhaustion">Days left at the recent rate, null when history gives no rate.</param>
/// <param name="LimitedBy"><c>sequence</c> or <c>column</c>.</param>
/// <param name="NewestSampleUtc">The collection time (UTC) of the capture this was judged on.</param>
public sealed record PostgresSequenceAlertInfo(
    string DatabaseName,
    string SchemaName,
    string SequenceName,
    string? OwnerTable,
    string? OwnerColumn,
    string Band,
    double PercentUsed,
    double? DaysToExhaustion,
    string? LimitedBy,
    DateTime? NewestSampleUtc = null);

/// <summary>
/// #12103: one pg_cron job that had a failed run ending inside the alert's lookback, from the stored <c>pg_cron_job_runs</c> run rows. The cron database is the one
/// <c>CREATE EXTENSION pg_cron</c> was accepted in, and a job id is unique only inside it.
/// </summary>
/// <param name="JobId"><c>cron.job.jobid</c>.</param>
/// <param name="DatabaseName">The cron database the job is scheduled in.</param>
/// <param name="JobName">The job's <c>jobname</c>, null for an unnamed job or a pg_cron older than 1.3.</param>
/// <param name="Failures">Failed runs ending inside the lookback.</param>
/// <param name="LastFailureEndUtc">When the newest of them ended (UTC). This is what a page is keyed on: a failure newer than the last one paged.</param>
/// <param name="LastMessage">The first line of the newest failure's return message, as the collector cut it.</param>
public sealed record PostgresCronFailureAlertInfo(
    long JobId,
    string? DatabaseName,
    string? JobName,
    long Failures,
    DateTime LastFailureEndUtc,
    string? LastMessage)
{
    /// <summary>The job as the alert names it: the database and the job id (unique together), with the name when it has one. Also the alert's dedup subject and the key the host finds the sample time by.</summary>
    public string Subject => string.Create(System.Globalization.CultureInfo.InvariantCulture,
        $"{DatabaseName ?? "cron"} job {JobId}{(string.IsNullOrEmpty(JobName) ? "" : $" ({JobName})")}");

    /// <summary>The time the host ages the sample from. Same value as <see cref="LastFailureEndUtc"/>, as the nullable the other Tier 0 infos carry.</summary>
    public DateTime? NewestSampleUtc => LastFailureEndUtc;
}

/// <summary>
/// #12096: the WAL archiver of a server that archives (<c>archive_mode</c> on or always), judged on its newest two stored <c>pg_disk_usage</c> snapshots. The host hands
/// this over only for a server that archives and whose snapshot has the counters, so a server with archiving off, and one the collector has not read yet, give no finding.
/// </summary>
/// <param name="FailuresSinceLast"><c>pg_stat_archiver.failed_count</c> between the two newest snapshots. Zero when the statistics were reset between them or there is no earlier snapshot, where a difference cannot be stated.</param>
/// <param name="ReadyFiles">The <c>.ready</c> files waiting in <c>archive_status</c> (the real backlog), null when the login cannot list the directory.</param>
/// <param name="LastFailedWal">The segment the archiver last failed on.</param>
/// <param name="LastFailedTime">When that failure was recorded (UTC).</param>
/// <param name="LastArchivedTime">When the archiver last succeeded (UTC), null when it never has since the statistics reset.</param>
/// <param name="NewestSampleUtc">The collection time (UTC) of the snapshot this was judged on.</param>
/// <param name="PreviousReadyFiles">The <c>.ready</c> files at the snapshot before the newest one, null when there is no earlier snapshot or it could not list the directory. A backlog pages only when both snapshots are at the line, so a write burst that drains by the next snapshot does not.</param>
public sealed record PostgresArchiverAlertInfo(
    long FailuresSinceLast,
    long? ReadyFiles,
    string? LastFailedWal,
    DateTime? LastFailedTime,
    DateTime? LastArchivedTime,
    DateTime? NewestSampleUtc = null,
    long? PreviousReadyFiles = null);

/// <summary>
/// #12274: whether a stored read answered. Only <see cref="Ok"/> can fire or clear an alert. <see cref="NoSample"/> means the collector stored nothing inside the freshness
/// window (or the settings the read divides by), so a standing alert stays standing and the silence never reads as healthy (#3653). Every PostgreSQL target runs the
/// collectors behind these reads, so there is no "the engine never has the source" status for them.
/// </summary>
public enum PostgresReadStatus
{
    Ok,
    NoSample,

    /// <summary>#12274: the source the read needs is not set up on the monitored server (the <c>system_stats</c> extension is not created, or its grant is missing), so the collector stores nothing and cannot say the server is healthy. Frozen like <see cref="NoSample"/>.</summary>
    Precondition,
}

/// <summary>
/// #12274: the connection count against the usable ceiling at the newest sample (a current state, not the window peak the <c>PG_CONNECTION_SATURATION</c> fact states).
/// </summary>
/// <param name="Status">Whether the read answered.</param>
/// <param name="NewestSampleUtc">The collection time (UTC) of the <c>pg_database_stats</c> instant the count was summed at.</param>
/// <param name="Backends">The sum of <c>numbackends</c> at that instant.</param>
/// <param name="UsableCeiling">The <c>max_connections</c> setting less <c>superuser_reserved_connections</c> and (PostgreSQL 16 and later) <c>reserved_connections</c>.</param>
/// <param name="Percent">Backends over the usable ceiling, as a percent.</param>
/// <param name="CeilingSource">How the ceiling was composed: which settings were subtracted.</param>
public sealed record PostgresConnectionSaturationRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc = null,
    long Backends = 0,
    long UsableCeiling = 0,
    double Percent = 0,
    string CeilingSource = "");

/// <summary>
/// #12274: one database's sessions that sit idle in a transaction and hold back the vacuum horizon, named by the worst of them.
/// </summary>
/// <param name="Database">The database the sessions are in (the alert's subject).</param>
/// <param name="Pid">The worst holder's backend pid.</param>
/// <param name="User">The worst holder's login.</param>
/// <param name="App">The worst holder's application name.</param>
/// <param name="IdleMinutes">How long the worst holder has been idle in its transaction.</param>
/// <param name="HorizonAge">The worst holder's horizon age (transactions behind), always positive here: a session with age -1 holds nothing back and is not a holder.</param>
/// <param name="HolderCount">How many sessions in the database are idle in a transaction past the line and hold back the horizon.</param>
public sealed record PostgresIdleInTransactionHolder(
    string Database,
    int Pid,
    string? User,
    string? App,
    long IdleMinutes,
    long HorizonAge,
    int HolderCount);

/// <summary>
/// #12274: the newest <c>pg_session_states</c> capture's idle-in-transaction holders, worst database first. An empty list on an <see cref="PostgresReadStatus.Ok"/> read is the
/// healthy case: the capture was looked at and nothing held the horizon.
/// </summary>
public sealed record PostgresIdleInTransactionRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    IReadOnlyList<PostgresIdleInTransactionHolder> Holders);

/// <summary>
/// #12274: one standby's lag as the alert judges it. <see cref="Bytes"/> and <see cref="Seconds"/> are the newest sample's. The host counts consecutive samples through <c>AlertPersistenceGate</c>
/// (the consecutive-sample rule of the <c>PG_STANDBY_STALLED</c> fact), so one sample that caught a few bytes of in-flight WAL does not page.
/// </summary>
/// <param name="Standby">The standby: its <c>application_name</c> (with the client address when set) on a primary, the replica's instance id from CloudWatch, or the monitored standby's own name.</param>
/// <param name="Bytes">WAL bytes behind, or null when the source has no byte figure. A row with no bytes never fires, except an Aurora source (#12303): age alone is what an idle primary produces on streaming replication, and Aurora's lag is not that.</param>
/// <param name="Seconds">Replay age in seconds, converted once in the adapter (CloudWatch reports seconds or milliseconds), or null when none was stored.</param>
/// <param name="Source"><see cref="PostgresReplicationLagSources"/>: <c>primary</c>, <c>standby</c>, <c>cloudwatch</c>, <c>aurora</c> or <c>aurora-cluster</c>.</param>
/// <param name="Missing">The standby was seen in the lookback and is absent from the newest samples (stalled or disconnected), so no byte or age figure describes it now.</param>
/// <param name="ApplyDelaySeconds">The standby's <c>recovery_min_apply_delay</c>, added to the age bar as <c>PG_STANDBY_STALLED</c> does.</param>
public sealed record PostgresReplicationLagStandby(
    string Standby,
    long? Bytes,
    double? Seconds,
    string Source,
    bool Missing = false,
    double ApplyDelaySeconds = 0);

/// <summary>#12274: the source names of <see cref="PostgresReplicationLagStandby.Source"/>.</summary>
public static class PostgresReplicationLagSources
{
    public const string Primary = "primary";
    public const string Standby = "standby";
    public const string CloudWatch = "cloudwatch";

    /// <summary>#12303: an Aurora reader's own <c>AuroraReplicaLag</c>, judged on its age alone (<see cref="PostgresAlertEvaluator.AuroraReplicaLagSeconds"/>).</summary>
    public const string Aurora = "aurora";

    /// <summary>#12303: an Aurora cluster's <c>AuroraReplicaLagMaximum</c>, the lag of its most-lagged reader, judged on its age alone like <see cref="Aurora"/>.</summary>
    public const string AuroraCluster = "aurora-cluster";
}

/// <summary>#12274: the replication lag read. An empty <see cref="Standbys"/> on an <see cref="PostgresReadStatus.Ok"/> read is the healthy case.</summary>
public sealed record PostgresReplicationLagRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    IReadOnlyList<PostgresReplicationLagStandby> Standbys);

/// <summary>
/// #12274: one volume of the storage alert, as the newest sample states it. <see cref="TotalBytes"/> and <see cref="FreePercent"/> are null when no honest percent exists: an RDS instance with
/// storage autoscaling on (its size is a ceiling that grows, not a fixed total), an RDS instance whose allocated size is not stored, and Aurora's instance-local storage.
/// </summary>
/// <param name="Volume">The mount point, or <c>RDS storage</c>, or <c>Aurora local storage</c>.</param>
/// <param name="FreeBytes">Free bytes at the newest sample.</param>
/// <param name="TotalBytes">The volume's size, or null when it has no fixed size.</param>
/// <param name="FreePercent">Free bytes over <paramref name="TotalBytes"/>, as a percent, or null with it.</param>
/// <param name="Source"><see cref="PostgresStorageSources"/>.</param>
public sealed record PostgresStorageVolume(string Volume, long FreeBytes, long? TotalBytes, double? FreePercent, string Source);

/// <summary>#12274: the source names of <see cref="PostgresStorageVolume.Source"/>.</summary>
public static class PostgresStorageSources
{
    /// <summary>A mount of a self-hosted server, from <c>pg_host_stats</c> (the <c>system_stats</c> extension).</summary>
    public const string HostStats = "host";

    /// <summary>A plain RDS instance's <c>FreeStorageSpace</c>.</summary>
    public const string Rds = "rds";

    /// <summary>An Aurora instance's <c>FreeLocalStorage</c>: its local temp space, not the cluster volume, which grows by itself.</summary>
    public const string AuroraLocal = "aurora-local";
}

/// <summary>#12274: the storage read. It answers <see cref="PostgresReadStatus.Ok"/> only when at least one volume was read inside the freshness window, so its volumes are never empty.</summary>
public sealed record PostgresStorageRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    IReadOnlyList<PostgresStorageVolume> Volumes);

/// <summary>#12274: the Low Disk bars the storage alert judges against: the shared knobs (<c>lowDiskThresholdPercent</c>, <c>lowDiskThresholdGb</c>, <c>diskCriticalFreePercent</c>, <c>diskCriticalFreeGb</c>) as resolved for the server, and the shared excluded-volumes list.</summary>
public sealed record PostgresStorageBars(
    int WarningPercent, int WarningGb, int CriticalPercent, int CriticalGb, IReadOnlyList<string>? ExcludedVolumes);
