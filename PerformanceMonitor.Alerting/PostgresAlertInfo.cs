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
/// because the threshold that matters is the server's own setting, not a constant.
/// </summary>
/// <param name="DatabaseName">The database this headroom belongs to.</param>
/// <param name="XidAge">Age of the oldest unfrozen XID (datfrozenxid).</param>
/// <param name="MultiXactAge">Age of the oldest unfrozen MultiXact (datminmxid).</param>
/// <param name="AutovacuumFreezeMaxAge">The server's autovacuum_freeze_max_age, the age at which
/// autovacuum force-starts a wraparound-prevention vacuum.</param>
/// <param name="WindowPeakXidAge">The highest XID age in the same freshness window. 0 means no window data,
/// which <see cref="XidFreezingIsKeepingUp"/> treats as "not recovering" (#2689).</param>
/// <param name="WindowPeakMultiXactAge">The same for MultiXact age.</param>
/// <param name="NewestSampleUtc">#5642: the collection time (UTC) of the row this reading came from.
/// Null when the reader did not supply one.</param>
/// <param name="XidOverLineSinceUtc">When the XID counter's current run at or over its setting began, or the
/// window's first sample when every sample is over the line. Null means no run, which never counts as sustained.</param>
/// <param name="MultiXactOverLineSinceUtc">The same for the MultiXact counter.</param>
/// <param name="TopTable">#12133: the relation with the oldest unfrozen id of <c>WorstCounter</c> in this
/// database, from the newest <c>pg_wraparound_tables</c> capture. Null when there is no capture or no row for
/// this database. It never changes whether the alert fires.</param>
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
/// <param name="Source">Which cause wins: session, replication_slot, replication_slot_catalog,
/// standby_feedback or prepared_transaction. Each needs a different fix, so the alert names it.</param>
/// <param name="Identifier">The specific holder (pid, slot name, gid, replica).</param>
/// <param name="XminAge">How far behind the horizon this holder is holding, in transactions.</param>
/// <param name="ObservationsHeld">Collections in the window that showed this source winning.</param>
/// <param name="ObservationsTotal">Collections in the window that recorded ANY holder. The collector emits no
/// rows when the horizon is unheld, so this is not "collections in the window" for the horizon arm (#3537).</param>
/// <param name="Detail">Free-text state the collector captured (e.g. "state=idle in transaction").</param>
/// <param name="ObservationsAboveThreshold">#3537: collections whose WINNING xmin_age was at or above the
/// warning threshold, holder identity ignored (the horizon arm's numerator). 0 means no window data and keeps
/// that arm quiet.</param>
/// <param name="CapturesInWindow">#3537: how many times the collector captured in the window (the horizon
/// arm's denominator), from the collection log so zero-row captures count. 0 floors the horizon arm out.</param>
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
/// <para>Summed per-interval deltas, because the cumulative counters never reset and a level read means
/// "since instance start".</para>
/// </summary>
/// <param name="WaitType">The wait class as the collector stored it (e.g. "IPC"), in the server's own casing.</param>
/// <param name="WaitEvent">The wait event within that class (e.g. "BtreePage").</param>
/// <param name="AccumulatedWaitMs">Total wait time accrued across the window, from summed
/// <c>delta_wait_time_us</c>. <c>CollectorDeltaCalculator</c> returns 0 for first sightings, resets and gap
/// re-baselines, so this can undercount after a disruption but never spike.</param>
/// <param name="AccumulatedWaits">Total completed waits across the window. Context only, not a threshold input.</param>
/// <param name="NewestCollectionTime">The newest contributing store row's collection_time, so the host can
/// refuse to re-fire on a row it already reported (#2704).</param>
/// <param name="PriorWindowAccumulatedWaitMs">The same accumulation over the ten minutes before this window
/// (#7082). A Warning pages only when this one also averages at least the Warning bar. 0 when nothing was
/// stored in that window, which never confirms a Warning.</param>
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
/// already at the <c>mcp.dataDetail</c> level: null when the level withholds statements or the store has no text.
/// </summary>
/// <param name="Source">Where the count came from: <c>pg_wait_sampling</c> (samples) or
/// <c>pg_session_states</c> (captures).</param>
public sealed record PostgresPoisonWaitStatement(long QueryId, string? QueryText, long Count, string Source);

/// <summary>What the Poison Wait detail text is built from: the top events and the statements for the finding's event.</summary>
public sealed record PostgresPoisonWaitDetail(
    IReadOnlyList<PostgresPoisonWaitTopEvent> TopEvents,
    IReadOnlyList<PostgresPoisonWaitStatement> Statements);

/// <summary>
/// What the poison-wait read hands the PostgreSQL host: the per-event accumulations over the window, and
/// whether the window was observed at all (unwatched is not quiet, #3593), carried by a witness the rows
/// cannot supply (#3653).
/// <para>The collector skips a wait event whose waits delta is zero (#2694), so a quiet event and a stopped
/// collector both read as "no rows". The witness is the collector's own <c>collection_log</c> SUCCESS rows
/// inside the window (<paramref name="CapturesInWindow"/>), which record a zero-row run too (as #3537 does for
/// the xmin horizon). ERROR, ABANDONED, PERMISSIONS and YIELDED runs are not counted. The log write can skip a
/// row, so the count can undercount, which only turns a clear into one more hold.</para>
/// </summary>
/// <param name="Waits">One accumulation per poison event that wrote a row inside the window. Empty is the
/// normal healthy read, and the only read on a non-Aurora target.</param>
/// <param name="CapturesInWindow">How many times the <c>pg_wait_stats</c> collector logged a SUCCESS run
/// inside the window. 0 with no rows is an unobserved window: the host holds standing poison alerts.</param>
public sealed record PostgresPoisonWaitWindow(
    IReadOnlyList<PostgresPoisonWaitAlertInfo> Waits,
    int CapturesInWindow)
{
    /// <summary>The read nothing came back from — what a fake or a failed adapter hands the host.</summary>
    public static PostgresPoisonWaitWindow Unobserved { get; } = new(Array.Empty<PostgresPoisonWaitAlertInfo>(), 0);

    /// <summary>
    /// True when the collector demonstrably ran inside the window (it logged a run or stored a row). False is
    /// collector silence, which must not fire the clear arm (#3282, #3593).
    /// </summary>
    public bool Observed => CapturesInWindow > 0 || Waits.Count > 0;
}

/// <summary>
/// One replication slot's retention risk.
/// </summary>
/// <param name="SlotName">The slot.</param>
/// <param name="WalStatus">reserved / extended / unreserved / lost.</param>
/// <param name="IsActive">Whether anything is currently consuming it.</param>
/// <param name="RetainedWalBytes">WAL held because of this slot.</param>
/// <param name="RetainedWalGrowthBytes">Change across the window. Growth is what makes a large figure an emergency.</param>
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
/// The host grades the stored captures (bands live with <c>get_pg_sequence_capacity</c>). A cycling, unreadable or
/// unbounded sequence has no band and is never handed here.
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
/// #12103: one pg_cron job with a failed run ending inside the lookback, from <c>pg_cron_job_runs</c>. A job id is
/// unique only inside its cron database.
/// </summary>
/// <param name="JobId"><c>cron.job.jobid</c>.</param>
/// <param name="DatabaseName">The cron database the job is scheduled in.</param>
/// <param name="JobName">The job's <c>jobname</c>, null for an unnamed job or a pg_cron older than 1.3.</param>
/// <param name="Failures">Failed runs ending inside the lookback.</param>
/// <param name="LastFailureEndUtc">When the newest ended (UTC). A page is keyed on a failure newer than the last one paged.</param>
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
/// #12096: the WAL archiver of a server with <c>archive_mode</c> on or always, judged on its newest two stored
/// <c>pg_disk_usage</c> snapshots. No finding for a server with archiving off or no counters yet.
/// </summary>
/// <param name="FailuresSinceLast"><c>pg_stat_archiver.failed_count</c> between the two newest snapshots. Zero when the statistics were reset between them or there is no earlier snapshot.</param>
/// <param name="ReadyFiles">The <c>.ready</c> files waiting in <c>archive_status</c> (the real backlog), null when the login cannot list the directory.</param>
/// <param name="LastFailedWal">The segment the archiver last failed on.</param>
/// <param name="LastFailedTime">When that failure was recorded (UTC).</param>
/// <param name="LastArchivedTime">When the archiver last succeeded (UTC), null when it never has since the statistics reset.</param>
/// <param name="NewestSampleUtc">The collection time (UTC) of the snapshot this was judged on.</param>
/// <param name="PreviousReadyFiles">The <c>.ready</c> files at the previous snapshot, null when there is none or it could not list. A backlog pages only when both snapshots are at the line.</param>
public sealed record PostgresArchiverAlertInfo(
    long FailuresSinceLast,
    long? ReadyFiles,
    string? LastFailedWal,
    DateTime? LastFailedTime,
    DateTime? LastArchivedTime,
    DateTime? NewestSampleUtc = null,
    long? PreviousReadyFiles = null);

/// <summary>
/// #12274: whether a stored read answered. Only <see cref="Ok"/> can fire or clear an alert. <see cref="NoSample"/> means
/// nothing was stored inside the freshness window, so a standing alert stays standing (#3653).
/// </summary>
public enum PostgresReadStatus
{
    Ok,
    NoSample,

    /// <summary>#12274: the source the read needs is not set up on the monitored server (the <c>system_stats</c> extension is not created, or its grant is missing), so the collector stores nothing and cannot say the server is healthy. Frozen like <see cref="NoSample"/>.</summary>
    Precondition,
}

/// <summary>
/// #12274: the connection count against the usable ceiling at the newest sample (a current state, not the window peak).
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
/// #12274: one database's sessions idle in a transaction that hold back the vacuum horizon, named by the worst.
/// </summary>
/// <param name="Database">The database the sessions are in (the alert's subject).</param>
/// <param name="Pid">The worst holder's backend pid.</param>
/// <param name="User">The worst holder's login.</param>
/// <param name="App">The worst holder's application name.</param>
/// <param name="IdleMinutes">How long the worst holder has been idle in its transaction.</param>
/// <param name="HorizonAge">The worst holder's horizon age (transactions behind), always positive: age -1 holds nothing back.</param>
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
/// #12274: one standby's lag as the alert judges it, from the newest sample. The host counts consecutive samples
/// through <c>AlertPersistenceGate</c> (as the <c>PG_STANDBY_STALLED</c> fact does) so one in-flight WAL blip does not page.
/// </summary>
/// <param name="Standby">The standby: its <c>application_name</c> (with the client address when set) on a primary, the replica's instance id from CloudWatch, or the monitored standby's own name.</param>
/// <param name="Bytes">WAL bytes behind, or null when the source has no byte figure. A row with no bytes never fires, except Aurora (#12303): age alone is what an idle primary produces on streaming replication.</param>
/// <param name="Seconds">Replay age in seconds, converted once in the adapter (CloudWatch reports seconds or milliseconds), or null when none was stored.</param>
/// <param name="Source"><see cref="PostgresReplicationLagSources"/>: <c>primary</c>, <c>standby</c>, <c>cloudwatch</c>, <c>aurora</c> or <c>aurora-cluster</c>.</param>
/// <param name="Missing">The standby was seen in the lookback and is absent from the newest samples, so no figure describes it now.</param>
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
/// #12274: one volume of the storage alert, from the newest sample. <see cref="TotalBytes"/> and <see cref="FreePercent"/> are null
/// when no honest percent exists: RDS with storage autoscaling on, RDS with no stored allocated size, and Aurora's instance-local storage.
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
