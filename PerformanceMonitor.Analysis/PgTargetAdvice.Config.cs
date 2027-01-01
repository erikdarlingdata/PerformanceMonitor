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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the <c>CONFIG_PG_*</c> checks: the current setting, the evidence that fired, and the value it argues for
/// (the <c>ComposeConfigMaxdop</c> pattern).
/// </summary>
/// <remarks>
/// Composes the convention cards (<c>effective_cache_size</c>, <c>random_page_cost</c>, <c>track_io_timing</c>) and the context
/// keys <c>checkpoint_timeout</c> and <c>wal_compression</c>. <c>CONFIG_PG_SHARED_BUFFERS</c> is in <c>PgTargetAdvice.Buffer.cs</c>
/// and <c>CONFIG_PG_MAX_WAL_SIZE</c> in <c>PgTargetAdvice.Write.cs</c>. Every block names its counter-objective and has no DDL.
/// The static shape names "the default" without a number. <c>effective_cache_size</c> is a planner hint, not memory, so
/// the string appears only in its own card (pinned by <c>PgTargetKnobsTests</c>).
/// </remarks>
public static partial class PgTargetAdvice
{
    private static partial AdviceBlock? ComposeConfig(string key, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        return key switch
        {
            PgTargetFactKeys.ConfigEffectiveCacheSize => ComposeEffectiveCacheSize(factsByKey),
            PgTargetFactKeys.ConfigRandomPageCost => ComposeRandomPageCost(factsByKey),
            PgTargetFactKeys.ConfigTrackIoTiming => ComposeTrackIoTiming(factsByKey),
            PgTargetFactKeys.ConfigCheckpointTimeout => ComposeCheckpointTimeoutContext(factsByKey),
            PgTargetFactKeys.ConfigWalCompression => ComposeWalCompressionContext(factsByKey),
            PgTargetFactKeys.ConfigStatStatementsEviction => ComposeStatementsEviction(factsByKey),
            PgTargetFactKeys.SequenceHeadroom => ComposeSequenceHeadroom(factsByKey),
            PgTargetFactKeys.PendingRestart => ComposePendingRestart(factsByKey),
            PgTargetFactKeys.ConfigHugePages => ComposeHugePages(factsByKey),
            PgTargetFactKeys.JitShare => ComposeJitShare(factsByKey),
            PgTargetFactKeys.SecurityHbaNoPassword or PgTargetFactKeys.SecurityHbaClearPassword or PgTargetFactKeys.SecurityPasswordEncryption
                or PgTargetFactKeys.SecurityUnencryptedSessions or PgTargetFactKeys.SecurityPublicSchemaCreate => ComposeSecurityCheck(key, factsByKey),
            PgTargetFactKeys.StandbyStalled => ComposeStandbyStalled(factsByKey),
            PgTargetFactKeys.StandbyConflicts => ComposeStandbyConflicts(factsByKey),
            PgTargetFactKeys.SyncStandbyMissing => ComposeSyncStandbyMissing(factsByKey),
            PgTargetFactKeys.SubscriptionStalled => ComposeSubscriptionStalled(factsByKey),
            PgTargetFactKeys.InvalidIndex => ComposeInvalidIndex(factsByKey),
            PgTargetFactKeys.DuplicateIndex => ComposeDuplicateIndex(factsByKey),
            PgTargetFactKeys.FkWithoutIndex => ComposeFkWithoutIndex(factsByKey),
            PgTargetFactKeys.WalDirectoryGrowth => ComposeWalDirectoryGrowth(factsByKey),
            PgTargetFactKeys.WalSenderHeadroom => ComposeCapacityHeadroom(PgTargetFactKeys.WalSenderHeadroom, factsByKey),
            PgTargetFactKeys.ReplicationSlotHeadroom => ComposeCapacityHeadroom(PgTargetFactKeys.ReplicationSlotHeadroom, factsByKey),
            PgTargetFactKeys.LockTableHeadroom => ComposeCapacityHeadroom(PgTargetFactKeys.LockTableHeadroom, factsByKey),
            PgTargetFactKeys.BackgroundWorkerHeadroom => ComposeCapacityHeadroom(PgTargetFactKeys.BackgroundWorkerHeadroom, factsByKey),
            PgTargetFactKeys.PreparedTransactionHeadroom => ComposeCapacityHeadroom(PgTargetFactKeys.PreparedTransactionHeadroom, factsByKey),
            PgTargetFactKeys.PreparedTransactionAge => ComposePreparedTransactionAge(factsByKey),
            _ => null,
        };
    }

    /// <summary>The fact metadata keys <see cref="ComposeStandbyStalled"/> reads (#12099). <c>StandbyStalledFinding</c> in the service-side analysis project stamps the fact with them.</summary>
    public const string StandbyReceiverNotStreamingKey = "receiver_not_streaming";
    public const string StandbyReplayPausedKey = "replay_paused";
    public const string StandbyReplayLaggingKey = "replay_lagging";
    public const string StandbyReplayLagSecondsKey = "replay_lag_seconds";

    private static AdviceBlock ComposeStandbyStalled(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.StandbyStalled, out var fact);
        bool Holds(string key) => fact is not null && fact.Metadata.TryGetValue(key, out var v) && v > 0;
        var notStreaming = Holds(StandbyReceiverNotStreamingKey);
        var paused = Holds(StandbyReplayPausedKey);
        var lagging = Holds(StandbyReplayLaggingKey);
        var seconds = fact is not null && fact.Metadata.TryGetValue(StandbyReplayLagSecondsKey, out var s) ? s : (double?)null;

        var causes = new List<string>();
        if (notStreaming) causes.Add("its WAL receiver is not streaming");
        if (paused) causes.Add("WAL replay is paused");
        if (lagging) causes.Add("received WAL has waited " + (seconds is { } age ? $"about {Math.Round(age).ToString("0", CultureInfo.InvariantCulture)} seconds" : "a long time") + " to be replayed");
        var cause = causes.Count == 0 ? "it is not replaying" : string.Join(" and ", causes);

        return new AdviceBlock(
            Headline: $"A standby has stopped replaying: {cause}",
            Investigation:
                "A standby can look healthy from the primary while it applies nothing: a paused replay leaves the receiver streaming, so pg_stat_replication still reads streaming. " +
                "Read get_pg_standby_stats for the receiver status, the pause state, the replay lag in bytes and seconds, and the queries recovery cancelled. " +
                "Seconds behind also grows on a primary with no writes, so it counts here only while received WAL is waiting to be replayed.",
            Remediation:
                (paused ? "Resume replay with pg_wal_replay_resume() if the pause was not intended. " : string.Empty) +
                (notStreaming ? "Check the standby's log for why the receiver stopped, the network path to the primary, and that the primary still has the WAL it needs (a replication slot, or wal_keep_size). " : string.Empty) +
                (lagging ? "If queries on the standby keep cancelling or delaying replay, see the conflict counts in get_pg_standby_stats and the settings max_standby_streaming_delay and hot_standby_feedback. " : string.Empty) +
                "Counter-objective: hot_standby_feedback stops cancels but holds back vacuum on the primary.");
    }

    /// <summary>The fact metadata keys <see cref="ComposeStandbyConflicts"/> reads (#12188): the cancels in the window per kind, the window in hours, and the standby's own settings
    /// (<c>hot_standby_feedback</c> as 1 or 0, the two delays in milliseconds, -1 for "wait forever"). A setting the snapshot does not hold is left off the fact.</summary>
    public const string ConflictTablespaceKey = "confl_tablespace";
    public const string ConflictLockKey = "confl_lock";
    public const string ConflictSnapshotKey = "confl_snapshot";
    public const string ConflictBufferpinKey = "confl_bufferpin";
    public const string ConflictDeadlockKey = "confl_deadlock";
    public const string ConflictLogicalSlotKey = "confl_logicalslot";
    public const string ConflictWindowHoursKey = "window_hours";
    public const string HotStandbyFeedbackKey = "hot_standby_feedback";
    public const string MaxStandbyStreamingDelayMsKey = "max_standby_streaming_delay_ms";
    public const string MaxStandbyArchiveDelayMsKey = "max_standby_archive_delay_ms";

    /// <summary>
    /// #12188: recovery conflicts on a standby, one paragraph per counted kind because each has its own lever. A
    /// setting is suggested as a line only when the standby's own snapshot shows it is not already that value.
    /// </summary>
    private static AdviceBlock ComposeStandbyConflicts(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.StandbyConflicts, out var fact);
        double? Meta(string name) => fact is not null && fact.Metadata.TryGetValue(name, out var v) ? v : null;
        long Count(string name) => Meta(name) is { } v ? (long)v : 0;
        static string N(long v) => v.ToString("#,0", CultureInfo.InvariantCulture);

        var tablespace = Count(ConflictTablespaceKey);
        var lockCancels = Count(ConflictLockKey);
        var snapshot = Count(ConflictSnapshotKey);
        var bufferpin = Count(ConflictBufferpinKey);
        var deadlock = Count(ConflictDeadlockKey);
        var logical = Count(ConflictLogicalSlotKey);
        var total = tablespace + lockCancels + snapshot + bufferpin + deadlock + logical;
        var hours = Meta(ConflictWindowHoursKey);
        var feedback = Meta(HotStandbyFeedbackKey);
        var streamingMs = Meta(MaxStandbyStreamingDelayMsKey);
        var archiveMs = Meta(MaxStandbyArchiveDelayMsKey);

        var counted = new List<string>();
        if (snapshot > 0) counted.Add($"{N(snapshot)} snapshot");
        if (lockCancels > 0) counted.Add($"{N(lockCancels)} lock");
        if (bufferpin > 0) counted.Add($"{N(bufferpin)} buffer pin");
        if (deadlock > 0) counted.Add($"{N(deadlock)} deadlock");
        if (logical > 0) counted.Add($"{N(logical)} active logical slot");
        if (tablespace > 0) counted.Add($"{N(tablespace)} tablespace");
        var window = hours is { } h ? $"in the last {Math.Round(h).ToString("0", CultureInfo.InvariantCulture)} hours" : "in the window";

        /* #12150: with no fact there is no count to state. */
        var headline = fact is null
            ? "Recovery conflicts cancelled queries on a standby"
            : $"Recovery conflicts cancelled {N(total)} {(total == 1 ? "query" : "queries")} on a standby {window}";

        var investigation =
            (fact is null ? "Replay on a standby cancels a query when it needs something the query is using. " : $"By kind: {string.Join(", ", counted)}. ") +
            "Each cancelled query got ERROR: canceling statement due to conflict with recovery, and the application saw a failure that is not its own. " +
            "The counts are summed over every database: the store keeps one total per kind. `get_pg_standby_stats` gives the same cancels with the replay lag. " +
            "On the standby, `SELECT datname, confl_snapshot, confl_lock, confl_bufferpin, confl_deadlock FROM pg_stat_database_conflicts;` splits them by database, " +
            "and the standby's log names the cancelled statement.";

        var remediation = new List<string>();
        if (fact is null || snapshot > 0 || lockCancels > 0)
        {
            var parts = new List<string>();
            if (fact is null || snapshot > 0) parts.Add("A snapshot cancel means primary vacuum removed row versions a standby query still needed");
            if (fact is null || lockCancels > 0) parts.Add((parts.Count == 0 ? "A lock cancel" : "a lock cancel") + " means replay took an ACCESS EXCLUSIVE lock (DDL, or a vacuum truncating a table) that a standby query was holding off");
            var text = string.Join(", ", parts) + ". ";
            /* Feedback keeps row versions, which is what a snapshot cancel needs. A lock cancel is replay's ACCESS EXCLUSIVE lock, which feedback does not prevent, so lock cancels alone get no such line. */
            if (fact is null || snapshot > 0)
            {
                if (feedback is { } fb && fb > 0)
                    text += "hot_standby_feedback is already on, so a snapshot cancel points at feedback that was interrupted (a receiver reconnect, or no physical slot named in primary_slot_name) rather than at the setting. ";
                else
                    text += "Turn on hot_standby_feedback on the standby so the primary keeps the row versions its queries need: " +
                            "`ALTER SYSTEM SET hot_standby_feedback = on; SELECT pg_reload_conf();` (a reload, no restart). " +
                            "Counter-objective: the primary then holds back vacuum for the standby's longest query, so its tables can bloat. ";
            }

            var delaysAt = Math.Max(streamingMs ?? 0, archiveMs ?? 0);
            if (streamingMs is -1 && archiveMs is -1)
                text += "max_standby_streaming_delay and max_standby_archive_delay are both already -1 (replay waits forever), so these cancels come from something other than the delay. ";
            else if (streamingMs is -1 || archiveMs is -1)
            {
                /* Name the one that is -1: the other still ends a wait, and may be the one to raise. */
                var forever = streamingMs is -1 ? "max_standby_streaming_delay" : "max_standby_archive_delay";
                var other = streamingMs is -1 ? "max_standby_archive_delay" : "max_standby_streaming_delay";
                var otherMs = streamingMs is -1 ? archiveMs : streamingMs;
                text += $"{forever} is already -1 (replay waits forever on WAL from that source), so a cancel while replaying it comes from something other than the delay. " +
                        $"{other} is {(otherMs is { } o ? Math.Round(o / 1000).ToString("0", CultureInfo.InvariantCulture) + " s" : "not read")} and still cancels, so raising it is the delay change left. ";
            }
            else if (delaysAt >= 300_000)
                text += $"max_standby_streaming_delay is {(streamingMs is { } s ? Math.Round(s / 1000).ToString("0", CultureInfo.InvariantCulture) + " s" : "unread")} and max_standby_archive_delay is {(archiveMs is { } a ? Math.Round(a / 1000).ToString("0", CultureInfo.InvariantCulture) + " s" : "unread")}, already long, so a longer delay buys little and costs more replay lag. ";
            else
                text += "Or give replay more time before it cancels: raise max_standby_streaming_delay (WAL arriving by streaming) or max_standby_archive_delay (WAL read from an archive), " +
                        $"now {(streamingMs is { } s2 ? Math.Round(s2 / 1000).ToString("0", CultureInfo.InvariantCulture) + " s" : "not read")} and {(archiveMs is { } a2 ? Math.Round(a2 / 1000).ToString("0", CultureInfo.InvariantCulture) + " s" : "not read")}, " +
                        "for example `ALTER SYSTEM SET max_standby_streaming_delay = '5min'; SELECT pg_reload_conf();`. " +
                        "Counter-objective: replay waits for the query, so the standby falls behind by up to that delay. ";
            remediation.Add(text);
        }

        if (fact is null || bufferpin > 0)
            remediation.Add(
                "A buffer pin cancel means a standby query held a pinned page that replay needed to clean. hot_standby_feedback does not prevent it. " +
                "Shorten the long queries on the standby (look for idle in transaction and open cursors in pg_stat_activity there) or give replay more time with the delays above.");

        if (fact is null || deadlock > 0)
            remediation.Add(
                "A deadlock cancel means replay waited on a lock a standby query held while that query waited on replay, and the deadlock check ended the query. " +
                "It is rare and the standby's log names the lock: find the standby sessions that take locks (SELECT ... FOR SHARE, explicit LOCK TABLE) and keep them short.");

        if (fact is null || logical > 0)
            remediation.Add(
                "An active logical slot cancel (PostgreSQL 16 and later) means a logical decoding slot on the standby needed catalog rows the primary removed, and the slot was invalidated. " +
                "Turn on hot_standby_feedback, name a physical slot in primary_slot_name, and check pg_replication_slots on the standby for the invalidation reason.");

        if (tablespace > 0)
            remediation.Add("A tablespace cancel means a tablespace a standby query used for temporary files was dropped on the primary. Recreate the tablespace path or stop using it for temp_tablespaces.");

        return new AdviceBlock(Headline: headline, Investigation: investigation, Remediation: string.Join(" ", remediation));
    }

    /// <summary>The fact metadata keys <see cref="ComposeSyncStandbyMissing"/> reads (#12188): the standbys the setting requires, how many are connected as sync or quorum.
    /// The setting text is the fact's <c>ObjectName</c>.</summary>
    public const string SyncRequiredKey = "required";
    public const string SyncConnectedKey = "connected";

    /// <summary>1 when the server's <c>synchronous_commit</c> makes a commit wait for a standby (<c>on</c>, <c>remote_write</c>, <c>remote_apply</c>), 0 when it does not (<c>off</c>, <c>local</c>). Absent when the snapshot does not hold it.</summary>
    public const string SyncCommitsWaitKey = "commits_wait";

    /// <summary>
    /// #12188: <c>synchronous_standby_names</c> asks for more synchronous standbys than are connected. States the
    /// trade (reconnect, or go async and risk losing commits on failover). With <c>synchronous_commit</c> off or local
    /// no commit waits, and the advice says the implied durability is not in force.
    /// </summary>
    private static AdviceBlock ComposeSyncStandbyMissing(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.SyncStandbyMissing, out var fact);
        double? Meta(string name) => fact is not null && fact.Metadata.TryGetValue(name, out var v) ? v : null;
        var required = Meta(SyncRequiredKey);
        var connected = Meta(SyncConnectedKey);
        var setting = fact?.ObjectName is { Length: > 0 } named ? named : null;
        var commitsDoNotWait = Meta(SyncCommitsWaitKey) is 0;

        var check = "On the primary, `SELECT application_name, state, sync_state FROM pg_stat_replication;` lists who is connected: a name in the setting must match the standby's application_name " +
                    "(set in its primary_conninfo, or cluster_name), and only a streaming standby counts. `get_pg_replication_stats` shows the same rows over time.";
        var settingText = setting is null ? string.Empty : $"The setting is `{setting}`. ";

        if (commitsDoNotWait)
        {
            var offHeadline = required is { } or1 && connected is { } oc
                ? $"{Math.Round(oc).ToString("0", CultureInfo.InvariantCulture)} of {Math.Round(or1).ToString("0", CultureInfo.InvariantCulture)} required synchronous standbys are connected, and synchronous_commit is off or local, so commits do not wait for them"
                : "A synchronous standby is named but not connected, and synchronous_commit is off or local, so commits do not wait for it";
            return new AdviceBlock(
                Headline: offHeadline,
                Investigation:
                    "synchronous_standby_names is set, but synchronous_commit is off or local on the server, so a commit returns before any standby confirms it and nothing waits now. " +
                    settingText + check,
                Remediation:
                    "Bring the named standby back: check its log, the network path and its primary_conninfo. " +
                    "Counter-objective: with synchronous_commit off or local, a failover can lose commits that the application was told were committed, whether or not the standby is connected, " +
                    "so the durability that naming a synchronous standby implies is not in force. " +
                    "If the standby is meant to confirm commits, set synchronous_commit back to on (or remote_write, remote_apply) once it is connected, because with it on and too few standbys every commit would then wait. " +
                    "If it is not, empty synchronous_standby_names: `ALTER SYSTEM SET synchronous_standby_names = ''; SELECT pg_reload_conf();` (a reload, no restart).");
        }

        /* #12150: with no fact there is no setting or count to state. */
        var headline = required is { } r && connected is { } c
            ? $"{Math.Round(c).ToString("0", CultureInfo.InvariantCulture)} of {Math.Round(r).ToString("0", CultureInfo.InvariantCulture)} required synchronous standbys are connected, so commits wait"
            : "A synchronous standby is named but not connected, so commits wait";

        return new AdviceBlock(
            Headline: headline,
            Investigation:
                "With synchronous_standby_names set, a commit does not return until the required standbys confirm it, so with too few connected every writing transaction hangs (wait event SyncRep). " +
                settingText + check,
            Remediation:
                "Bring the named standby back: check its log, the network path and its primary_conninfo. " +
                "You can release the waiting commits now by making the standby asynchronous. " +
                "Counter-objective: until the standby is named again, a commit is no longer confirmed on it, so a failover can lose transactions that the application was told were committed. " +
                "If that is acceptable: `ALTER SYSTEM SET synchronous_standby_names = ''; SELECT pg_reload_conf();` (a reload, no restart, and the waiting commits return). " +
                "To spare only some sessions, `SET synchronous_commit = local` for them instead, which keeps the guarantee for the rest.");
    }

    private static AdviceBlock ComposeJitShare(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.JitShare, out var fact);
        var share = fact?.Value ?? 0;
        var statements = fact is not null && fact.Metadata.TryGetValue(JitShareFinding.StatementsKey, out var n) ? (int)n : 1;
        var jitMs = fact is not null && fact.Metadata.TryGetValue(JitShareFinding.JitTimeMsKey, out var j) ? j : 0;
        var totalMs = fact is not null && fact.Metadata.TryGetValue(JitShareFinding.TotalExecMsKey, out var t) ? t : 0;
        var queryId = fact?.ObjectName is { Length: > 0 } named ? named : "unknown";
        var others = statements > 1 ? $" and {(statements - 1).ToString("#,0", CultureInfo.InvariantCulture)} other " + (statements == 2 ? "statement" : "statements") + " over the same bars" : string.Empty;

        /* #12150: with no fact there is no share, query id or time to state, so the opening names none. */
        return new AdviceBlock(
            Headline: fact is null
                ? "JIT compilation takes a large share of one statement's time"
                : $"JIT compilation takes at least {(share * 100).ToString("0", CultureInfo.InvariantCulture)}% of one statement's time",
            Investigation:
                (fact is null
                    ? "A statement spent a large share of its execution time compiling with JIT in the window. "
                    : $"Statement queryid {queryId} spent {jitMs.ToString("#,0", CultureInfo.InvariantCulture)} ms compiling with JIT out of " +
                      $"{totalMs.ToString("#,0", CultureInfo.InvariantCulture)} ms of execution in the window{others}. ") +
                "JIT is on by default through " +
                "PostgreSQL 18 and compiles a statement whose planner cost passes `jit_above_cost`, so a short statement with a large cost estimate " +
                "pays the compile time on every execution and nothing else in the statistics shows it. `get_pg_top_queries` gives each statement's " +
                $"`jit_time_ms` and `jit_pct_of_exec_time`. The bars ({(JitShareFinding.MinShare * 100).ToString("0", CultureInfo.InvariantCulture)}% of execution time and at least " +
                $"{(JitShareFinding.MinJitMs / 1000).ToString("0", CultureInfo.InvariantCulture)} s of JIT time) are chosen, not measured.",
            Remediation:
                "Raise `jit_above_cost` (the default is 100000) so this statement's plan cost no longer passes it, or turn `jit` off for the role or " +
                "database that runs it (a role-level or database-level SET of `jit = off`). Both are reloadable and need no restart. " +
                "Counter-objective: JIT pays off on long analytic queries over many rows, so a server-wide `jit = off` also removes that benefit. Prefer " +
                "the narrowest scope that covers the statement, then watch `jit_pct_of_exec_time` and the statement's mean time fall.");
    }

    private static AdviceBlock ComposeStatementsEviction(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.ConfigStatStatementsEviction, out var fact);
        var hours = fact is null ? 0 : (int)fact.Value;
        long? maxEntries = fact is not null && fact.Metadata.TryGetValue(EvictionFinding.MaxEntriesKey, out var m) ? (long)m : null;
        var stated = maxEntries is { } current
            ? $"pg_stat_statements.max = {current.ToString("#,0", CultureInfo.InvariantCulture)}"
            : "pg_stat_statements.max is not recorded";
        var example = maxEntries is { } known && known > 0
            ? $" (for example to {(known * 2).ToString("#,0", CultureInfo.InvariantCulture)}, double the current value)"
            : string.Empty;

        return new AdviceBlock(
            Headline: $"pg_stat_statements is evicting statements ({stated})",
            Investigation:
                (fact is null
                    ? $"The module dropped its least-used entries in some of the last {EvictionFinding.WindowHours} hours. "
                    : $"The module dropped its least-used entries in {hours} of the last {EvictionFinding.WindowHours} hours. ") + "Each " +
                "eviction pass removes about 5% of the entries, so rarely-run statements can be missing from Darling's " +
                "totals, and a statement that is evicted and re-admitted counts only from when it came back.",
            Remediation:
                $"Raise `pg_stat_statements.max`{example}. It is a postmaster setting, so it needs a restart. " +
                "On Amazon RDS or Aurora it is a parameter-group change plus a reboot. Counter-objective: the module holds " +
                "its entries in shared memory, so a larger value costs a little more of it.");
    }

    /// <summary>The fact metadata keys <see cref="ComposeSubscriptionStalled"/> reads (#12101): whether the named subscription has no apply worker, and its own apply and sync errors in the window.</summary>
    public const string SubscriptionNoWorkerKey = "no_worker";
    public const string SubscriptionApplyErrorsKey = "apply_errors";
    public const string SubscriptionSyncErrorsKey = "sync_errors";

    private static AdviceBlock ComposeSubscriptionStalled(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.SubscriptionStalled, out var fact);
        double Meta(string key) => fact is not null && fact.Metadata.TryGetValue(key, out var v) ? v : 0;
        var stalled = Math.Max(1, (int)(fact?.Value ?? 1));
        var noWorker = (int)Meta(SubscriptionNoWorkerKey);
        var applyErrors = (long)Meta(SubscriptionApplyErrorsKey);
        var syncErrors = (long)Meta(SubscriptionSyncErrorsKey);
        var name = string.IsNullOrEmpty(fact?.ObjectName) ? "A subscription" : $"Subscription {fact!.ObjectName}";
        var where = string.IsNullOrEmpty(fact?.DatabaseName) ? string.Empty : $" in database {fact!.DatabaseName}";
        var others = stalled > 1 ? $", and {stalled - 1} more {(stalled - 1 == 1 ? "is" : "are")} also affected" : string.Empty;

        var reasons = new List<string>();
        if (noWorker > 0)
            reasons.Add("enabled with no apply worker running");
        if (applyErrors > 0)
            reasons.Add($"{applyErrors.ToString("0", CultureInfo.InvariantCulture)} apply error{(applyErrors == 1 ? string.Empty : "s")} in the window");
        if (syncErrors > 0)
            reasons.Add($"{syncErrors.ToString("0", CultureInfo.InvariantCulture)} table-sync error{(syncErrors == 1 ? string.Empty : "s")} in the window");
        var why = reasons.Count > 0 ? " (" + string.Join(", ", reasons) + ")" : string.Empty;

        return new AdviceBlock(
            Headline: $"{name}{where} {(noWorker == 0 && applyErrors == 0 && syncErrors > 0 ? "cannot finish a table's initial copy" : "is not applying changes")}{why}{others}",
            Investigation:
                "A logical subscription applies the publisher's changes through an apply worker. With no worker the subscriber falls behind and the publisher's replication slot " +
                "keeps WAL until the subscriber returns. A worker restarts after an error and fails again on the same change, which counts an apply error each time, and a table " +
                "that cannot finish its initial copy counts a sync error. Typical causes are a row that violates a constraint on the subscriber, a missing table or column, " +
                "a changed password or pg_hba rule, or a publisher that is down. The error counters exist from PostgreSQL 15, so on an older subscriber only the missing worker shows.",
            Remediation:
                "Read get_pg_subscriptions for each subscription's state, lag and error counts, then the subscriber's server log for the failing change. Fix the cause on the subscriber, " +
                "or skip the failing transaction (the subscription's SKIP option with that transaction's LSN, PostgreSQL 15 and later) only when you accept losing it. A subscription that stays down holds WAL on the publisher, so check " +
                "get_pg_replication_slots on the publisher and drop the slot of a subscription that is gone for good. Counter-objective: re-enabling a subscription that failed with " +
                "disable_on_error set without fixing the cause only repeats the error.");
    }

    /// <summary>The fact metadata keys <see cref="ComposeInvalidIndex"/> reads (#12131): how many invalid indexes are not ready and how many are ready but invalid.</summary>
    public const string InvalidIndexNotReadyKey = "not_ready";
    public const string InvalidIndexReadyKey = "ready_but_invalid";
    /// <summary>A ranked invalid index's own figures (#12131): 1 when it is not ready, and its size in bytes.</summary>
    public const string InvalidIndexFigureNotReady = "not_ready";
    public const string InvalidIndexFigureBytes = "index_bytes";
    /// <summary>1 when the index is attached to a partitioned index: it cannot be dropped on its own, so no DROP INDEX names it (#12640).</summary>
    public const string InvalidIndexFigureAttached = "attached";
    /// <summary>What a ranked invalid index's <see cref="RankedObject.ObjectName"/> puts between the index and its table (#12131): <c>schema.index ON table</c>.</summary>
    public const string InvalidIndexTableSeparator = " ON ";

    private static AdviceBlock ComposeInvalidIndex(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.InvalidIndex, out var fact);
        double Meta(string key) => fact is not null && fact.Metadata.TryGetValue(key, out var v) ? v : 0;
        var invalid = Math.Max(1, (int)(fact?.Value ?? 1));
        var notReady = (int)Meta(InvalidIndexNotReadyKey);
        var readyInvalid = (int)Meta(InvalidIndexReadyKey);
        var first = string.IsNullOrEmpty(fact?.ObjectName) ? "An index" : fact!.ObjectName!;
        var where = string.IsNullOrEmpty(fact?.DatabaseName) ? string.Empty : $" in database {fact!.DatabaseName}";
        var split = new List<string>();
        if (notReady > 0)
            split.Add($"{notReady.ToString("0", CultureInfo.InvariantCulture)} not ready");
        if (readyInvalid > 0)
            split.Add($"{readyInvalid.ToString("0", CultureInfo.InvariantCulture)} ready but invalid");
        var why = split.Count > 0 ? " (" + string.Join(", ", split) + ")" : string.Empty;
        var headline = invalid == 1
            ? $"Index {first}{where} is invalid, left behind by a CREATE INDEX CONCURRENTLY that did not finish{why}"
            : $"{invalid.ToString("0", CultureInfo.InvariantCulture)} indexes are invalid, left behind by CREATE INDEX CONCURRENTLY runs that did not finish{why}, the largest being {first}{where}";

        var named = new List<string>();
        var dropTargets = new List<string>();
        if (fact is not null)
        {
            foreach (var o in fact.Ranked)
            {
                var ready = o.Figures is not null && o.Figures.TryGetValue(InvalidIndexFigureNotReady, out var nr) && nr >= 1
                    ? "not ready, still being built or dead"
                    : "ready but invalid";
                var bytes = o.Figures is not null && o.Figures.TryGetValue(InvalidIndexFigureBytes, out var b) && b >= 0 ? $", {FmtBytes(b)}" : string.Empty;
                named.Add($"{o.DatabaseName ?? "(unknown database)"}: {o.ObjectName} ({ready}{bytes})");
                var cut = o.ObjectName.IndexOf(InvalidIndexTableSeparator, StringComparison.Ordinal);
                if (o.Figures is not null && o.Figures.TryGetValue(InvalidIndexFigureAttached, out var attached) && attached >= 1)
                    dropTargets.Add($"{o.ObjectName} is attached to a partitioned index, so it cannot be dropped on its own: rebuild it with REINDEX INDEX CONCURRENTLY.");
                else
                    dropTargets.Add($"{(string.IsNullOrEmpty(o.DatabaseName) ? string.Empty : $"In {o.DatabaseName}: ")}DROP INDEX CONCURRENTLY {CommandName(cut > 0 ? o.ObjectName[..cut] : o.ObjectName, o.Relation) ?? "<schema>.<index>"};");
            }
        }

        var more = fact is not null && invalid > fact.Ranked.Count && fact.Ranked.Count > 0
            ? $" {(invalid - fact.Ranked.Count).ToString("0", CultureInfo.InvariantCulture)} more are invalid too: get_pg_index_usage lists every one."
            : string.Empty;
        var list = named.Count > 0 ? " Named: " + string.Join("; ", named) + "." : string.Empty;

        return new AdviceBlock(
            Headline: headline,
            Investigation:
                "An index built with CREATE INDEX CONCURRENTLY is marked invalid until the build finishes. When the build fails or is cancelled (a deadlock, a unique violation, " +
                "a lost connection) the index stays behind invalid. The planner never uses it, yet every INSERT, UPDATE and DELETE on the table still maintains it and it still holds " +
                "its disk, so it costs writes and space and returns nothing. A retry of the same CREATE INDEX name fails while it exists. Not ready means the index is not " +
                "accepting new rows yet, so it is still being built or a failed build left it dead. Ready but invalid means it is taking writes but the build never completed " +
                "its validation pass. It counts only when it was invalid in the newest stored sample and in an older sample at least half a collection interval before it, " +
                "so a build that is still running is not reported." + list + more,
            Remediation:
                "First check pg_stat_progress_create_index (and pg_stat_activity) for a CREATE INDEX CONCURRENTLY that is still running on the table: a live build looks the same " +
                "and must be left to finish. Otherwise, in each database, drop the index without blocking writes, unless it is attached to a partitioned index: DROP INDEX CONCURRENTLY <schema>.<index>; then re-run the original " +
                "CREATE INDEX CONCURRENTLY. Counter-objective: DROP INDEX CONCURRENTLY cannot run inside a transaction block and waits for transactions that hold the table open, " +
                "and the rebuild scans the whole table again and takes a full build's I/O. Confirm nothing is waiting on the index it was meant to become." +
                (dropTargets.Count > 0 ? " The named indexes: " + string.Join(" ", dropTargets) : string.Empty));
    }

    /// <summary>Growth in bytes of the WAL directory, newest <c>pg_disk_usage</c> snapshot minus the oldest in the window, below which <c>PG_WAL_DIRECTORY_GROWTH</c> does not fire. unmeasured: chosen, one GiB, the size of the default <c>max_wal_size</c>.</summary>
    public const long WalGrowthMinBytes = 1024L * 1024 * 1024;

    /// <summary>Growth as a fraction of the oldest size below which <c>PG_WAL_DIRECTORY_GROWTH</c> does not fire. unmeasured: chosen, half again, so a large directory that swings with its checkpoint cycle stays quiet.</summary>
    public const double WalGrowthMinFraction = 0.5;

    /// <summary>The fact metadata keys <see cref="ComposeWalDirectoryGrowth"/> reads (#12097): the oldest and newest directory size in bytes, the hours between them, the archiver's <c>.ready</c> backlog (absent when unread) and 1 when the server archives.</summary>
    public const string WalFirstBytesKey = "first_bytes";
    public const string WalLatestBytesKey = "latest_bytes";
    public const string WalSpanHoursKey = "span_hours";
    public const string WalArchiveReadyFilesKey = "archive_ready_files";
    public const string WalArchivingKey = "archiving";
    /// <summary><c>wal_keep_size</c> in bytes, present only when it is above 0 (#13335).</summary>
    public const string WalKeepBytesKey = "wal_keep_bytes";
    /// <summary>#12190: unix seconds of the newest <c>.backup</c> history file seen in pg_wal, a lower bound. Absent when none was seen or pg_wal could not be listed.</summary>
    public const string WalBaseBackupSeenKey = "base_backup_seen_unix";

    /// <summary>The share of the directory's growth that a replication slot must hold beyond the directory's first size to be named as the cause. unmeasured: chosen, half.</summary>
    public const double WalGrowthSlotMinShare = 0.5;

    private static AdviceBlock ComposeWalDirectoryGrowth(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.WalDirectoryGrowth, out var fact);
        double Meta(string key) => fact is not null && fact.Metadata.TryGetValue(key, out var v) ? v : 0;
        var growth = fact?.Value ?? 0;
        var first = Meta(WalFirstBytesKey);
        var latest = Meta(WalLatestBytesKey);
        var hours = Meta(WalSpanHoursKey);
        var archiving = Meta(WalArchivingKey) > 0;
        var backlog = fact is not null && fact.Metadata.TryGetValue(WalArchiveReadyFilesKey, out var ready) ? ready : (double?)null;

        var span = hours > 0 ? $" over {hours.ToString("0.#", CultureInfo.InvariantCulture)} hours" : string.Empty;
        /* #12190: information beside the archiver line, never a finding: the file is a lower bound, and a server without it is not stated as having no backup. */
        var backupLine = fact is not null && fact.Metadata.TryGetValue(WalBaseBackupSeenKey, out var seenUnix)
            ? $" A base backup was seen at {DateTimeOffset.FromUnixTimeSeconds((long)seenUnix).UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} UTC (lower bound): the newest .backup history file in pg_wal. " +
              "A missing file proves nothing, because WAL cleanup removes it and standby or snapshot backups and pgBackRest, Barman or WAL-G leave none."
            : string.Empty;
        /* #12150: with no fact there are no sizes and no archiver state to state, so the headline names no figure and the archiver line says where to read it. */
        var archiveLine = fact is null
            ? "Whether the archiver is the cause is not stored with this finding: get_pg_disk_usage shows its backlog and last failure."
            : !archiving
            ? "Archiving is off, so the archiver is not the cause."
            : backlog is not { } files
                ? "The archiver's backlog could not be checked, because the archive_status folder was not readable: a failing archiver is not ruled out."
            : files > 0
                ? $"The archiver has {files.ToString("0", CultureInfo.InvariantCulture)} segments waiting (.ready files), so it is not keeping up: check get_pg_disk_usage for the last failure."
                : "The archiver has no .ready backlog, so it is keeping up.";

        var keepLine = Meta(WalKeepBytesKey) is var keep && keep > 0
            ? $" wal_keep_size keeps {FmtBytes(keep)} on purpose, and the directory is larger than that."
            : string.Empty;

        /* #12157: the sentence about the two figures is kept only when the block has figures to read, so the no-fact block does not describe numbers it does not print. */
        var figuresNote = fact is null
            ? string.Empty
            : " The two figures are single snapshots, and the directory also swings with the checkpoint cycle, so read the other signals before acting on one pair.";

        var (slotHeadline, slotCause, slotFix) = fact is null ? (string.Empty, string.Empty, string.Empty) : WalGrowthSlotText(facts, growth, latest);

        return new AdviceBlock(
            Headline: fact is null
                ? $"The WAL directory grew past the line: at least {FmtBytes(WalGrowthMinBytes)} and at least {(WalGrowthMinFraction * 100).ToString("0", CultureInfo.InvariantCulture)}% of its oldest size"
                : $"The WAL directory grew by {FmtBytes(growth)}{span}, from {FmtBytes(first)} to {FmtBytes(latest)}{slotHeadline}",
            Investigation:
                "PostgreSQL keeps WAL segments until a checkpoint has passed them and nothing still needs them. A directory that keeps growing means " +
                "something holds segments back: a failing or slow archive_command, a replication slot whose consumer is behind or gone, a large wal_keep_size, " +
                "checkpoints that cannot finish, or a burst of writes under a big max_wal_size. " + slotCause + archiveLine + keepLine + backupLine + figuresNote,
            Remediation:
                slotFix + "Check get_pg_disk_usage for the archiver's failures and backlog, get_pg_replication_slots for a slot that retains WAL, and get_pg_server_config " +
                "for max_wal_size and wal_keep_size. Fix the archive_command or drop an abandoned slot. " + PgWalFileText.NeverDelete +
                " Counter-objective: lowering max_wal_size or wal_keep_size to cap the directory makes checkpoints more frequent and leaves a standby less room to catch up.");
    }

    /// <summary>The headline, cause and fix text for the slot that holds most of the growth. All empty when no slot does: a dropped, lost or unreserved slot keeps no WAL,
    /// and WAL that fits in the directory's first size did not make it grow.</summary>
    private static (string Headline, string Cause, string Fix) WalGrowthSlotText(IReadOnlyDictionary<string, Fact> facts, double growth, double latest)
    {
        var none = (string.Empty, string.Empty, string.Empty);
        if (!facts.TryGetValue(PgTargetFactKeys.SlotRetention, out var slot) || string.IsNullOrEmpty(slot.ObjectName))
            return none;

        var m = slot.Metadata;
        var retained = m.GetValueOrDefault(PgTargetScorer.SlotRetainedBytesKey, slot.Value);
        if (m.GetValueOrDefault(PgTargetScorer.SlotGoneKey) >= 1
            || PgTargetScorer.WalStatusName(m.GetValueOrDefault(PgTargetScorer.SlotWalStatusKey)) is "lost" or "unreserved"
            || retained - (latest - growth) < growth * WalGrowthSlotMinShare)
            return none;

        var name = slot.ObjectName;
        var kind = m.GetValueOrDefault(PgTargetScorer.SlotLogicalKey) >= 1 ? "logical" : "physical";
        var active = m.GetValueOrDefault(PgTargetScorer.SlotActiveKey) >= 1;
        var inactiveFor = !active && m.GetValueOrDefault(PgTargetScorer.SlotInactiveSinceKnownKey) >= 1
            ? $" (inactive for {FmtHours(m.GetValueOrDefault(PgTargetScorer.SlotInactiveHoursKey))})"
            : string.Empty;

        /* The two sizes come from different collectors, so the slot can hold more than the newest directory snapshot shows. */
        var headline = $", and slot [{name}] holds {FmtBytes(retained)} of {(retained > latest ? "WAL" : "it")}";
        var cause = $"The {kind} replication slot [{name}] holds {FmtBytes(retained)} of WAL and its consumer is {(active ? "connected" : "not connected")}{inactiveFor}: this slot accounts for most of the growth. ";
        var fix = active
            ? $"Start with slot [{name}]: its consumer is connected but behind, so find out why it does not keep up. "
            : $"Start with slot [{name}]: if its consumer is gone for good, drop it with SELECT pg_drop_replication_slot('{name}'), and that consumer then needs a resync. Otherwise reconnect the consumer. ";
        return (headline, cause, fix);
    }

    /// <summary>The metadata and ranked figure keys of the index gap facts (#12137). A figure the store did not have is absent, never zero.</summary>
    public const string IndexGapIndexBytesKey = "index_bytes";
    public const string IndexGapCoveringBytesKey = "covering_bytes";
    public const string IndexGapScansKey = "scans";
    public const string IndexGapCoveringScansKey = "covering_scans";
    public const string IndexGapWritesPerDayKey = "writes_per_day";
    public const string IndexGapStatsResetDaysKey = "stats_reset_age_days";
    public const string IndexGapOverlappingKey = "overlapping";
    /// <summary>1 when the index is a partitioned index or the foreign key's table is partitioned: PostgreSQL refuses CONCURRENTLY there, so the advice prints the plain statement (#12137).</summary>
    public const string IndexGapPartitionedKey = "partitioned";
    public const string IndexGapReclaimableBytesKey = "reclaimable_bytes";
    public const string IndexGapTableBytesKey = "table_bytes";
    public const string IndexGapParentChurnKey = "parent_churn_per_day";
    public const string IndexGapLockWaitCapturesKey = "lock_wait_captures";
    public const string IndexGapLockMaxWaitMsKey = "lock_max_wait_ms";
    /// <summary>What a ranked redundant index's name puts between the index and its table, and between the table and the index that covers it (#12137): <c>schema.index ON table COVERED BY covering</c>.</summary>
    public const string IndexGapTableSeparator = " ON ";
    public const string IndexGapCoverSeparator = " COVERED BY ";
    /// <summary>What a ranked foreign key's name puts between its table, its columns and the referenced table (#12137): <c>schema.table (a, b) -&gt; schema.parent</c>.</summary>
    public const string IndexGapColumnsOpen = " (";
    public const string IndexGapReferenceSeparator = ") -> ";

    private static double? Figure(RankedObject o, string key) =>
        o.Figures is not null && o.Figures.TryGetValue(key, out var v) ? v : null;

    private static AdviceBlock ComposeDuplicateIndex(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.DuplicateIndex, out var fact);
        var total = Math.Max(1, (int)(fact?.Value ?? 1));
        var reclaimable = fact is not null && fact.Metadata.TryGetValue(IndexGapReclaimableBytesKey, out var rb) ? rb : (double?)null;
        var first = string.IsNullOrEmpty(fact?.ObjectName) ? "an index" : Humanize(fact!.ObjectName!);
        var where = string.IsNullOrEmpty(fact?.DatabaseName) ? string.Empty : $" in database {fact!.DatabaseName}";
        var headline = fact is null
            ? "An index on a table is redundant: another index there does its job"
            : total == 1
            ? $"Index {first}{where} is redundant: another index on the table does its job"
            : $"{total.ToString("0", CultureInfo.InvariantCulture)} indexes are redundant{(reclaimable is { } r ? $" ({FmtBytes(r)} in all)" : string.Empty)}, the highest scoring being {first}{where}";

        var described = new List<string>();
        var actions = new List<string>();
        var anyPartitioned = false;
        if (fact is not null)
        {
            foreach (var o in fact.Ranked)
            {
                var (index, table, covering) = SplitDuplicate(o.ObjectName);
                var db = string.IsNullOrEmpty(o.DatabaseName) ? "(unknown database)" : o.DatabaseName;
                var bytes = Figure(o, IndexGapIndexBytesKey);
                var coverBytes = Figure(o, IndexGapCoveringBytesKey);
                var scans = Figure(o, IndexGapScansKey);
                var coverScans = Figure(o, IndexGapCoveringScansKey);
                var writes = Figure(o, IndexGapWritesPerDayKey);
                var age = Figure(o, IndexGapStatsResetDaysKey);
                var resetText = age is { } a ? $" since the statistics were reset {FmtDaysAgo(a)}" : " since the statistics were reset";
                var kind = Figure(o, IndexGapOverlappingKey) is >= 1 ? "its key columns are the leading columns of" : "it has the same definition as";
                string Scans(double? n) => n is { } v ? $"{Fmt(v)} scans{resetText}" : "no scan count stored";
                var write = writes is { } w ? $"; its table takes about {Fmt(w)} index-maintaining row changes a day" : string.Empty;
                described.Add(
                    $"{db}: {index} ON {table} ({(bytes is { } b ? FmtBytes(b) : "size unknown")}, {Scans(scans)}{write}) - {kind} {covering} " +
                    $"({(coverBytes is { } cb ? FmtBytes(cb) : "size unknown")}, {Scans(coverScans)})");

                var target = CommandName(index, o.Relation) ?? "<schema>.<index>";
                if (scans is 0)
                {
                    var young = age is { } ya && ya < 7 ? $"{index}: the statistics were reset only {FmtDaysAgo(ya)}, so confirm a full business cycle has run since before you rely on the zero and run this. " : string.Empty;
                    var partitioned = Figure(o, IndexGapPartitionedKey) is >= 1;
                    anyPartitioned |= partitioned;
                    actions.Add($"{young}{(string.IsNullOrEmpty(o.DatabaseName) ? string.Empty : $"In {o.DatabaseName}: ")}DROP INDEX {(partitioned ? string.Empty : "CONCURRENTLY ")}{target};");
                }
                else if (scans is > 0)
                {
                    actions.Add(
                        $"{index} has {Fmt(scans.Value)} scans, so queries read it: check which queries use it first (pg_stat_statements with EXPLAIN, or auto_explain) before any drop, " +
                        $"because they move to {covering} when it goes. No DROP is suggested while it is read.");
                }
                else
                {
                    actions.Add(
                        $"{index} has no scan count stored: check idx_scan of {index} and {covering} in pg_stat_user_indexes{(string.IsNullOrEmpty(o.DatabaseName) ? string.Empty : $" in database {o.DatabaseName}")}, " +
                        "and which queries use it, before any drop. No DROP is suggested until its scans are known.");
                }
            }
        }

        var more = fact is not null && total > fact.Ranked.Count && fact.Ranked.Count > 0
            ? $" {(total - fact.Ranked.Count).ToString("0", CultureInfo.InvariantCulture)} more are redundant too: get_pg_index_gaps lists every one."
            : string.Empty;
        return new AdviceBlock(
            Headline: headline,
            Investigation:
                "Two indexes on one table that serve the same lookups both cost a write on every INSERT, DELETE and non-HOT UPDATE, both hold their own disk and cache, and VACUUM works through both. " +
                "The stored capture marks the redundant one droppable only when it backs no primary key, unique, exclusion or foreign key target constraint, is not the replica identity and enforces no uniqueness the covering one lacks: an index that does is never named here. " +
                "Scans are counted since the last statistics reset, so a count read soon after one says little." +
                (described.Count > 0 ? " Named: " + string.Join("; ", described) + "." : string.Empty) + more,
            Remediation:
                (actions.Count > 0 ? string.Join(" ", actions) + " " : string.Empty) +
                "DROP INDEX CONCURRENTLY takes no lock that blocks reads or writes but waits for transactions that hold the table open, cannot run inside a transaction block, and cannot be undone except by rebuilding the index, " +
                "which scans the whole table." +
                (anyPartitioned ? " A partitioned index cannot be dropped CONCURRENTLY, so its DROP INDEX is the plain form: it takes an ACCESS EXCLUSIVE lock on the parent table and every partition until it finishes, and drops the index on every partition with it." : string.Empty) +
                " Counter-objective: a query that used the dropped index runs on the one that covers it, and a plan that depended on the narrower index's size can change.");
    }

    /// <summary><c>schema.index ON table COVERED BY covering</c> into its three parts; a name that does not carry the separators comes back whole.</summary>
    private static (string Index, string Table, string Covering) SplitDuplicate(string name)
    {
        var on = name.IndexOf(IndexGapTableSeparator, StringComparison.Ordinal);
        var by = name.IndexOf(IndexGapCoverSeparator, StringComparison.Ordinal);
        return on > 0 && by > on
            ? (name[..on], name[(on + IndexGapTableSeparator.Length)..by], name[(by + IndexGapCoverSeparator.Length)..])
            : (name, string.Empty, string.Empty);
    }

    /// <summary>A ranked name as a sentence subject: <c>schema.index ON table COVERED BY covering</c> reads as <c>schema.index on table</c>.</summary>
    private static string Humanize(string name)
    {
        var (index, table, _) = SplitDuplicate(name);
        return table.Length == 0 ? name : $"{index} on {table}";
    }

    private static string FmtDaysAgo(double days) => days < 1 ? "less than a day ago" : $"{days.ToString("0", CultureInfo.InvariantCulture)} days ago";

    private static AdviceBlock ComposeFkWithoutIndex(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.FkWithoutIndex, out var fact);
        var total = Math.Max(1, (int)(fact?.Value ?? 1));
        var first = string.IsNullOrEmpty(fact?.ObjectName) ? "a foreign key" : fact!.ObjectName!;
        var where = string.IsNullOrEmpty(fact?.DatabaseName) ? string.Empty : $" in database {fact!.DatabaseName}";
        var headline = fact is null
            ? "A foreign key has no index on its referencing columns"
            : total == 1
            ? $"Foreign key {first}{where} has no index on its referencing columns"
            : $"{total.ToString("0", CultureInfo.InvariantCulture)} foreign keys have no index on their referencing columns, the highest scoring being {first}{where}";

        var described = new List<string>();
        var creates = new List<string>();
        var anyPartitioned = false;
        if (fact is not null)
        {
            foreach (var o in fact.Ranked)
            {
                var db = string.IsNullOrEmpty(o.DatabaseName) ? "(unknown database)" : o.DatabaseName;
                var bytes = Figure(o, IndexGapTableBytesKey);
                var churn = Figure(o, IndexGapParentChurnKey);
                var waits = Figure(o, IndexGapLockWaitCapturesKey);
                var maxWait = Figure(o, IndexGapLockMaxWaitMsKey);
                var parts = new List<string> { bytes is { } b ? $"referencing table {FmtBytes(b)}" : "referencing table size unknown" };
                parts.Add(churn is { } c ? $"parent takes about {Fmt(c)} updates and deletes a day" : "no parent write rate stored");
                if (waits is > 0)
                    parts.Add($"lock waits on the referencing table in {Fmt(waits.Value)} captures" + (maxWait is { } m ? $", the longest {Fmt(m)} ms" : string.Empty));
                described.Add($"{db}: {o.ObjectName} ({string.Join(", ", parts)})");

                var (table, columns) = SplitForeignKey(o.ObjectName);
                columns = o.Relation?.Columns ?? columns;
                if (columns.Length > 0)
                {
                    var partitioned = Figure(o, IndexGapPartitionedKey) is >= 1;
                    anyPartitioned |= partitioned;
                    creates.Add($"{(string.IsNullOrEmpty(o.DatabaseName) ? string.Empty : $"In {o.DatabaseName}: ")}CREATE INDEX {(partitioned ? string.Empty : "CONCURRENTLY ")}ON {CommandName(table, o.Relation) ?? "<schema>.<table>"} ({columns});");
                }
            }
        }

        var more = fact is not null && total > fact.Ranked.Count && fact.Ranked.Count > 0
            ? $" {(total - fact.Ranked.Count).ToString("0", CultureInfo.InvariantCulture)} more have no index too: get_pg_index_gaps lists every one."
            : string.Empty;
        return new AdviceBlock(
            Headline: headline,
            Investigation:
                "PostgreSQL does not index the referencing side of a foreign key. Each DELETE of a parent row, and each UPDATE of its key, checks the referencing table for rows that point at it, " +
                "and with no index leading on the referencing columns that check scans the whole referencing table, once per parent row changed, holding locks while it does. A cascading delete multiplies it. " +
                "Only a valid btree or hash index that leads with the foreign key columns counts: a GiST or GIN index on those columns is not counted, because it cannot serve the equality lookup the check runs. " +
                "A bigger referencing table, a busier parent and lock waits on the referencing table all make it worse." +
                (described.Count > 0 ? " Named: " + string.Join("; ", described) + "." : string.Empty) + more,
            Remediation:
                (creates.Count > 0 ? string.Join(" ", creates) + " " : string.Empty) +
                "The columns are in the foreign key's own order, which the lookup reads left to right. CREATE INDEX CONCURRENTLY does not block writes but scans the table twice, cannot run inside a transaction block, " +
                "and leaves an invalid index that has to be dropped if it fails." +
                (anyPartitioned ? " PostgreSQL refuses CONCURRENTLY on a partitioned table, so that CREATE INDEX is the plain form: it blocks writes to the parent table and every partition while it builds. To avoid that, CREATE INDEX ON ONLY the parent, then CREATE INDEX CONCURRENTLY on each partition and ATTACH it." : string.Empty) +
                " Counter-objective: the new index costs a write on every INSERT and UPDATE of those columns on the referencing table and holds disk, so skip it " +
                "for a foreign key whose parent rows are never deleted or re-keyed and whose referencing table is small.");
    }

    /// <summary><c>schema.table (a, b) -&gt; schema.parent</c> into the table and its column list.</summary>
    private static (string Table, string Columns) SplitForeignKey(string name)
    {
        var open = name.IndexOf(IndexGapColumnsOpen, StringComparison.Ordinal);
        var close = name.LastIndexOf(IndexGapReferenceSeparator, StringComparison.Ordinal);
        return open > 0 && close > open
            ? (name[..open], name[(open + IndexGapColumnsOpen.Length)..close])
            : (name, string.Empty);
    }

    /// <summary>The fact metadata keys <see cref="ComposeSequenceHeadroom"/> reads (#12052).</summary>
    public const string SequencePercentUsedKey = "percent_used";
    public const string SequenceDaysToExhaustionKey = "days_to_exhaustion";
    public const string SequencesAtRiskKey = "sequences_at_risk";
    /// <summary>1 when the owning column ends first, 2 when the column and the sequence end at the same value, 0 when the sequence does (#12052).</summary>
    public const string SequenceLimitedByColumnKey = "limited_by_column";

    private static AdviceBlock ComposeSequenceHeadroom(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.SequenceHeadroom, out var fact);
        var critical = fact is not null && fact.Value >= 2;
        var name = string.IsNullOrEmpty(fact?.ObjectName) ? "A sequence" : fact!.ObjectName!;
        var where = string.IsNullOrEmpty(fact?.DatabaseName) ? string.Empty : $" in database {fact!.DatabaseName}";
        double? percent = fact is not null && fact.Metadata.TryGetValue(SequencePercentUsedKey, out var p) ? p : null;
        double? days = fact is not null && fact.Metadata.TryGetValue(SequenceDaysToExhaustionKey, out var d) ? d : null;
        var atRisk = fact is not null && fact.Metadata.TryGetValue(SequencesAtRiskKey, out var n) ? (int)n : 1;
        var limitedBy = fact is not null && fact.Metadata.TryGetValue(SequenceLimitedByColumnKey, out var c) ? c : 0;
        var byColumn = limitedBy is >= 1 and < 2;
        var byBoth = limitedBy >= 2;

        var used = percent is { } pct ? $"{pct.ToString("0.#", CultureInfo.InvariantCulture)} percent used" : "close to its end";
        var rate = days is { } left ? $" At the recent rate it runs out in about {Math.Max(0, left).ToString("0.#", CultureInfo.InvariantCulture)} days." : string.Empty;
        var others = atRisk > 1 ? $" {atRisk - 1} more sequence{(atRisk - 1 == 1 ? string.Empty : "s")} are also in the warning band or worse." : string.Empty;

        return new AdviceBlock(
            Headline: $"{name}{where} is {used}" + (critical ? " and in the critical band" : string.Empty),
            Investigation:
                "When a sequence reaches its maximum, or the integer key column it feeds reaches the top of its type, every insert that " +
                "draws from it fails. An int4 key ends at 2,147,483,647 whatever the sequence allows." + rate + others +
                " Percent used is measured from the sequence's minimum, because the START value is not stored.",
            Remediation:
                (byBoth
                    ? "The sequence and the owning column end at the same value, so widening only one of them leaves the other as the limit. " +
                      "Move the sequence with ALTER SEQUENCE ... AS bigint, and widen the column to bigint (ALTER TABLE ... ALTER COLUMN ... TYPE bigint), " +
                      "which rewrites the table and takes a lock, so plan it for a quiet window and widen any foreign keys that reference it too. "
                    : byColumn
                    ? "The owning column ends before the sequence does. Widen the column to bigint (ALTER TABLE ... ALTER COLUMN ... TYPE bigint), " +
                      "which rewrites the table and takes a lock, so plan it for a quiet window and widen any foreign keys that reference it too. "
                    : "The sequence's own maximum is the limit. Move it with ALTER SEQUENCE ... AS bigint, then raise MAXVALUE with ALTER SEQUENCE ... MAXVALUE if the type change leaves it at the old bound. ") +
                "Counter-objective: a bigint key is 4 bytes wider in every row and index that holds it.");
    }

    /// <summary>The fact metadata keys <see cref="ComposeCapacityHeadroom"/> reads (#12134): rows in use at the newest sample, the limit, 1 when the limit is waiting for a restart, 1 on Aurora, the sample's age in seconds, and the value of the setting the advice raises (for the lock table that is <c>max_locks_per_transaction</c>, whose product with the connection limits is the limit).</summary>
    public const string CapacityUsedKey = "used";
    public const string CapacityLimitKey = "limit";
    public const string CapacityPendingRestartKey = "limit_pending_restart";
    public const string CapacityIsAuroraKey = "is_aurora";
    public const string CapacitySampleAgeKey = "sample_age_s";
    public const string CapacitySettingValueKey = "setting_value";
    /// <summary>1 when the stated limit is a lower bound, because a setting the true limit adds was not in the snapshot (#12134).</summary>
    public const string CapacityLimitLowerBoundKey = "limit_is_lower_bound";
    /// <summary>The fact metadata key of <see cref="PgTargetFactKeys.PreparedTransactionAge"/> that carries how many prepared transactions the capture held.</summary>
    public const string PreparedCountKey = "prepared_count";

    /// <summary>
    /// #12134: the fixed-capacity limits are fixed at server start. The advice names the limit, the value now and the
    /// line that raises it. On Aurora the setting is a parameter group's, so that replaces the <c>ALTER SYSTEM</c> line.
    /// </summary>
    private static AdviceBlock ComposeCapacityHeadroom(string key, IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(key, out var fact);
        double Meta(string name) => fact is not null && fact.Metadata.TryGetValue(name, out var v) ? v : 0;
        var used = Meta(CapacityUsedKey);
        var limit = Meta(CapacityLimitKey);
        var aurora = Meta(CapacityIsAuroraKey) > 0;
        var pending = Meta(CapacityPendingRestartKey) > 0;
        string F0(double v) => v.ToString("0", CultureInfo.InvariantCulture);

        // setting: the one the DBA raises. what: the noun for the headline and the investigation. error: what the server answers at the limit. extra: the cause-specific lines.
        var (setting, what, plural, error, extra, reads) = key switch
        {
            PgTargetFactKeys.WalSenderHeadroom => ("max_wal_senders", "WAL sender", "WAL senders (one per standby, pg_basebackup run or logical subscriber)",
                "number of requested standby connections exceeds max_wal_senders", string.Empty, "get_pg_replication_stats and get_pg_server_config"),
            PgTargetFactKeys.ReplicationSlotHeadroom => ("max_replication_slots", "replication slot", "replication slots (physical and logical, active or not)",
                "all replication slots are in use",
                " An inactive slot still counts, and still holds WAL back, so drop one nobody consumes (get_pg_replication_slots lists them) before raising the limit.",
                "get_pg_replication_slots and get_pg_server_config"),
            PgTargetFactKeys.LockTableHeadroom => ("max_locks_per_transaction", "shared lock table entry", "entries in the shared lock table (pg_locks rows that are not fast-path)",
                "out of shared memory (HINT: You might need to increase max_locks_per_transaction)",
                /* The table is sized as max_locks_per_transaction x (MaxBackends + max_prepared_transactions), MaxBackends being max_connections + the autovacuum workers + the special
                   worker processes + max_worker_processes + max_wal_senders, so the documentation's shorter product understates it (#12134). */
                (Meta(CapacityLimitLowerBoundKey) > 0
                    ? $" The table holds at least max_locks_per_transaction ({F0(Meta(CapacitySettingValueKey))}) x (max_connections + max_prepared_transactions) = {F0(limit)} entries. It is larger than that, because PostgreSQL also counts the autovacuum workers, max_worker_processes and max_wal_senders, and one of those settings was not in the stored snapshot, so the share above is an upper bound. "
                    : $" The table holds max_locks_per_transaction ({F0(Meta(CapacitySettingValueKey))}) x (max_connections + autovacuum workers + max_worker_processes + max_wal_senders + max_prepared_transactions, with the special worker processes) = {F0(limit)} entries, the size PostgreSQL allocates. ") +
                "Before raising it, find what holds so many: a transaction that touches a very large number of tables or partitions takes one entry for each, and a long transaction keeps them (get_pg_lock_stats lists the locks by type and mode).",
                "get_pg_lock_stats and get_pg_server_config"),
            PgTargetFactKeys.BackgroundWorkerHeadroom => ("max_worker_processes", "background worker slot", "background worker slots in use (parallel workers, logical replication workers and extension workers)",
                "could not register background process (HINT: You may need to increase max_worker_processes)",
                " Each parallel worker, logical replication apply or table sync worker and extension worker (a scheduler launcher, for example) holds one slot, and the autovacuum launcher and workers do not. " +
                "A standby needs a max_worker_processes at least as high as the primary's, so raise it on the primary and then on every standby.",
                "get_pg_session_states and get_pg_server_config"),
            _ => ("max_prepared_transactions", "prepared transaction", "prepared transactions (pg_prepared_xacts)",
                "maximum number of prepared transactions reached (HINT: Increase max_prepared_transactions)",
                " A prepared transaction waits for a COMMIT PREPARED or ROLLBACK PREPARED and survives a restart, so a coordinator that crashed leaves it there. " +
                "List them with SELECT gid, prepared, owner, database FROM pg_prepared_xacts ORDER BY prepared; and finish any that belong to nobody before raising the limit.",
                "get_pg_xmin_horizon and get_pg_server_config"),
        };

        /* #12150: with no fact there is no used count, limit or restart state to state, so the block names the setting and the reads for the current numbers and
           carries no ALTER SYSTEM line, whose value would be invented. */
        if (fact is null)
        {
            return new AdviceBlock(
                Headline: $"{setting} is close to its limit",
                Investigation:
                    $"The server holds nearly as many {plural} as the limit allows. When the limit is reached the next {what} is refused with: \"{error}\". " +
                    $"{setting} can only change at a restart, so the headroom does not grow on its own. The numbers were not stored with this finding: " +
                    $"{reads} show the rows in use and the limit now." + (key == PgTargetFactKeys.ReplicationSlotHeadroom ? " An inactive slot still counts, and still holds WAL back." : string.Empty),
                Remediation:
                    $"Read the current {setting} and the rows in use, then raise {setting} with room for the next standby or consumer rather than by one. " +
                    $"It is read at server start, so a restart applies it and a reload does not. On a self-managed server that is `ALTER SYSTEM SET {setting}` and a restart. " +
                    "On a managed service, change it " + ManagedSettings + " instead, where ALTER SYSTEM is not available. " +
                    "Counter-objective: a restart drops every connection and empties shared_buffers, so plan it for a window.");
        }


        var raisedFrom = key == PgTargetFactKeys.LockTableHeadroom ? Meta(CapacitySettingValueKey) : limit;
        var share = limit > 0 ? Math.Round(100.0 * used / limit, 1).ToString("0.#", CultureInfo.InvariantCulture) : "?";
        var raised = raisedFrom > 0 ? Math.Max(raisedFrom * 2, 2) : 20;
        var change = aurora
            ? $"On Aurora this is a DB cluster parameter group setting: raise {setting} in the parameter group the cluster uses (it is a static parameter, so it applies at the next reboot of the instance)."
            : "On a managed service, change it " + ManagedSettings + " instead, where ALTER SYSTEM is not available. " +
              $"Otherwise raise it with ALTER SYSTEM SET {setting} = {F0(raised)}; and restart PostgreSQL, because {setting} is read at server start and a reload does not apply it.";
        var pendingLine = pending ? $" A change to {setting} is already waiting for a restart (pending_restart), so check that value before changing it again." : string.Empty;
        var lockTable = key == PgTargetFactKeys.LockTableHeadroom;

        return new AdviceBlock(
            Headline: lockTable
                ? $"{F0(used)} of {F0(limit)} shared lock table entries are in use ({share} percent)"
                : $"{F0(used)} of {F0(limit)} {setting} are in use ({share} percent)",
            Investigation:
                $"At the newest sample the server holds {F0(used)} {plural} against {(lockTable ? "a limit of" : setting + " =")} {F0(limit)}. " +
                $"When the limit is reached the next {what} is refused with: \"{error}\". " +
                $"{setting} can only change at a restart, so the headroom does not grow on its own." + pendingLine + extra,
            Remediation:
                change + " " +
                "Counter-objective: a restart drops every connection and empties shared_buffers, so plan it for a window, and raise the limit with room for the next standby or consumer rather than by one." +
                (lockTable ? " The lock table is shared memory sized from max_locks_per_transaction, so a larger value also takes more of it at start." : string.Empty));
    }

    /// <summary>
    /// #12134: a prepared transaction older than <see cref="PgTargetScorer.PreparedTransactionAgeWarningSeconds"/>. It keeps its locks and pins the xmin horizon (so vacuum cannot remove
    /// the rows it could still see) until a COMMIT PREPARED or ROLLBACK PREPARED, and it survives a restart. The advice gives the query that names it and the two ways to end it.
    /// </summary>
    private static AdviceBlock ComposePreparedTransactionAge(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.PreparedTransactionAge, out var fact);
        if (fact is null)
        {
            return new AdviceBlock(
                Headline: "A prepared transaction has been waiting a long time",
                Investigation:
                    "A prepared transaction keeps every lock it took and holds the xmin horizon back, so vacuum cannot remove rows it could still see, and it survives a restart: only a COMMIT PREPARED or ROLLBACK PREPARED from its coordinator ends it. " +
                    "The age and the count were not stored with this finding: get_pg_xmin_horizon shows the oldest one now.",
                Remediation:
                    "Name them with SELECT gid, prepared, owner, database FROM pg_prepared_xacts ORDER BY prepared; then ask whatever coordinates two-phase commits for each outcome, and end it with COMMIT PREPARED 'gid'; or ROLLBACK PREPARED 'gid';. " +
                    "Counter-objective: a rollback discards the transaction's work and cannot be undone, and a commit applies it, so confirm the outcome with the other participants first.");
        }

        var seconds = fact.Value;
        var count = fact is not null && fact.Metadata.TryGetValue(PreparedCountKey, out var c) ? c : 0;
        var hours = Math.Round(seconds / 3600.0, 1).ToString("0.#", CultureInfo.InvariantCulture);

        return new AdviceBlock(
            Headline: $"A prepared transaction has been waiting {hours} hours",
            Investigation:
                $"At the newest sample the server holds {count.ToString("0", CultureInfo.InvariantCulture)} prepared transaction(s), the oldest prepared {hours} hours ago. " +
                "A prepared transaction keeps every lock it took and holds the xmin horizon back, so vacuum cannot remove rows it could still see, and it survives a restart: only a COMMIT PREPARED or ROLLBACK PREPARED from its coordinator ends it.",
            Remediation:
                "Name it with SELECT gid, prepared, owner, database FROM pg_prepared_xacts ORDER BY prepared; then ask whatever coordinates two-phase commits (a transaction manager, an XA client) for its outcome. " +
                "COMMIT PREPARED 'gid'; applies it and ROLLBACK PREPARED 'gid'; discards its work, and either releases the locks and the horizon at once. A coordinator that is gone for good leaves only that choice, and a rollback cannot be undone. " +
                "Counter-objective: guessing wrong loses the transaction's work or applies half of a distributed change, so confirm the outcome with the other participants first.");
    }

    /// <summary>#12191: huge pages are off beside a large shared_buffers. The block reads the shared_buffers size and, when the snapshot has it, the
    /// <c>shared_memory_size_in_huge_pages</c> figure the OS reservation is sized from.</summary>
    private static AdviceBlock ComposeHugePages(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.ConfigHugePages, out var fact);
        var size = fact is null ? "a large shared_buffers" : $"shared_buffers of {KnobMb(fact.Value)}";
        var needed = fact?.Metadata.GetValueOrDefault("huge_pages_needed") ?? 0;
        var sizing = needed > 0
            ? $"The server reports it needs {needed.ToString("#,0", CultureInfo.InvariantCulture)} huge pages (shared_memory_size_in_huge_pages). On Linux, set vm.nr_hugepages to at least that, with a little headroom, as root with sysctl and in sysctl.conf so it survives a reboot, and confirm with `grep Huge /proc/meminfo`. "
            : "Read shared_memory_size_in_huge_pages (PostgreSQL 15 and later) or work out the shared memory size divided by the huge page size. On Linux, set vm.nr_hugepages to at least that, with a little headroom, as root with sysctl and in sysctl.conf so it survives a reboot, and confirm with `grep Huge /proc/meminfo`. ";

        return new AdviceBlock(
            Headline: fact is null ? "Huge pages are off with a large shared_buffers" : $"Huge pages are off with {size}",
            Investigation:
                $"`huge_pages_status` reports off, so the server runs with {size} on ordinary 4 kB memory pages. Every backend then carries its own page table " +
                "entries for the shared memory and the CPU walks them with more TLB misses. The cost grows with shared_buffers and with the number of backends, " +
                "and it is memory taken from the host that the buffer cache cannot use. This is a convention finding: it is not amplified by any workload evidence " +
                "and roots only an advisory card.",
            Remediation:
                /* #12205: nothing stored names the target's operating system, so the finding also reaches macOS and BSD hosts. Say who can act on it. */
                "Huge pages work only on Linux or Windows. On macOS and the BSDs they cannot be turned on, so there is nothing to change on those hosts. " +
                sizing +
                "Then set `huge_pages = try` (the server falls back to ordinary pages when none are reserved) or `huge_pages = on` in postgresql.conf. " +
                "The setting only takes effect at server start, so it needs a restart. " +
                "On Windows, grant the PostgreSQL service account the \"Lock pages in memory\" user right (secpol.msc, Local Policies, User Rights Assignment), then restart. " +
                "On a managed service (RDS, Azure, Cloud SQL), set huge_pages " + ManagedSettings + " if the service exposes it, because there is no host access. " +
                "Counter-objective: with `huge_pages = on` the server refuses to start when the reserved pages are not enough, so reserve first, or use `try` until the reservation is proven. " +
                "Reserved huge pages are taken from the host whether or not the server uses them, " +
                "and a restart drops every connection and empties shared_buffers.");
    }

    /// <summary>#12816: the five warning security checks. <c>ObjectName</c> says where: the first rule's line, or the database names.</summary>
    private static AdviceBlock ComposeSecurityCheck(string key, IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(key, out var fact);
        var where = string.IsNullOrEmpty(fact?.ObjectName) ? null : fact.ObjectName;
        var (headline, open, fix) = key switch
        {
            PgTargetFactKeys.SecurityHbaNoPassword => (
                "A pg_hba.conf rule lets other machines connect without a password",
                "A trust rule for a remote address is in pg_hba.conf." + (where is null ? "" : $" The first one is at {where}."),
                "Change trust to scram-sha-256 in pg_hba.conf, then reload."),
            PgTargetFactKeys.SecurityHbaClearPassword => (
                "A pg_hba.conf rule sends passwords as clear text",
                "A password rule for unencrypted remote connections is in pg_hba.conf." + (where is null ? "" : $" The first one is at {where}."),
                "Change password to scram-sha-256 in pg_hba.conf, or use hostssl, then reload."),
            PgTargetFactKeys.SecurityPasswordEncryption => (
                "New passwords are not stored as SCRAM",
                "password_encryption is not scram-sha-256.",
                "Set password_encryption to scram-sha-256 (on a managed service, " + ManagedSettings + "), reload, then set each password again. A stored password keeps its old form until then."),
            PgTargetFactKeys.SecurityUnencryptedSessions => (
                "Client sessions are not encrypted",
                "Sessions from other machines use neither TLS nor GSSAPI encryption." + (where is null ? "" : $" Databases: {where}."),
                "Enable TLS on the server, require it with hostssl rules, and set sslmode=require or stronger in the client."),
            _ => (
                "Every role can create objects in the public schema",
                "PUBLIC has CREATE on schema public." + (where is null ? "" : $" Databases: {where}."),
                "In each of those databases run REVOKE CREATE ON SCHEMA public FROM PUBLIC;"),
        };

        return new AdviceBlock(Headline: headline, Investigation: open, Remediation: fix);
    }

    private static AdviceBlock ComposePendingRestart(IReadOnlyDictionary<string, Fact> facts)
    {
        facts.TryGetValue(PgTargetFactKeys.PendingRestart, out var fact);
        var count = fact is null ? 0 : (int)fact.Value;
        var listed = string.IsNullOrEmpty(fact?.ObjectName) ? string.Empty : $" ({fact!.ObjectName})";
        var noun = count == 1 ? "setting is" : "settings are";

        return new AdviceBlock(
            Headline: $"{(count > 0 ? count.ToString(CultureInfo.InvariantCulture) : "Some")} {noun} waiting for a restart",
            Investigation:
                "The configuration file holds a value the running server has not applied, because the setting only takes effect at server start. " +
                "Until the restart the file and the server disagree, and the behaviour changes with no deployment to explain it" + listed + ". " +
                "The value shown for each is what the server is running now. The file's value is not collected: read it from postgresql.conf or " +
                "postgresql.auto.conf, or from pg_file_settings where the monitoring role can read it.",
            Remediation:
                "Plan a restart in a maintenance window, or revert the file to the running value and reload if the change was not meant to land. " +
                "Counter-objective: a restart drops every connection and empties shared_buffers, so the first minutes after it run on a cold cache.");
    }

    private static AdviceBlock ComposeEffectiveCacheSize(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ConfigEffectiveCacheSize);
        var stated = fact is null ? "at the compiled default of 4 GB" : $"{KnobMb(fact.Value)}" + (fact.Value == PgTargetScorer.EffectiveCacheSizeDefaultMb ? ": the compiled default" : string.Empty);

        return new AdviceBlock(
            Headline: $"effective_cache_size is {stated}",
            Investigation:
                "`effective_cache_size` is the planner's assumption about how much of the data the operating system's page " +
                "cache and shared_buffers together can hold. It allocates nothing, it is a cost-model input, and at 4 GB it " +
                "tells the planner on a 256 GB host the same thing it tells a 4 GB one: that most random page fetches will " +
                "miss and index scans are expensive. initdb does not write it, so an untouched install runs at the compiled " +
                "value indefinitely. This is a convention finding: it is not amplified by any workload evidence and roots " +
                "only an advisory card (D5). It is NOT a memory figure and this product never treats it as one.",
            Remediation: InRangeSentence(facts, PgTargetFactKeys.ConfigEffectiveCacheSize) is { } inRange
                ? inRange + " Keep it, unless this host's memory changes."
                : (SizingSentence(facts, PgTargetFactKeys.ConfigEffectiveCacheSize)
                    ?? Join("Set effective_cache_size to roughly 50-75 % of the host's RAM.",
                        NoMemorySentence(facts, PgTargetFactKeys.ConfigEffectiveCacheSize))) +
                " It is a planner hint, reloadable with no restart. Counter-objective: set too high, the planner " +
                "prefers index scans on data that is in fact cold and each one pays a real random read; set too low, it " +
                "prefers sequential scans on data that was cached. Change it, then watch plan shapes on the top statements " +
                "(get_pg_top_queries) rather than assuming the move was free.");
    }

    private static string Join(string first, string? second) => second is null ? first : first + " " + second;

    private static AdviceBlock ComposeRandomPageCost(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ConfigRandomPageCost);
        var stated = fact is null ? "at the compiled default of 4.0" : fact.Value.ToString("0.0#", CultureInfo.InvariantCulture) + (fact.Value == PgTargetScorer.RandomPageCostDefault ? ": the spinning-disk default" : string.Empty);

        return new AdviceBlock(
            Headline: $"random_page_cost is {stated}",
            Investigation:
                "`random_page_cost` is the planner's ratio of a random page read to a sequential one (seq_page_cost = 1.0). 4.0 " +
                "encodes a spinning disk, where a seek costs several sequential blocks; on SSD, NVMe and cloud block storage " +
                "the ratio is close to 1, and at 4.0 the planner under-uses indexes on exactly the storage where they are " +
                "cheapest. This is a convention finding (a cost-model assumption, not a measurement), and is never " +
                "amplified: the tuning literature's example of a directionally wrong rule is an I/O-cost-class rule applied " +
                "without knowing the storage, so the card says what the value is and what the convention is, and stops.",
            Remediation:
                "On SSD-class storage the convention is 1.1 (some operators use 1.0-1.5); it is reloadable and can be set per " +
                "tablespace with ALTER TABLESPACE ... SET (random_page_cost = ...) where storage tiers differ. Counter-objective: " +
                "lowering it biases every plan toward index scans and nested loops; a workload that was well served by " +
                "sequential scans on a cached table can regress. Change it where the storage is known, then compare the top " +
                "statements' plan shapes before and after rather than assuming.");
    }

    private static AdviceBlock ComposeTrackIoTiming(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ConfigTrackIoTiming);
        var stated = fact is null ? "off" : (fact.Value == 0 ? "off" : "on");

        /* #7447: the block below is written for the off case. With the setting on, audit_config still asks for it
           (it renders every CONFIG_PG_* fact), and "not being measured" would be false. */
        if (stated == "on")
        {
            return new AdviceBlock(
                Headline: "track_io_timing is on",
                Investigation: "With `track_io_timing` on, `blk_read_time` and `blk_write_time` in pg_stat_statements and pg_stat_database carry real block read and write times.",
                Remediation: "Nothing to change for this setting.");
        }

        return new AdviceBlock(
            Headline: $"track_io_timing is {stated}: block read and write times are not being measured",
            Investigation:
                "With `track_io_timing` off, `blk_read_time` and `blk_write_time` in pg_stat_statements and pg_stat_database " +
                "read as zero, and every I/O question this product can otherwise answer per statement (which queries wait " +
                "on storage, how much of a statement's time is disk) has no data behind it. This is a monitoring-coverage " +
                "advisory (the PostgreSQL analogue of a Query Store that is not capturing): nothing is wrong with the server, " +
                "something is missing from what can be seen of it.",
            Remediation:
                "Turn `track_io_timing` on (reloadable, no restart; on a managed service it is changed " + ManagedSettings + "). " +
                "Counter-objective: each I/O then takes a clock reading, which is negligible on a host with a fast clock source " +
                "and measurable on one without, run `pg_test_timing` first if the platform is unknown, and expect the " +
                "per-statement I/O columns to start from zero at the moment of the change, not to backfill.");
    }

    /// <summary>Context, never a root (base 0): what the block says if a reader asks for it directly.</summary>
    private static AdviceBlock ComposeCheckpointTimeoutContext(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ConfigCheckpointTimeout);
        var stated = fact is null ? "the shipped 5 min" : KnobSeconds(fact.Value);

        return new AdviceBlock(
            Headline: $"checkpoint_timeout is {stated}",
            Investigation:
                "`checkpoint_timeout` is the clock that starts a checkpoint when WAL volume has not already started one; it is " +
                "stated beside a checkpoint-pressure finding so the requested-vs-timed ratio has its denominator. It is context " +
                "in this analysis: no card roots on it.",
            Remediation:
                "Tune it with max_wal_size, not instead of it: a longer timeout means fewer, larger checkpoints and a longer " +
                "crash recovery; the checkpoint pressure finding, if it fired, carries the measured WAL rate to size against.");
    }

    /// <summary>Context, never a root (base 0).</summary>
    private static AdviceBlock ComposeWalCompressionContext(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ConfigWalCompression);
        var stated = fact is null ? "off by default" : (fact.Value == 0 ? "off" : "on");

        return new AdviceBlock(
            Headline: $"wal_compression is {stated}",
            Investigation:
                "`wal_compression` compresses the full-page images written after each checkpoint, which are often the bulk of " +
                "WAL on a write-heavy server; it is stated beside a checkpoint-pressure finding because fewer WAL bytes per " +
                "checkpoint interval is one of the two ways to reach max_wal_size less often. It is context: no card roots on it.",
            Remediation:
                (fact is not null && fact.Value != 0
                    ? "It is on, so nothing needs to change. "
                    : "Consider enabling it (lz4 or zstd on PostgreSQL 15+, pglz before) when the checkpoint pressure finding shows a " +
                      "high full-page-image share. ") +
                "Counter-objective: CPU per WAL record, on the backends writing it.");
    }

    /* ── helpers shared by the knob family's advice partials (Config / Write / Buffer) ── */

    private static Fact? KnobFact(IReadOnlyDictionary<string, Fact> facts, string key) =>
        facts.TryGetValue(key, out var fact) ? fact : null;

    private static double? KnobMeta(Fact? fact, string key) =>
        fact is not null && fact.Metadata.TryGetValue(key, out var value) ? value : null;

    /// <summary>Megabytes as an operator would write them: whole GB when whole, else MB.</summary>
    private static string KnobMb(double mb)
    {
        var bytes = (long)Math.Round(mb * 1024 * 1024);
        return KnobBytes(bytes);
    }

    private static string KnobBytes(double bytes) => KnobBytes((long)Math.Round(bytes));

    private static string KnobBytes(long bytes)
    {
        const long kb = 1024, mb = kb * 1024, gb = mb * 1024;
        if (bytes >= gb) return Scaled(bytes, gb, "GB");
        if (bytes >= mb) return Scaled(bytes, mb, "MB");
        if (bytes >= kb) return Scaled(bytes, kb, "kB");
        return bytes.ToString(CultureInfo.InvariantCulture) + " B";

        static string Scaled(long value, long unit, string suffix)
        {
            var scaled = value / (double)unit;
            return (value % unit == 0
                    ? scaled.ToString("0", CultureInfo.InvariantCulture)
                    : scaled.ToString("0.#", CultureInfo.InvariantCulture))
                + " " + suffix;
        }
    }

    private static string KnobSeconds(double seconds)
    {
        if (seconds >= 3600 && seconds % 3600 == 0) return (seconds / 3600).ToString("0", CultureInfo.InvariantCulture) + " h";
        if (seconds >= 60 && seconds % 60 == 0) return (seconds / 60).ToString("0", CultureInfo.InvariantCulture) + " min";
        return seconds.ToString("0.#", CultureInfo.InvariantCulture) + " s";
    }

    private static string KnobPct(double share) => (share * 100).ToString("0.#", CultureInfo.InvariantCulture) + " %";

    private static string KnobNum(double value) => value.ToString("#,0.##", CultureInfo.InvariantCulture);
}
