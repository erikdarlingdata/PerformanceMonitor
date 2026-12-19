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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the <c>CONFIG_PG_*</c> checks (lane 2; lanes 3/4/6 for the keys their families own): state the
/// current setting in its own unit, the measured evidence that fired beside it, and the value the evidence
/// argues for — the <c>ComposeConfigMaxdop</c> pattern.
///
/// <para><b>This file composes the PURE convention cards</b> — <c>effective_cache_size</c>,
/// <c>random_page_cost</c>, <c>track_io_timing</c> — and the two context keys the write chain states
/// (<c>checkpoint_timeout</c>, <c>wal_compression</c>). The two knobs compose in the family files whose
/// evidence they cite: <c>CONFIG_PG_SHARED_BUFFERS</c> in <c>PgTargetAdvice.Buffer.cs</c> beside the
/// composite, <c>CONFIG_PG_MAX_WAL_SIZE</c> in <c>PgTargetAdvice.Write.cs</c> beside the checkpoint fact. Every
/// block here names its counter-objective (the OtterTune rule: no knob is free), states the value read from
/// the fact rather than assuming the default, and contains no DDL (D8). The static shape — what the block says
/// with no fact to read — is the same composer over an empty set, so "the default" is named without a number
/// rather than with a fabricated one.</para>
///
/// <para><b>The one word this family polices.</b> <c>effective_cache_size</c> is a planner HINT, not memory;
/// the design's adversarial pass (§6 D) names treating it as an available-memory figure as the way v1 would
/// embarrass itself, so the string appears in ITS OWN card and nowhere else in this advice family — pinned by
/// <c>PgTargetKnobsTests</c>.</para>
/// </summary>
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
            PgTargetFactKeys.JitShare => ComposeJitShare(factsByKey),
            PgTargetFactKeys.StandbyStalled => ComposeStandbyStalled(factsByKey),
            PgTargetFactKeys.SubscriptionStalled => ComposeSubscriptionStalled(factsByKey),
            PgTargetFactKeys.InvalidIndex => ComposeInvalidIndex(factsByKey),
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
                "database that runs it (`ALTER ROLE ... SET jit = off`, `ALTER DATABASE ... SET jit = off`). Both are reloadable and need no restart. " +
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

    /// <summary>The fact metadata keys <see cref="ComposeSubscriptionStalled"/> reads (#12101): how many subscriptions have no apply worker, and the apply and sync errors that rose in the window.</summary>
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
            reasons.Add($"{noWorker.ToString("0", CultureInfo.InvariantCulture)} enabled with no apply worker running");
        if (applyErrors > 0)
            reasons.Add($"{applyErrors.ToString("0", CultureInfo.InvariantCulture)} apply error{(applyErrors == 1 ? string.Empty : "s")} in the window");
        if (syncErrors > 0)
            reasons.Add($"{syncErrors.ToString("0", CultureInfo.InvariantCulture)} table-sync error{(syncErrors == 1 ? string.Empty : "s")} in the window");
        var why = reasons.Count > 0 ? " (" + string.Join(", ", reasons) + ")" : string.Empty;

        return new AdviceBlock(
            Headline: $"{name}{where} is not applying changes{why}{others}",
            Investigation:
                "A logical subscription applies the publisher's changes through an apply worker. With no worker the subscriber falls behind and the publisher's replication slot " +
                "keeps WAL until the subscriber returns. A worker restarts after an error and fails again on the same change, which counts an apply error each time, and a table " +
                "that cannot finish its initial copy counts a sync error. Typical causes are a row that violates a constraint on the subscriber, a missing table or column, " +
                "a changed password or pg_hba rule, or a publisher that is down. The error counters exist from PostgreSQL 15, so on an older subscriber only the missing worker shows.",
            Remediation:
                "Read get_pg_subscriptions for each subscription's state, lag and error counts, then the subscriber's server log for the failing change. Fix the cause on the subscriber, " +
                "or skip the transaction with ALTER SUBSCRIPTION ... SKIP only when you accept losing it. A subscription that stays down holds WAL on the publisher, so check " +
                "get_pg_replication_slots on the publisher and drop the slot of a subscription that is gone for good. Counter-objective: re-enabling a subscription that failed with " +
                "disable_on_error set without fixing the cause only repeats the error.");
    }

    /// <summary>The fact metadata keys <see cref="ComposeInvalidIndex"/> reads (#12131): how many invalid indexes are not ready and how many are ready but invalid.</summary>
    public const string InvalidIndexNotReadyKey = "not_ready";
    public const string InvalidIndexReadyKey = "ready_but_invalid";
    /// <summary>A ranked invalid index's own figures (#12131): 1 when it is not ready, and its size in bytes.</summary>
    public const string InvalidIndexFigureNotReady = "not_ready";
    public const string InvalidIndexFigureBytes = "index_bytes";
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
                dropTargets.Add($"{(string.IsNullOrEmpty(o.DatabaseName) ? string.Empty : $"In {o.DatabaseName}: ")}DROP INDEX CONCURRENTLY {(cut > 0 ? o.ObjectName[..cut] : o.ObjectName)};");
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
                "and must be left to finish. Otherwise, in each database, drop the index without blocking writes: DROP INDEX CONCURRENTLY <schema>.<index>; then re-run the original " +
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
        /* #12150: with no fact there are no sizes and no archiver state to state, so the headline names no figure and the archiver line says where to read it. */
        var archiveLine = fact is null
            ? "Whether the archiver is the cause is not stored with this finding: get_pg_disk_usage shows its backlog and last failure."
            : !archiving
            ? "Archiving is off, so the archiver is not the cause."
            : backlog is { } files && files > 0
                ? $"The archiver has {files.ToString("0", CultureInfo.InvariantCulture)} segments waiting (.ready files), so it is not keeping up: check get_pg_disk_usage for the last failure."
                : "The archiver has no .ready backlog, so it is keeping up.";

        /* #12157: the sentence about the two figures is kept only when the block has figures to read, so the no-fact block does not describe numbers it does not print. */
        var figuresNote = fact is null
            ? string.Empty
            : " The two figures are single snapshots, and the directory also swings with the checkpoint cycle, so read the other signals before acting on one pair.";

        return new AdviceBlock(
            Headline: fact is null
                ? $"The WAL directory grew past the line: at least {FmtBytes(WalGrowthMinBytes)} and at least {(WalGrowthMinFraction * 100).ToString("0", CultureInfo.InvariantCulture)}% of its oldest size"
                : $"The WAL directory grew by {FmtBytes(growth)}{span}, from {FmtBytes(first)} to {FmtBytes(latest)}",
            Investigation:
                "PostgreSQL keeps WAL segments until a checkpoint has passed them and nothing still needs them. A directory that keeps growing means " +
                "something holds segments back: a failing or slow archive_command, a replication slot whose consumer is behind or gone, a large wal_keep_size, " +
                "checkpoints that cannot finish, or a burst of writes under a big max_wal_size. " + archiveLine + figuresNote,
            Remediation:
                "Check get_pg_disk_usage for the archiver's failures and backlog, get_pg_replication_slots for a slot that retains WAL, and get_pg_server_config " +
                "for max_wal_size and wal_keep_size. Fix the archive_command or drop an abandoned slot rather than deleting files from pg_wal, which corrupts " +
                "recovery. Counter-objective: lowering max_wal_size or wal_keep_size to cap the directory makes checkpoints more frequent and leaves a standby less room to catch up.");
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
    /// #12134: the fixed-capacity limits (<c>max_wal_senders</c>, <c>max_replication_slots</c>, the shared lock table, <c>max_worker_processes</c>, <c>max_prepared_transactions</c>)
    /// are fixed at server start, so the advice says that, what the server answers at the limit, the value now and the line that raises it. On Aurora the setting is a parameter
    /// group's and <c>ALTER SYSTEM</c> is not available, so the line is replaced by the parameter group.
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
                    "On a managed service such as RDS or Aurora, change it in the parameter group instead, where ALTER SYSTEM is not available. " +
                    "Counter-objective: a restart drops every connection and empties shared_buffers, so plan it for a window.");
        }


        var raisedFrom = key == PgTargetFactKeys.LockTableHeadroom ? Meta(CapacitySettingValueKey) : limit;
        var share = limit > 0 ? Math.Round(100.0 * used / limit, 1).ToString("0.#", CultureInfo.InvariantCulture) : "?";
        var raised = raisedFrom > 0 ? Math.Max(raisedFrom * 2, 2) : 20;
        var change = aurora
            ? $"On Aurora this is a DB cluster parameter group setting: raise {setting} in the parameter group the cluster uses (it is a static parameter, so it applies at the next reboot of the instance)."
            : $"Raise it with ALTER SYSTEM SET {setting} = {F0(raised)}; and restart PostgreSQL, because {setting} is read at server start and a reload does not apply it. " +
              "On a managed service such as RDS, change it in the parameter group instead, where ALTER SYSTEM is not available.";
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
            Remediation:
                "Set effective_cache_size to roughly 50-75 % of the host's RAM (a planner hint; reloadable, no restart). This " +
                "product does not collect host memory, so the number is yours. Counter-objective: set too high, the planner " +
                "prefers index scans on data that is in fact cold and each one pays a real random read; set too low, it " +
                "prefers sequential scans on data that was cached. Change it, then watch plan shapes on the top statements " +
                "(get_pg_top_queries) rather than assuming the move was free.");
    }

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
                "Turn `track_io_timing` on (reloadable, no restart; on a managed service it is a parameter-group change). " +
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
                "Consider enabling it (lz4 or zstd on PostgreSQL 15+, pglz before) when the checkpoint pressure finding shows a " +
                "high full-page-image share. Counter-objective: CPU per WAL record, on the backends writing it.");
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
