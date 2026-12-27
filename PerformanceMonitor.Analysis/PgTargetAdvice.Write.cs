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
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for checkpoint / WAL pressure: the requested-vs-timed ratio, measured <c>wal_bytes</c> per interval, and the
/// <c>max_wal_size</c> the ratio argues for.
/// </summary>
/// <remarks>
/// <c>PG_CHECKPOINT_PRESSURE</c> (incident) and <c>CONFIG_PG_MAX_WAL_SIZE</c> (quiet-server advisory) state the same
/// numbers. Unreported WAL bytes (Aurora <c>pg_stat_wal</c> gap) are said as such, never 0. A <c>not_applicable</c>
/// fact composes one sentence with no sizing (#3691): Aurora storage owns checkpointing and its counters are synthetic.
/// Those facts are base 0, so they are reached only via <c>get_analysis_facts</c> and <see cref="Static"/>.
/// <c>PG_WAL_VOLUME_SHIFT</c> states mean and peak bytes per second or why WAL is not reported. A quiet server that
/// wrote no WAL states 0 B/s (#7457). <c>full_page_writes</c> is never advised off: it is crash safety.
/// </remarks>
public static partial class PgTargetAdvice
{
    private static partial AdviceBlock? ComposeWrite(string key, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        return key switch
        {
            PgTargetFactKeys.CheckpointPressure => ComposeCheckpointPressure(factsByKey),
            PgTargetFactKeys.ConfigMaxWalSize => ComposeMaxWalSize(factsByKey),
            PgTargetFactKeys.WalVolumeShift => ComposeWalVolumeShift(factsByKey),
            PgTargetFactKeys.WalBuffersFull => ComposeWalBuffersFull(factsByKey),
            PgTargetFactKeys.SlruMiss => ComposeSlruMiss(factsByKey),
            PgTargetFactKeys.BackendFsync => ComposeBackendFsync(factsByKey),
            _ => null,
        };
    }

    /// <summary>Under this many timed syncs one slow sync can carry the average, so it says nothing about the WAL disk.</summary>
    private const double MinimumWalSyncsForDisk = 100;

    /// <summary>
    /// <c>PG_WAL_BUFFERS_FULL</c> (#12136): backends wrote WAL themselves because <c>wal_buffers</c> filled. The text
    /// separates it from checkpoint pressure (requested checkpoints against <c>max_wal_size</c>). The remedy needs a
    /// restart and the block says so. The sync-time sentence states a measured average, or says that a recorded time belongs to no
    /// known interval, that <c>track_wal_io_timing</c> is off, or that PostgreSQL 18 moved the times to <c>pg_stat_io</c>.
    /// </summary>
    private static AdviceBlock ComposeWalBuffersFull(IReadOnlyDictionary<string, Fact> facts)
    {
        var full = KnobFact(facts, PgTargetFactKeys.WalBuffersFull);
        if (full is null)
        {
            return new AdviceBlock(
                Headline: "Backends are writing WAL themselves: wal_buffers filled",
                Investigation:
                    "wal_buffers_full counts the times a backend found no free space in the WAL buffers and wrote WAL itself. This is a different " +
                    "problem from checkpoint pressure: it is the in-memory WAL buffer, not max_wal_size. The measured rate was not frozen into this " +
                    "finding. get_pg_write_stats over the same window carries wal_buffers_full and the WAL record counts.",
                Remediation: WalBuffersRemediation(null));
        }

        var count = KnobMeta(full, "wal_buffers_full") ?? 0;
        var perHour = KnobMeta(full, "full_per_hour") ?? full.Value;
        var intervals = KnobMeta(full, "full_intervals") ?? 0;
        var records = KnobMeta(full, "wal_records") ?? 0;

        var sb = new StringBuilder(640);
        sb.Append("Over the observed window wal_buffers_full rose by ").Append(KnobNum(count)).Append(" (").Append(KnobNum(perHour))
          .Append(" an hour, in ").Append(CountText.Plural((long)intervals, "collection interval")).Append("), against ")
          .Append(KnobNum(records)).Append(" WAL records written");
        if (KnobMeta(full, "full_per_million_records") is { } perMillion)
            sb.Append(" (").Append(KnobNum(perMillion)).Append(" per million records)");
        sb.Append(". Each one is a backend that found no free space in the WAL buffers and wrote WAL itself, inside its own commit path. " +
                  "This is not checkpoint pressure: that is requested checkpoints reaching max_wal_size, and it says nothing about the " +
                  "in-memory WAL buffer this counter measures. ");

        if ((KnobMeta(full, "wal_reset_count") ?? 0) > 0 || (KnobMeta(full, "postmaster_restart_count") ?? 0) > 0)
            sb.Append("A statistics reset or a restart fell inside the window. The intervals spanning one are left out, so these totals are a floor. ");

        if ((KnobMeta(full, "wal_io_timing_in_pg_stat_io") ?? 0) > 0)
            sb.Append("PostgreSQL 18 moved the WAL write and sync times from pg_stat_wal to pg_stat_io, so no sync time per WAL sync is stated here. ");
        else if ((KnobMeta(full, PgTargetScorer.IoReasonTimingUnreadKey) ?? 0) > 0)
            sb.Append(PgIoTimingText.UnreadSentence("track_wal_io_timing")).Append(" No sync time per WAL sync is stated. ");
        else if ((KnobMeta(full, PgTargetScorer.IoUncountedTimeMsKey) ?? 0) > 0)
            sb.Append("The server recorded a WAL sync time, but ").Append(PgIoTimingText.NoWholeInterval("track_wal_io_timing"))
              .Append(", so it is not known which syncs the time belongs to, and no sync time per WAL sync can be stated.")
              .Append(IoTimingChange(full, "track_wal_io_timing")).Append(' ');
        else if ((KnobMeta(full, "wal_io_timing_off") ?? 0) > 0)
            sb.Append("track_wal_io_timing is off, so the server did not time its WAL syncs and no sync time per WAL sync can be stated. ");
        else if (KnobMeta(full, "avg_wal_sync_ms") is { } avgSync)
        {
            var syncs = KnobMeta(full, "wal_sync_count") ?? 0;
            var timedSyncs = KnobMeta(full, "timed_wal_sync_count") ?? syncs;
            sb.Append("WAL syncs averaged ").Append(KnobNum(avgSync)).Append(" ms each over ").Append(KnobNum(timedSyncs)).Append(" syncs.")
              .Append(IoTimingPartSentence(full, timedSyncs, syncs, "WAL syncs", "track_wal_io_timing"))
              .Append(timedSyncs >= MinimumWalSyncsForDisk
                  ? " A slow sync holds the WAL buffers full while it runs, so a large figure here points at the WAL disk and not at wal_buffers. " : " ");
        }

        return new AdviceBlock(
            Headline: $"Backends are writing WAL themselves: wal_buffers filled {KnobNum(perHour)} times an hour",
            Investigation: sb.ToString(),
            Remediation: WalBuffersRemediation(full));
    }

    /// <summary>The fact is graded only below the 16 MB auto-tune cap (<see cref="PgTargetScorer.WalBuffersAutoTuneCapBytes"/>):
    /// at the cap healthy servers fill the buffers routinely under heavy WAL, so an at-cap server is not graded. Below it the
    /// line names the cap, and offers -1 only when the automatic size (shared_buffers / 32) is larger than the current one.</summary>
    private static string WalBuffersRemediation(Fact? full)
    {
        var sb = new StringBuilder(480);
        var current = KnobMeta(full, "wal_buffers_bytes");
        var sharedBuffers = KnobMeta(full, "shared_buffers_bytes");
        double? automatic = sharedBuffers is { } shared
            ? Math.Clamp(shared / 32, 64.0 * 1024, PgTargetScorer.WalBuffersAutoTuneCapBytes) : null;
        var automaticIsLarger = automatic > current;
        sb.Append("On a managed service, change wal_buffers " + ManagedSettings + " instead, where ALTER SYSTEM is not available. ");
        if (current is not null)
        {
            sb.Append("wal_buffers is ").Append(KnobBytes(current.Value)).Append(" now").Append(full is null ? string.Empty : SnapshotClause(full).Replace(" taken", ", per the configuration snapshot taken"))
              .Append(", under the 16 MB auto-tune cap (wal_buffers = -1 sizes it at shared_buffers / 32, capped at 16 MB). A server at the cap is not graded here, because healthy servers at the cap fill the buffers routinely under heavy WAL. ")
              .Append(automaticIsLarger
                  ? "A first step is ALTER SYSTEM SET wal_buffers = -1, or '16MB' to name the cap outright. "
                  : "A first step is ALTER SYSTEM SET wal_buffers = '16MB'. ");
            if (automatic is { } size && !automaticIsLarger)
                sb.Append("Setting -1 does not help here: with shared_buffers at ").Append(KnobBytes(sharedBuffers!.Value))
                  .Append(" the automatic size is ").Append(KnobBytes(size)).Append(", no larger than the current value. A larger shared_buffers raises the automatic size. ");
        }
        else
        {
            sb.Append("No wal_buffers value is in the config snapshot (get_pg_server_config shows it once collected), so whether it is under the 16 MB auto-tune cap is unknown. " +
                      "A first step is ALTER SYSTEM SET wal_buffers = '16MB'. ");
        }

        sb.Append("Then restart PostgreSQL. wal_buffers can only change at server start, so this costs a restart and a pending_restart flag until then. " +
                  "It takes shared memory from the same pool as shared_buffers, and the cost is small. Confirm wal_buffers_full stops rising on the next pass. " +
                  "If it keeps rising well past 16 MB, look at the WAL disk's sync latency instead.");
        return sb.ToString();
    }

    /// <summary>
    /// <c>PG_BACKEND_FSYNC</c> (#12136): the checkpointer's fsync request queue overflowed and a backend fsynced for
    /// itself. Rare and serious, and told apart from checkpoint pressure: this is a flush the checkpointer could not
    /// absorb, not a WAL-driven checkpoint rhythm.
    /// </summary>
    private static AdviceBlock ComposeBackendFsync(IReadOnlyDictionary<string, Fact> facts)
    {
        var fsync = KnobFact(facts, PgTargetFactKeys.BackendFsync);
        var count = fsync is null ? 0 : (KnobMeta(fsync, "backend_fsync") ?? fsync.Value);

        var sb = new StringBuilder(640);
        if (fsync is not null)
        {
            sb.Append("Over the observed window buffers_backend_fsync rose by ").Append(KnobNum(count)).Append(" (")
              .Append(KnobNum(KnobMeta(fsync, "fsync_per_hour") ?? 0)).Append(" an hour, in ")
              .Append(CountText.Plural((long)(KnobMeta(fsync, "fsync_intervals") ?? 0), "collection interval")).Append("). ");
        }
        else
        {
            sb.Append("The measured count was not frozen into this finding. get_pg_write_stats over the same window carries buffers_backend_fsync. ");
        }

        sb.Append("A backend only fsyncs for itself when the checkpointer's queue of fsync requests is full, so the query stalled on a disk flush it " +
                  "should never have run. It is rare and serious, and it is not checkpoint pressure: that is the requested-versus-timed ratio of " +
                  "checkpoints, which can be healthy while this counter climbs. The counter exists before PostgreSQL 17 and is gone from 17 on. ");

        if (fsync is not null && ((KnobMeta(fsync, "bgwriter_reset_count") ?? 0) > 0 || (KnobMeta(fsync, "postmaster_restart_count") ?? 0) > 0))
            sb.Append("A statistics reset or a restart fell inside the window. The intervals spanning one are left out, so this count is a floor. ");

        return new AdviceBlock(
            Headline: fsync is null
                ? "Backends ran their own fsync: the checkpointer's request queue overflowed"
                : $"Backends ran their own fsync {KnobNum(count)} times: the checkpointer's request queue overflowed",
            Investigation: sb.ToString(),
            Remediation: BackendFsyncRemediation(fsync));
    }

    /// <summary>
    /// The three flush-spreading settings the backend-fsync advice suggests. They are mostly the PostgreSQL 14 to 16
    /// Linux defaults (0.9, 256kB, 512kB), so a line for a setting already at the value would claim the problem was
    /// handled. A line is given only for a setting that differs or that the snapshot did not show.
    /// </summary>
    private static string BackendFsyncRemediation(Fact? fsync)
    {
        var storage = "Look at the storage first: get_pg_io_stats and the checkpoint_sync_time_ms in get_pg_write_stats show whether fsync itself is slow, " +
                      "and a slow disk is the usual cause. ";

        var completion = KnobMeta(fsync, "checkpoint_completion_target");
        var checkpointFlush = KnobMeta(fsync, "checkpoint_flush_after_bytes");
        var bgwriterFlush = KnobMeta(fsync, "bgwriter_flush_after_bytes");
        var snapshot = fsync is null ? string.Empty : SnapshotClause(fsync);

        var lines = new List<string>(3);
        var matching = new List<string>(3);
        if (completion is { } c && Math.Abs(c - 0.9) < 1e-9) matching.Add("checkpoint_completion_target = 0.9");
        else lines.Add("ALTER SYSTEM SET checkpoint_completion_target = 0.9" + (completion is { } cc ? $" (now {KnobNum(cc)})" : string.Empty));
        if (checkpointFlush is { } cf && Math.Abs(cf - 256 * 1024) < 0.5) matching.Add("checkpoint_flush_after = 256kB");
        else lines.Add("ALTER SYSTEM SET checkpoint_flush_after = '256kB'" + (checkpointFlush is { } cfb ? $" (now {KnobBytes(cfb)})" : string.Empty));
        if (bgwriterFlush is { } bf && Math.Abs(bf - 512 * 1024) < 0.5) matching.Add("bgwriter_flush_after = 512kB");
        else lines.Add("ALTER SYSTEM SET bgwriter_flush_after = '512kB'" + (bgwriterFlush is { } bfb ? $" (now {KnobBytes(bfb)})" : string.Empty));

        var known = completion is not null && checkpointFlush is not null && bgwriterFlush is not null;
        var lever = "The queue is the checkpointer's own, so the levers are the ones that shrink or drain it: shared_buffers (the request queue is sized from it, so " +
                    "raising it enlarges the queue, and it needs a restart), checkpoint frequency (checkpoint_timeout and max_wal_size: if PG_CHECKPOINT_PRESSURE " +
                    "also fired, follow what that finding says about max_wal_size), and the storage's fsync latency. ";

        if (matching.Count == 3)
        {
            return storage + $"The configuration snapshot{snapshot} shows the flush-spreading settings already at the values usually suggested " +
                   "(checkpoint_completion_target 0.9, checkpoint_flush_after 256kB, bgwriter_flush_after 512kB, the PostgreSQL 14 to 16 defaults on Linux), " +
                   "so changing them again would do nothing. " + lever +
                   "Confirm buffers_backend_fsync stays flat on the next pass.";
        }

        var sb = new StringBuilder(640);
        sb.Append(storage);
        if (known)
            sb.Append("The configuration snapshot").Append(snapshot).Append(" shows ").Append(matching.Count == 0 ? "none of the flush-spreading settings at the suggested values. " : string.Join(", ", matching) + " already, so only the others change. ");
        else
            sb.Append("The configuration snapshot did not show every one of these settings. On PostgreSQL 14 to 16 on Linux they are usually the defaults already, so check SHOW first and apply only a line that differs. ");
        sb.Append("Then spread the flushes so the queue does not fill: ").Append(string.Join(", ", lines))
          .Append(", then SELECT pg_reload_conf(). All three apply on a reload with no restart. ")
          .Append(lever).Append("Confirm buffers_backend_fsync stays flat on the next pass.");
        return sb.ToString();
    }

    /// <summary>The one Aurora sentence, shared by both <c>not_applicable</c> facts; the pressure fact's shape
    /// (<c>timed_per_hour</c>, <c>requested_share</c>) is stated when it is in hand.</summary>
    private static AdviceBlock ComposeAuroraNotApplicable(string headline, Fact? pressure)
    {
        var shape = pressure is not null && KnobMeta(pressure, "timed_per_hour") is { } timedPerHour
            ? $" This window the counters reported {KnobNum(timedPerHour)} timed checkpoints an hour at a requested share of {KnobPct(pressure.Value)}: the synthetic one-a-minute rhythm, not a checkpoint schedule anyone set."
            : string.Empty;

        return new AdviceBlock(
            Headline: headline,
            Investigation:
                "On Aurora PostgreSQL the storage layer owns checkpointing: the checkpointer counters the engine surfaces are " +
                "synthetic (a timed checkpoint every minute, a requested share of zero, on every measured cluster), max_wal_size " +
                "does not govern when dirty pages reach storage, and nothing in the parameter group moves this ratio. The " +
                "finding is therefore not applicable here and is not graded." + shape,
            Remediation:
                "Read write pressure where Aurora reports it: the cluster's storage and I/O metrics (get_pg_io_stats, and " +
                "the instance CPU and wait findings), rather than these counters; get_pg_write_stats shows the synthetic " +
                "checkpointer series beside the background-writer figures Aurora does supply.");
    }

    /// <summary>Said when max_wal_size is under the size for the measured WAL: a sizing target from an average rate, which does not show what requested a checkpoint.</summary>
    private const string WalCanBeTheCause =
        "At the measured WAL rate max_wal_size does not hold the WAL between two timed checkpoints with headroom, so WAL can be the cause. " +
        "A CHECKPOINT statement and a base backup request a checkpoint too, and the counters do not say which one did. ";

    private static AdviceBlock ComposeCheckpointPressure(IReadOnlyDictionary<string, Fact> facts)
    {
        var pressure = KnobFact(facts, PgTargetFactKeys.CheckpointPressure);
        var knob = KnobFact(facts, PgTargetFactKeys.ConfigMaxWalSize);

        if (pressure is not null && (KnobMeta(pressure, "not_applicable") ?? 0) > 0)
            return ComposeAuroraNotApplicable("Checkpoint pressure is not applicable on Aurora: the storage layer owns checkpointing", pressure);

        if (pressure is null)
        {
            return new AdviceBlock(
                Headline: "Checkpoints are being requested early: requested checkpoints outnumber timed ones",
                Investigation:
                    "A checkpoint is TIMED when checkpoint_timeout elapses and REQUESTED when WAL reaches max_wal_size first, or by a " +
                    "CHECKPOINT statement or a base backup. When WAL is the cause, max_wal_size is too small for this write rate. " +
                    "The measured share, WAL rate and checkpoint timing were not frozen into this finding; " +
                    "get_pg_write_stats over the same window carries them.",
                Remediation: MaxWalSizeRemediation(knob, pressure));
        }

        var requested = KnobMeta(pressure, "checkpoints_requested") ?? 0;
        var timed = KnobMeta(pressure, "checkpoints_timed") ?? 0;
        var total = KnobMeta(pressure, "checkpoints_total") ?? (requested + timed);
        var share = pressure.Value;
        var walHolds = PgConfigSizing.MaxWalSizeHoldsMeasuredWal(knob, pressure);

        var sb = new StringBuilder(640);
        sb.Append("Over the observed window the engine ran ").Append(KnobNum(total)).Append(" checkpoints: ")
          .Append(KnobNum(requested)).Append(" requested and ").Append(KnobNum(timed))
          .Append(" timed (checkpoint_timeout elapsed): a requested share of ").Append(KnobPct(share)).Append(". ");

        var expectedTimed = KnobMeta(pressure, "expected_timed_checkpoints");
        var timeoutSeconds = KnobMeta(pressure, "checkpoint_timeout_s");
        if (expectedTimed is not null && timeoutSeconds is not null)
        {
            sb.Append("checkpoint_timeout is ").Append(KnobSeconds(timeoutSeconds.Value))
              .Append(", so the timer alone would have produced about ").Append(KnobNum(expectedTimed.Value))
              .Append(" over that time. ");
        }

        AppendWalSentence(sb, pressure);
        if (walHolds is null)
            sb.Append("Whether WAL reached max_wal_size was not measured: a CHECKPOINT statement and a base backup request a checkpoint too. ");
        else if (walHolds == false)
            sb.Append(WalCanBeTheCause);

        var writeMs = KnobMeta(pressure, "checkpoint_write_ms") ?? 0;
        var syncMs = KnobMeta(pressure, "checkpoint_sync_ms") ?? 0;
        if (writeMs > 0 || syncMs > 0)
        {
            sb.Append("The checkpointer spent ").Append(KnobNum(writeMs / 1000.0)).Append(" s writing and ")
              .Append(KnobNum(syncMs / 1000.0)).Append(" s in fsync across them. ");
        }

        var resets = (KnobMeta(pressure, "checkpointer_reset_count") ?? 0) + (KnobMeta(pressure, "wal_reset_count") ?? 0);
        if (resets > 0)
            sb.Append("Statistics were reset ").Append(CountText.Plural((long)resets, "time")).Append(" inside the window, so these totals are a floor. ");

        /* #3955: PostgreSQL counts a shutdown checkpoint as requested and keeps the count across the restart, and its own
           write and sync phases land in the same counters, so the collector left the restart-spanning intervals out of
           the checkpoint figures rather than read them as the workload's. */
        var restarts = KnobMeta(pressure, "postmaster_restart_count") ?? 0;
        if (restarts > 0)
            sb.Append("PostgreSQL restarted ").Append(CountText.Plural((long)restarts, "time")).Append(" inside the window; a shutdown checkpoint " +
                      "counts as requested and its own write and sync phases land in the same counters, so the collection " +
                      "interval(s) spanning a restart are left out of the requested count and the checkpoint write and sync " +
                      "time rather than read as WAL pressure. ");

        sb.Append("Each requested checkpoint flushes every dirty buffer early and re-arms full-page images for the pages " +
                  "touched next, so a server in this state writes more WAL per transaction than the same server checkpointing " +
                  "on the clock.");

        return new AdviceBlock(
            Headline: $"Checkpoints are being requested early: {KnobNum(requested)} of {KnobNum(total)} checkpoints ({KnobPct(share)}) were requested, not timed",
            Investigation: sb.ToString(),
            Remediation: MaxWalSizeRemediation(knob, pressure));
    }

    private static AdviceBlock ComposeMaxWalSize(IReadOnlyDictionary<string, Fact> facts)
    {
        var knob = KnobFact(facts, PgTargetFactKeys.ConfigMaxWalSize);
        var pressure = KnobFact(facts, PgTargetFactKeys.CheckpointPressure);

        if (knob is not null && (KnobMeta(knob, "not_applicable") ?? 0) > 0)
            return ComposeAuroraNotApplicable($"max_wal_size is {KnobMb(knob.Value)}, not a finding on Aurora, where the engine does not consult it", pressure);

        var stated = knob is null
            ? "at the shipped default of 1 GB"
            : KnobMb(knob.Value) + (knob.Value <= PgTargetScorer.MaxWalSizeDefaultMb ? ": the shipped default" : string.Empty);

        var sb = new StringBuilder(640);
        sb.Append("`max_wal_size` is the soft ceiling on WAL between checkpoints: when the WAL written since the last checkpoint " +
                  "reaches it, a checkpoint is REQUESTED regardless of checkpoint_timeout. ");
        var walHolds = PgConfigSizing.MaxWalSizeHoldsMeasuredWal(knob, pressure);
        if (walHolds != true)
            sb.Append("1 GB is what every install ships with, sized for no workload in particular. ");

        if (pressure is not null && pressure.BaseSeverity > 0)
        {
            sb.Append("Most checkpoints this window did not wait for the timer: ")
              .Append(KnobNum(KnobMeta(pressure, "checkpoints_requested") ?? 0)).Append(" of ")
              .Append(KnobNum(KnobMeta(pressure, "checkpoints_total") ?? 0)).Append(" checkpoints (")
              .Append(KnobPct(pressure.Value)).Append(") were requested. ");
            AppendWalSentence(sb, pressure);
            if (walHolds == false)
                sb.Append(WalCanBeTheCause);
        }
        else if (pressure is not null)
        {
            sb.Append("Checkpoints ran on the clock this window (requested share ").Append(KnobPct(pressure.Value))
              .Append(walHolds == true ? "). " : "), so this is a convention finding: the default is in place, but the workload has not yet hit it. ");
            AppendWalSentence(sb, pressure);
        }
        else
        {
            sb.Append("No checkpoint counters were collected for this window (pg_write_stats needs PostgreSQL 14+), so this is a " +
                      "convention finding: the default is in place and whether the workload hits it is unmeasured here. ");
        }

        var timeout = KnobMeta(knob, "checkpoint_timeout_s");
        if (timeout is not null)
            sb.Append("checkpoint_timeout is ").Append(KnobSeconds(timeout.Value)).Append(". ");

        var walCompression = KnobFact(facts, PgTargetFactKeys.ConfigWalCompression);
        if (walCompression is not null && walCompression.Value == 0)
            sb.Append("wal_compression is off, so every post-checkpoint full-page image is written uncompressed.");

        return new AdviceBlock(
            Headline: $"max_wal_size is {stated}",
            Investigation: sb.ToString().TrimEnd(),
            Remediation: MaxWalSizeRemediation(knob, pressure));
    }

    private const string UnmeasuredWalSteps =
        "A CHECKPOINT statement on a schedule and a base backup request one too: check for both first. log_checkpoints writes the reason of each " +
        "checkpoint to the server log. Only when it names WAL does a larger max_wal_size help. ";

    /// <summary>
    /// Why the WAL figures are absent from <c>PG_CHECKPOINT_PRESSURE</c> (#7457): each cause gets its own words, and
    /// only an Aurora target is told about Aurora. The collector stamps the cause (<c>not_applicable_on_aurora</c>,
    /// <c>reason_pg_stat_wal_absent</c>, <c>wal_not_populated</c>, <c>wal_cause_unknown</c>), and a fact with none is a
    /// gap of unknown cause.
    /// </summary>
    private static (string Investigation, string Remediation) WalGapWords(Fact? pressure)
    {
        if ((KnobMeta(pressure, "not_applicable_on_aurora") ?? 0) > 0)
            return ("WAL volume is not reported on this Aurora target (pg_stat_wal is not implemented on Aurora), so the bytes " +
                    "behind each requested checkpoint cannot be stated here. ",
                    "WAL volume is not reported on Aurora, so WAL is not shown to be what requested these checkpoints. " + UnmeasuredWalSteps);
        if ((KnobMeta(pressure, "reason_pg_stat_wal_absent") ?? 0) > 0)
            return ("WAL volume is not reported because pg_stat_wal does not exist below PostgreSQL 14, so the bytes " +
                    "behind each requested checkpoint cannot be stated here. ",
                    "WAL volume is not reported below PostgreSQL 14, so WAL is not shown to be what requested these checkpoints. " + UnmeasuredWalSteps);
        if ((KnobMeta(pressure, "wal_not_populated") ?? 0) > 0)
            return ("pg_stat_wal reports no WAL for this window although checkpoints wrote buffers, so its counters are not " +
                    "being populated here (or the writes were to unlogged tables, which write no WAL), and the bytes behind each " +
                    "requested checkpoint cannot be stated. ",
                    "pg_stat_wal is not being populated here, so WAL is not shown to be what requested these checkpoints. " + UnmeasuredWalSteps);
        if ((KnobMeta(pressure, "wal_cause_unknown") ?? 0) > 0)
            return ("The WAL columns came back NULL for this window and the cause could not be determined, because this server's " +
                    "engine and version are not known to the analysis, so the bytes behind each requested checkpoint cannot be stated here. ",
                    "WAL volume is not available and its cause is not known, so WAL is not shown to be what requested these checkpoints. " + UnmeasuredWalSteps);
        return ("WAL volume is not reported for this server, so the bytes behind each requested checkpoint cannot be stated here. ",
                "WAL volume is not reported for this server, so WAL is not shown to be what requested these checkpoints. " + UnmeasuredWalSteps);
    }

    /// <summary>The WAL-volume sentence, or the honest gap: <see cref="WalGapWords"/> names which one, and a tracked zero
    /// says no WAL was written rather than that WAL cannot be reported.</summary>
    private static void AppendWalSentence(StringBuilder sb, Fact pressure)
    {
        if ((KnobMeta(pressure, "wal_tracked") ?? 0) <= 0)
        {
            sb.Append(WalGapWords(pressure).Investigation);
            return;
        }

        var walBytes = KnobMeta(pressure, "wal_bytes") ?? 0;
        if (walBytes <= 0)
        {
            sb.Append("No WAL was written in this window, so there is no WAL volume to size from. ");
            return;
        }

        var perSec = KnobMeta(pressure, "wal_bytes_per_sec") ?? 0;
        var perCheckpoint = KnobMeta(pressure, "wal_bytes_per_checkpoint");
        sb.Append("It wrote ").Append(KnobBytes(walBytes)).Append(" of WAL over the window: ")
          .Append(KnobBytes(perSec)).Append("/s");
        if (perCheckpoint is not null)
            sb.Append(", about ").Append(KnobBytes(perCheckpoint.Value)).Append(" per checkpoint interval");
        sb.Append(". ");

        var fpi = KnobMeta(pressure, "wal_fpi");
        if (fpi is not null && fpi.Value > 0)
            sb.Append(KnobNum(fpi.Value)).Append(" of those records were full-page images. ");
    }

    /// <summary>
    /// One remediation for both roots: the WAL <c>checkpoint_timeout</c> produces at the measured rate is the figure
    /// <c>max_wal_size</c> has to hold, with headroom. A size that holds it needs no change. Without a measured rate the
    /// block says how to get one.
    /// </summary>
    private static string MaxWalSizeRemediation(Fact? knob, Fact? pressure)
    {
        var sb = new StringBuilder(640);
        var current = knob is null ? "1 GB (assumed: no config snapshot)" : KnobMb(knob.Value);

        var perSec = KnobMeta(pressure, "wal_bytes_per_sec");
        var timeout = KnobMeta(pressure, "checkpoint_timeout_s") ?? KnobMeta(knob, "checkpoint_timeout_s");
        var tracked = (KnobMeta(pressure, "wal_tracked") ?? 0) > 0;

        if (pressure is not null && tracked && perSec is not null && timeout is not null && perSec.Value > 0)
        {
            var perTimeout = perSec.Value * timeout.Value;
            if (PgConfigSizing.MaxWalSizeHoldsMeasuredWal(knob, pressure) == true)
            {
                sb.Append("At the measured ").Append(KnobBytes(perSec.Value)).Append("/s, one checkpoint_timeout (")
                  .Append(KnobSeconds(timeout.Value)).Append(") produces about ").Append(KnobBytes(perTimeout))
                  .Append(" of WAL. The current ").Append(current).Append(" holds that with headroom, so no change is needed.");
                /* The rate is a window average, so a short burst can still fill max_wal_size. */
                if (pressure.BaseSeverity > 0)
                    sb.Append(" The requested checkpoints then come from something else: a CHECKPOINT statement, a base backup, " +
                              "or a burst of writes that the average rate does not show.");
                return sb.ToString();
            }

            sb.Append("At the measured ").Append(KnobBytes(perSec.Value)).Append("/s, one checkpoint_timeout (")
              .Append(KnobSeconds(timeout.Value)).Append(") produces about ").Append(KnobBytes(perTimeout))
              .Append(" of WAL; max_wal_size is ").Append(current)
              .Append(". Raise it so that figure fits with headroom for the checkpoint to spread over checkpoint_completion_target " +
                      ": two to three times the per-timeout volume is a common judgment, stated as one, not a rule, then confirm " +
                      "the requested share falls on the next pass. ");
        }
        else if (pressure is not null && !tracked)
        {
            sb.Append("max_wal_size is ").Append(current).Append(". ").Append(WalGapWords(pressure).Remediation);
        }
        else if (pressure is not null && (KnobMeta(pressure, "wal_bytes") ?? 0) <= 0)
        {
            sb.Append("max_wal_size is ").Append(current)
              .Append(". No WAL was written in this window, so there is no volume to size against: read the next window that " +
                      "has write activity before changing it. ");
        }
        else
        {
            sb.Append("max_wal_size is ").Append(current)
              .Append(". No measured WAL rate accompanies this finding, so there is no number to size against yet: read " +
                      "get_pg_write_stats over a busy window for wal_bytes and the requested-vs-timed split. ").Append(UnmeasuredWalSteps);
        }

        sb.Append("The setting is reloadable (no restart; on a managed service it is changed " + ManagedSettings + "). Counter-objectives: pg_wal " +
                  "grows to roughly the new size on disk, and crash recovery replays up to that much WAL, size the volume and " +
                  "the recovery-time expectation with it. wal_compression trades CPU for fewer full-page-image bytes and is the " +
                  "other lever on the same ratio.");

        return sb.ToString();
    }

    /// <summary>The levers and their counter-objectives, stated once for the context fact and the anomaly alike.
    /// <c>full_page_writes</c> is deliberately absent: posture, never a performance lever (D6).</summary>
    private const string WalVolumeLevers =
        "Correlate first: WAL volume is the write workload, so a shift is a deployment, a batch schedule, a bulk load or a " +
        "reindex before it is a setting, find what changed. Then the levers, each with its cost: wal_compression trades CPU " +
        "for fewer full-page-image bytes; a larger max_wal_size absorbs the volume between checkpoints at the cost of pg_wal " +
        "footprint and crash-recovery replay time (the checkpoint pressure finding carries the arithmetic when it co-fired); and " +
        "batch sizing, fewer, larger transactions write fewer full-page images than many small ones touching the same pages " +
        "across checkpoints, is the application's to change. Downstream, a replication slot retains every byte of this " +
        "until its consumer reads it.";

    /// <summary>
    /// <c>PG_WAL_VOLUME_SHIFT</c>: the mean and peak WAL bytes per second the window measured, or in the
    /// <c>unavailable</c> shape which reason and where per-statement WAL still is. Base 0, so it roots no card and is
    /// reached by key through <c>get_analysis_facts</c> and <see cref="Static"/>.
    /// </summary>
    private static AdviceBlock ComposeWalVolumeShift(IReadOnlyDictionary<string, Fact> facts)
    {
        var shift = KnobFact(facts, PgTargetFactKeys.WalVolumeShift);

        if (shift is not null && (KnobMeta(shift, "unavailable") ?? 0) > 0)
        {
            if ((KnobMeta(shift, "reason_wal_stats_not_populated") ?? 0) > 0)
            {
                return new AdviceBlock(
                    Headline: "pg_stat_wal reports no WAL, but checkpoints wrote buffers",
                    Investigation:
                        "Cluster-wide WAL volume (wal_bytes / wal_records in pg_write_stats) read zero over the whole window while " +
                        "checkpoints wrote buffers, so the counters are not being populated on this server (or the writes were to " +
                        "unlogged tables, which write no WAL). No rate is stated and nothing is graded. Per-statement WAL volume is " +
                        "collected from pg_stat_statements (wal_bytes per statement) and read by get_pg_top_queries.",
                    Remediation:
                        "Check that pg_stat_wal answers on the server (SELECT wal_records, wal_bytes FROM pg_stat_wal) and that the " +
                        "writes are logged, and read get_pg_top_queries for the statements generating WAL.");
            }

            if ((KnobMeta(shift, "reason_wal_cause_unknown") ?? 0) > 0)
            {
                return new AdviceBlock(
                    Headline: "WAL volume is not reported and the cause is not known",
                    Investigation:
                        "Cluster-wide WAL volume (wal_bytes / wal_records in pg_write_stats) came back NULL over the whole window, and " +
                        "the cause could not be determined because this server's engine and version are not known to the analysis. " +
                        "No rate is stated and nothing is graded - an absent counter is not a zero. Per-statement WAL volume is " +
                        "collected from pg_stat_statements (wal_bytes per statement) and read by get_pg_top_queries, except on Aurora, which does not count it.",
                    Remediation:
                        "Let the server's engine and version be collected so the analysis can name the cause of the gap, and read get_pg_top_queries for the statements generating WAL if the engine is not Aurora.");
            }

            /* Aurora counts no WAL per statement either, so its advice names what it does report (#13734). */
            if ((KnobMeta(shift, "reason_wal_stats_not_reported") ?? 0) > 0)
            {
                return new AdviceBlock(
                    Headline: "WAL volume is not reported by this engine",
                    Investigation:
                        "Cluster-wide WAL volume (wal_bytes / wal_records in pg_write_stats) is not available on this server: pg_stat_wal is not " +
                        "implemented on Aurora: pg_stat_get_wal() raises 0A000, so the collector types the WAL columns NULL. " +
                        "No rate is stated and nothing is graded: an absent counter is not a zero. " + PgWriteStatsText.AuroraStatementWalNote,
                    Remediation:
                        "Read write volume where this engine reports it: the cluster's storage and I/O metrics for the volume the storage layer absorbed, " +
                        "and the calls and rows of write statements in get_pg_top_queries.");
            }

            var reason = (KnobMeta(shift, "reason_pg_stat_wal_absent") ?? 0) > 0
                ? "this server's registry major is below 14, and pg_stat_wal does not exist there"
                : "the collector stored no WAL figures for it";
            return new AdviceBlock(
                Headline: "WAL volume is not reported by this engine",
                Investigation:
                    $"Cluster-wide WAL volume (wal_bytes / wal_records in pg_write_stats) is not available on this server: {reason}. " +
                    "No rate is stated and nothing is graded: an absent counter is not a zero. Per-statement WAL volume is still " +
                    "collected from pg_stat_statements (wal_bytes per statement) and read by get_pg_top_queries.",
                Remediation:
                    "Read write volume where this engine reports it: get_pg_top_queries for the statements generating WAL.");
        }

        if (shift is null || KnobMeta(shift, "avg_wal_bytes_per_sec") is not { } mean)
        {
            return new AdviceBlock(
                Headline: "WAL volume this window, in the unit its anomaly is judged in",
                Investigation:
                    "The mean and peak WAL bytes per second across the window's collections (wal_bytes from pg_write_stats, " +
                    "differenced per collection with wal_stats_reset honoured). Context, not a finding: WAL volume is a " +
                    "server-relative quantity with no absolute bar, it is graded only by ANOMALY_PG_WAL_VOLUME against this " +
                    "server's own hour-of-week baseline, and that anomaly folds onto the checkpoint-pressure incident it leads.",
                Remediation: WalVolumeLevers);
        }

        var peak = KnobMeta(shift, "peak_wal_bytes_per_sec") ?? mean;
        var total = KnobMeta(shift, "wal_bytes") ?? 0;
        if (total <= 0 && mean <= 0 && peak <= 0)
        {
            return new AdviceBlock(
                Headline: "No WAL was written this window",
                Investigation:
                    $"pg_stat_wal reported no WAL (bytes and records both zero) across {KnobNum(KnobMeta(shift, "rated_samples") ?? 0)} rated " +
                    "collections, and no checkpoint wrote buffers, so this server was quiet and there is no WAL volume to size " +
                    "from. Context, not a finding: it is a measured zero, not a gap in the counters.",
                Remediation:
                    "Nothing to change on WAL volume. Read a window with write activity before sizing max_wal_size or " +
                    "wal_compression.");
        }
        var resets = KnobMeta(shift, "wal_reset_count") ?? 0;
        var sb = new StringBuilder(480);
        sb.Append("Over the observed window this server wrote ").Append(KnobBytes(total)).Append(" of WAL: a mean of ")
          .Append(KnobBytes(mean)).Append("/s across ").Append(KnobNum(KnobMeta(shift, "rated_samples") ?? 0))
          .Append(" rated collections, peaking at ").Append(KnobBytes(peak)).Append("/s in one collection interval. ");
        if (resets > 0)
            sb.Append("WAL statistics were reset ").Append(CountText.Plural((long)resets, "time")).Append(" inside the window, so the total is a floor. ");
        sb.Append("Context, not a finding: WAL volume has no absolute bar, the same rate is routine on one server and a " +
                  "regression on another, so it is graded only by ANOMALY_PG_WAL_VOLUME against this server's own hour-of-week " +
                  "baseline, and that anomaly folds onto the checkpoint-pressure incident it leads.");

        return new AdviceBlock(
            Headline: $"WAL volume: {KnobBytes(mean)}/s mean, {KnobBytes(peak)}/s peak this window",
            Investigation: sb.ToString(),
            Remediation: WalVolumeLevers);
    }

    /// <summary>The static block for <c>ANOMALY_PG_WAL_VOLUME</c>. Built on first use, NOT as a <c>static readonly</c>
    /// initializer: it concatenates <c>s_anomalyHedge</c> from another partial file, and C# leaves static field
    /// initialization order across partial files unspecified, so an initializer could read the hedge as null. One
    /// instance, so <c>ReferenceEquals</c> still tells "fell back" from "composed".</summary>
    private static AdviceBlock WalVolumeStatic => s_walVolumeStatic ??= new(
        Headline: "WAL volume ran well above this server's normal for this time of week",
        Investigation:
            "The window's peak WAL bytes per second (wal_bytes from pg_write_stats, differenced per collection over its own " +
            "gap with wal_stats_reset honoured) was judged against this server's hour-of-week baseline of the same rate over " +
            "the last 30 days. WAL volume is the leading edge of checkpoint pressure and of replication-slot retention: when " +
            "it moves, the checkpointer and every slot consumer feel it next." + s_anomalyHedge,
        Remediation: WalVolumeLevers);

    private static AdviceBlock? s_walVolumeStatic;

    /// <summary>
    /// <c>ANOMALY_PG_WAL_VOLUME</c>: the deviation family's composed block, plus the ratio to the routine rate when the
    /// bucket had a mean ("9.2 MB/s against a 1.1 MB/s routine for this hour"), the deployment-correlation framing and
    /// the levers with their costs. Delegated to from <c>ComposeAnomaly</c>.
    /// </summary>
    private static AdviceBlock ComposeWalVolumeAnomaly(IReadOnlyDictionary<string, Fact> facts)
    {
        var fallback = WalVolumeStatic;
        if (!facts.TryGetValue(PgTargetFactKeys.AnomalyWalVolume, out var fact))
            return fallback;

        var block = ComposeDeviation(fact, fallback, "WAL volume", "peak_wal_bytes_per_sec", v => KnobBytes(v) + "/s");
        if (ReferenceEquals(block, fallback)) return block;

        /* The centre the detector divided by: the robust median when the bucket had one, else the mean — the same
           choice ComposeDeviation's prose makes, so the two numbers in one paragraph are one number. */
        var ratio = KnobMeta(fact, "baseline_ratio");
        var median = KnobMeta(fact, "baseline_median");
        var centre = median is > 0 ? median : KnobMeta(fact, "baseline_mean");
        var against = ratio is > 0 && centre is > 0
            ? $" That is {KnobNum(ratio.Value)}× the {KnobBytes(centre.Value)}/s this server routinely writes at this hour of the week."
            : string.Empty;
        var checkpoint = KnobFact(facts, PgTargetFactKeys.CheckpointPressure);
        var pressure = checkpoint is not null && checkpoint.BaseSeverity > 0
            ? PgConfigSizing.MaxWalSizeHoldsMeasuredWal(KnobFact(facts, PgTargetFactKeys.ConfigMaxWalSize), checkpoint) switch
            {
                true => " Checkpoint pressure co-fired this window, although max_wal_size holds the average WAL rate: that finding names the other causes.",
                false => " Checkpoint pressure co-fired this window: max_wal_size does not hold the average WAL rate with headroom, so WAL can be the cause; that finding names the others and carries the sizing arithmetic.",
                null => " Checkpoint pressure co-fired this window: that finding names what can request a checkpoint.",
            }
            : " Checkpoints were not yet forced this window: this is the leading edge, before the checkpointer or a slot consumer shows it.";

        return block with { Investigation = block.Investigation + against + pressure };
    }

    /// <summary>The watched SLRU caches, in the order the advice names them: the metadata prefix the fact collector writes, the name a DBA sees in
    /// <c>pg_stat_slru</c>, the setting that sizes it on PostgreSQL 17+ and the cause the DBA can act on (#12136).</summary>
    private static readonly (string Prefix, string Display, string Setting, string Cause)[] SlruCaches =
    [
        ("subtrans", "Subtrans", "subtransaction_buffers",
            "Subtransaction overflow. A transaction that opens more than 64 subtransactions (a SAVEPOINT, or a PL/pgSQL block with an EXCEPTION clause, " +
            "often emitted by an ORM or by a driver that savepoints every statement) overflows its backend's subtransaction cache. From then on every " +
            "snapshot taken on the server has to read pg_subtrans, and the Subtrans cache is where those reads land."),
        ("multixact_member", "MultiXactMember", "multixact_member_buffers",
            "Many sessions locking the same rows. A multixact is created when more than one transaction holds a lock on one row, which SELECT ... FOR SHARE, " +
            "FOR KEY SHARE and the foreign key checks that child-table inserts run against a parent row all do."),
        ("multixact_offset", "MultiXactOffset", "multixact_offset_buffers",
            "Many sessions locking the same rows. A multixact is created when more than one transaction holds a lock on one row, which SELECT ... FOR SHARE, " +
            "FOR KEY SHARE and the foreign key checks that child-table inserts run against a parent row all do."),
        ("xact", "Xact", "transaction_buffers",
            "Commit-status lookups of old transactions. Tuples whose hint bits are not set yet (after a bulk load, or before autovacuum has reached the table) " +
            "make readers consult pg_xact for each one."),
        ("committs", "CommitTs", "commit_timestamp_buffers",
            "Commit timestamp lookups. This cache is used only with track_commit_timestamp on, typically for logical replication conflict detection."),
    ];

    /// <summary>
    /// <c>PG_SLRU_MISS</c> (#12136): an SLRU cache is reading from disk. The text names the cache, its measured share
    /// and blocks, and on PostgreSQL 17+ the buffer setting with its current value (a line only when it differs).
    /// Before 17 the cache size is fixed at compile time, so the lever is the workload. A reset or restart inside the
    /// window is named as a floor.
    /// </summary>
    private static AdviceBlock ComposeSlruMiss(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.SlruMiss);
        if (fact is null)
        {
            return new AdviceBlock(
                Headline: "An SLRU cache is reading from disk",
                Investigation:
                    "pg_stat_slru shows a cache of transaction state (Subtrans, MultiXact, Xact) missing: a share of its accesses read from disk. The measured " +
                    "share was not frozen into this finding. get_pg_write_stats over the same window lists each cache as slru, with its read share.",
                Remediation: "Find the cause from the cache that is missing: Subtrans is subtransaction overflow (SAVEPOINT and EXCEPTION blocks), MultiXact is many sessions locking the same rows.");
        }

        var major = KnobMeta(fact, "pg_major") ?? 0;
        var over = new List<(string Prefix, string Display, string Setting, string Cause, double Pct, double Blocks, double Reads)>();
        foreach (var (prefix, display, setting, cause) in SlruCaches)
        {
            if (KnobMeta(fact, prefix + "_read_pct") is { } pct && pct >= PgTargetScorer.SlruMissPercentConcerning)
                over.Add((prefix, display, setting, cause, pct, KnobMeta(fact, prefix + "_blocks") ?? 0, KnobMeta(fact, prefix + "_reads") ?? 0));
        }
        if (over.Count == 0) over.Add(("", "an SLRU cache", "", "", fact.Value, 0, 0));
        var worst = over.OrderByDescending(o => o.Pct).First();

        var sb = new StringBuilder(720);
        foreach (var o in over.OrderByDescending(o => o.Pct))
            sb.Append(o.Display).Append(" read ").Append(KnobNum(Math.Round(o.Pct, 1))).Append(" percent of its ").Append(KnobNum(o.Blocks)).Append(" block accesses from disk over the window (")
              .Append(KnobNum(o.Reads)).Append(" reads). ");
        if ((KnobMeta(fact, "reset_count") ?? 0) > 0)
            sb.Append("A statistics reset fell inside the window. The intervals spanning one are left out, so these figures are a floor. ");
        foreach (var o in over)
            if (o.Cause.Length > 0 && (o.Prefix != "multixact_offset" || over.All(x => x.Prefix != "multixact_member")))
                sb.Append(o.Cause).Append(' ');
        if (PgTargetScorer.SlruWaitFired(facts))
            sb.Append("The LWLock waits on the same cache are heavy in this window, so sessions are paying for these misses in time. ");
        else
            sb.Append("get_pg_wait_stats shows whether sessions are waiting on the same cache. ");

        var rem = new StringBuilder(640);
        if (over.Any(o => o.Prefix == "subtrans"))
            rem.Append("For Subtrans, find the transactions that overflowed: on PostgreSQL 16 and later, SELECT s.pid, x.subxact_count, x.subxact_overflowed FROM pg_stat_activity AS s " +
                       "CROSS JOIN LATERAL pg_stat_get_backend_subxact(s.pid) AS x WHERE x.subxact_overflowed; then remove the SAVEPOINT or EXCEPTION block from the hot path " +
                       "(a driver's per-statement autosave is the usual source), or keep each transaction under 64 subtransactions. ");
        if (over.Any(o => o.Prefix.StartsWith("multixact", StringComparison.Ordinal)))
            rem.Append("For MultiXact, find the rows many sessions lock together: replace FOR SHARE with FOR NO KEY UPDATE where the lock does not need to be shared, " +
                       "and look at foreign keys whose parent row is hot, where each child insert takes a FOR KEY SHARE lock on it. ");
        if (over.Any(o => o.Prefix == "xact"))
            rem.Append("For Xact, VACUUM the tables being read so hint bits and freezing are set, which removes the pg_xact lookups. ");
        if (major >= 17 && worst.Setting.Length > 0)
        {
            var current = KnobMeta(fact, worst.Prefix + "_buffers_setting");
            var target = current is null || current.Value <= 0 ? 1024.0 : Math.Min(current.Value * 4, 131072.0);
            if (current is not null && current.Value >= 131072.0)
                rem.Append(worst.Setting).Append(" is already at its 131,072 block (1 GB) ceiling, so the lever is the workload above. ");
            else
                rem.Append("PostgreSQL 17 and later size this cache with ").Append(worst.Setting).Append(", ")
                   .Append(current is null ? "whose current value is not in the config snapshot" : current.Value <= 0 ? "now 0, which sizes it automatically from shared_buffers" : "now " + KnobNum(current.Value) + " blocks of 8 kB")
                   .Append(". A first step, not a computed size: ALTER SYSTEM SET ").Append(worst.Setting).Append(" = ").Append(((long)target).ToString(CultureInfo.InvariantCulture))
                   .Append(" (blocks of 8 kB), then restart PostgreSQL: the setting applies only at server start, so this costs a restart. A bigger cache hides the misses and does not remove their cause. ");
        }
        else if (major > 0 && major < 17)
            rem.Append("This PostgreSQL fixes the SLRU cache sizes at compile time (the buffer settings arrived in 17), so the lever is the cause above. ");

        return new AdviceBlock(
            Headline: $"{worst.Display} cache is reading {KnobNum(Math.Round(worst.Pct, 1))} percent of its accesses from disk",
            Investigation: sb.ToString().TrimEnd(),
            Remediation: rem.Length == 0 ? "Find the cause from the cache that is missing, as above." : rem.ToString().TrimEnd());
    }
}
