/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /// <summary>
    /// Marker-guarded conf append, re-checked on EVERY start, which heals the crash window between initdb and the first append that would
    /// otherwise cost TimescaleDB (no shared_preload_libraries, CREATE EXTENSION fails).
    ///
    /// <para>Takes the data directory because the store upgrade (#1706) must apply the SAME blocks to the new cluster BEFORE pg_upgrade
    /// runs: restoring TimescaleDB into a server that has not preloaded its library fails. Windows-attributed because the v12 heal reads the
    /// major through <see cref="DarlingStoreUpgrade.TryReadDataDirectoryMajor"/>.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal void EnsureConfAppended(string dataDirectory) => EnsureConfAppended(dataDirectory, null);

    /// <summary><see cref="EnsureConfAppended(string)"/> with the data-volume read replaceable, so a test can say
    /// what free space each start sees (#5459). Production always passes null.</summary>
    [SupportedOSPlatform("windows")]
    internal void EnsureConfAppended(string dataDirectory, Func<string, (long AvailableFreeBytes, long TotalBytes)>? readVolumeSpace)
    {
        var confPath = Path.Combine(dataDirectory, "postgresql.conf");
        if (!File.Exists(confPath))
        {
            throw new InvalidOperationException(
                $"{confPath} is missing although PG_VERSION exists — the data directory looks damaged. " +
                "Stop the service, move/delete the data directory to re-initialize (destroys collected history), " +
                "or restore it from backup.");
        }

        var conf = File.ReadAllText(confPath);
        if (!conf.Contains(ConfMarker, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildConfAppend(_config.Port));
            _logger.LogInformation("Appended managed settings to postgresql.conf (timescaledb preload, port {Port}, loopback only)", _config.Port);
        }

        /* Checked independently of the v1 marker: clusters initialized before the worker sizing
           existed have v1 but not v2, and heal here on their next start. */
        if (!conf.Contains(ConfMarkerV2, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildWorkerSizingConfAppend());
            _logger.LogInformation("Appended v2 worker sizing to postgresql.conf (derived from {Hypertables} hypertables; effective from the next PostgreSQL restart)", TimescaleSupport.HypertableTables.Count);
        }

        /* Checked independently of v1/v2: an already-provisioned cluster has v1 + v2 but not v3, and heals
           by GAINING the memory block here on its next start. shared_buffers is restart-only, so it applies
           whenever the service next owns the start — exactly the worker-sizing story. Derived from the host's
           physical RAM at runtime (SCALE-READINESS for the up-to-500-servers store, not a fix for pressure). */
        if (!conf.Contains(ConfMarkerV3, StringComparison.Ordinal))
        {
            var ramBytes = GetTotalPhysicalMemoryBytes();
            File.AppendAllText(confPath, BuildMemorySizingConfAppend(ramBytes));
            var derived = DeriveMemorySettings(ramBytes);
            _logger.LogInformation(
                "Appended v3 memory sizing to postgresql.conf (host RAM {RamMb} MB -> shared_buffers {SharedBuffers}MB, effective_cache_size {EffectiveCache}MB, maintenance_work_mem {Maintenance}MB, work_mem {WorkMem}MB; effective from the next PostgreSQL restart)",
                ramBytes / (1024L * 1024L), derived.SharedBuffersMb, derived.EffectiveCacheSizeMb, derived.MaintenanceWorkMemMb, derived.WorkMemMb);
        }

        /* Checked independently of v1/v2/v3: an already-provisioned cluster heals by GAINING the
           write-throughput block (connection headroom + WAL ceiling) on its next start. */
        if (!conf.Contains(ConfMarkerV4, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildWriteThroughputConfAppend());
            _logger.LogInformation(
                "Appended v4 write throughput to postgresql.conf (max_connections 200, max_wal_size 4GB; effective from the next PostgreSQL restart)");
        }

        /* Checked independently of v1-v4: a cluster provisioned under the old min(25%, 8 GB)
           shared_buffers rule heals DOWN to the co-located cap (last-occurrence-wins override). */
        if (!conf.Contains(ConfMarkerV5, StringComparison.Ordinal))
        {
            var v5RamBytes = GetTotalPhysicalMemoryBytes();
            File.AppendAllText(confPath, BuildColocatedSizingConfAppend(v5RamBytes));
            _logger.LogInformation(
                "Appended v5 co-located sizing to postgresql.conf (shared_buffers = {SharedBuffers}MB, capped at min(25% RAM, 1GB); effective from the next PostgreSQL restart)",
                DeriveMemorySettings(v5RamBytes).SharedBuffersMb);
        }

        /* Checked independently of v1-v5: an existing cluster heals by GAINING the log-rotation block
           (#1652). logging_collector is restart-only, and this append runs before pg_ctl start, so it is
           effective immediately on this very start. */
        if (!conf.Contains(ConfMarkerV6, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildLogRotationConfAppend());
            _logger.LogInformation(
                "Appended v6 log rotation to postgresql.conf (logging collector, 7-file weekday ring under {LogDir}; pg.log keeps only pg_ctl and pre-collector startup lines)",
                Path.Combine(dataDirectory, "log"));
        }

        /* Checked independently of v1-v6: a store whose v3 block wrote maintenance_work_mem under the old
           min(5% RAM, 1 GB) rule heals UP to the measured 1.5 GB compression floor (last-occurrence-wins
           override, #1777). This is what carries the fix to EXISTING stores — the formula alone would only
           ever have reached a fresh initdb. */
        if (!conf.Contains(ConfMarkerV7, StringComparison.Ordinal))
        {
            var v7RamBytes = GetTotalPhysicalMemoryBytes();
            File.AppendAllText(confPath, BuildCompressionMemoryConfAppend(v7RamBytes));
            _logger.LogInformation(
                "Appended v7 compression memory to postgresql.conf (maintenance_work_mem = {Maintenance}MB from min(max(5% RAM, 1536MB), 25% RAM, 2047MB); TimescaleDB compression sorts on this setting)",
                DeriveMemorySettings(v7RamBytes).MaintenanceWorkMemMb);
        }

        /* v8 (#2845): the ONE block not keyed on a version marker. Every check above asks "is this marker
           absent?", which is true exactly once in a cluster's life, so none of them notices that the host
           it derived from has been replaced underneath it. This asks "was the sizing derived under the
           hardware we are on now?" by comparing the LAST fingerprint in the file, and re-states the
           host-derived settings when it was not.

           Runs unconditionally rather than only for pre-existing clusters, including straight after a
           fresh initdb has just written v3 with identical values. The redundant first block is the price of
           a simple invariant — after any start, the conf carries a fingerprint for the CURRENT host — and
           without recording one on the first start there would be nothing for the second start to compare
           against. It converges immediately: the next start finds its own fingerprint and rewrites nothing.

           REPLACES rather than appends (#4207). A fingerprint change used to append a fresh block, and
           because the fingerprint includes the worker count, which moves with the hypertable count, each
           field store had grown three copies by the time #4207 was filed. ReplaceOrAppendHardwareSizingBlock
           rewrites the FIRST existing block in place and drops every other copy, so any fingerprint change —
           a resize or a hypertable-count change alike — now costs one rewritten block, never a growing file.
           That also removes the one remaining reason #2845 considered for splitting the worker count into
           its own fingerprint (so a hypertable-count change would not re-trigger the memory lines): with an
           in-place rewrite a worker-only change is exactly as cheap as a memory-only one, so the single
           fingerprint stays single rather than gaining a second axis with nothing left to buy. */
        /* INVARIANT this check depends on: `conf` was read ONCE at the top of this method, before v1-v7
           may have appended. That is safe only because none of them emits a line carrying
           ConfHardwareFingerprintPrefix, so nothing appended above can change this answer. A future version
           block that DID write a fingerprint line would be silently invisible here and the staleness check
           would quietly stop checking — re-read the file at that point rather than adding the block above.
           v12 (#3802) is the second every-start heal and carries its OWN stamp under ConfWalSizingStampPrefix,
           which is not a substring of this prefix (pinned), so it neither disturbs this read nor is disturbed
           by it; it runs below and reads the same once-read `conf` under the same reasoning. */
        var hypertableCount = TimescaleSupport.HypertableCount;
        var v8Authoritative = TryGetAuthoritativePhysicalMemoryBytes(out var v8RamBytes);
        var v8Fingerprint = BuildHardwareFingerprint(v8RamBytes, hypertableCount);
        if (!v8Authoritative)
        {
            /* No authoritative RAM reading, so we cannot tell whether the hardware changed. Leave whatever
               block is currently in force alone rather than re-deriving from the best-effort guess: the
               guess is a live GC figure well under true RAM, and unlike the marker-gated blocks this check
               runs on EVERY start, so acting on it would both append a block per blip and shrink the
               planner's cache estimate on a box that is fine. */
            _logger.LogWarning(
                "Skipped the v8 hardware-sizing check: total physical memory could not be read authoritatively, so a hardware change cannot be distinguished from a failed reading. The existing sizing block stays in force.");
        }
        else
        {
            /* Quantize ONCE here and pass the result down, so the values logged are necessarily the values
               written. Deriving the log line separately from the raw reading made them disagree near a GB
               boundary — a 31.5 GB host writes effective_cache_size 24576MB but logged 24192MB, a number that
               appears nowhere in the file. QuantizeRam is idempotent, so the call below still quantizes and
               still gets the same answer. Built unconditionally (not only once ShouldAppendHardwareSizing
               says yes): #4207's stale-content condition needs the text THIS build would write to compare
               against what is already there, so the decision itself depends on this value. */
            var v8QuantizedRam = QuantizeRam(v8RamBytes);
            var v8Append = BuildHardwareSizingConfAppend(v8QuantizedRam, hypertableCount);

            if (ShouldAppendHardwareSizing(conf, v8Authoritative, v8Fingerprint, v8Append))
            {
                /* Which of #4207's three conditions fired, for the log line below. Classified against the
                   same `conf` snapshot ShouldAppendHardwareSizing just decided on, in the same priority
                   order that function checks them in — not against the re-read below, though the answer is
                   identical either way (see the INVARIANT comment above: none of v1-v7 can introduce, remove
                   or move a v8 span). */
                var v8Reason =
                    !ConfHasCurrentHardwareFingerprint(conf, v8Fingerprint) ? "hardware fingerprint changed"
                    : FindHardwareSizingBlockSpans(conf).Count > 1 ? "duplicate v8 blocks found, #4207"
                    : "existing block content is stale, #4207";

                /* Re-read rather than reuse the `conf` snapshot from the top of this method: v1-v7 above may
                   have just appended their own healing blocks straight to disk (File.AppendAllText, bypassing
                   `conf` entirely), and rewriting the whole file from the stale snapshot would silently drop
                   them. None of v1-v7 can itself contain a v8 span, so this re-read cannot move or hide one. */
                var v8CurrentConf = File.ReadAllText(confPath);
                var v8PriorCopies = FindHardwareSizingBlockSpans(v8CurrentConf).Count;
                File.WriteAllText(confPath, ReplaceOrAppendHardwareSizingBlock(v8CurrentConf, v8Append));

                var v8Settings = DeriveMemorySettings(v8QuantizedRam);
                var v8Workers = DeriveWorkerSettings(hypertableCount, v8QuantizedRam);
                _logger.LogInformation(
                    "{Action} v8 hardware sizing in postgresql.conf ({Reason}; host RAM {RamMb} MB, {Hypertables} hypertables -> effective_cache_size {EffectiveCache}MB, maintenance_work_mem {Maintenance}MB, work_mem {WorkMem}MB, timescaledb.max_background_workers {BgWorkers}, max_worker_processes {WorkerProcesses}; shared_buffers deliberately NOT re-derived, see #2845){CollapseNote}",
                    v8PriorCopies == 0 ? "Appended" : "Rewrote", v8Reason, v8QuantizedRam / (1024L * 1024L), hypertableCount,
                    v8Settings.EffectiveCacheSizeMb, v8Settings.MaintenanceWorkMemMb, v8Settings.WorkMemMb,
                    v8Workers.MaxBackgroundWorkers, v8Workers.MaxWorkerProcesses,
                    v8PriorCopies > 1 ? $" (collapsed {v8PriorCopies} copies into 1, #4207)" : string.Empty);
            }
        }

        /* Checked independently of v1-v8, and placed AFTER v8 on purpose: v8 keys on the last fingerprint
           line in the text it read at the top of this method, so a block appended before it must not carry
           one. Every block from here down carries no sizing and no fingerprint, which is what keeps that
           check reading what it thinks it reads. Effective on this start (SIGHUP-context, appended before
           pg_ctl start). */
        if (!conf.Contains(ConfMarkerV9, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildTimeZoneConfAppend());
            _logger.LogInformation(
                "Appended v9 session time zone to postgresql.conf (timezone = 'UTC'): the store's timestamp columns hold naive UTC, so a host-derived session zone would shift any comparison against now() and render timestamptz output on a different clock than the collected data.");
        }

        /* Checked independently of v1-v9: a data directory this build's initdb did not create heals by
           GAINING the message-locale block (#3053). PostgreSQL translates the SEVERITY LABEL as well as the
           body, so a translated catalogue writes a token StoreLogClassifier does not recognise — which then
           cannot reach its unclassified-retained residue class and is counted as routine with its text
           dropped. The initdb call already passes --locale=C, so this states the parser's dependency rather
           than repairing a fresh install; see ConfMarkerV10 for what that distinction does and does not buy.
           SIGHUP-context and appended before pg_ctl start, so effective on this very start. */
        if (!conf.Contains(ConfMarkerV10, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildMessageLocaleConfAppend());
            _logger.LogInformation(
                "Appended v10 message locale to postgresql.conf (lc_messages = 'C'): PostgreSQL translates its severity labels under lc_messages, and the store's own log parser matches them as English tokens.");
        }

        /* Checked independently of v1-v10: an existing cluster heals by GAINING the job-execution-logging
           block (#3175). This setting was written into the v1 block by #1681, and the v1 check above is the
           one that a pre-existing cluster always answers "present" — so the GUC only ever reached a fresh
           initdb, and every store older than that release has had timescaledb_information.job_history empty
           the whole time. Its own marker is the whole fix; see ConfMarkerV11 for why widening v1's match
           would have re-applied that shared block's list-valued shared_preload_libraries and its
           listen_addresses, both measured to change behaviour. SIGHUP-context and appended before pg_ctl
           start, so effective on this very start when the service owns it. */
        if (!conf.Contains(ConfMarkerV11, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildJobExecutionLoggingConfAppend());
            _logger.LogInformation(
                "Appended v11 job execution logging to postgresql.conf ({Setting} = on): timescaledb_information.job_history records one row per background-job run, and without this it stays EMPTY — a maximum over it returns no rows, which reads as 'no run exceeded the line' rather than 'this instrument is off'. Logging starts from this start onward if the service owns it, otherwise from the next start it owns; runs before that point wrote nothing and CANNOT be recovered. job_stats remains the unconditional surface for a store that has not yet healed.",
                StoreSelfMetrics.JobExecutionLoggingSetting);
        }

        /* v12 (#3802): the second every-start heal, keyed like v8 on a stamp rather than on its marker's
           absence, because what it derives from — the free space on the data volume — is a property of the box
           that changes under a running store. It re-states max_wal_size (superseding v4's fixed 4GB by
           last-occurrence-wins) and min_wal_size from that headroom, on a power-of-two ladder so ordinary
           free-disk drift is not a change; and it pins checkpoint_completion_target only on a pre-14 major,
           where the default was 0.5. Placed LAST, after v9-v11, for the reason those are placed after v8: it
           carries a stamp line, and every block between v8 and here must not. Its stamp sits under its own
           prefix, so the v8 read above is untouched (pinned: neither prefix is a substring of the other).

           Two inputs, both read from the data directory handed in rather than from the field, so the store
           upgrade's callback (#1706) sizes the freshly-initdb'd cluster from ITS volume and ITS major.
           The major comes from PG_VERSION — readable without executing anything, the DarlingStoreUpgrade rule
           — and an unreadable one derives as 0, which pins the checkpoint target (a no-op on 14+, the fix
           on anything older). The disk figure is the gate: without an authoritative reading of the data volume this does NOTHING,
           exactly as v8 does without an authoritative RAM reading, because re-deriving a production WAL ceiling
           from a figure we could not read is worse than leaving the block in force. All three settings are
           SIGHUP-context and this runs before pg_ctl start, so a service-owned start applies them at once. */
        var v12Major = DarlingStoreUpgrade.TryReadDataDirectoryMajor(dataDirectory) ?? 0;
        if (!TryReadDataVolumeSpace(dataDirectory, out var v12FreeBytes, out var v12TotalBytes, readVolumeSpace))
        {
            _logger.LogWarning(
                "Skipped the v12 WAL-sizing check: the free space on the volume holding {DataDirectory} could not be read, so a change in headroom cannot be distinguished from a failed reading. The WAL settings currently in force (the last v12 block if one exists, otherwise v4's max_wal_size = 4GB) stay in force.",
                dataDirectory);
        }
        else
        {
            var v12Settings = DeriveWalSettings(v12FreeBytes);
            var v12Stamp = BuildWalSizingStamp(v12Settings, v12Major);
            var v12CheckpointNote = DescribeCheckpointCompletionTarget(v12Major);

            /* The ALTER SYSTEM check runs whether or not the block is re-authored: the override outranks the
               block on every start, not only on the start that writes it, and an operator reading the log
               for "why is the effective value not what the product derived" needs the answer on the start
               they are looking at. */
            LogWalSizingAutoConfOverrides(dataDirectory, v12Settings);

            var v12SameStamp = ConfHasCurrentWalSizingStamp(conf, v12Stamp);
            long v12InForceMaxWalMb = 0;
            long v12InForceMinWalMb = 0;
            var v12WithinDrift = !v12SameStamp
                && ConfHasWalSizingStampWithinDrift(conf, v12FreeBytes, v12Major, out v12InForceMaxWalMb, out v12InForceMinWalMb);
            if (!v12SameStamp && !v12WithinDrift)
            {
                File.AppendAllText(confPath, BuildWalSizingConfAppend(v12FreeBytes, v12TotalBytes, v12Major));
                _logger.LogInformation(
                    "Appended v12 WAL sizing to postgresql.conf: max_wal_size {MaxWal}MB, min_wal_size {MinWal}MB from {FreeGb} GB free of {TotalGb} GB on the data volume (free / {Divisor} on the 1 GB..16 GB power-of-two ladder; supersedes v4's fixed 4GB by last-occurrence-wins); checkpoint_completion_target {CheckpointNote}. SIGHUP-context, so effective on this start when the service owns it.",
                    v12Settings.MaxWalSizeMb, v12Settings.MinWalSizeMb, FormatGb(v12FreeBytes), FormatGb(v12TotalBytes), WalSizingFreeDiskDivisor, v12CheckpointNote);
            }
            else
            {
                /* The self-proving shape (#3802): a re-derivation that changes nothing still says what it
                   derived and from what, so a start with no append is distinguishable from a start that never
                   checked. */
                if (!v12WithinDrift)
                {
                    _logger.LogInformation(
                        "Managed store WAL sizing (v12): max_wal_size {MaxWal}MB, min_wal_size {MinWal}MB from {FreeGb} GB free of {TotalGb} GB on the data volume — unchanged, the block in force is kept (the same rung: this reading derives the block in force); checkpoint_completion_target {CheckpointNote}.",
                        v12Settings.MaxWalSizeMb, v12Settings.MinWalSizeMb, FormatGb(v12FreeBytes), FormatGb(v12TotalBytes), v12CheckpointNote);
                }
                else
                {
                    /* #5459: the block kept is the stamp's, not this reading's. Near a rung the two differ, so
                       the line names the values in force and the value this reading derives, and says the
                       reading is inside the drift tolerance, rather than naming a size that is not in force. */
                    _logger.LogInformation(
                        "Managed store WAL sizing (v12): max_wal_size {InForceMaxWal}MB, min_wal_size {InForceMinWal}MB in force and kept; this reading ({FreeGb} GB free of {TotalGb} GB on the data volume) derives max_wal_size {MaxWal}MB, min_wal_size {MinWal}MB, which is within the drift tolerance of the block in force; checkpoint_completion_target {CheckpointNote}.",
                        v12InForceMaxWalMb, v12InForceMinWalMb, FormatGb(v12FreeBytes), FormatGb(v12TotalBytes),
                        v12Settings.MaxWalSizeMb, v12Settings.MinWalSizeMb, v12CheckpointNote);
                }
            }
        }

        /* v13 (#3899): statement statistics. Keyed on its marker's absence like v9-v11, and placed after v12
           because, like them, it carries no fingerprint or stamp line for either every-start check to misread.
           The ONE block that re-reads the file instead of trusting `conf`: its preload value is MERGED from the
           effective list, and on a fresh cluster that list was written by the v1 append above, after `conf`
           was read. The once-read text would hold only initdb's commented default, and a merge from it would
           write a list without timescaledb. The re-read follows include directives (ReadConfAssignments), so a
           list set in an included file above the block is merged rather than replaced. Restart-only, and
           appended before pg_ctl start, so a service-owned start loads the library on this start. The coverage
           check after it runs on EVERY start, because the block restates the list once and an edit made after
           that is the one it would otherwise silently override. */
        if (!conf.Contains(ConfMarkerV13, StringComparison.Ordinal))
        {
            var preloadChain = ReadConfAssignments(confPath, PreloadSetting);
            var effectivePreload = preloadChain.Count == 0 ? null : preloadChain[^1].Value;
            if (!IsValidPreloadList(effectivePreload))
            {
                /* The list in force is one PostgreSQL rejects, so it has been loading nothing from it; the block
                   below restates it as a valid list, which changes what loads at the next start. Said, not done
                   silently. */
                _logger.LogWarning(
                    "{File} line {Line} set shared_preload_libraries = '{Value}', which is not a list PostgreSQL accepts, so the store has been loading no library from it. The v13 block below restates it as '{Corrected}', which loads from the next start.",
                    preloadChain[^1].File, preloadChain[^1].Line, effectivePreload, MergePreloadLibraries(effectivePreload));
            }

            File.AppendAllText(confPath, BuildStatementStatisticsConfAppend(effectivePreload));
            _logger.LogInformation(
                "Appended v13 statement statistics to postgresql.conf (shared_preload_libraries = '{Libraries}', {Library}.track_utility = off): the store keeps per-statement timings, so a slow web-viewer or MCP read can be named by get_store_query_stats instead of guessed at. The preload is restart-only: it loads on this start when the service owns it, otherwise on the next start it owns.",
                MergePreloadLibraries(effectivePreload), StatementStatisticsLibrary);
        }

        /* v14 (#3909): keyed on the effective VALUE, not on its marker, so it heals once and then finds its own line
           in force. HealLegacyMaintenanceWorkMem runs the same check before the store upgrade's old-cluster start,
           which this method runs too late for; here it covers every other start of a store still on 17, the
           restart after a reverted upgrade included. Carries no fingerprint or stamp line for v8 or v12 to read. */
        if (FindLegacyMaintenanceWorkMemOverLimit(dataDirectory) is { } v14OverLimit)
        {
            File.AppendAllText(confPath, BuildLegacyMaintenanceWorkMemCapConfAppend());
            LogLegacyMaintenanceWorkMemCap(v14OverLimit);
        }

        /* v15 (#4246): keyed on its marker's absence like v9-v11 and v13, and placed last so it stays the
           block this method appends LAST on any start that fires it, matching its place at the end of
           AllManagedConfMarkers. Carries no fingerprint or stamp line, so v8 and v12 read exactly what they
           did before this block existed. wal_compression is superuser-context (confirmed live, not sighup),
           but still takes effect from postgresql.conf on a reload, and this is appended before pg_ctl start,
           so a service-owned start applies it on the very start that writes the block. */
        if (!conf.Contains(ConfMarkerV15, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildWalVolumeConfAppend());
            _logger.LogInformation(
                "Appended v15 WAL compression to postgresql.conf (wal_compression = lz4): most of this store's WAL is full-page images, and compression shrinks every one of them. Effective on this start when the service owns it.");
        }

        /* v16 (#4246): keyed on its marker's absence like v9-v11, v13 and v15, and placed last so it stays
           the block this method appends LAST on any start that fires it, matching its place at the end of
           AllManagedConfMarkers. Carries no fingerprint or stamp line, so v8 and v12 read exactly what they
           did before this block existed. checkpoint_timeout is sighup-context, but like the other sighup
           settings this service manages, this is appended before pg_ctl start, so a service-owned start
           applies it on the very start that writes the block. */
        if (!conf.Contains(ConfMarkerV16, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildCheckpointIntervalConfAppend());
            _logger.LogInformation(
                "Appended v16 checkpoint interval to postgresql.conf (checkpoint_timeout = 15min): a longer interval re-images each hot page less often, cutting write-ahead log volume. Effective on this start when the service owns it.");
        }

        /* v17: keyed on its marker's absence like v9-v11, v13, v15 and v16, and placed last so it stays the
           block this method appends LAST on any start that fires it, matching its place at the end of
           AllManagedConfMarkers. Carries no fingerprint or stamp line, so v8 and v12 read exactly what they
           did before this block existed. log_line_prefix is sighup-context, but like the other sighup
           settings this service manages, this is appended before pg_ctl start, so a service-owned start
           applies it on the very start that writes the block. */
        if (!conf.Contains(ConfMarkerV17, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildLogLinePrefixConfAppend());
            _logger.LogInformation(
                "Appended v17 log line prefix to postgresql.conf (log_line_prefix = '%m [%p] %a '): the store's own log now names the application behind each line. Effective on this start when the service owns it.");
        }

        /* v18 (part of #5097): auto_explain. Keyed on its marker's absence and placed after v17, so it is the
           block this method appends LAST, matching its place at the end of AllManagedConfMarkers. Like v13 it
           RE-READS the preload chain instead of trusting `conf`: `conf` predates the v1 and v13 appends this
           same call may have just made, and a merge from it would drop timescaledb. It adds no restart, stop
           or reload: this runs before pg_ctl start, so a start the service owns loads the library, and the
           adopted-listener case waits for the next one. */
        if (!conf.Contains(ConfMarkerV18, StringComparison.Ordinal))
        {
            var v18PreloadChain = ReadConfAssignments(confPath, PreloadSetting);
            var v18EffectivePreload = v18PreloadChain.Count == 0 ? null : v18PreloadChain[^1].Value;
            File.AppendAllText(confPath, BuildSlowPlanConfAppend(v18EffectivePreload));
            _logger.LogInformation(
                "Appended v18 slow-statement plans to postgresql.conf (shared_preload_libraries = '{Libraries}', auto_explain.log_min_duration = 10s): a store statement that runs past ten seconds will leave its plan in the store's log. The preload is restart-only: it loads on this start when the service owns it, otherwise on the next start it owns.",
                MergePreloadLibraries(v18EffectivePreload, StatementStatisticsLibrary, AutoExplainLibrary));
        }

        LogStatementStatisticsPreloadCoverage(dataDirectory);
    }

    /* ===================== darling-managed.conf (#4215): the one service-owned settings file =====================
       EnsureConfAppended above and its v1-v15 blocks run ONLY on a Legacy conf (ManagedConfMigrationState.Classify):
       the blocks are appended when a postgresql.conf still carries them, or is missing the managed include.
       ManagedConfMigrationRunner.Rewrite (#4336) then migrates that conf, post-start, dropping every block's own
       line and adding the managed include — from the NEXT start on, darling-managed.conf is the only file that
       carries these settings. */

    /// <summary>
    /// Gathers this host's values for <see cref="ManagedConfFile.RenderInputs"/> with the SAME readers v3/v5/v7/v8/v12/v13 use
    /// (<see cref="GetTotalPhysicalMemoryBytes"/>, <see cref="TryGetAuthoritativePhysicalMemoryBytes"/>, <see cref="TryReadDataVolumeSpace"/>,
    /// <see cref="TimescaleSupport.HypertableCount"/>, <see cref="ReadConfAssignments"/>), so a fresh render agrees with the old blocks.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal ManagedConfFile.RenderInputs GatherManagedConfRenderInputs(string dataDirectory, int postgresMajor)
    {
        var confPath = Path.Combine(dataDirectory, "postgresql.conf");
        var ramBytes = GetTotalPhysicalMemoryBytes();
        var ramAuthoritative = TryGetAuthoritativePhysicalMemoryBytes(out _);
        var diskAuthoritative = TryReadDataVolumeSpace(dataDirectory, out var freeBytes, out var totalBytes);
        var preloadChain = ReadConfAssignments(confPath, PreloadSetting);
        var effectivePreload = preloadChain.Count == 0 ? null : preloadChain[^1].Value;

        /* #7370: the operator lines above the include that a key managed only by this file would override. */
        IReadOnlyDictionary<string, ManagedConfFile.OperatorPinnedLine>? operatorPinned = null;
        try
        {
            if (File.Exists(confPath))
            {
                operatorPinned = ManagedConfFile.FindOperatorLinesAboveInclude(File.ReadAllText(confPath));
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning("Could not read {Path} for operator lines above the include ({Message}).", confPath, ex.Message);
        }

        /* #7370: once per start, for each key the managed file leaves out because postgresql.conf assigns it above the
           include. The start path's WriteManagedConfFile and the post-start Legacy Step A both gather their inputs
           here, and a start takes only one of the two, so the line is logged here and not in either caller. */
        if (operatorPinned is not null)
        {
            foreach (var (key, pinned) in operatorPinned)
            {
                _logger.LogInformation(
                    "{Key} = {Value} on line {Line} of postgresql.conf, above the include of {ManagedFile}, stays in force: the managed file leaves the key out rather than override it. Remove or comment out that line to let the managed value apply.",
                    key, pinned.Value, pinned.Line, ManagedConfFile.FileName);
            }
        }

        return new ManagedConfFile.RenderInputs(
            ManagedConfFile.CurrentFormulaVersion,
            "Windows",
            ramBytes,
            ramAuthoritative,
            Environment.ProcessorCount,
            TimescaleSupport.HypertableCount,
            postgresMajor,
            freeBytes,
            totalBytes,
            diskAuthoritative,
            _config.Port,
            effectivePreload,
            OperatorPinned: operatorPinned,
            IsWindowsHost: OperatingSystem.IsWindows());
    }

    /// <summary>
    /// Renders and, unless the file on disk is a hand edit (<see cref="ManagedConfFile.IsHandEdited"/>) or its BODY already matches the fresh
    /// body, replaces <c>darling-managed.conf</c> (<see cref="ManagedConfFile.ShouldReplaceManagedConf"/>, #4215). A header-only difference
    /// (<c>data-volume-free-gib</c> crossing a rounding boundary) never rewrites. Always ensures the <c>include</c> line is present in
    /// <c>postgresql.conf</c>. Never throws: an I/O failure is reported in the result and the file in force stays in force.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal ManagedConfWriteResult WriteManagedConfFile(string dataDirectory, int postgresMajor)
    {
        var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
        var inputs = GatherManagedConfRenderInputs(dataDirectory, postgresMajor);

        string? existingText = null;
        try
        {
            if (File.Exists(managedPath))
            {
                existingText = File.ReadAllText(managedPath);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning("Could not read {Path} ({Message}); writing a fresh one.", managedPath, ex.Message);
        }

        /* #5459: the free-space reading moves by a few hundred MB between two starts on a busy machine. Read next
           to a ladder edge (16, 32, 64 or 128 GiB free) it would derive another max_wal_size from nothing but that
           churn, give the body another hash, and rewrite a file nothing had changed. The file's own rung is an
           input to the render, kept while it is within the tolerance the settings check and the stored verdicts
           already share (IsWalSizeWithinDriftOf); halved or doubled headroom still moves it. A hand edit is
           never read, so its diff against a fresh render below is still the plain derivation. */
        if (existingText is not null)
        {
            inputs = inputs with { InForceMaxWalSizeMb = ManagedConfFile.ReadInForceMaxWalSizeMb(existingText) };
        }

        var rendered = ManagedConfFile.Render(inputs);
        var renderOverride = TestOnlyRenderOverride.Value;
        if (renderOverride is not null)
        {
            rendered = renderOverride(rendered);
        }

        if (existingText is not null && ManagedConfFile.IsHandEdited(existingText))
        {
            var existingBody = ManagedConfFile.ParseExisting(existingText).Body;
            var renderedBody = ManagedConfFile.ParseExisting(rendered).Body;
            var diffs = ManagedConfFile.DiffBodyKeys(existingBody, renderedBody);
            foreach (var diff in diffs)
            {
                _logger.LogWarning(
                    "{Path} was hand-edited: {Key} = {FileValue} stays in force (a fresh render would write {RenderedValue}).",
                    managedPath, diff.Key, diff.FileValue ?? "(absent)", diff.RenderedValue ?? "(absent)");
            }

            EnsureManagedIncludeLine(dataDirectory);
            return new ManagedConfWriteResult(Written: false, HandEdited: true, WriteFailed: false, rendered, diffs);
        }

        if (!ManagedConfFile.ShouldReplaceManagedConf(existingText, rendered))
        {
            EnsureManagedIncludeLine(dataDirectory);
            return new ManagedConfWriteResult(Written: false, HandEdited: false, WriteFailed: false, rendered, []);
        }

        if (!ManagedConfFile.TryReplaceAtomic(
                managedPath, rendered, ManagedConfFile.DefaultMaxReplaceAttempts, ManagedConfFile.DefaultReplaceRetryDelay, out var writeError))
        {
            _logger.LogError(
                writeError,
                "Could not update {Path}; the file already in force stays in force.",
                managedPath);
            EnsureManagedIncludeLine(dataDirectory);
            return new ManagedConfWriteResult(Written: false, HandEdited: false, WriteFailed: true, rendered, []);
        }

        _logger.LogInformation(
            existingText is null ? "Wrote {Path}" : "Updated {Path}",
            managedPath);
        EnsureManagedIncludeLine(dataDirectory);
        return new ManagedConfWriteResult(Written: true, HandEdited: false, WriteFailed: false, rendered, [], PreviousText: existingText, Inputs: inputs);
    }

    /// <summary>
    /// Appends <see cref="ManagedConfFile.IncludeLine"/> to <c>postgresql.conf</c> when missing, with a warning on the next start if an operator
    /// removed it. An include PostgreSQL parses the same way (<see cref="ManagedConfFile.HasManagedInclude"/>) is never moved or duplicated.
    /// </summary>
    internal void EnsureManagedIncludeLine(string dataDirectory)
    {
        var confPath = Path.Combine(dataDirectory, "postgresql.conf");
        var conf = File.ReadAllText(confPath);
        if (ManagedConfFile.HasManagedInclude(conf))
        {
            return;
        }

        File.AppendAllText(confPath, "\n" + ManagedConfFile.IncludeLine + "\n");
        _logger.LogWarning(
            "{ConfPath} had no include of {ManagedFile} — appended it back. There is no way to opt out of the managed settings file.",
            confPath, ManagedConfFile.FileName);
    }

    /// <summary>
    /// The <c>postgres -C</c> validation: parses every configuration file this data directory's postgresql.conf reaches, <c>darling-managed.conf</c>
    /// included, without starting a postmaster. <c>-C</c> FIRST is load-bearing: PostgreSQL skips its "refuses to run as an administrator" check
    /// only when <c>-C</c> is the first argument, and this service can run under LocalSystem or an admin domain account.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static async Task<(bool Valid, string Output)> ValidateManagedConfAsync(
        string binDirectory, string dataDirectory, CancellationToken cancellationToken)
    {
        var postgresExe = Path.Combine(binDirectory, "postgres.exe");
        var (exitCode, output) = await RunToolAsync(
            postgresExe, $"-C shared_buffers -D \"{dataDirectory}\"", s_confValidateTimeout, cancellationToken);
        return (exitCode == 0, output);
    }

    /// <summary>
    /// The recovery message for a rejected <c>darling-managed.conf</c>: a line after the include in <c>postgresql.conf</c>, or
    /// <c>ALTER SYSTEM</c> once a store is running on it.
    /// </summary>
    internal static string BuildManagedConfValidationFailureMessage(string dataDirectory, string postgresOutput)
        => $"{ManagedConfFile.FileName} in {dataDirectory} was rejected by postgres -C: {postgresOutput}\n" +
           "Fix the rejected setting with a line after 'include ''darling-managed.conf''' in " +
           $"{Path.Combine(dataDirectory, "postgresql.conf")}, or with ALTER SYSTEM once the store is running.";

    /// <summary>
    /// Everything <see cref="EnsureRunningAsync"/> needs before it can start a server on this data directory (#4215): write and validate the
    /// managed file, and fall back to the last file that started cleanly rather than repeat a start failure. Service-owned start path only.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal async Task EnsureManagedConfReadyAsync(string binDirectory, string dataDirectory, CancellationToken cancellationToken)
    {
        var postgresMajor = DarlingStoreUpgrade.TryReadDataDirectoryMajor(dataDirectory) ?? 0;
        LastManagedConfWriteResult = WriteManagedConfFile(dataDirectory, postgresMajor);
        LastStartUsedLastGoodManagedConf = false;

        var (valid, output) = await ValidateManagedConfAsync(binDirectory, dataDirectory, cancellationToken);
        if (valid)
        {
            return;
        }

        var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
        var lastGoodPath = Path.Combine(dataDirectory, ManagedConfFile.LastGoodFileName);
        if (File.Exists(lastGoodPath))
        {
            File.Copy(lastGoodPath, managedPath, overwrite: true);
            var (validAfterRestore, outputAfterRestore) = await ValidateManagedConfAsync(binDirectory, dataDirectory, cancellationToken);
            if (validAfterRestore)
            {
                LastStartUsedLastGoodManagedConf = true;
                _logger.LogError(
                    "{Message} Restored {LastGood}, which still starts.",
                    BuildManagedConfValidationFailureMessage(dataDirectory, output), lastGoodPath);
                return;
            }

            throw new InvalidOperationException(BuildManagedConfValidationFailureMessage(dataDirectory, outputAfterRestore));
        }

        throw new InvalidOperationException(BuildManagedConfValidationFailureMessage(dataDirectory, output));
    }

    /// <summary>
    /// Copies the file this start just proved PostgreSQL accepts to <see cref="ManagedConfFile.LastGoodFileName"/>, the fallback for a later
    /// start whose render this runtime refuses. Never throws: a failed copy leaves the previous last-good file as it was.
    /// </summary>
    internal void SaveLastGoodManagedConf(string dataDirectory)
    {
        var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
        var lastGoodPath = Path.Combine(dataDirectory, ManagedConfFile.LastGoodFileName);
        try
        {
            File.Copy(managedPath, lastGoodPath, overwrite: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Could not update {LastGood} after a successful start ({Message}). A future rejected render would have nothing to fall back to.",
                lastGoodPath, ex.Message);
        }
    }

    /// <summary>
    /// The v12 ALTER SYSTEM check (#3802): logs ONE warning per WAL key <c>postgresql.auto.conf</c> assigns, naming the key, the value as
    /// written, the figure the product derived and the precedence that makes the file's value the one that runs. It edits nothing
    /// (<c>ALTER SYSTEM RESET</c> is the operator's move). Split from <see cref="EnsureConfAppended"/> so a fake auto.conf can pin the line.
    ///
    /// <para>Never throws: an unreadable auto.conf is logged at Debug and treated as "no overrides". Warning, not Information, because the
    /// block is inert for that key while the override stands.</para>
    /// </summary>
    internal void LogWalSizingAutoConfOverrides(string dataDirectory, WalSettings derived)
    {
        var autoConfPath = Path.Combine(dataDirectory, "postgresql.auto.conf");
        string? autoConf;
        try
        {
            autoConf = File.Exists(autoConfPath) ? File.ReadAllText(autoConfPath) : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogDebug("v12 WAL sizing: could not read {AutoConf} to check for ALTER SYSTEM overrides ({Message}); the block is authored regardless.", autoConfPath, ex.Message);
            return;
        }

        foreach (var (name, value) in FindWalSizingAutoConfOverrides(autoConf))
        {
            var derivedText = name switch
            {
                "max_wal_size" => FormattableString.Invariant($"{derived.MaxWalSizeMb}MB"),
                "min_wal_size" => FormattableString.Invariant($"{derived.MinWalSizeMb}MB"),
                _ => CheckpointCompletionTargetPin + " (or PostgreSQL's default on 14+)",
            };
            _logger.LogWarning(
                "postgresql.auto.conf sets {Setting} = {Value} (an ALTER SYSTEM override). PostgreSQL reads postgresql.auto.conf AFTER postgresql.conf, so that value wins over the v12 WAL-sizing block's derived {Derived} and the block is inert for this setting until the override is removed (ALTER SYSTEM RESET {Setting}, then reload). This service does not edit postgresql.auto.conf; the block is authored regardless so the file records what the product derived.",
                name, value, derivedText, name);
        }
    }

    /// <summary>
    /// The AUTHORITATIVE free/total read of the volume holding <paramref name="dataDirectory"/> (#3802), through
    /// <see cref="DarlingStoreUpgrade.ReadVolumeSpace"/>, the call the store upgrade's headroom check makes. A data directory on a volume
    /// mounted at a folder is sized from that volume. The free figure is the one available to the caller, which honours a service-account
    /// quota and bounds what the postmaster can write.
    ///
    /// <para>False, with both figures zero, when the directory cannot be asked, the volume reports no size or the read throws. It is logged at
    /// Warning so the skip in <see cref="EnsureConfAppended"/> has its cause beside it. <paramref name="readVolumeSpace"/> replaces the read
    /// for tests.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal bool TryReadDataVolumeSpace(
        string dataDirectory, out long freeBytes, out long totalBytes,
        Func<string, (long AvailableFreeBytes, long TotalBytes)>? readVolumeSpace = null)
    {
        try
        {
            (freeBytes, totalBytes) = (readVolumeSpace ?? TestOnlyVolumeSpaceReader ?? DarlingStoreUpgrade.ReadVolumeSpace)(dataDirectory);
            if (freeBytes >= 0 && totalBytes > 0)
            {
                return true;
            }

            _logger.LogWarning("Could not read the free space on the volume holding {DataDirectory} (the volume reported no size).", dataDirectory);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
        {
            _logger.LogWarning("Could not read the free space on the volume holding {DataDirectory} ({Message}).", dataDirectory, ex.Message);
        }

        freeBytes = 0;
        totalBytes = 0;
        return false;
    }

    /// <summary>
    /// Total physical RAM in bytes, read once per bootstrap to size the v3 memory block. Uses <c>GlobalMemoryStatusEx</c>
    /// (<c>ullTotalPhys</c>), falling back to the GC's total available memory, then to a conservative 4 GB, so sizing never runs on a zero reading.
    /// </summary>
    private long GetTotalPhysicalMemoryBytes()
        => TryGetAuthoritativePhysicalMemoryBytes(out var authoritative)
            ? authoritative
            : GC.GetGCMemoryInfo().TotalAvailableMemoryBytes is var gcTotal && gcTotal > 0
                ? gcTotal
                : MemoryFallbackRamBytes;

    /// <summary>
    /// The AUTHORITATIVE physical-RAM read: true only when <c>GlobalMemoryStatusEx</c> reported the installed memory (#2845). The fallback in
    /// <see cref="GetTotalPhysicalMemoryBytes"/> is a LIVE GC snapshot that varies between calls and sits under true RAM. v8 re-evaluates on
    /// EVERY start, so it does nothing without an authoritative reading: a rare Win32 failure would otherwise mint a novel fingerprint and
    /// derive from the low guess.
    /// </summary>
    private bool TryGetAuthoritativePhysicalMemoryBytes(out long totalPhysicalMemoryBytes)
    {
        if (TryReadWindowsPhysicalMemoryBytes(out totalPhysicalMemoryBytes, out var win32Error, out var thrown))
        {
            return true;
        }

        if (thrown is not null)
        {
            _logger.LogWarning("Could not query total physical memory ({Message}); sizing Postgres memory from a fallback.", thrown.Message);
        }
        else
        {
            _logger.LogWarning(
                "GlobalMemoryStatusEx did not return total physical memory (Win32 error {Error}); sizing Postgres memory from a fallback.",
                win32Error);
        }

        return false;
    }

    /// <summary>
    /// The RAW <c>GlobalMemoryStatusEx</c> read with no logger dependency (#4214), so the host-profile check's RAM fact calls the SAME read
    /// this class sizes Postgres from. <paramref name="thrown"/> carries the exception on the rare throw path so each caller logs its own
    /// wording. <paramref name="win32Error"/> is <see cref="Marshal.GetLastWin32Error"/> on a clean false.
    /// </summary>
    internal static bool TryReadWindowsPhysicalMemoryBytes(out long totalPhysicalMemoryBytes, out int win32Error, out Exception? thrown)
        => TryReadWindowsMemoryStatus(out totalPhysicalMemoryBytes, out _, out win32Error, out thrown);

    /// <summary>
    /// The same <c>GlobalMemoryStatusEx</c> read with the memory the machine can still hand out (<c>ullAvailPhys</c>) beside the total (#9437): the
    /// struct already holds it, so the store connection sample's available-memory figure is no second call or P/Invoke.
    /// </summary>
    internal static bool TryReadWindowsMemoryStatus(out long totalPhysicalMemoryBytes, out long availablePhysicalMemoryBytes, out int win32Error, out Exception? thrown)
    {
        try
        {
            var status = new MemoryStatusEx();
            if (GlobalMemoryStatusEx(status) && status.ullTotalPhys > 0)
            {
                totalPhysicalMemoryBytes = (long)status.ullTotalPhys;
                availablePhysicalMemoryBytes = (long)status.ullAvailPhys;
                win32Error = 0;
                thrown = null;
                return true;
            }

            win32Error = Marshal.GetLastWin32Error();
        }
        catch (Exception ex)
        {
            thrown = ex;
            totalPhysicalMemoryBytes = 0;
            availablePhysicalMemoryBytes = 0;
            win32Error = 0;
            return false;
        }

        thrown = null;
        totalPhysicalMemoryBytes = 0;
        availablePhysicalMemoryBytes = 0;
        return false;
    }

#pragma warning disable CS0649 // fields are populated by the native GlobalMemoryStatusEx call, not in managed code
    [StructLayout(LayoutKind.Sequential)]
    private sealed class MemoryStatusEx
    {
        public uint dwLength = (uint)Marshal.SizeOf<MemoryStatusEx>();
        public uint dwMemoryLoad;
        public ulong ullTotalPhys;
        public ulong ullAvailPhys;
        public ulong ullTotalPageFile;
        public ulong ullAvailPageFile;
        public ulong ullTotalVirtual;
        public ulong ullAvailVirtual;
        public ulong ullAvailExtendedVirtual;
    }
#pragma warning restore CS0649

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GlobalMemoryStatusEx([In, Out] MemoryStatusEx lpBuffer);
}
