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
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the per-database counter facts (<c>pg_database_stats</c>). The deadlock card gives the engine's count and the
/// log-captured count because the counter is complete and the log tail is lossy. <c>PG_TPS</c> composes a context block,
/// and <c>PG_HIT_RATIO</c> is never emitted and points at the buffer composite.
/// </summary>
/// <remarks>
/// <see cref="WithDeadlockExemplars"/> re-freezes the deadlock card from the Darling drill-down's
/// <see cref="PgTargetDeadlockExemplarSummary"/> (#3691), since the frozen prose is composed from facts alone.
/// </remarks>
public static partial class PgTargetAdvice
{
    private static partial AdviceBlock? ComposeDatabase(string key, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        return key switch
        {
            PgTargetFactKeys.DeadlockRate => ComposeDeadlockRate(factsByKey),
            PgTargetFactKeys.ChecksumFailures => ComposeChecksumFailures(factsByKey),
            PgTargetFactKeys.CorruptionLogEvents => ComposeCorruptionLogEvents(factsByKey),
            PgTargetFactKeys.ParallelWorkerStarvation => ComposeParallelWorkerStarvation(factsByKey),
            PgTargetFactKeys.PgLogDiskFull or PgTargetFactKeys.PgLogOutOfMemory or PgTargetFactKeys.PgLogTooManyConnections
                or PgTargetFactKeys.PgLogForkFailed or PgTargetFactKeys.PgLogAuthBurst => ComposeLogExhaustion(key, factsByKey),
            PgTargetFactKeys.Tps => ComposeTps(factsByKey),
            PgTargetFactKeys.HitRatio => s_hitRatioPointer,
            _ => null,
        };
    }

    private static readonly AdviceBlock s_hitRatioPointer = new(
        Headline: "Buffer-cache hit ratio: read from PG_BUFFER_CACHE_PRESSURE, not from a fact of its own",
        Investigation:
            "The hit ratio (blks_hit against blks_hit + blks_read from pg_stat_database) is one arm of the buffer-cache " +
            "composite, PG_BUFFER_CACHE_PRESSURE, so that the one condition it measures (a working set larger than " +
            "shared_buffers) is counted once. No PG_HIT_RATIO fact is emitted; this key is declared and inert.",
        Remediation: "See PG_BUFFER_CACHE_PRESSURE and CONFIG_PG_SHARED_BUFFERS.");

    /// <summary>
    /// #12130: the checksum-failure counter's increase in the window, with what a failure means and the recovery order.
    /// A counter reset or restart inside the window is left out of the count, and the text says so.
    /// </summary>
    private static AdviceBlock? ComposeChecksumFailures(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ChecksumFailures);
        if (fact is null) return null;

        var failures = (long)fact.Value;
        var databases = (int)fact.Metadata.GetValueOrDefault("databases_affected", 1);
        var windowHours = fact.Metadata.GetValueOrDefault("window_hours");
        var where = string.IsNullOrEmpty(fact.DatabaseName)
            ? "the shared catalogs"
            : fact.DatabaseName;
        var top = (long)fact.Metadata.GetValueOrDefault("top_database_count");
        var spread = databases > 1
            ? $" across {databases.ToString(CultureInfo.InvariantCulture)} databases, the most ({top.ToString(CultureInfo.InvariantCulture)}) in {where}"
            : $" in {where}";

        var resets = fact.Metadata.GetValueOrDefault("stats_reset_count");
        var resetNote = resets > 0
            ? " The counter was reset in the window (stats reset or restart), and the interval of each reset is left out of the count, so the real figure may be higher."
            : string.Empty;

        return new AdviceBlock(
            Headline:
                $"{failures.ToString("N0", CultureInfo.InvariantCulture)} page checksum failure{(failures == 1 ? string.Empty : "s")} over a {windowHours.ToString("0.#", CultureInfo.InvariantCulture)}-hour window{spread}: data pages on disk are damaged",
            Investigation:
                $"pg_stat_database.checksum_failures counts pages that failed checksum verification when the server read them, and it rose by {failures.ToString("N0", CultureInfo.InvariantCulture)}{spread} during the analysis window of {windowHours.ToString("0.#", CultureInfo.InvariantCulture)} hours. " +
                "The counter moves only when a page read back from storage does not match the checksum written with it, so each increase is silent corruption in the storage layer, the memory or the filesystem, found on a read. " +
                "Queries that touched the page may have errored (SQLSTATE XX001) or, with ignore_checksum_failure on, returned damaged data." + resetNote,
            Remediation:
                "Treat this as a storage incident first. Run SELECT datname, checksum_failures, checksum_last_failure FROM pg_stat_database WHERE checksum_failures > 0; to see every database that has failures and when the last one happened. " +
                "Check the server log for 'page verification failed' lines: they name the relation file and block. Check the storage, controller and memory for faults and take a fresh backup, or confirm the newest one restores, before anything else is changed. " +
                "To find the damaged relation, run SELECT pg_relation_filepath('<table>'); against the suspects, or run pg_amcheck (PostgreSQL 14+) on the database for index and heap checks. " +
                "Recover a damaged table from a backup or a replica that does not share the fault. REINDEX repairs a damaged index only. Never set ignore_checksum_failure to keep going except on a copy, because it lets queries read the damaged page.");
    }

    /// <summary>
    /// #12134: parallel workers that were planned and not launched. Names <c>max_parallel_workers_per_gather</c>,
    /// <c>max_parallel_workers</c> and <c>max_worker_processes</c> with current values from the config snapshot, and
    /// gives an ALTER SYSTEM line only when the value would change. A reload covers <c>max_parallel_workers</c>, a
    /// restart <c>max_worker_processes</c>. With no snapshot the text names the query that reads them.
    /// </summary>
    private static AdviceBlock? ComposeParallelWorkerStarvation(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.ParallelWorkerStarvation);
        if (fact is null) return null;

        var inv = CultureInfo.InvariantCulture;
        var planned = (long)fact.Metadata.GetValueOrDefault("workers_planned");
        var launched = (long)fact.Metadata.GetValueOrDefault("workers_launched");
        var unlaunched = (long)fact.Metadata.GetValueOrDefault("workers_unlaunched");
        var windowHours = fact.Metadata.GetValueOrDefault("window_hours");
        var resets = fact.Metadata.GetValueOrDefault("stats_reset_count");
        var percent = (fact.Value * 100).ToString("0.#", inv);
        var where = string.IsNullOrEmpty(fact.DatabaseName) ? string.Empty : $", the most in {fact.DatabaseName}";
        var resetNote = resets > 0
            ? " The counters were reset or fell in the window (stats reset or crash restart), and each such interval is left out of the counts, so the real figures may be higher."
            : string.Empty;

        var mpw = KnobMeta(fact, "max_parallel_workers");
        var mwp = KnobMeta(fact, "max_worker_processes");
        var gather = KnobMeta(fact, "max_parallel_workers_per_gather");
        var current = mpw is null && mwp is null && gather is null
            ? "No pg_server_config snapshot names them, so read them with SELECT name, setting, source FROM pg_settings WHERE name IN ('max_parallel_workers', 'max_worker_processes', 'max_parallel_workers_per_gather');"
            : $"From the latest pg_server_config snapshot: max_parallel_workers {(mpw is { } a ? a.ToString("0", inv) : "unknown")}, max_worker_processes {(mwp is { } b ? b.ToString("0", inv) : "unknown")}, max_parallel_workers_per_gather {(gather is { } c ? c.ToString("0", inv) : "unknown")}.";

        var remediation = new StringBuilder();
        remediation.Append("Find out which limit is reached: SELECT backend_type, count(*) FROM pg_stat_activity GROUP BY backend_type; shows the parallel workers and the other background processes (logical replication workers, autovacuum workers, extension workers) running now. ");
        remediation.Append("A parallel worker needs a free slot in both max_parallel_workers and max_worker_processes, so the lower limit, after the other background processes take their slots, is the one that refuses. ");

        /* The capacity that would have launched what queries asked for, if the pool was full at its cap: a cap scaled by planned over
           launched. Planned exceeds launched here and launched is above zero, so the scaled figure is always above the cap it scales. */
        long? Scaled(double? cap) => cap is { } c && c > 0 && launched > 0 ? (long)Math.Ceiling(c * planned / launched) : null;
        var scaleNote = $"The number for the first command is the current limit scaled by the {planned.ToString("N0", inv)} workers planned against the {launched.ToString("N0", inv)} launched, and each added worker is another backend that can use work_mem per sort or hash, so check memory first. ";

        if (mpw is { } parallelCap && mwp is { } processCap && parallelCap >= processCap && Scaled(processCap) is { } wantProcesses)
        {
            remediation.Append($"max_parallel_workers ({parallelCap.ToString("0", inv)}) is not below max_worker_processes ({processCap.ToString("0", inv)}), so the process limit is the one that caps parallelism. ");
            remediation.Append(scaleNote);
            remediation.Append($"Raise it in step with the demand: ALTER SYSTEM SET max_worker_processes = {wantProcesses.ToString(inv)}; and restart the server (the setting is read at start, so this is an outage), then check it with SHOW max_worker_processes; afterwards. ");
            /* #12134 review: on the defaults both are 8, and max_parallel_workers still caps the pool after a restart that only raised
               max_worker_processes. When the wanted figure is above max_parallel_workers it is raised with it, a reload. */
            if (wantProcesses > (long)parallelCap)
                remediation.Append($"That alone does not help while max_parallel_workers stays at {parallelCap.ToString("0", inv)}, which still caps the parallel workers, so raise it too: ALTER SYSTEM SET max_parallel_workers = {wantProcesses.ToString(inv)}; SELECT pg_reload_conf(); (a reload, no restart, and it takes effect once the restart has raised max_worker_processes). ");
        }
        else if (mpw is { } parallelLimit && mwp is { } processLimit && parallelLimit < processLimit && Scaled(parallelLimit) is { } wantParallel)
        {
            var wantProcessesToo = wantParallel + (long)(processLimit - parallelLimit);
            remediation.Append($"max_parallel_workers ({parallelLimit.ToString("0", inv)}) is below max_worker_processes ({processLimit.ToString("0", inv)}), so the parallel limit is the one that caps parallelism. ");
            remediation.Append(scaleNote);
            remediation.Append($"Raise it in step with the demand: ALTER SYSTEM SET max_parallel_workers = {wantParallel.ToString(inv)}; SELECT pg_reload_conf(); (a reload, no restart). ");
            if (wantProcessesToo > (long)processLimit)
                remediation.Append($"That passes what max_worker_processes leaves room for once the other background processes keep their slots, so raise it with it: ALTER SYSTEM SET max_worker_processes = {wantProcessesToo.ToString(inv)}; which needs a restart. ");
        }
        else
        {
            remediation.Append("Raise max_parallel_workers (a reload) and, when it would pass max_worker_processes, max_worker_processes with it (a restart), by the share of demand that went unmet. Each added worker is another backend that can use work_mem per sort or hash, so check memory first. ");
        }

        remediation.Append(gather is { } g
            ? $"The other lever is demand: max_parallel_workers_per_gather is {g.ToString("0", inv)}, the most workers one query node asks for, and lowering it (a reload) or running fewer parallel queries at once leaves the pool larger for each. "
            : "The other lever is demand: lowering max_parallel_workers_per_gather (a reload) or running fewer parallel queries at once leaves the pool larger for each. ");
        remediation.Append("Queries that were short of workers still ran, with fewer workers than planned, so this shows as slower parallel scans and sorts rather than as errors.");

        return new AdviceBlock(
            Headline:
                $"{percent}% of the parallel workers queries asked for did not start ({unlaunched.ToString("N0", inv)} of {planned.ToString("N0", inv)}) over a {windowHours.ToString("0.#", inv)}-hour window{where}: the worker pool is exhausted",
            Investigation:
                $"pg_stat_database.parallel_workers_to_launch counts the workers queries were planned to start and parallel_workers_launched the workers that did (PostgreSQL 18 and later). Over the analysis window of {windowHours.ToString("0.#", inv)} hours the planned count rose by {planned.ToString("N0", inv)} and the launched count by {launched.ToString("N0", inv)}, so {unlaunched.ToString("N0", inv)} workers ({percent}%) were refused{where}. " +
                "A query that gets fewer workers than it was planned for still runs, with less parallelism, which means the pool of workers was empty when it started: max_parallel_workers or max_worker_processes is used up by concurrent parallel queries or by other background processes. " +
                $"This is graded at {(PgTargetScorer.ParallelWorkerStarvationShare * 100).ToString("0", inv)}% unlaunched and at least {PgTargetScorer.ParallelWorkerStarvationMinimumUnlaunched.ToString("0", inv)} workers unlaunched, two unmeasured bars (chosen, not read from a fleet; threshold_lineage = 0). " + current + resetNote,
            Remediation: remediation.ToString().TrimEnd());
    }

    /// <summary>
    /// #12130: errors logged with SQLSTATE XX001 or XX002. Names the relation file, index or block the newest message
    /// carried, and gives the recovery order: storage first, amcheck, a restore when heap pages are bad (an index is
    /// rebuilt, a heap page is not).
    /// </summary>
    private static AdviceBlock? ComposeCorruptionLogEvents(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.CorruptionLogEvents);
        if (fact is null) return null;

        var events = (long)fact.Value;
        var windowHours = fact.Metadata.GetValueOrDefault("window_hours");
        var databases = (int)fact.Metadata.GetValueOrDefault("databases_affected", 1);
        var inDatabase = string.IsNullOrEmpty(fact.DatabaseName)
            ? string.Empty
            : databases > 1
                ? $" across {databases.ToString(CultureInfo.InvariantCulture)} databases, the most in {fact.DatabaseName}"
                : $" in {fact.DatabaseName}";

        var named = string.IsNullOrEmpty(fact.ObjectName)
            ? string.Empty
            : fact.Metadata.TryGetValue("block", out var block)
                ? $" The newest names {fact.ObjectName}, block {((long)block).ToString(CultureInfo.InvariantCulture)}."
                : $" The newest names {fact.ObjectName}.";
        var target = string.IsNullOrEmpty(fact.ObjectName) ? "the relation the messages name" : fact.ObjectName;

        return new AdviceBlock(
            Headline:
                $"{events.ToString("N0", CultureInfo.InvariantCulture)} data corruption error{(events == 1 ? string.Empty : "s")} (SQLSTATE XX001 or XX002) in the server log over a {windowHours.ToString("0.#", CultureInfo.InvariantCulture)}-hour window{inDatabase}: pages or indexes on disk are damaged",
            Investigation:
                $"The server wrote {events.ToString("N0", CultureInfo.InvariantCulture)} error{(events == 1 ? string.Empty : "s")} with SQLSTATE XX001 (data_corrupted) or XX002 (index_corrupted){inDatabase} during the analysis window of {windowHours.ToString("0.#", CultureInfo.InvariantCulture)} hours. " +
                "These codes are the engine's own finding that a page it read, or an index it walked, is not valid, and they come from the storage layer, the memory or the filesystem as often as from PostgreSQL." + named +
                " get_pg_log_events with family corruption lists each one with its time, database and message, which names the relation file, the index or the block.",
            Remediation:
                "Treat this as a storage incident first: check the storage, controller and memory for faults and the kernel log for I/O errors, and take a fresh backup, or confirm the newest one restores, before anything else is changed. " +
                $"Then run amcheck on {target}: CREATE EXTENSION amcheck; SELECT bt_index_check('<index>'::regclass, true); for a btree index, and SELECT * FROM verify_heapam('<table>'::regclass); (PostgreSQL 14+) for the table's heap. " +
                "A damaged index is rebuilt with REINDEX. Bad heap pages are not repairable in place: restore the table from a backup, or from a replica that does not share the fault, and treat zero_damaged_pages as a last resort that destroys the rows on the damaged page. " +
                "The page checksum counter (get_pg_database_stats, checksum_failures) is the independent check for damaged pages, and it is empty when data_checksums is off.");
    }

    private static string LogN(double v) => ((long)v).ToString("N0", CultureInfo.InvariantCulture);

    private static string LogSettingKb(double kb) =>
        kb < 0 ? "unlimited (-1)" : kb >= 1024 * 1024 && kb % (1024 * 1024) == 0 ? $"{(kb / (1024 * 1024)).ToString("0", CultureInfo.InvariantCulture)}GB"
        : kb >= 1024 ? $"{(kb / 1024).ToString("0.#", CultureInfo.InvariantCulture)}MB" : $"{kb.ToString("0", CultureInfo.InvariantCulture)}kB";

    private static string LogSeen(Fact fact)
    {
        string At(string key) => fact.Metadata.TryGetValue(key, out var unix)
            ? DateTimeOffset.FromUnixTimeSeconds((long)unix).UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC"
            : "an unknown time";
        return $"first at {At("first_seen_unix")}, last at {At("last_seen_unix")}";
    }

    /// <summary>
    /// #12187: the five log exhaustion classes, each with count, window, first and last time seen and HOW it matched
    /// (the stored SQLSTATE, or the English message where none was stored). The ALTER SYSTEM line is given only where
    /// the value differs. A class the log could not measure gives no remediation beyond making it measurable.
    /// </summary>
    private static AdviceBlock? ComposeLogExhaustion(string key, IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, key);
        if (fact is null) return null;

        var (label, code) = key switch
        {
            PgTargetFactKeys.PgLogDiskFull => ("disk full", "SQLSTATE 53100"),
            PgTargetFactKeys.PgLogOutOfMemory => ("out of memory", "SQLSTATE 53200"),
            PgTargetFactKeys.PgLogTooManyConnections => ("too many connections", "SQLSTATE 53300"),
            PgTargetFactKeys.PgLogForkFailed => ("could not fork", "the postmaster's \"could not fork\" line"),
            _ => ("password authentication failed", "SQLSTATE 28P01"),
        };
        var hours = fact.Metadata.GetValueOrDefault("window_hours").ToString("0.#", CultureInfo.InvariantCulture);

        if (fact.Metadata.GetValueOrDefault("unavailable") > 0)
        {
            if (key == PgTargetFactKeys.PgLogForkFailed)
            {
                /* The fork line is LOG, whose SQLSTATE is 00000, so %e or csvlog cannot make it exact: only English text can. */
                return new AdviceBlock(
                    Headline: $"{label}: not measured, because lc_messages is not English",
                    Investigation:
                        $"The postmaster's \"could not fork\" line is written at LOG, which carries the SQLSTATE 00000 for every LOG line, so it can only be recognised by its English wording, and the lc_messages snapshot is not English. A count of zero over {hours} hours therefore says nothing.",
                    Remediation:
                        "The match needs English messages: set lc_messages to an English locale (for example ALTER SYSTEM SET lc_messages = 'C'; SELECT pg_reload_conf();, no restart) and the line is read from then on. Adding %e to log_line_prefix does not help this line.");
            }

            return new AdviceBlock(
                Headline: $"{label}: not measured, because lc_messages is not English and this log carries no SQLSTATE for it",
                Investigation:
                    $"The window holds no error entry that carries a SQLSTATE (stderr without %e in log_line_prefix, and log_error_verbosity is not verbose), so {code} can only be recognised by its English wording, and the lc_messages snapshot is not English. A non-English stderr log also translates the severity word the log reader keys on, so the entries may not have been stored at all. A count of zero over {hours} hours therefore says nothing.",
                Remediation:
                    "Add %e to log_line_prefix (for example '%m [%p] %e %q%u@%d ') and reload, or switch the log to csvlog or jsonlog, which always carry the SQLSTATE. The match then reads the code and any lc_messages counts. If the entries still do not arrive, set lc_messages to an English locale so the severity word is read.");
        }

        var events = (long)fact.Value;
        var plural = events == 1 ? string.Empty : "s";
        var textMatched = (long)fact.Metadata.GetValueOrDefault("text_matched");
        var how = key == PgTargetFactKeys.PgLogForkFailed
            ? "Matched on the English message text only (the postmaster writes it at LOG, which has no SQLSTATE), so under another lc_messages this class reads as unmeasured."
            : textMatched <= 0
                ? $"Matched on the stored {code}, so the message language does not matter."
                : $"{LogN(textMatched)} of the {LogN(events)} had no SQLSTATE stored and were matched on their English message text. The match is English-only for those: under another lc_messages they read as unmeasured. Adding %e to log_line_prefix (or csvlog or jsonlog) makes it exact.";
        var seen = LogSeen(fact);

        double? Setting(string metaKey) => fact.Metadata.TryGetValue(metaKey, out var v) ? v : null;
        string Current(string name, string metaKey, Func<double, string> fmt) =>
            Setting(metaKey) is { } v ? $"{name} is {fmt(v)}" : $"{name} is not in the config snapshot";
        string Plain(double v) => v.ToString("0.##", CultureInfo.InvariantCulture);

        switch (key)
        {
            case PgTargetFactKeys.PgLogDiskFull:
            {
                var limit = Setting(PgTargetScorer.LogSettingTempFileLimitKbKey);
                var limitLine = limit is null
                    ? "temp_file_limit is not in the config snapshot."
                    : limit.Value >= 0
                        ? $"temp_file_limit is already {LogSettingKb(limit.Value)}, but it is a limit per session (each process's temp files, not a total), so one runaway query is stopped at that size and many sessions at the cap can still fill the volume: temp files stay a suspect (temp_bytes in get_pg_database_stats, and log_temp_files shows each one). Also look at WAL (a stuck replication slot or failing archive_command), then table and index growth."
                        : "temp_file_limit is unlimited (-1), so one runaway query can fill the volume with temp files. A limit caps each session: size it under the free space first, because a query over the cap fails with SQLSTATE 53400 instead of filling the disk. For example: ALTER SYSTEM SET temp_file_limit = '50GB'; SELECT pg_reload_conf();";
                return new AdviceBlock(
                    Headline: $"{LogN(events)} disk full error{plural} in the server log over {hours} hours ({seen})",
                    Investigation:
                        $"The server wrote {LogN(events)} error{plural} with {code}: a write failed because the volume had no space left ({seen}). {how} A full volume stops writes, and a full WAL volume stops the server.",
                    Remediation:
                        "Free space first: find what grew with get_pg_host_stats (the data and WAL volumes' free bytes over time) and get_pg_database_stats. Safe to delete or move: old server logs, old backups, and archived WAL copies that no backup you keep and no standby still needs. " + PgWalFileText.NeverDelete +
                        " A checkpoint removes them once nothing keeps them, so remove what does: an unused replication slot (get_pg_replication_slots) or a failing archive_command (get_pg_disk_usage). " + limitLine +
                        " Then watch the volume's free space so the next fill is seen before it is an error.");
            }
            case PgTargetFactKeys.PgLogOutOfMemory:
            {
                /* 53200 is a full shared lock table AND a backend that got no memory, and only the message tells them apart (#13464). */
                var shared = (long)fact.Metadata.GetValueOrDefault(PgTargetScorer.LogSharedMemoryEventsKey);
                var backend = (long)fact.Metadata.GetValueOrDefault(PgTargetScorer.LogBackendMemoryEventsKey);
                var untold = Math.Max(0, events - shared - backend);
                /* The code finds the error in any language, and the split needs the English text. */
                var matched = untold > 0 && textMatched <= 0 ? $"Matched on the stored {code}." : how;
                var lockOnly = shared > 0 && shared == events;
                var memoryOnly = backend > 0 && backend == events;
                var split = lockOnly
                    ? "The message is \"out of shared memory\": the shared lock table is full, and no backend was short of memory."
                    : memoryOnly
                        ? "The message is \"out of memory\": a backend could not get the memory it asked for."
                        : (shared == 0 && backend == 0
                            ? "The stored message is missing or is neither of the two English texts, so it does not show which of two causes it was."
                            : $"{LogN(shared)} say \"out of shared memory\" (the shared lock table is full) and {LogN(backend)} say \"out of memory\" (a backend could not get the memory it asked for)"
                                + (untold > 0 ? $", and for {LogN(untold)} the stored message is missing or is neither of the two English texts, so it does not show which." : "."))
                            + (untold > 0 ? " To tell them apart, read the entry in the server log: a full lock table has a HINT that names max_locks_per_transaction or max_pred_locks_per_transaction, and a lack of memory has a DETAIL about a failed request for a number of bytes." : string.Empty);
                var locks = Setting(PgTargetScorer.LogSettingMaxLocksPerTransactionKey);
                var lockSetting = Current("max_locks_per_transaction", PgTargetScorer.LogSettingMaxLocksPerTransactionKey, Plain);
                var memorySettings = $"Current settings: {Current("work_mem", PgTargetScorer.LogSettingWorkMemKbKey, LogSettingKb)}, {Current("hash_mem_multiplier", PgTargetScorer.LogSettingHashMemMultiplierKey, Plain)}, {Current("maintenance_work_mem", PgTargetScorer.LogSettingMaintenanceWorkMemKbKey, LogSettingKb)}, {Current("max_connections", PgTargetScorer.LogSettingMaxConnectionsKey, Plain)}. Each sort or hash node of each connection can take work_mem (hash nodes work_mem times hash_mem_multiplier), so the worst case is connections times nodes times that.";
                var settings = lockOnly ? $"Current setting: {lockSetting}." : memoryOnly ? memorySettings : memorySettings + $" For the lock table, {lockSetting}.";

                var lockRemediation =
                    "Lock fewer objects in one transaction: every table, partition and index it touches takes an entry until it ends, so split a large schema change, dump or restore, and make queries read fewer partitions (get_pg_lock_stats lists the locks). " +
                    "If the work needs that many, first read the HINT of the error in the server log, because it names the setting to raise. max_locks_per_transaction sizes the shared table for locks on tables, indexes and other objects. " +
                    "max_pred_locks_per_transaction sizes a separate table for the predicate locks of serializable transactions, so raise that one instead when the HINT names it. " +
                    "Either is read at start, so restart the server after a change, and on a managed service change it " + ManagedSettings + " instead. For max_locks_per_transaction" +
                    (locks is > 0 ? $": ALTER SYSTEM SET max_locks_per_transaction = {(locks.Value * 2).ToString("0", CultureInfo.InvariantCulture)};" : ", raise its value.") +
                    " Raise it on every standby first, then on the primary, because a hot standby with a lower value than the primary stops applying WAL.";
                const string memoryRemediation =
                    "Lower work_mem for the sessions that need less (a role-level SET, for example work_mem = '16MB' on that role, which takes effect on the next connection with no restart) and raise it per query only where a spill is measured. Lower hash_mem_multiplier toward 1.0 if hash joins are the users, and keep maintenance_work_mem times autovacuum_max_workers within RAM. Cut the connection count with a pooler, because memory is spent per backend. Then check the OS: with vm.overcommit_memory = 2 the kernel refuses allocations at the commit limit (raise vm.overcommit_ratio or add swap), and with the default 0 or 1 the OOM killer ends a backend instead, which shows as a lifecycle event (get_pg_log_events, family lifecycle).";
                return new AdviceBlock(
                    Headline: lockOnly
                        ? $"{LogN(events)} lock table full error{plural} (out of shared memory) in the server log over {hours} hours ({seen})"
                        : $"{LogN(events)} out of memory error{plural} in the server log over {hours} hours ({seen})",
                    Investigation:
                        $"The server wrote {LogN(events)} error{plural} with {code} ({seen}). {split} {matched} {settings}",
                    Remediation: lockOnly
                        ? lockRemediation + " Less work_mem does not help these."
                        : memoryOnly
                            ? memoryRemediation
                            : "For a full lock table: " + lockRemediation + " For a lack of memory: " + memoryRemediation);
            }
            case PgTargetFactKeys.PgLogTooManyConnections:
            {
                var max = Setting(PgTargetScorer.LogSettingMaxConnectionsKey);
                var reserved = Setting(PgTargetScorer.LogSettingReservedConnectionsKey);
                var reserved16 = Setting(PgTargetScorer.LogSettingReservedConnectionsPg16Key);
                var held = (reserved ?? 0) + (reserved16 ?? 0);
                var slots = max is null ? "max_connections is not in the config snapshot." : reserved is null && reserved16 is null
                    ? $"max_connections is {Plain(max.Value)}."
                    : $"max_connections is {Plain(max.Value)}, of which {(reserved is { } r ? $"superuser_reserved_connections ({Plain(r)})" : string.Empty)}{(reserved is not null && reserved16 is not null ? " and " : string.Empty)}{(reserved16 is { } r16 ? $"reserved_connections ({Plain(r16)}, PostgreSQL 16 and later)" : string.Empty)} are held back, so an application can use {Plain(Math.Max(0, max.Value - held))}.";

                /* 53300 is raised by the server-wide slots AND by a role or database CONNECTION LIMIT, and only the message tells them apart. */
                var scoped = (long)fact.Metadata.GetValueOrDefault("scoped_events");
                var serverWide = (long)fact.Metadata.GetValueOrDefault("server_wide_events");
                var unknown = Math.Max(0, events - scoped - serverWide);
                var split = scoped == 0 && serverWide == 0
                    ? $"The message text of these {LogN(events)} was not stored or is not English, so whether it is the server-wide slots or a role or database CONNECTION LIMIT cannot be told."
                    : $"{LogN(serverWide)} were the server-wide slots (too many clients, or remaining connection slots reserved), {LogN(scoped)} were a role or database CONNECTION LIMIT (too many connections for role or database)"
                        + (unknown > 0 ? $", and {LogN(unknown)} carry only the SQLSTATE, so which of the two they were cannot be told." : ".");
                var scopedRemediation = "A role or database limit is not max_connections: read rolconnlimit in pg_roles and datconnlimit in pg_database (-1 is no limit), name the role or database from the log line, and raise that one (the CONNECTION LIMIT of the role or of the database, no restart) or find why that role or database holds so many sessions (get_pg_session_states).";
                var serverWideRemediation =
                    "Put a pooler (PgBouncer in transaction mode, or the driver's pool sized to the database) between the application and the server before raising anything: each backend costs memory and a process, and most applications need far fewer connections than they open. See get_pg_session_states for who holds the slots and whether they are idle or idle in transaction. Raising max_connections is the last lever (ALTER SYSTEM SET max_connections = ...; it needs a restart, and a larger value raises shared memory and lock-table size). Keep superuser_reserved_connections (and reserved_connections on PostgreSQL 16+) so an administrator can still log in during a spike.";
                var remediation = scoped == events
                    ? scopedRemediation + " Raising max_connections would not help these."
                    : scoped + unknown > 0
                        ? scopedRemediation + " For the server-wide slots: " + serverWideRemediation
                        : serverWideRemediation;
                return new AdviceBlock(
                    Headline: $"{LogN(events)} too many connections error{plural} in the server log over {hours} hours ({seen})",
                    Investigation:
                        $"The server refused {LogN(events)} connection{plural} with {code} ({seen}). {split} {how} {slots}",
                    Remediation: remediation);
            }
            case PgTargetFactKeys.PgLogForkFailed:
                return new AdviceBlock(
                    Headline: $"{LogN(events)} \"could not fork\" error{plural} in the server log over {hours} hours ({seen})",
                    Investigation:
                        $"The postmaster could not start a process {LogN(events)} time{plural} ({seen}), so a connection or a worker was refused by the operating system, not by PostgreSQL. {how}",
                    Remediation:
                        "The message ends with the OS error. 'Resource temporarily unavailable' (EAGAIN) is a process or thread limit: check ulimit -u for the postgres user (LimitNPROC in the systemd unit), kernel.pid_max, kernel.threads-max and the cgroup pids.max of the container or unit, and count the user's processes against them. 'Cannot allocate memory' (ENOMEM) is memory or the overcommit policy: see vm.overcommit_memory and the free memory on the host. Fix the limit named, then reduce the number of backends with a pooler.");
            default:
            {
                var max = fact.Metadata.GetValueOrDefault(PgTargetScorer.LogAuthMaxPerMinuteKey);
                var withAddress = fact.Metadata.GetValueOrDefault(PgTargetScorer.LogAuthWithAddressKey);
                var addresses = fact.Metadata.GetValueOrDefault(PgTargetScorer.LogAuthAddressesKey);
                var sources = withAddress > 0
                    ? $"{LogN(withAddress)} of these logins carry a client address, from {LogN(addresses)} different address{(addresses == 1 ? "" : "es")}. get_pg_log_summary lists the failed sign-ins by user, database and address."
                    : "The stored events do not carry the client address, so name the sources from the log itself (add %h to log_line_prefix, or use csvlog or jsonlog, which always hold it) or from the connection family if log_connections is on (get_pg_log_events, family connection).";
                return new AdviceBlock(
                    Headline: $"{LogN(events)} failed password logins in the server log over {hours} hours, up to {LogN(max)} in one minute ({seen})",
                    Investigation:
                        $"The server rejected {LogN(events)} login{plural} with {code} ({seen}), and at the worst {LogN(max)} fell inside one minute. The burst bar is {LogN(PgTargetScorer.LogAuthBurstPerMinute)} in any one minute, and it is unmeasured (the issue's number, not read off a fleet). {how} A burst of one user from one place is a misconfigured client (a rotated password, a job with the old one); many users or many sources is a guessing attempt. {sources}",
                    Remediation:
                        "If one client: fix its credentials, and stop its retry loop (a client that retries a bad password at full speed is also a burst). If it is a guessing attempt: limit the source in pg_hba.conf (a host line per allowed network, with a reject line after it, then SELECT pg_reload_conf();), keep the server off the public internet, and block repeat offenders at the host with a fail2ban-style filter on the 'password authentication failed' line, which bans the address after N failures. Use scram-sha-256, and check that the failing role is not a login that should not exist.");
            }
        }
    }

    private static AdviceBlock ComposeDeadlockRate(IReadOnlyDictionary<string, Fact> facts)
    {
        var rate = KnobFact(facts, PgTargetFactKeys.DeadlockRate);

        if (rate is null)
        {
            return new AdviceBlock(
                Headline: "Deadlock rate: the engine's own per-database counter, per observed hour",
                Investigation:
                    "pg_stat_database.deadlocks counts every deadlock the engine detected and broke, in every database, " +
                    "whether or not any log capture saw it. This finding is that counter's consecutive-sample differences " +
                    "over the window, per observed hour, with a pg_stat_reset() mid-window clamped and reported. It is graded " +
                    "on the same two tiers the fleet card bands a PostgreSQL server's deadlocks on. The captured deadlock " +
                    "graphs (pg_deadlocks) are the exemplars, never the count: the log tail is lossy on exactly the busiest " +
                    "servers, so the engine counted N and the log captured M, and the two can differ.",
                Remediation: DeadlockRemediation());
        }

        var counter = rate.Metadata.GetValueOrDefault(PgTargetScorer.DeadlockCounterCountKey);
        var observedHours = rate.Metadata.GetValueOrDefault(PgTargetScorer.DeadlockObservedHoursKey);
        var hasExemplars = rate.Metadata.TryGetValue(PgTargetScorer.DeadlockExemplarCountKey, out var exemplars);

        var sb = new StringBuilder(1000);
        sb.Append("pg_stat_database.deadlocks is the engine's own count: every deadlock it detected and broke, in every " +
                  "database, including ones no session the log parser sees was party to. Over ")
          .Append(DbHours(observedHours)).Append(" of observed time the engine counted ").Append(DbCount(counter))
          .Append(counter == 1 ? " deadlock" : " deadlocks").Append(": ")
          .Append(rate.Value.ToString("0.##", CultureInfo.InvariantCulture)).Append(" per hour");
        if (!string.IsNullOrEmpty(rate.DatabaseName))
        {
            sb.Append(", ").Append(DbCount(rate.Metadata.GetValueOrDefault(PgTargetScorer.DeadlockTopDatabaseCountKey)))
              .Append(" of them in ").Append(rate.DatabaseName);
        }

        sb.Append(". ");
        sb.Append(hasExemplars
            ? $"The log capture holds {DbCount(exemplars)} deadlock report{(exemplars == 1 ? string.Empty : "s")} for the same window: the engine counted {DbCount(counter)}; {DbCount(exemplars)} {(exemplars == 1 ? "was" : "were")} captured from the log. "
            : $"The log capture was not read this pass (the engine counted {DbCount(counter)}; how many were captured from the log is not known here). ");
        sb.Append("The two differ by design, not by defect: the counter is per database and complete; the captured graphs " +
                  "come from a log tail that silently loses whole reports past a few kilobytes a second of log volume, and " +
                  "the parser only sees deadlocks the log carried. ");

        var resets = rate.Metadata.GetValueOrDefault(PgTargetScorer.CounterStatsResetCountKey);
        var rewinds = rate.Metadata.GetValueOrDefault(PgTargetScorer.CounterRewindCountKey);
        sb.Append("The count is consecutive-sample differences over ")
          .Append(DbCount(rate.Metadata.GetValueOrDefault(PgTargetScorer.CounterIntervalsKey))).Append(" intervals");
        if (resets > 0 || rewinds > 0)
        {
            sb.Append("; the counters were reset ").Append(CountText.Plural((long)resets, "time")).Append(" in the window (")
              .Append(CountText.Plural((long)rewinds, "rewind")).Append(" seen), each clamped to zero rather than read as a negative rate");
        }

        sb.Append(". The tiers are the alerting layer's measured deadlock band (")
          .Append(PgTargetScorer.DeadlockWarnPerHour.ToString("0.#", CultureInfo.InvariantCulture)).Append(" and ")
          .Append(PgTargetScorer.DeadlockCriticalPerHour.ToString("0.#", CultureInfo.InvariantCulture))
          .Append(" per hour), the same ones the fleet card bands this server on.");

        return new AdviceBlock(
            Headline: $"{rate.Value.ToString("0.##", CultureInfo.InvariantCulture)} deadlocks per hour over {DbHours(observedHours)}: the engine counted {DbCount(counter)}" +
                      (hasExemplars ? $"; {DbCount(exemplars)} {(exemplars == 1 ? "was" : "were")} captured from the log" : string.Empty),
            Investigation: sb.ToString(),
            Remediation: DeadlockRemediation());
    }

    private static string DeadlockRemediation() =>
        "Read the captured graphs (get_pg_deadlocks, then get_pg_deadlock_detail for one) for the lock modes and the " +
        "statements on each side; the victim_statement and the participants' relations name the access pattern. Fix the " +
        "ordering in the application (every transaction touching the same set of rows or tables in the same order), before " +
        "any setting. deadlock_timeout only decides how long a waiter sits before the detector runs; lowering it finds the " +
        "same deadlocks sooner and costs detector runs on every long wait. Counter-objective of retry-on-40P01 in the " +
        "application: it hides the rate this fact measures, so keep the counter in view after adding it.";

    /// <summary>
    /// The deadlock card with the exemplar drill-down folded in (#3691): the investigation gains
    /// <see cref="DeadlockExemplarSentence"/>, and the remediation gains the lever the most-recurrent shape points at,
    /// access ORDER first and <c>deadlock_timeout</c> second. A block already carrying the sentence is returned
    /// unchanged, so a re-run cannot stack it.
    /// </summary>
    public static AdviceBlock WithDeadlockExemplars(AdviceBlock advice, PgTargetDeadlockExemplarSummary summary)
    {
        ArgumentNullException.ThrowIfNull(advice);
        ArgumentNullException.ThrowIfNull(summary);

        if (advice.Investigation.Contains(ExemplarSentenceMarker, StringComparison.Ordinal))
            return advice;

        var investigation = string.Concat(advice.Investigation.TrimEnd(), " ", DeadlockExemplarSentence(summary));
        var remediation = advice.Remediation;

        var top = summary.Exemplars.Count > 0 ? summary.Exemplars[0] : null;
        if (top is not null)
        {
            var sb = new StringBuilder(advice.Remediation.Length + 400);
            sb.Append(advice.Remediation.TrimEnd()).Append(" Here: the shape to fix first is the one that recurred most, ")
              .Append(DescribeShape(top)).Append(". ");
            sb.Append(top.ParticipantCount switch
            {
                2 => "Two participants is the ordering deadlock: two transactions that take the same two locks in opposite " +
                     "order, and the fix is to make every code path that touches those resources take them in ONE order (the " +
                     "measured population's every captured graph has this shape). ",
                > 2 => $"{top.ParticipantCount.Value.ToString("N0", CultureInfo.InvariantCulture)} participants is a chain, not a pair: several transactions each waiting on the next, " +
                       "typically a hot row or a lock-escalating batch under concurrency, and re-ordering two code paths will not " +
                       "break it; shorten the transactions that hold the contended lock, or serialise the batch. ",
                _ => string.Empty,
            });
            sb.Append("deadlock_timeout decides only how long a waiter sits before the detector runs: longer means fewer detector " +
                      "runs on ordinary lock waits and a longer stall for every genuine deadlock; shorter finds the same cycles sooner " +
                      "and pays the detector on every long wait. It changes how fast a deadlock is broken, never whether it happens.");
            remediation = sb.ToString();
        }

        return advice with { Investigation = investigation, Remediation = remediation };
    }

    /// <summary>The phrase every exemplar sentence starts with; <see cref="WithDeadlockExemplars"/> keys its idempotence on it.</summary>
    internal const string ExemplarSentenceMarker = "Exemplars: ";

    /// <summary>
    /// The value-stated exemplar sentence, the same words in the drill-down payload's <c>note</c> and the re-frozen
    /// card. Three arms: no capture (settings NAMED, values not stated because the pass did not read them), one
    /// shape, several. Counts are the summary's.
    /// </summary>
    public static string DeadlockExemplarSentence(PgTargetDeadlockExemplarSummary summary)
    {
        ArgumentNullException.ThrowIfNull(summary);

        var counted = summary.EngineCounted is { } c ? DbCount(c) : "a non-zero number of";
        if (summary.LogCaptured == 0 || summary.Exemplars.Count == 0)
        {
            return ExemplarSentenceMarker +
                   $"the engine counted {counted} deadlock{(summary.EngineCounted == 1 ? string.Empty : "s")} in the window and the log capture holds none of them. " +
                   "That is a logging posture, not a contradiction: PostgreSQL writes a deadlock report only when log_lock_waits is on " +
                   "and log_min_messages admits it, the report lands deadlock_timeout after the wait began, and the log tail this " +
                   "store reads drops whole reports when log volume out-runs it. Read log_lock_waits, log_min_messages and " +
                   "deadlock_timeout with get_pg_server_config; there is no graph to read until a report is captured.";
        }

        var top = summary.Exemplars[0];
        var sb = new StringBuilder(600);
        sb.Append(ExemplarSentenceMarker)
          .Append(DbCount(summary.LogCaptured)).Append(summary.LogCaptured == 1 ? " report" : " reports").Append(" captured");
        if (summary.ReportsCaptured != summary.LogCaptured)
            sb.Append(" (").Append(DbCount(summary.ReportsCaptured)).Append(" distinct once the overlapping log tail is de-duplicated)");
        sb.Append(" against ").Append(counted).Append(" the engine counted, in ")
          .Append(DbCount(summary.DistinctShapes)).Append(summary.DistinctShapes == 1 ? " shape" : " distinct shapes");
        /* The reading of the shape count: one shape over several reports is a recurring pattern; as many shapes
           as reports is no recurrence yet; one report is neither and gets no gloss. */
        sb.Append(summary.DistinctShapes == 1 && summary.ReportsCaptured > 1
            ? ": one access pattern, recurring"
            : summary.DistinctShapes > 1 && summary.DistinctShapes == summary.ReportsCaptured
                ? ": every report its own pattern, none recurring yet"
                : string.Empty);
        sb.Append(". The most frequent ").Append(DescribeShape(top)).Append(", seen ")
          .Append(DbCount(top.Reports)).Append(top.Reports == 1 ? " time" : " times");
        if (top.LastSeen is { } last)
            sb.Append(", last at ").Append(last.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)).Append(" UTC");
        sb.Append('.');
        if (summary.DistinctShapes > summary.Exemplars.Count)
            sb.Append(" The drill-down carries the top ").Append(DbCount(summary.Exemplars.Count)).Append("; get_pg_deadlocks lists the rest.");
        return sb.ToString();
    }

    /// <summary>"involves &lt;modes&gt; on &lt;resources&gt; with the victim &lt;fingerprint&gt;", each arm dropped when the parser did not recover it.</summary>
    private static string DescribeShape(PgTargetDeadlockExemplar shape)
    {
        var sb = new StringBuilder(200);
        sb.Append(shape.ParticipantCount is { } p ? $"{p.ToString("N0", CultureInfo.InvariantCulture)}-participant shape" : "shape");
        if (!string.IsNullOrEmpty(shape.LockModes))
            sb.Append(" involves ").Append(shape.LockModes);
        if (!string.IsNullOrEmpty(shape.Resources))
            sb.Append(string.IsNullOrEmpty(shape.LockModes) ? " involves " : " on ").Append(shape.Resources);
        sb.Append(string.IsNullOrEmpty(shape.VictimStatementFingerprint)
            ? " (the victim's statement text was not recovered)"
            : $" with the victim `{shape.VictimStatementFingerprint}`");
        return sb.ToString();
    }

    private static AdviceBlock ComposeTps(IReadOnlyDictionary<string, Fact> facts)
    {
        var tps = KnobFact(facts, PgTargetFactKeys.Tps);
        if (tps is null)
        {
            return new AdviceBlock(
                Headline: "Transaction throughput: context, not a finding",
                Investigation:
                    "xact_commit + xact_rollback per second of observed time, differenced from the one-minute pg_database_stats " +
                    "series across every database. Context (severity 0): throughput is what the other facts are read against, " +
                    "and its deviation from this server's own hour-of-week baseline is the anomaly family's, not this fact's.",
                Remediation: "Nothing to change; read the facts beside it.");
        }

        var commits = tps.Metadata.GetValueOrDefault(PgTargetScorer.TpsCommitsKey);
        var rollbacks = tps.Metadata.GetValueOrDefault(PgTargetScorer.TpsRollbacksKey);
        var share = tps.Metadata.GetValueOrDefault(PgTargetScorer.TpsRollbackShareKey);
        return new AdviceBlock(
            Headline: $"{tps.Value.ToString("0.##", CultureInfo.InvariantCulture)} transactions per second of observed time ({(share * 100).ToString("0.#", CultureInfo.InvariantCulture)}% rollbacks)",
            Investigation:
                $"{DbCount(commits)} commits and {DbCount(rollbacks)} rollbacks over the window, across " +
                $"{DbCount(tps.Metadata.GetValueOrDefault(PgTargetScorer.CounterDatabasesKey))} database series and " +
                $"{DbCount(tps.Metadata.GetValueOrDefault(PgTargetScorer.CounterIntervalsKey))} consecutive-sample intervals. " +
                "Context (severity 0): this is the denominator the other facts are read against, and the deviation from this " +
                "server's own hour-of-week baseline is the anomaly family's. A rollback share in the tens of percent is worth a " +
                "look on its own: serialization failures, deadlock victims (PG_DEADLOCK_RATE) and application-side aborts all land here.",
            Remediation: "Nothing to change on throughput alone; read the facts beside it.");
    }

    private static string DbCount(double value) => value.ToString("N0", CultureInfo.InvariantCulture);

    private static string DbHours(double hours) => hours switch
    {
        < 1 => $"{hours * 60:0} minutes",
        < 48 => $"{hours:#,##0.#} hours",
        _ => $"{hours / 24:#,##0.#} days",
    };
}

/// <summary>
/// The deadlock exemplar drill-down's findings (#3691), so the advice words and numbers share one object.
/// <paramref name="EngineCounted"/> is the root fact's counter delta (null without metadata). <paramref name="LogCaptured"/>
/// is the captured rows for the window, from <paramref name="LogCapturedSource"/>. <paramref name="ReportsCaptured"/> counts
/// distinct <c>deadlock_hash</c>. <paramref name="Exemplars"/> are the most recurrent <paramref name="DistinctShapes"/> groups.
/// </summary>
public sealed record PgTargetDeadlockExemplarSummary(
    int? EngineCounted,
    int LogCaptured,
    string LogCapturedSource,
    int ReportsCaptured,
    int DistinctShapes,
    IReadOnlyList<PgTargetDeadlockExemplar> Exemplars);

/// <summary>
/// One deadlock SHAPE and its latest report. <paramref name="Reports"/> is the recurrence (distinct hashes) and
/// <paramref name="RowsCaptured"/> the raw rows, equal off the <c>pg_read_file</c> route. The statement and graph are
/// the latest report's, bounded, with flags saying whether a bound cut them. <paramref name="VictimStatementFingerprint"/>
/// is the prose-sized form the advice names.
/// </summary>
public sealed record PgTargetDeadlockExemplar(
    int Rank,
    int? ParticipantCount,
    string? LockModes,
    string? Resources,
    int Reports,
    int RowsCaptured,
    DateTime? FirstSeen,
    DateTime? LastSeen,
    string? DeadlockHash,
    int? VictimPid,
    string? VictimStatement,
    bool VictimStatementMayBeTruncated,
    string? VictimStatementFingerprint,
    string? GraphText,
    int GraphTextLinesTotal,
    bool GraphTextTruncated);
