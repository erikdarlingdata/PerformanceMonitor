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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12134: the decision behind <see cref="PgTargetFactKeys.WalSenderHeadroom"/> and <see cref="PgTargetFactKeys.ReplicationSlotHeadroom"/>. Each compares the rows the
/// newest stored sample holds (one <c>pg_stat_replication</c> row per walsender, one <c>pg_replication_slots</c> row per slot) with the limit the newest config snapshot
/// states, and fires when the rows are at or above <see cref="PgTargetScorer.CapacityHeadroomWarning"/> of it. The limits are fixed at server start, so a share that
/// was reached an hour ago and is gone now is not a finding: only the newest sample counts.
/// </summary>
public static class PgCapacityHeadroomFinding
{
    /// <summary>
    /// How old the newest sample may be, against the window's end, and still count as the server's state. A sample with no rows is not stored, so a server whose last
    /// standby left would otherwise keep its old count as its newest. Both collectors run every minute, so this is fifteen missed runs before a count stops being current.
    /// </summary>
    public static readonly TimeSpan MaxSampleAge = TimeSpan.FromMinutes(15);

    /// <summary>One limit as the stored data states it: the rows at the newest sample, that sample's age, the limit and whether the limit waits for a restart.</summary>
    public sealed record Reading(string Key, long Used, double SampleAgeSeconds, long Limit, bool LimitPendingRestart, long SettingValue = 0, bool LimitIsLowerBound = false);

    /// <summary>The fact for <paramref name="reading"/>, or null when the limit is off (0 or less), nothing is in use, or the share is under the warning share.</summary>
    public static Fact? ToFact(Reading reading, int serverId, bool isAurora)
    {
        ArgumentNullException.ThrowIfNull(reading);
        if (reading.Limit <= 0 || reading.Used <= 0)
            return null;

        var ratio = reading.Used / (double)reading.Limit;
        if (ratio < PgTargetScorer.CapacityHeadroomWarning)
            return null;

        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = reading.Key,
            Value = ratio,
            ServerId = serverId,
        };
        fact.Metadata[PgTargetAdvice.CapacityUsedKey] = reading.Used;
        fact.Metadata[PgTargetAdvice.CapacityLimitKey] = reading.Limit;
        fact.Metadata[PgTargetAdvice.CapacityPendingRestartKey] = reading.LimitPendingRestart ? 1 : 0;
        fact.Metadata[PgTargetAdvice.CapacityIsAuroraKey] = isAurora ? 1 : 0;
        fact.Metadata[PgTargetAdvice.CapacitySampleAgeKey] = Math.Max(0, Math.Round(reading.SampleAgeSeconds, 0));
        if (reading.SettingValue > 0)
            fact.Metadata[PgTargetAdvice.CapacitySettingValueKey] = reading.SettingValue;
        if (reading.LimitIsLowerBound)
            fact.Metadata[PgTargetAdvice.CapacityLimitLowerBoundKey] = 1;
        return fact;
    }

    /// <summary>The newest capture's instance gauges (#12134), each null when the capture could not make it, and that capture's age in seconds against the window's end.</summary>
    public sealed record Gauges(long? LockTableEntries, long? BackgroundWorkers, long? PreparedCount, long? OldestPreparedSeconds, double SampleAgeSeconds);

    /// <summary>
    /// The lock table limit: <c>max_locks_per_transaction</c> x (MaxBackends + <c>max_prepared_transactions</c>), the product PostgreSQL's <c>InitLocks</c> sizes the table with (#12134).
    /// MaxBackends is <c>max_connections</c> + the autovacuum workers (<c>autovacuum_worker_slots</c> on 18, else <c>autovacuum_max_workers</c>) + the special worker processes (the
    /// autovacuum launcher, plus the slot sync worker from 17: 1 before 17, 2 from 17) + <c>max_worker_processes</c> + <c>max_wal_senders</c>. The documentation states the table's size
    /// as the product with <c>max_connections</c> alone, which is about a fifth short on the defaults. When a MaxBackends term is not in the snapshot the limit falls back to that
    /// documented product and is flagged <c>LowerBound</c>, because the true table is at least that big. Also whether any term waits for a restart. Null when
    /// <c>max_locks_per_transaction</c>, <c>max_connections</c> or <c>max_prepared_transactions</c> is not in the snapshot, so a missing setting is "limit not read" and never a small limit.
    /// </summary>
    public static (long Limit, bool PendingRestart, long LocksPerTransaction, bool LowerBound)? LockTableLimit(IReadOnlyDictionary<string, (long Limit, bool PendingRestart)> limits, int? serverMajor = null)
    {
        ArgumentNullException.ThrowIfNull(limits);
        if (!limits.TryGetValue("max_locks_per_transaction", out var perXact)
            || !limits.TryGetValue("max_connections", out var connections)
            || !limits.TryGetValue("max_prepared_transactions", out var prepared))
            return null;

        var pending = perXact.PendingRestart || connections.PendingRestart || prepared.PendingRestart;
        var hasSlots = limits.TryGetValue("autovacuum_worker_slots", out var autovacuum);
        if (!hasSlots && !limits.TryGetValue("autovacuum_max_workers", out autovacuum)
            || !limits.TryGetValue("max_worker_processes", out var workers)
            || !limits.TryGetValue("max_wal_senders", out var senders))
            return (checked(perXact.Limit * (connections.Limit + prepared.Limit)), pending, perXact.Limit, true);

        var special = hasSlots || serverMajor >= 17 ? 2 : 1;
        var maxBackends = connections.Limit + autovacuum.Limit + special + workers.Limit + senders.Limit;
        return (checked(perXact.Limit * (maxBackends + prepared.Limit)),
            pending || autovacuum.PendingRestart || workers.PendingRestart || senders.PendingRestart, perXact.Limit, false);
    }

    /// <summary>The age fact (#12134) for the oldest prepared transaction, or null when none is older than the warning age.</summary>
    public static Fact? ToPreparedAgeFact(long? oldestSeconds, long? count, double sampleAgeSeconds, int serverId)
    {
        if (oldestSeconds is not { } seconds || seconds < PgTargetScorer.PreparedTransactionAgeWarningSeconds)
            return null;

        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.PreparedTransactionAge,
            Value = seconds,
            ServerId = serverId,
        };
        fact.Metadata[PgTargetAdvice.PreparedCountKey] = count ?? 0;
        fact.Metadata[PgTargetAdvice.CapacitySampleAgeKey] = Math.Max(0, Math.Round(sampleAgeSeconds, 0));
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12134: <c>PG_WAL_SENDER_HEADROOM</c> and <c>PG_REPLICATION_SLOT_HEADROOM</c>. Reads the rows of the newest <c>pg_replication_stats</c> and
    /// <c>pg_replication_slot_stats</c> sample at or before the window's end (no older than <see cref="PgCapacityHeadroomFinding.MaxSampleAge"/>) and the
    /// <c>max_wal_senders</c> and <c>max_replication_slots</c> of the newest server-wide config snapshot, through the same lower bounds the config facts use. No snapshot, no
    /// sample, a limit of 0 or a share under the warning share emits nothing. <c>max_prepared_transactions</c> has no numerator here: <c>pg_xmin_horizon</c> stores only the
    /// oldest prepared transaction, not how many there are.
    /// </summary>
    private async Task ReadCapacityHeadroomFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            var (senders, sendersAge) = await ReadNewestSampleCountAsync(connection, context, PgTargetWalSenderCountSql);
            var (slots, slotsAge) = await ReadNewestSampleCountAsync(connection, context, PgTargetReplicationSlotCountSql);
            var gauges = await ReadCapacityGaugesAsync(connection, context);
            if (senders <= 0 && slots <= 0 && gauges is null)
                return;

            var limits = await ReadCapacityLimitsAsync(connection, context);
            var isAurora = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion)?.Metadata.GetValueOrDefault("is_aurora") > 0;

            if (limits.TryGetValue("max_wal_senders", out var senderLimit)
                && PgCapacityHeadroomFinding.ToFact(
                    new PgCapacityHeadroomFinding.Reading(PgTargetFactKeys.WalSenderHeadroom, senders, sendersAge, senderLimit.Limit, senderLimit.PendingRestart),
                    context.ServerId, isAurora) is { } senderFact)
                facts.Add(senderFact);

            if (limits.TryGetValue("max_replication_slots", out var slotLimit)
                && PgCapacityHeadroomFinding.ToFact(
                    new PgCapacityHeadroomFinding.Reading(PgTargetFactKeys.ReplicationSlotHeadroom, slots, slotsAge, slotLimit.Limit, slotLimit.PendingRestart),
                    context.ServerId, isAurora) is { } slotFact)
                facts.Add(slotFact);

            /* #12134: the gauges of the newest pg_database_stats capture. A NULL gauge (the login could not count it, or a row written before the rung) is not a count of
               zero, so it emits nothing, and a missing limit emits nothing: "not read" stays apart from "below the line". */
            if (gauges is { } g)
            {
                var major = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion) is { } majorFact ? (int?)majorFact.Value : null;
                if (g.LockTableEntries is { } locks && PgCapacityHeadroomFinding.LockTableLimit(limits, major) is { } lockLimit
                    && PgCapacityHeadroomFinding.ToFact(
                        new PgCapacityHeadroomFinding.Reading(PgTargetFactKeys.LockTableHeadroom, locks, g.SampleAgeSeconds, lockLimit.Limit, lockLimit.PendingRestart, lockLimit.LocksPerTransaction, lockLimit.LowerBound),
                        context.ServerId, isAurora) is { } lockFact)
                    facts.Add(lockFact);

                if (g.BackgroundWorkers is { } workers && limits.TryGetValue("max_worker_processes", out var workerLimit)
                    && PgCapacityHeadroomFinding.ToFact(
                        new PgCapacityHeadroomFinding.Reading(PgTargetFactKeys.BackgroundWorkerHeadroom, workers, g.SampleAgeSeconds, workerLimit.Limit, workerLimit.PendingRestart),
                        context.ServerId, isAurora) is { } workerFact)
                    facts.Add(workerFact);

                if (g.PreparedCount is { } prepared && limits.TryGetValue("max_prepared_transactions", out var preparedLimit)
                    && PgCapacityHeadroomFinding.ToFact(
                        new PgCapacityHeadroomFinding.Reading(PgTargetFactKeys.PreparedTransactionHeadroom, prepared, g.SampleAgeSeconds, preparedLimit.Limit, preparedLimit.PendingRestart),
                        context.ServerId, isAurora) is { } preparedFact)
                    facts.Add(preparedFact);

                if (PgCapacityHeadroomFinding.ToPreparedAgeFact(g.OldestPreparedSeconds, g.PreparedCount, g.SampleAgeSeconds, context.ServerId) is { } ageFact)
                    facts.Add(ageFact);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The row count of the newest sample inside the freshness bound, and that sample's age in seconds against the window's end. 0 and 0 when there is none.</summary>
    private async Task<(long Count, double AgeSeconds)> ReadNewestSampleCountAsync(NpgsqlConnection connection, AnalysisContext context, string sql)
    {
        using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd - PgCapacityHeadroomFinding.MaxSampleAge));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken) || reader.IsDBNull(1))
            return (0, 0);

        return (reader.GetInt64(0), (AsNaive(context.TimeRangeEnd) - reader.GetDateTime(1)).TotalSeconds);
    }

    /// <summary>
    /// The gauges of the newest <c>pg_database_stats</c> capture inside the freshness bound (the shared-objects row, the one the collector keeps them on). Null when there is no capture
    /// in the bound. A capture whose row holds only NULLs returns a record of NULLs, which emits no fact, and an older capture is not used in its place.
    /// </summary>
    private async Task<PgCapacityHeadroomFinding.Gauges?> ReadCapacityGaugesAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        using var cmd = new NpgsqlCommand(PgTargetCapacityGaugeSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd - PgCapacityHeadroomFinding.MaxSampleAge));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return null;

        long? Long(int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt64(ordinal);
        return new PgCapacityHeadroomFinding.Gauges(Long(0), Long(1), Long(2), Long(3), (AsNaive(context.TimeRangeEnd) - reader.GetDateTime(4)).TotalSeconds);
    }

    /// <summary>The two limits from the newest server-wide config snapshot, bounded below as the other config reads are (#3928), with the unbounded fallback only when the bound found no snapshot.</summary>
    private async Task<Dictionary<string, (long Limit, bool PendingRestart)>> ReadCapacityLimitsAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        var limits = new Dictionary<string, (long Limit, bool PendingRestart)>(StringComparer.Ordinal);
        foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
        {
            using var cmd = new NpgsqlCommand(PgTargetCapacityLimitSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(lowerBound);

            var anySnapshot = false;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                anySnapshot = true;
                if (reader.IsDBNull(0) || reader.IsDBNull(1))
                    continue;
                if (long.TryParse(reader.GetString(1), NumberStyles.Integer, CultureInfo.InvariantCulture, out var limit))
                    limits[reader.GetString(0)] = (limit, !reader.IsDBNull(2) && reader.GetBoolean(2));
            }

            if (anySnapshot)
                break;
        }

        return limits;
    }

    /// <summary>
    /// #12134: the rows of the newest <c>pg_replication_stats</c> sample for server $1 at or before $2 and after $3, with that sample's time. One row, with a NULL time when
    /// the bound holds no sample. The bound on <c>collection_time</c> lets TimescaleDB plan only the chunks of the last minutes.
    /// </summary>
    public const string PgTargetWalSenderCountSql = @"
SELECT count(*) AS used, max(collection_time) AS sample_time
FROM pg_replication_stats
WHERE server_id = $1
AND   collection_time > $3
AND   collection_time = (
          SELECT MAX(collection_time)
          FROM pg_replication_stats
          WHERE server_id = $1
          AND   collection_time > $3
          AND   collection_time <= $2)";

    /// <summary>#12134: the same for <c>pg_replication_slot_stats</c>, the store table of the slot collector (<c>pg_replication_slots</c> is the catalog view it reads).</summary>
    public const string PgTargetReplicationSlotCountSql = @"
SELECT count(*) AS used, max(collection_time) AS sample_time
FROM pg_replication_slot_stats
WHERE server_id = $1
AND   collection_time > $3
AND   collection_time = (
          SELECT MAX(collection_time)
          FROM pg_replication_slot_stats
          WHERE server_id = $1
          AND   collection_time > $3
          AND   collection_time <= $2)";

    /// <summary>
    /// #12134: the gauges the newest <c>pg_database_stats</c> capture at or before $2 and after $3 keeps on its shared-objects row (<c>database_name IS NULL</c>): lock table entries,
    /// background worker slots, prepared transactions and the age in seconds of the oldest. One row at most, newest first, so a newer capture whose gauges are NULL is not
    /// replaced by an older one that has them. The bound on <c>collection_time</c> lets TimescaleDB plan only the chunks of the last minutes.
    /// </summary>
    public const string PgTargetCapacityGaugeSql = @"
SELECT lock_table_entries::bigint, background_worker_count::bigint, prepared_xact_count::bigint, oldest_prepared_xact_seconds, collection_time
FROM pg_database_stats
WHERE server_id = $1
AND   collection_time > $3
AND   collection_time <= $2
AND   database_name IS NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// #12134: the limits in the newest server-wide <c>pg_server_config</c> snapshot at or before $2, bounded below by $3 as
    /// <see cref="PgTargetConfigSnapshotSql"/> is (#3928). It returns one all-NULL row when the snapshot holds neither setting, so the caller can tell "a snapshot without
    /// them" from "no snapshot in the bound" and skip the unbounded fallback only for the first.
    /// </summary>
    public const string PgTargetCapacityLimitSql = @"
WITH snap AS (
    SELECT MAX(collection_time) AS collection_time
    FROM pg_server_config
    WHERE server_id = $1
    AND   collection_time >= $3
    AND   collection_time <= $2
)
SELECT
    c.name,
    c.setting,
    c.pending_restart
FROM snap
LEFT JOIN pg_server_config AS c
  ON  c.server_id = $1
  AND c.collection_time = snap.collection_time
  AND c.collection_time >= $3
  AND c.name IN ('max_wal_senders', 'max_replication_slots', 'max_locks_per_transaction', 'max_connections', 'max_prepared_transactions', 'max_worker_processes',
                   'autovacuum_max_workers', 'autovacuum_worker_slots')
  AND coalesce(c.source, '') NOT IN ('client', 'session', 'override')
  AND c.database_name IS NULL
  AND c.role_name IS NULL
WHERE snap.collection_time IS NOT NULL";
}
