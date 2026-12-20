/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The builder of <see cref="PgStatementFingerprintHourly"/> (#12050): a tenant of the hourly store-maintenance tick, built like
/// <see cref="PgIoStatsHourlyBuilder"/>. One transaction per batch of consecutive hours of one server under a per-server advisory lock, a
/// <c>statement_timeout</c> on the build, a per-tick time bound (<see cref="TickBudget"/>: no new build starts after it and the next tick
/// continues from the watermark), and a failed build that is logged and retried by the next tick.
///
/// <para><b>Order and the state row.</b> The first fill builds NEWEST hour first (#12050): a read of the last week (the tool's default window) is
/// then covered after a fraction of a 31 day fill. The state row is the block of consecutive built hours [<c>first_hour</c>, <c>built_through</c>):
/// the newest hour creates it, each older hour moves <c>first_hour</c> back and each newer hour moves <c>built_through</c> (exclusive) to the end of
/// the batch, in the same transaction as its rows. So a server's older hours are never read as built before they are, and the fleet read leaves a
/// window's hours before <c>first_hour</c> out and says so. An hour is closed <see cref="CloseMarginMinutes"/> after its end. A tick works in three
/// phases over every enabled server, so one slow server cannot starve the others: (1) the hours after the watermark (less the rebuild span), and the
/// newest closed hour of a server with no state row, (2) older hours back to <see cref="RecentHours"/> before the newest closed hour, (3) older hours
/// back to the fill floor, the oldest raw row but no earlier than <see cref="FillDays"/> back. The per-tick budget ends all three.</para>
///
/// <para><b>Why every tick rebuilds the last hours.</b> The fingerprint of a statement comes from the text table, which the hourly text fetch fills after
/// the stats of the same hour. The rows stored before V371 are stamped by <see cref="PgStatementTextStamp"/> on the maintenance tick, and a server's
/// older hours are built only after that (see <see cref="ServersSql"/>). The last <see cref="RebuildHours"/> built hours are
/// rebuilt on every tick, in one transaction (commit both or neither), so a text that arrives within that span moves its hour's rows from the NULL
/// fingerprint to the real one. A text that arrives later leaves the hour's rows under NULL, counted as withheld by the read.</para>
///
/// <para><b>The repair pass (#12181).</b> An hour built before the server's stored text was stamped (the hold ran out after <see cref="StampWaitHours"/>, or an
/// earlier build of the product built it) holds its calls under the NULL fingerprint, and only the last <see cref="RebuildHours"/> hours are rebuilt. Once the
/// stamp has finished, the repair pass (<see cref="RepairAsync"/>) rebuilds those hours in place, newest first, between passes 2 and 3 and inside the same tick
/// budget, and records its progress in two <c>collect.collector_state</c> keys per server (<see cref="PgStatementText.RollupRepairCursorStateKey"/> while it
/// runs, <see cref="PgStatementText.RollupRepairedStateKey"/> when it ended). The block never moves inward and an hour is never read as missing. A batch reads the server's raw edge again
/// after its builds and rolls back when a retention purge has moved it above the batch (<see cref="RepairOutcome.EdgeMoved"/>), and an hour that has raw rows but builds to no rollup row
/// (every statement in it is the service's own) does not end the repair. The repair floors at the block's first hour as the tick read it where the repair started (#12215), ends under the server's lock,
/// and a server whose repair has made no progress for <see cref="RepairStalledHours"/> hours is counted in the tick's result.</para>
/// </summary>
public static class PgStatementFingerprintHourlyBuilder
{
    /// <summary>How far back the first fill reaches: the raw collector's 30 day default retention plus a day.</summary>
    public const int FillDays = 31;

    /// <summary>An hour is closed this long after its end, so the collector's last cycle of the hour has committed.</summary>
    public const int CloseMarginMinutes = 5;

    /// <summary>
    /// The built hours before the watermark that every tick rebuilds. Three, because the text fetch is hourly: a statement first seen at the end of an hour
    /// has its text by the end of the next hour, and the tick after that still has the hour in its span.
    /// </summary>
    public const int RebuildHours = 3;

    /// <summary>The first fill builds this many of the newest hours of every server before it builds an older hour: the get_query_fleet_summary default window (7 days).</summary>
    public const int RecentHours = 168;

    /// <summary>No new build starts once a tick has run this long (the next tick continues from the watermark), so the first fill never holds the tick.</summary>
    public static readonly TimeSpan TickBudget = TimeSpan.FromMinutes(2);

    /// <summary>The server-side statement_timeout of each build transaction.</summary>
    public const int BuildStatementTimeoutSeconds = 60;

    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    private static readonly string StatementTimeoutSql = $"SET LOCAL statement_timeout = '{BuildStatementTimeoutSeconds}s'";

    /// <summary>The older hours of a server wait for its stored text stamp (#12181) for this long after V371 was applied, then are built whatever the stamp did.</summary>
    public const int StampWaitHours = 6;

    /// <summary>
    /// The repair pass (#12181) never rebuilds an hour inside this many hours of a server's oldest raw row: the raw retention purge cuts the oldest
    /// hour part way, and an hour rebuilt from partly purged rows would lose calls.
    /// </summary>
    public const int RepairMarginHours = 24;

    /// <summary>The most hours of one server one repair batch (one transaction) rebuilds.</summary>
    public const int RepairBatchHours = 6;

    /// <summary>
    /// A server whose repair has not moved for this many hours (the last cursor write, or the stamp's end when no batch has committed) and made no progress in the tick
    /// is counted as a server with no repair progress (#12215). The tick is hourly, so this is a run of ticks in which the repair failed, found the server's lock held, lost its edge or was not reached by the tick's budget.
    /// </summary>
    public const int RepairStalledHours = 6;

    /// <summary>The longest the check for NULL-fingerprint rows at a repair start (<see cref="RepairNullRowsSql"/>) may run before the repair goes on as if it had found some.</summary>
    private const int RepairNullRowsTimeoutSeconds = 10;

    /// <summary>The format the repair's cursor and first hour are written in (#12215): <see cref="PgStatementText.MarkerFormat"/> of a time of unspecified kind, which has no zone suffix.</summary>
    private const string StateTimeFormat = "yyyy'-'MM'-'dd'T'HH':'mm':'ss'.'fffffff";

    /// <summary>
    /// The enabled servers: server_id, the oldest raw time, first_hour and built_through of the state row (NULL when none), whether the server is
    /// ready for the older hours (#12181), whether its stored text stamp finished, whether its repair pass ended, the stored cursor text (the oldest hour that
    /// pass has rebuilt so far, NULL when none) with the time it was written, the time the stamp finished and the stored first hour of the repair (#12215, text).
    /// The state values come back as text and are parsed by the caller, so one value that is not a time is NULL for its server and does not fail the list.
    /// It is ready when the stored text stamp finished (<see cref="PgStatementText.StoredTextStampedStateKey"/>, key
    /// existence only), or when V371 was applied at or before `$1`, the tick's time less <see cref="StampWaitHours"/> (naive UTC), so a store that cannot
    /// finish the stamp does not hold the fill for ever.
    /// </summary>
    public static readonly string ServersSql = FormattableString.Invariant($"""
SELECT sv.server_id, {OldestRawExpression("sv.server_id")},
       st.first_hour, st.built_through,
       {StateKeyExists(PgStatementText.StoredTextStampedStateKey)}
       OR COALESCE((SELECT v.applied_at FROM collect.darling_schema_version AS v WHERE v.version = {PgStatementFingerprint.Version}) <= $1::timestamp, FALSE),
       {StateKeyExists(PgStatementText.StoredTextStampedStateKey)},
       {StateKeyExists(PgStatementText.RollupRepairedStateKey)},
       cur.state_value, cur.updated_at, stamp.updated_at, fh.state_value
FROM collect.servers AS sv
LEFT JOIN collect.pg_statement_fingerprint_hourly_state AS st ON st.server_id = sv.server_id
{StateKeyRow("cur", PgStatementText.RollupRepairCursorStateKey)}
{StateKeyRow("stamp", PgStatementText.StoredTextStampedStateKey)}
{StateKeyRow("fh", PgStatementText.RollupRepairFirstHourStateKey)}
WHERE sv.is_enabled
ORDER BY sv.server_id;
""");

    /// <summary>The row of one state key of the server of the surrounding query (<c>sv</c>) under the text collector's name, as a left join (the key is unique per server).</summary>
    private static string StateKeyRow(string alias, string stateKey) => FormattableString.Invariant($"""
LEFT JOIN collect.collector_state AS {alias}
       ON {alias}.server_id = sv.server_id AND {alias}.collector_name = '{PgStatementText.CollectorName}' AND {alias}.state_key = '{stateKey}'
""");

    /// <summary>The oldest raw time of the server named by <paramref name="serverIdExpression"/>: the edge the server list and a repair batch's edge check both read.</summary>
    private static string OldestRawExpression(string serverIdExpression) => FormattableString.Invariant($"""
(SELECT min(t.collection_time) FROM collect.pg_statement_stats AS t WHERE t.server_id = {serverIdExpression})
""");

    /// <summary>The oldest raw time of one server (#12181): `$1` server_id. A repair batch reads it again inside its transaction, after its builds and before it commits.</summary>
    public static readonly string OldestRawSql = "SELECT " + OldestRawExpression("$1::integer") + ";";

    /// <summary>One builder per server at a time: `$1` server_id. False means another builder holds the lock.</summary>
    public const string LockSql = "SELECT pg_try_advisory_xact_lock(hashtextextended('pg_statement_fingerprint_hourly:' || $1::integer::text, 0));";

    public const string DeleteHourSql = "DELETE FROM collect.pg_statement_fingerprint_hourly WHERE server_id = $1::integer AND hour_start = $2::timestamp;";

    /// <summary>
    /// Moves the built block: `$1` server_id, `$2` the oldest hour of the block, `$3` built_through. The block only grows: first_hour moves back
    /// and built_through moves forward (#12050, the fill builds newest first), and a batch inside the block changes neither.
    /// </summary>
    public const string MarkBuiltSql = """
INSERT INTO collect.pg_statement_fingerprint_hourly_state AS s (server_id, first_hour, built_through)
VALUES ($1::integer, $2::timestamp, $3::timestamp)
ON CONFLICT (server_id) DO UPDATE SET first_hour = least(s.first_hour, EXCLUDED.first_hour), built_through = greatest(s.built_through, EXCLUDED.built_through);
""";

    /// <summary>Removes the rollup and state rows of servers that are not enabled in one statement (see <see cref="PgIoStatsHourlyBuilder.GcSql"/>).</summary>
    public const string GcSql = """
WITH gone AS (
    DELETE FROM collect.pg_statement_fingerprint_hourly_state WHERE server_id NOT IN (SELECT server_id FROM collect.servers WHERE is_enabled) RETURNING server_id
)
DELETE FROM collect.pg_statement_fingerprint_hourly WHERE server_id IN (SELECT server_id FROM gone);
""";

    /// <summary>The retention prune (`$1` the cutoff, naive UTC): rollup rows older than the raw table's retention.</summary>
    public const string PruneSql = "DELETE FROM collect.pg_statement_fingerprint_hourly WHERE hour_start < date_trunc('hour', $1::timestamp);";

    /// <summary>Whether the server of the surrounding query (<c>sv</c>) has the given key under the text collector's name.</summary>
    private static string StateKeyExists(string stateKey) => FormattableString.Invariant($"""
EXISTS (SELECT 1 FROM collect.collector_state AS m
               WHERE m.server_id = sv.server_id AND m.collector_name = '{PgStatementText.CollectorName}' AND m.state_key = '{stateKey}')
""");

    /// <summary>The guard of a repair write (#12215): true while the server's repaired key does not exist, so a batch that starts after another builder ended the repair writes no cursor and no first hour beside it. `$1` server id.</summary>
    private const string RepairNotEndedSql = $"""
WHERE NOT EXISTS (SELECT 1 FROM collect.collector_state AS r
                  WHERE r.server_id = $1::integer AND r.collector_name = '{PgStatementText.CollectorName}' AND r.state_key = '{PgStatementText.RollupRepairedStateKey}')
""";

    /// <summary>Writes the repair cursor in the batch's transaction (#12181): `$1` server id, `$2` the oldest hour the batch rebuilt (<see cref="PgStatementText.MarkerFormat"/>), `$3` the time of the write. Writes nothing once the repaired key exists (#12215).</summary>
    public static readonly string RepairCursorUpsertSql = FormattableString.Invariant($"""
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
SELECT $1::integer, '{PgStatementText.CollectorName}', '{PgStatementText.RollupRepairCursorStateKey}', $2, $3::timestamp
{RepairNotEndedSql}
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at;
""");

    /// <summary>
    /// Writes the first hour of the block as the tick read it where the repair started (#12215), in the transaction of the batch that writes the first cursor: `$1` server id, `$2` the hour
    /// (<see cref="PgStatementText.MarkerFormat"/>), `$3` the time of the write. A key that exists is left alone, and nothing is written once the repaired key exists.
    /// </summary>
    public static readonly string RepairFirstHourInsertSql = FormattableString.Invariant($"""
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
SELECT $1::integer, '{PgStatementText.CollectorName}', '{PgStatementText.RollupRepairFirstHourStateKey}', $2, $3::timestamp
{RepairNotEndedSql}
ON CONFLICT (server_id, collector_name, state_key) DO NOTHING;
""");

    /// <summary>
    /// Ends a server's repair in one statement (#12181): writes the repaired key and removes the cursor and the first hour. `$1` server id, `$2` the time text, `$3` the time of the write.
    /// The caller runs it in a transaction that holds the server's lock (#12215).
    /// </summary>
    public static readonly string RepairEndSql = FormattableString.Invariant($"""
WITH repaired AS (
    INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
    VALUES ($1::integer, '{PgStatementText.CollectorName}', '{PgStatementText.RollupRepairedStateKey}', $2, $3::timestamp)
    ON CONFLICT (server_id, collector_name, state_key)
    DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at
    RETURNING 1
)
DELETE FROM collect.collector_state
WHERE server_id = $1::integer AND collector_name = '{PgStatementText.CollectorName}'
  AND state_key IN ('{PgStatementText.RollupRepairCursorStateKey}', '{PgStatementText.RollupRepairFirstHourStateKey}');
""");

    /// <summary>
    /// Whether a server has a rollup row under the NULL fingerprint in the hours its repair would rebuild (#12215): `$1` server id, `$2` the oldest hour, `$3` the end (exclusive). An hour built
    /// before its text was stamped holds its calls under the NULL fingerprint, so none in the range means there is nothing for the repair to regroup. One EXISTS over the server's
    /// rows of the range, asked once where a repair starts.
    /// </summary>
    public const string RepairNullRowsSql = """
SELECT EXISTS (SELECT 1 FROM collect.pg_statement_fingerprint_hourly
               WHERE server_id = $1::integer AND hour_start >= $2::timestamp AND hour_start < $3::timestamp AND statement_fingerprint IS NULL);
""";

    /// <summary>
    /// What one tick did. Deferred counts hours the tick's time budget did not reach, Held the older hours of servers that wait for the stored text stamp
    /// (#12181), Repaired the hours the repair pass rebuilt in place, RepairLeft the hours it still has to rebuild and RepairStalled the servers whose repair
    /// made no progress in the tick and has not moved for <see cref="RepairStalledHours"/> hours (#12215).
    /// </summary>
    public readonly record struct TickResult(int Built, int Failed, int Skipped, int Deferred, int Held, int Repaired, int RepairLeft, int RepairStalled);

    /// <summary>
    /// The places a tick asks whether more work may start (#12215, a test seam beside the tick's time budget): before a build of pass 1, before an older hour of pass 2 or 3
    /// and before a repair's NULL-row check or batch. A test cuts a tick by pass or by batch at the point it names, whatever else the code asks.
    /// </summary>
    public enum TickStep
    {
        /// <summary>A build of pass 1: the newest hour of a server with no block, or a batch after a block's end.</summary>
        Newer,

        /// <summary>One older hour of pass 2 or 3.</summary>
        Older,

        /// <summary>The check for NULL-fingerprint rows where a repair starts (#12215), or one batch of the repair pass.</summary>
        Repair,
    }

    /// <summary>
    /// What a repair batch did: Rebuilt (the hours were rebuilt and the cursor moved), Emptied (an hour that had rows has no raw row left, so the batch was rolled back),
    /// EdgeMoved (the server's raw edge is now above the batch's oldest hour, or no raw row is left, so the batch was rolled back and the repair goes on next tick)
    /// or Locked (another builder holds the server).
    /// </summary>
    public enum RepairOutcome
    {
        Rebuilt,
        Emptied,
        EdgeMoved,
        Locked,
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static DateTime FloorHour(DateTime value) => new(value.Year, value.Month, value.Day, value.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The oldest hour the repair pass may rebuild (#12181): the later of the block's first hour and the first whole hour at or after the oldest raw row plus <see cref="RepairMarginHours"/>.</summary>
    private static DateTime RepairFloor(DateTime blockFirst, DateTime oldestRaw)
    {
        var margin = oldestRaw.AddHours(RepairMarginHours);
        var marginHour = FloorHour(margin) < margin ? FloorHour(margin).AddHours(1) : FloorHour(margin);
        return marginHour > blockFirst ? marginHour : blockFirst;
    }

    /// <summary>
    /// Whether the batch's oldest hour is still at or above the repair floor of the server's raw edge as it is now. The edge only moves up (rows arrive with the current time
    /// and the retention purge takes the oldest), so an edge that clears the batch here cleared it while the batch was built. No raw row left is no edge: false.
    /// </summary>
    private static async Task<bool> BatchClearsRawEdgeAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime blockFirst, DateTime batchFirst, CancellationToken cancellationToken)
    {
        await using var read = new NpgsqlCommand(OldestRawSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        return await read.ExecuteScalarAsync(cancellationToken) is DateTime oldestRaw && batchFirst >= RepairFloor(blockFirst, oldestRaw);
    }

    /// <summary>Whether the hour has any raw row the build reads (<see cref="PgStatementFingerprintHourly.HourHasRawRowsSql"/>).</summary>
    private static async Task<bool> HourHasRawRowsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime hourStart, CancellationToken cancellationToken)
    {
        await using var read = new NpgsqlCommand(PgStatementFingerprintHourly.HourHasRawRowsSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hourStart) });
        return (bool)(await read.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// Builds the given consecutive hours of one server, oldest first, in ONE transaction and widens the built block to include them
    /// (<paramref name="firstHour"/> is the oldest hour of the block and <paramref name="builtThrough"/> its end as the caller knows it, and neither
    /// moves inward). Returns the rows inserted, or null when the lock was not free.
    /// </summary>
    public static async Task<long?> BuildHoursAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<DateTime> hours, DateTime firstHour, DateTime builtThrough, CancellationToken cancellationToken)
    {
        var (outcome, inserted) = await BuildInTransactionAsync(connection, serverId, hours, firstHour, builtThrough, null, null, cancellationToken);
        return outcome == RepairOutcome.Locked ? null : inserted;
    }

    /// <summary>
    /// Rebuilds hours inside the server's built block in place (#12181), in ONE transaction under the server's lock: each hour is deleted and built again, so a reader
    /// sees an hour old or new and never missing, and the block does not move. The oldest hour rebuilt is stored as the repair cursor in the same transaction.
    /// An hour that had rows and would be left with none while it has no raw row either (its raw rows are gone) rolls the whole batch back and reports
    /// <see cref="RepairOutcome.Emptied"/>. The batch reads the server's raw edge again after its builds, and one that is above the batch's oldest hour (see <see cref="RepairMarginHours"/>)
    /// rolls it back too and reports <see cref="RepairOutcome.EdgeMoved"/>.
    /// </summary>
    public static Task<(RepairOutcome Outcome, long Inserted)> RepairHoursAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<DateTime> hours, DateTime firstHour, DateTime builtThrough, CancellationToken cancellationToken) =>
        RepairHoursAsync(connection, serverId, hours, firstHour, builtThrough, null, cancellationToken);

    /// <summary>
    /// <see cref="RepairHoursAsync(NpgsqlConnection, int, IReadOnlyList{DateTime}, DateTime, DateTime, CancellationToken)"/> that also stores <paramref name="repairFirstHour"/> (#12215) in the
    /// same transaction as the cursor, when it is not null: the first hour of the block as the tick read it where the repair started. Neither is written once the repaired key exists.
    /// </summary>
    public static async Task<(RepairOutcome Outcome, long Inserted)> RepairHoursAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<DateTime> hours, DateTime firstHour, DateTime builtThrough, DateTime? repairFirstHour, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(hours);
        if (hours.Count == 0)
        {
            return (RepairOutcome.Rebuilt, 0);
        }

        return await BuildInTransactionAsync(connection, serverId, hours, firstHour, builtThrough, hours[0], repairFirstHour, cancellationToken);
    }

    private static async Task<(RepairOutcome Outcome, long Inserted)> BuildInTransactionAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<DateTime> hours, DateTime firstHour, DateTime builtThrough, DateTime? repairCursor, DateTime? repairFirstHour, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(hours);
        if (hours.Count == 0)
        {
            return (RepairOutcome.Rebuilt, 0);
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var @lock = new NpgsqlCommand(LockSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            @lock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            if (!(bool)(await @lock.ExecuteScalarAsync(cancellationToken))!)
            {
                await transaction.RollbackAsync(cancellationToken);
                return (RepairOutcome.Locked, 0);
            }
        }

        long inserted = 0;
        foreach (var hourStart in hours)
        {
            int removed;
            await using (var delete = new NpgsqlCommand(DeleteHourSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hourStart) });
                removed = await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var build = new NpgsqlCommand(PgStatementFingerprintHourly.BuildHourSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hourStart) });
            var built = Convert.ToInt64(await build.ExecuteScalarAsync(cancellationToken));
            inserted += built;

            /* A repair never empties an hour whose raw rows are gone: rollup rows that were there and no raw row left to build them from, so nothing of this batch stays.
               An hour that still has raw rows and builds to nothing (every statement in it is the service's own) is rightly empty. */
            if (repairCursor is not null && removed > 0 && built == 0
                && !await HourHasRawRowsAsync(connection, transaction, serverId, hourStart, cancellationToken))
            {
                await transaction.RollbackAsync(cancellationToken);
                return (RepairOutcome.Emptied, 0);
            }
        }

        /* A repair batch reads the raw edge again after its builds (#12181): a retention purge that committed since the tick read its server list can have taken part of
           the batch's oldest hours, and an hour rebuilt from partly purged rows keeps fewer calls. The edge only moves up, so one that is above the batch now was above it then. */
        if (repairCursor is not null && !await BatchClearsRawEdgeAsync(connection, transaction, serverId, firstHour, hours[0], cancellationToken))
        {
            await transaction.RollbackAsync(cancellationToken);
            return (RepairOutcome.EdgeMoved, 0);
        }

        var lastEnd = hours[^1].AddHours(1);
        var through = lastEnd > builtThrough ? lastEnd : builtThrough;
        await using (var mark = new NpgsqlCommand(MarkBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(firstHour) });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(through) });
            await mark.ExecuteNonQueryAsync(cancellationToken);
        }

        if (repairCursor is { } cursor)
        {
            await using var save = new NpgsqlCommand(RepairCursorUpsertSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Unspecified(cursor).ToString(PgStatementText.MarkerFormat, CultureInfo.InvariantCulture) });
            save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(DateTime.UtcNow) });
            await save.ExecuteNonQueryAsync(cancellationToken);
        }

        if (repairCursor is not null && repairFirstHour is { } startHour)
        {
            await using var record = new NpgsqlCommand(RepairFirstHourInsertSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Unspecified(startHour).ToString(PgStatementText.MarkerFormat, CultureInfo.InvariantCulture) });
            record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(DateTime.UtcNow) });
            await record.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return (RepairOutcome.Rebuilt, inserted);
    }

    /// <summary>
    /// One server's place in a tick: the oldest hour the fill may reach, the built block [first_hour, built_through) as the tick has moved it, and whether
    /// passes 2 and 3 may build its older hours (#12172, #12181): the hours are grouped by the fingerprint on the server's text rows, so an older hour built
    /// before those rows are stamped is stored under the NULL fingerprint and only the last <see cref="RebuildHours"/> built hours are ever rebuilt (see <see cref="ServersSql"/>).
    /// </summary>
    private sealed class ServerFill(
        int serverId, DateTime floor, DateTime oldestRaw, DateTime? firstHour, DateTime? builtThrough, bool ready, bool stamped, bool repaired, DateTime? repairCursor,
        DateTime? repairCursorAt, DateTime? stampedAt, DateTime? repairFirstHour)
    {
        public int ServerId { get; } = serverId;
        public DateTime Floor { get; } = floor;
        public DateTime OldestRaw { get; } = oldestRaw;
        public DateTime? FirstHour { get; set; } = firstHour;
        public DateTime? BuiltThrough { get; set; } = builtThrough;
        public bool Ready { get; } = ready;

        /// <summary>The server had a built block when the tick started.</summary>
        public bool HadBlock { get; } = firstHour is not null;

        /// <summary>The stored text stamp finished (the done key exists).</summary>
        public bool Stamped { get; } = stamped;

        /// <summary>The repair pass ended (the repaired key exists).</summary>
        public bool Repaired { get; } = repaired;

        /// <summary>The oldest hour the repair pass has rebuilt so far, or null when it has not started.</summary>
        public DateTime? RepairCursor { get; } = repairCursor;

        /// <summary>The block's first hour as the server list read it when the tick started (#12215), before the tick's own builds moved it.</summary>
        public DateTime? ListedFirstHour { get; } = firstHour;

        /// <summary>The block's first hour recorded where the repair started (#12215), or null when none is stored.</summary>
        public DateTime? RepairFirstHour { get; } = repairFirstHour;

        /// <summary>When the repair last moved (#12215): its cursor's write, or the end of the stamp when no batch has committed. Null when neither is known.</summary>
        public DateTime? RepairMovedAt { get; } = repairCursorAt ?? stampedAt;
    }

    /// <summary>One server's repair in this tick: the repair floor, the oldest hour rebuilt so far, and whether the tick still works on it or has ended it.</summary>
    private sealed class RepairRun(ServerFill server, DateTime floor, DateTime cursor)
    {
        public ServerFill Server { get; } = server;
        public DateTime Floor { get; } = floor;
        public DateTime Cursor { get; set; } = cursor;

        /// <summary>Another batch may start this tick.</summary>
        public bool Open { get; set; } = true;

        /// <summary>The repair ended for good: the repaired key is written.</summary>
        public bool Ended { get; set; }

        /// <summary>The first hour to store with the first cursor (#12215): set where the repair starts, cleared once a batch committed it.</summary>
        public DateTime? RecordFirstHour { get; set; }

        /// <summary>A batch committed in this tick.</summary>
        public bool Progressed { get; set; }
    }

    /// <summary>The counts one tick reports, shared by its phases.</summary>
    private sealed class TickCounts
    {
        public int Built;
        public int Failed;
        public int Skipped;
        public int Deferred;
        public int Held;
        public int Repaired;
        public int RepairLeft;
        public int RepairStalled;
    }

    /// <summary>
    /// Builds one batch of consecutive hours that touches the server's built block (it starts at or before the block's end and ends at or after the
    /// block's start), and moves the in-memory block when the transaction committed. False means stop this server for the tick: the lock was not
    /// free, or the build failed (logged, and the next tick retries from the same block, since the rows and the block commit together).
    /// </summary>
    private static async Task<bool> BuildBatchAsync(
        NpgsqlConnection connection, ServerFill server, List<DateTime> batch, TickCounts counts, ILogger logger, CancellationToken cancellationToken)
    {
        var batchFirst = batch[0];
        var batchEnd = batch[^1].AddHours(1);
        var firstHour = server.FirstHour is { } known && known < batchFirst ? known : batchFirst;
        var through = server.BuiltThrough is { } edge && edge > batchEnd ? edge : batchEnd;
        try
        {
            if (await BuildHoursAsync(connection, server.ServerId, batch, firstHour, through, cancellationToken) is null)
            {
                counts.Skipped++;
                return false;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            counts.Failed++;
            logger.LogWarning(ex, "PostgreSQL statement fingerprint hourly rollup: building server {ServerId} hour {Hour:yyyy-MM-dd HH:mm} failed and is retried next tick: {Message}",
                server.ServerId, batchFirst, ex.Message);
            return false;
        }

        counts.Built += batch.Count;
        server.FirstHour = firstHour;
        server.BuiltThrough = through;
        return true;
    }

    /// <summary>
    /// The repair pass (#12181): rebuilds in place the hours of each server whose stored text stamp finished and whose repair has not ended, newest first, from
    /// <see cref="RebuildHours"/> before the end of its block (pass 1 rebuilds those on every tick) down to its repair floor, the later of the block's first hour
    /// and the first whole hour at or after the oldest raw row plus <see cref="RepairMarginHours"/>. The block's first hour is the one the tick read where the repair
    /// started, stored with the first cursor (#12215), so the hours the older fill builds after that carry the fingerprint already and are not rebuilt. A repair under
    /// way with no stored hour (a cursor written before it existed) floors at the block's first hour as each tick reads it. Hours below the floor are not
    /// touched. A batch is <see cref="RepairBatchHours"/> hours in one transaction that also stores the cursor, the due servers take one batch each in turn so
    /// none of them starves the others, and no batch starts once the tick's budget is spent.
    ///
    /// <para>A server with no block when the tick started (its block was created by pass 1 in this tick, or by no pass yet) has no hour built under the NULL fingerprint, so it ends at
    /// once. A server that pass 1 deferred or skipped has no block yet and gets the repaired key on a later tick. So does a server whose cursor is at or below its floor
    /// (the raw edge moved past it). A server whose rollup has no NULL-fingerprint row in the hours the repair would rebuild ends at once too (#12215, one
    /// <see cref="RepairNullRowsSql"/> where the repair starts, run only while the tick's budget lets a repair start). A stamped server with no raw row in a closed hour is not in the tick's list: every hour of its block has lost
    /// its raw rows, so the repair has nothing to rebuild, and its repair ends.</para>
    /// </summary>
    private static async Task RepairAsync(
        NpgsqlConnection connection, List<ServerFill> servers, List<int> serversWithoutRaw, DateTime nowUtc, TickCounts counts, Func<TickStep, bool> mayStart, ILogger logger, CancellationToken cancellationToken)
    {
        foreach (var serverId in serversWithoutRaw)
        {
            await EndRepairAsync(connection, serverId, counts, logger, cancellationToken);
        }

        var runs = new List<RepairRun>();
        foreach (var server in servers)
        {
            if (!server.Stamped || server.Repaired || server.FirstHour is not { } blockFirst || server.BuiltThrough is not { } blockThrough)
            {
                continue;
            }

            var top = blockThrough.AddHours(-RebuildHours);
            var cursor = server.RepairCursor is { } saved && saved < top ? saved : top;
            var started = server.RepairCursor is null && server.RepairFirstHour is null;
            var listedFirst = server.ListedFirstHour ?? blockFirst;

            /* #12215: a stored hour below the block's first hour (a server enabled again after its rows went) counts as the block's first hour, so no batch starts below the block. */
            var floorHour = server.RepairFirstHour is { } stored ? (stored < listedFirst ? listedFirst : stored) : (started ? listedFirst : blockFirst);
            var floor = RepairFloor(floorHour, server.OldestRaw);
            var run = new RepairRun(server, floor, cursor) { RecordFirstHour = started ? floorHour : null };
            var endsHere = !server.HadBlock || cursor <= floor;
            if (!endsHere && started)
            {
                /* The NULL-row check is the start of a repair, so it asks the tick's budget: a spent budget leaves the server for the next tick (#12215). */
                if (!mayStart(TickStep.Repair))
                {
                    run.Open = false;
                    runs.Add(run);
                    continue;
                }

                endsHere = !await HasNullRowsAsync(connection, server.ServerId, floor, cursor, logger, cancellationToken);
            }

            if (endsHere)
            {
                run.Open = false;
                run.Ended = await EndRepairAsync(connection, server.ServerId, counts, logger, cancellationToken);
                if (run.Ended)
                {
                    continue;
                }
            }

            runs.Add(run);
        }

        var spent = false;
        while (!spent && runs.Exists(r => r.Open))
        {
            foreach (var run in runs.FindAll(r => r.Open))
            {
                if (!mayStart(TickStep.Repair))
                {
                    spent = true;
                    break;
                }

                await RepairBatchAsync(connection, run, counts, logger, cancellationToken);
            }
        }

        foreach (var run in runs)
        {
            if (run.Ended)
            {
                continue;
            }

            counts.RepairLeft += Math.Max(0, (int)(run.Cursor - run.Floor).TotalHours);

            /* A repair that made no progress in this tick and has not moved for RepairStalledHours: it failed, found the server's lock held, lost its edge or was not reached by the tick's budget. */
            if (!run.Progressed && run.Server.RepairMovedAt is { } movedAt && nowUtc - movedAt >= TimeSpan.FromHours(RepairStalledHours))
            {
                counts.RepairStalled++;
            }
        }
    }

    /// <summary>
    /// Whether the server has a rollup row under the NULL fingerprint in [<paramref name="from"/>, <paramref name="to"/>) (<see cref="RepairNullRowsSql"/>). A check that fails or runs
    /// longer than <see cref="RepairNullRowsTimeoutSeconds"/> says yes (logged), so the repair goes on as if the check were not there. The caller asks it only while the tick's budget lets a repair start.
    /// </summary>
    private static async Task<bool> HasNullRowsAsync(
        NpgsqlConnection connection, int serverId, DateTime from, DateTime to, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var read = new NpgsqlCommand(RepairNullRowsSql, connection) { CommandTimeout = RepairNullRowsTimeoutSeconds };
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(from) });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(to) });
            return (bool)(await read.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "PostgreSQL statement fingerprint hourly rollup: looking for hours to repair on server {ServerId} failed, so its repair starts without the check: {Message}", serverId, ex.Message);
            return true;
        }
    }

    /// <summary>One batch of a server's repair: the <see cref="RepairBatchHours"/> hours below its cursor, oldest first. Closes the run when the repair ended, or when the server cannot go on this tick.</summary>
    private static async Task RepairBatchAsync(NpgsqlConnection connection, RepairRun run, TickCounts counts, ILogger logger, CancellationToken cancellationToken)
    {
        var server = run.Server;
        var first = run.Cursor.AddHours(-RepairBatchHours);
        if (first < run.Floor)
        {
            first = run.Floor;
        }

        var batch = new List<DateTime>();
        for (var hour = first; hour < run.Cursor; hour = hour.AddHours(1))
        {
            batch.Add(hour);
        }

        try
        {
            var (outcome, _) = await RepairHoursAsync(connection, server.ServerId, batch, server.FirstHour!.Value, server.BuiltThrough!.Value, run.RecordFirstHour, cancellationToken);
            if (outcome == RepairOutcome.Locked)
            {
                counts.Skipped++;
                run.Open = false;
                return;
            }

            if (outcome == RepairOutcome.EdgeMoved)
            {
                /* Not an end: the cursor stays and the next tick reads the new edge, then goes on above it or ends the repair at its floor. */
                logger.LogInformation("PostgreSQL statement fingerprint hourly rollup: the raw edge of server {ServerId} moved above the repair batch from {Hour:yyyy-MM-dd HH:mm}, so the batch was rolled back and the repair goes on next tick", server.ServerId, first);
                run.Open = false;
                return;
            }

            if (outcome == RepairOutcome.Emptied)
            {
                logger.LogInformation("PostgreSQL statement fingerprint hourly rollup: the raw rows of server {ServerId} below {Hour:yyyy-MM-dd HH:mm} are gone, so its repair ends", server.ServerId, run.Cursor);
                run.Open = false;
                run.Ended = await EndRepairAsync(connection, server.ServerId, counts, logger, cancellationToken);
                return;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            counts.Failed++;
            logger.LogWarning(ex, "PostgreSQL statement fingerprint hourly rollup: repairing server {ServerId} hour {Hour:yyyy-MM-dd HH:mm} failed and is retried next tick: {Message}",
                server.ServerId, first, ex.Message);
            run.Open = false;
            return;
        }

        counts.Repaired += batch.Count;
        run.Cursor = first;
        run.RecordFirstHour = null;
        run.Progressed = true;
        if (first <= run.Floor)
        {
            run.Open = false;
            run.Ended = await EndRepairAsync(connection, server.ServerId, counts, logger, cancellationToken);
        }
    }

    /// <summary>
    /// Ends a server's repair in a transaction that holds the server's lock (#12215): writes the repaired key and removes the cursor and the first hour in one statement. A batch of
    /// another builder either commits before this does, and its cursor is removed here, or starts after it and writes none (<see cref="RepairNotEndedSql"/>), so no cursor stays beside the
    /// repaired key. Returns false when the lock is held (counted as skipped) or the statement failed (logged): the next tick ends the repair.
    /// </summary>
    private static async Task<bool> EndRepairAsync(NpgsqlConnection connection, int serverId, TickCounts counts, ILogger logger, CancellationToken cancellationToken)
    {
        var now = Unspecified(DateTime.UtcNow);
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await using (var @lock = new NpgsqlCommand(LockSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                @lock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                if (!(bool)(await @lock.ExecuteScalarAsync(cancellationToken))!)
                {
                    await transaction.RollbackAsync(cancellationToken);
                    counts.Skipped++;
                    return false;
                }
            }

            await using (var end = new NpgsqlCommand(RepairEndSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                end.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                end.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = now.ToString(PgStatementText.MarkerFormat, CultureInfo.InvariantCulture) });
                end.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                await end.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            counts.Failed++;
            logger.LogWarning(ex, "PostgreSQL statement fingerprint hourly rollup: ending the repair of server {ServerId} failed and is retried next tick: {Message}", serverId, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// One tick: drop disabled servers' rows, then three passes over the enabled servers (#12050). (1) The newest closed hour of a server with no built
    /// block, or the hours after its block's end (less <see cref="RebuildHours"/>) in order. (2) Older hours, newest first, back to <see cref="RecentHours"/>
    /// before the newest closed hour. (3) Older hours back to the fill floor. Passes 2 and 3 skip a server until its stored text is stamped (#12181, see <see cref="ServersSql"/>), and pass 3 alone counts its unbuilt hours as held.
    /// Every batch is one hour (the rebuild span aside) in one transaction with its block move, so a tick that ends anywhere, or a service that stops, leaves a block with no unbuilt hour in it, and the next tick resumes at its
    /// edges. The tick's time budget ends every pass; a server that is not reached in one pass is reached in the next tick, and the earlier passes
    /// run first, so a slow server cannot keep another server's recent hours from being built.
    /// </summary>
    public static Task<TickResult> RunTickAsync(NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, logger, () => clock.Elapsed, cancellationToken);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/> with the elapsed time supplied (a test seam).</summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(elapsed);
        return RunTickCoreAsync(dataSource, nowUtc, logger, _ => elapsed() < TickBudget, cancellationToken);
    }

    /// <summary>
    /// <see cref="RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/> with a say at each <see cref="TickStep"/> (#12215, a test seam): <paramref name="mayStart"/> returns false to
    /// refuse the next piece of work at that point, and the pass ends there as it does when the time budget is spent. The real time budget applies as well.
    /// </summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, Func<TickStep, bool> mayStart, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(mayStart);
        var clock = Stopwatch.StartNew();
        return RunTickCoreAsync(dataSource, nowUtc, logger, step => clock.Elapsed < TickBudget && mayStart(step), cancellationToken);
    }

    private static async Task<TickResult> RunTickCoreAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, Func<TickStep, bool> mayStart, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);

        var counts = new TickCounts();
        var ceiling = FloorHour(nowUtc.AddMinutes(-CloseMarginMinutes));
        var fillFloor = FloorHour(nowUtc.AddDays(-FillDays));

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.PgFingerprintHourly, cancellationToken);
        await using (var gc = new NpgsqlCommand(GcSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            await gc.ExecuteNonQueryAsync(cancellationToken);
        }

        var servers = new List<ServerFill>();
        var serversWithoutRaw = new List<int>();
        await using (var list = new NpgsqlCommand(ServersSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
            Parameters = { new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc.AddHours(-StampWaitHours)) } },
        })
        await using (var reader = await list.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                /* #12215: a stamped server whose repair has not ended and that has no raw row in a closed hour has nothing left to repair: it is out of the passes, and its repair ends. */
                var repairDue = reader.GetBoolean(5) && !reader.GetBoolean(6);
                if (reader.IsDBNull(1))
                {
                    if (repairDue)
                    {
                        serversWithoutRaw.Add(reader.GetInt32(0));
                    }

                    continue;
                }

                /* The oldest hour with a raw row, no earlier than FillDays back. Unlike the I/O rollup there is no seed, so that hour is built whole. */
                var oldestRaw = reader.GetDateTime(1);
                var oldest = FloorHour(oldestRaw);
                var floor = oldest > fillFloor ? oldest : fillFloor;
                if (floor >= ceiling)
                {
                    if (repairDue)
                    {
                        serversWithoutRaw.Add(reader.GetInt32(0));
                    }

                    continue;
                }

                DateTime? blockFirst = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
                DateTime? blockThrough = reader.IsDBNull(3) ? null : reader.GetDateTime(3);

                /* The state values of the repair are text: one that is not a time reads as NULL for its server (#12215). */
                servers.Add(new ServerFill(
                    reader.GetInt32(0), floor, oldestRaw, blockFirst, blockThrough, reader.GetBoolean(4), reader.GetBoolean(5), reader.GetBoolean(6),
                    ParseStateTime(reader.IsDBNull(7) ? null : reader.GetString(7)), reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                    reader.IsDBNull(9) ? null : reader.GetDateTime(9), ParseStateTime(reader.IsDBNull(10) ? null : reader.GetString(10))));
            }
        }

        /* Pass 1: the newest closed hour of a server with no block, then the hours after a block's end. Oldest first here: each batch starts at the block's end. */
        foreach (var server in servers)
        {
            if (server.BuiltThrough is not { } builtThrough || server.FirstHour is not { } firstHour)
            {
                if (!mayStart(TickStep.Newer))
                {
                    counts.Deferred++;
                    continue;
                }

                await BuildBatchAsync(connection, server, [ceiling.AddHours(-1)], counts, logger, cancellationToken);
                continue;
            }

            var from = builtThrough.AddHours(-RebuildHours);
            if (from < firstHour)
            {
                from = firstHour;
            }

            var rebuildEnd = builtThrough < ceiling ? builtThrough : ceiling;
            for (var hour = from; hour < ceiling;)
            {
                var batchEnd = hour < rebuildEnd ? rebuildEnd : hour.AddHours(1);
                var batch = new List<DateTime>();
                for (var h = hour; h < batchEnd; h = h.AddHours(1))
                {
                    batch.Add(h);
                }

                if (!mayStart(TickStep.Newer))
                {
                    counts.Deferred += batch.Count;
                    hour = batchEnd;
                    continue;
                }

                if (!await BuildBatchAsync(connection, server, batch, counts, logger, cancellationToken))
                {
                    break;
                }

                hour = batchEnd;
            }
        }

        /* Passes 2 and 3: older hours, newest first, so a read of the recent window is covered long before the whole fill is. The repair pass sits between them (#12181). */
        var recentFloor = ceiling.AddHours(-RecentHours);
        foreach (var lastPass in new[] { false, true })
        {
            if (lastPass)
            {
                await RepairAsync(connection, servers, serversWithoutRaw, nowUtc, counts, mayStart, logger, cancellationToken);
            }

            foreach (var server in servers)
            {
                if (server.FirstHour is not { } blockFirstHour)
                {
                    continue;
                }

                /* #12181: a server whose stored text is not stamped (no done key, V371 applied less than StampWaitHours ago) is not filled backwards.
                   Its unbuilt hours are counted as held, once, in pass 3, apart from the hours the budget did not reach. */
                if (!server.Ready)
                {
                    if (lastPass && blockFirstHour > server.Floor)
                    {
                        counts.Held += (int)(blockFirstHour - server.Floor).TotalHours;
                    }

                    continue;
                }

                var target = lastPass || server.Floor > recentFloor ? server.Floor : recentFloor;
                while (server.FirstHour is { } edge && edge > target)
                {
                    if (!mayStart(TickStep.Older))
                    {
                        if (lastPass)
                        {
                            counts.Deferred += (int)(edge - target).TotalHours;
                        }

                        break;
                    }

                    if (!await BuildBatchAsync(connection, server, [edge.AddHours(-1)], counts, logger, cancellationToken))
                    {
                        break;
                    }
                }
            }
        }

        logger.LogInformation(
            "PostgreSQL statement fingerprint hourly rollup: built {Built} hour(s), failed {Failed}, skipped {Skipped}, deferred {Deferred}, held {Held}, repaired {Repaired}, repair left {RepairLeft}, repair stalled {RepairStalled}",
            counts.Built, counts.Failed, counts.Skipped, counts.Deferred, counts.Held, counts.Repaired, counts.RepairLeft, counts.RepairStalled);
        return new TickResult(counts.Built, counts.Failed, counts.Skipped, counts.Deferred, counts.Held, counts.Repaired, counts.RepairLeft, counts.RepairStalled);
    }

    /// <summary>A stored state time, or null when it is missing or is not in <see cref="StateTimeFormat"/> exactly (#12215): a bare time, a short date or a value with a zone is unreadable.</summary>
    private static DateTime? ParseStateTime(string? text) =>
        text is not null && DateTime.TryParseExact(text, StateTimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.None, out var value) ? Unspecified(value) : null;
}
