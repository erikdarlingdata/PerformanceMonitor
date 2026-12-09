/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One recorded applied change (#10536), a row of <see cref="PerfCastAppliedChangeStore.Table"/>. <paramref name="ResultJson"/> is the
/// hourly pass's last answer (state, reason, counts and, once measured, the effect), null until the pass first reaches the row.</summary>
public sealed record PerfCastAppliedChange(
    long AppliedChangeId,
    int ServerId,
    string ChangeClass,
    string ConsumerKind,
    string? ConsumerKey,
    DateTime AppliedAt,
    DateTime RecordedAt,
    string RecordedBy,
    string? Note,
    string State,
    double? CeilingCores,
    IReadOnlyList<int>? ControlServerIds,
    DateTime? ControlsChosenAt,
    DateTime? MeasuredAt,
    string? ResultJson);

/// <summary>One change class's record over the whole store (#10536): how many changes of the class were recorded, how many were measured,
/// how many were measured with an effect number and a ceiling above 0 (<paramref name="MeasuredWithCeiling"/>), and the median over
/// exactly those of the delivered fraction, cores saved over the ceiling, rounded to 3 digits (null with none, or when the median is not
/// finite).</summary>
public sealed record PerfCastAppliedClassRecord(string ChangeClass, int Applied, int Measured, int MeasuredWithCeiling, double? MedianDeliveredFraction)
{
    /// <summary>Whether the class delivers far below its ceilings on this store: a judged class (every class but other) that meets
    /// <see cref="AppliedChangeRules.IsFarBelow"/>.</summary>
    public bool FarBelow => AppliedChangeRules.IsJudged(ChangeClass) && AppliedChangeRules.IsFarBelow(MeasuredWithCeiling, MedianDeliveredFraction);
}

/// <summary>One plan force a change watch captured on a server (#10536), read as a candidate applied-change record: the change, its
/// watch and the query hash its Query Store text row carries. No <c>plan_force</c> query record of that hash on the server lies within
/// <see cref="PerfCastAppliedChangeStore.SuggestionMatchHours"/> hours of the capture.</summary>
public sealed record PerfCastPlanForceCandidate(ChangeWatchChange Change, Guid WatchId, string QueryHash);

/// <summary>One suggestions read (#11185): the newest offerable plan forces, at most the read's limit, and two counts over the whole
/// window rather than the page. <paramref name="OfferableTotal"/> counts the window's forces that have a query hash and no matching
/// record, of which <paramref name="Candidates"/> is the newest page. <paramref name="WithoutHash"/> counts the window's forces whose
/// Query Store text row has no hash yet, or that have no row, and no record can match them.</summary>
public sealed record PerfCastPlanForceSuggestions(IReadOnlyList<PerfCastPlanForceCandidate> Candidates, int OfferableTotal, int WithoutHash);

/// <summary>A declared change window that names servers, <c>[StartsAt, EndsAt)</c>, as the applied-change pass reads it.</summary>
public sealed record PerfCastNamedChangeWindow(IReadOnlyList<int> ServerIds, DateTime StartsAt, DateTime EndsAt);

/// <summary>
/// V346 (#10536): <c>config.perfcast_applied_changes</c>, one row per change a user says was applied ("I applied this at T"), written by the
/// MCP tool <c>record_perfcast_applied_change</c> and measured by the service's hourly applied-change pass against a control set it chooses
/// once. The one copy of the SQL over the table.
///
/// <para><b>Rolling back.</b> A new table an older build never reads, so rolling back past this rung loses only the records, and nothing an
/// older build reads changes. A row goes with its server (<c>ON DELETE CASCADE</c>).</para>
/// </summary>
public static class PerfCastAppliedChangeStore
{
    /// <summary>The rung that adds the table.</summary>
    public const int Version = 346;

    /// <summary>The table, and the viewer probe's sentinel.</summary>
    public const string Table = "config.perfcast_applied_changes";

    /// <summary>The longest note, in characters.</summary>
    public const int MaxNoteLength = 500;

    /// <summary>The longest consumer key, in characters: a procedure key is database.schema.name, three 128-character names and two dots.</summary>
    public const int MaxConsumerKeyLength = 400;

    /// <summary>
    /// The table and its indexes. The unique constraint treats a NULL consumer key as a value (<c>NULLS NOT DISTINCT</c>), so a retried
    /// record of the same change after a client timeout writes no second row and starts no second measurement.
    /// </summary>
    public const string MigrationSql = @"
CREATE TABLE IF NOT EXISTS config.perfcast_applied_changes
(
    applied_change_id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer NOT NULL,
    change_class text NOT NULL,
    consumer_kind text NOT NULL,
    consumer_key text,
    applied_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL,
    recorded_by text NOT NULL,
    note text,
    state text NOT NULL DEFAULT 'recorded',
    ceiling_cores double precision,
    control_server_ids integer[],
    controls_chosen_at timestamptz,
    measured_at timestamptz,
    result jsonb,
    CONSTRAINT pk_perfcast_applied_changes PRIMARY KEY (applied_change_id),
    CONSTRAINT fk_perfcast_applied_changes_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_perfcast_applied_changes_class CHECK (change_class IN ('index', 'plan_force', 'query_change', 'config', 'other')),
    CONSTRAINT ck_perfcast_applied_changes_kind CHECK (consumer_kind IN ('query', 'procedure', 'none')),
    CONSTRAINT ck_perfcast_applied_changes_key CHECK ((consumer_kind = 'none') = (consumer_key IS NULL)),
    CONSTRAINT ck_perfcast_applied_changes_state CHECK (state IN ('recorded', 'measuring', 'measured', 'unmeasured')),
    CONSTRAINT ck_perfcast_applied_changes_recorded_by CHECK (btrim(recorded_by) <> ''),
    CONSTRAINT ck_perfcast_applied_changes_controls CHECK ((state <> 'recorded' OR control_server_ids IS NULL) AND (state NOT IN ('measuring', 'measured') OR control_server_ids IS NOT NULL)),
    CONSTRAINT uq_perfcast_applied_changes_record UNIQUE NULLS NOT DISTINCT (server_id, change_class, consumer_kind, consumer_key, applied_at)
);

CREATE INDEX IF NOT EXISTS ix_perfcast_applied_changes_server
    ON config.perfcast_applied_changes (server_id, applied_at DESC);

CREATE INDEX IF NOT EXISTS ix_perfcast_applied_changes_open
    ON config.perfcast_applied_changes (state, applied_at) WHERE state IN ('recorded', 'measuring');";

    private const string Columns =
        "applied_change_id, server_id, change_class, consumer_kind, consumer_key, applied_at, recorded_at, recorded_by, note, state, " +
        "ceiling_cores, control_server_ids, controls_chosen_at, measured_at, result::text";

    private const string InsertSql = @"
INSERT INTO config.perfcast_applied_changes (server_id, change_class, consumer_kind, consumer_key, applied_at, recorded_at, recorded_by, note)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT ON CONSTRAINT uq_perfcast_applied_changes_record DO NOTHING
RETURNING " + Columns;

    private const string ExistingSql = @"
SELECT " + Columns + @"
FROM config.perfcast_applied_changes
WHERE server_id = $1
  AND change_class = $2
  AND consumer_kind = $3
  AND consumer_key IS NOT DISTINCT FROM $4
  AND applied_at = $5";

    private const string OpenSql = @"
SELECT " + Columns + @"
FROM config.perfcast_applied_changes
WHERE state IN ('recorded', 'measuring')
ORDER BY (applied_change_id > $2) DESC, applied_change_id
LIMIT $1";

    /* The windows of row c, [before start, after end) of AppliedChangeEffectEngine.Window: the applied hour less a week, to the hour after
       the applied time (the applied hour itself when it is a whole hour) plus a week. $1 is the window in hours. Both reopens test a
       time against the windows with this one copy. */
    private static string InsideWindowsOfC(string appliedAt) => @"
        " + appliedAt + @" AT TIME ZONE 'UTC' >= date_trunc('hour', c.applied_at AT TIME ZONE 'UTC') - make_interval(hours => $1)
        AND " + appliedAt + @" AT TIME ZONE 'UTC' < date_trunc('hour', c.applied_at AT TIME ZONE 'UTC')
            + CASE WHEN c.applied_at = date_trunc('hour', c.applied_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' THEN interval '0 hours' ELSE interval '1 hour' END
            + make_interval(hours => $1)";

    /* A record made after a change was measured that falls inside its windows, on its server or on one of its controls, reopens it, so
       the pass measures it again and the engine makes it unmeasured (its own server) or drops that control. A record made before the
       measurement was read by it. */
    private static readonly string ReopenSql = @"
UPDATE config.perfcast_applied_changes AS c
SET state = 'measuring',
    measured_at = NULL
WHERE c.state = 'measured'
  AND EXISTS
  (
      SELECT 1
      FROM config.perfcast_applied_changes AS r
      WHERE r.applied_change_id <> c.applied_change_id
        AND r.recorded_at > c.measured_at
        AND (r.server_id = c.server_id OR r.server_id = ANY (c.control_server_ids))
        AND " + InsideWindowsOfC("r.applied_at") + @"
  )";

    /* The remove (#10536). The DELETE names the server as well as the id, so an id from another server removes nothing. */
    private const string RemoveSql = @"
DELETE FROM config.perfcast_applied_changes
WHERE applied_change_id = $1
  AND server_id = $2
RETURNING " + Columns;

    /* The reopen after a remove, the inverse of ReopenSql: every row the removed record ($2 its server, $3 its applied time) may have
       changed returns to measuring, so the pass measures it again against its own control set with the record gone. A row qualifies when
       it holds a control set (the measuring CHECK needs one), it was measured, or it was unmeasured at measurement for an overlapping
       change or too few controls, and the removed record was on its server or one of its controls inside its windows. The stored answer
       tells a measurement from a start, so a row started and measured in one pass (one time in both columns) is told apart too: a start
       unmeasured for an overlapping change writes no set, and a start unmeasured for too few controls chose fewer than it needs, while a
       measurement's controls_chosen is the set it started with, at least the controls needed. A row unmeasured at start is never reopened.
       Only a row whose before window starts inside the hourly CPU rollup's retention (CpuHourlyRollup.RetentionInterval) and inside the
       fleet retention collect.server_properties is purged at (DarlingRetentionHorizons.FleetRetentionDaysSql, the purge's own rule) is
       reopened: the pass measures from that rollup and takes each hour's CPU count from server_properties, so an older row keeps its answer
       rather than lose it to hours or counts that are gone (#11179). */
    private static readonly string RemoveReopenSql = @"
UPDATE config.perfcast_applied_changes AS c
SET state = 'measuring',
    measured_at = NULL
WHERE c.control_server_ids IS NOT NULL
  AND (c.state = 'measured'
       OR (c.state = 'unmeasured'
           AND (c.result ->> 'not_measured_reason' = '" + PerformanceMonitor.Analysis.PerfCast.AppliedChangeRules.ReasonOverlappingChange + @"'
                OR (c.result ->> 'not_measured_reason' = '" + PerformanceMonitor.Analysis.PerfCast.AppliedChangeRules.ReasonTooFewControls + @"'
                    AND (c.result ->> 'controls_chosen')::integer >= (c.result ->> 'controls_needed')::integer))))
  AND (c.server_id = $2 OR $2 = ANY (c.control_server_ids))
  AND " + InsideWindowsOfC("$3::timestamptz") + @"
  AND date_trunc('hour', c.applied_at AT TIME ZONE 'UTC') - make_interval(hours => $1) >= now() AT TIME ZONE 'UTC' - interval '" + CpuHourlyRollup.RetentionInterval + @"'
  AND date_trunc('hour', c.applied_at AT TIME ZONE 'UTC') - make_interval(hours => $1) >= now() AT TIME ZONE 'UTC' - make_interval(days => " + DarlingRetentionHorizons.FleetRetentionDaysSql("server_properties") + @")
RETURNING c.applied_change_id";

    private const string ServerPageSql = @"
SELECT " + Columns + @", count(*) OVER ()::integer
FROM config.perfcast_applied_changes
WHERE server_id = $1
ORDER BY applied_at DESC, applied_change_id DESC
OFFSET $2
LIMIT $3";

    private const string ServerCountSql = "SELECT count(*)::integer FROM config.perfcast_applied_changes WHERE server_id = $1";

    /* The class record: the delivered fraction of a measured row is -effect_cores / ceiling_cores, effect_cores from the pass's result.
       The one filter is the CASE: a measured row with an effect number (the pass writes a non-finite effect as null) and a ceiling above
       0 has a fraction, every other row has none. measured_with_ceiling counts the rows with a fraction and the median reads the same
       rows, so the count is the number of values the median is over. */
    private const string ClassRecordsSql = @"
SELECT change_class,
       count(*)::integer,
       (count(*) FILTER (WHERE state = 'measured'))::integer,
       count(fraction)::integer,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY fraction)
FROM
(
    SELECT change_class,
           state,
           CASE WHEN state = 'measured' AND ceiling_cores > 0 AND jsonb_typeof(result -> 'effect_cores') = 'number'
                THEN -(result ->> 'effect_cores')::double precision / ceiling_cores
           END AS fraction
    FROM config.perfcast_applied_changes
) AS r
GROUP BY change_class
ORDER BY change_class";

    /* The server's plan forces captured in ($2, $3]. The query hash comes through collect.query_store_text on (server_id, database_name,
       query_id), the join the ceilings links read uses; a NULL hash is a text row not filled yet, or no row. Every filter runs in forces,
       before any LIMIT (#11185):
       - The forcing type rides in the description, read with ChangeWatchPlanForcing.Parse's rule: the run of ASCII letters after the
         last ' [forcing type ' (the greedy .* takes the last marker, and [A-Za-z] keeps it ASCII whatever the store's locale), upper-cased.
         A force whose token is AUTO or NONE is left out, so automatic forces never crowd out a manual one (#11179), and the count and the
         page come from this one test (#11188). No marker gives NULL, which COALESCE keeps as unknown, so it is offered.
       - A force is recorded when a plan_force query record of its hash on the server has applied_at within $4 hours of the capture on
         either side (a user may record their own time, earlier than the capture), and a recorded force is left out. A NULL hash matches
         no record, so a force without one stays, to be counted.
       counts takes both totals over forces, the whole window: offerable, the forces with a hash, and without_hash. The page is the
       newest $5 offerable forces. The LEFT JOIN LATERAL from the one counts row answers the totals with a NULL page row when no force is
       offerable. */
    private const string PlanForceSuggestionsSql = @"
WITH forces AS
(
    SELECT c.change_key,
           c.watch_id,
           c.change_time,
           c.description,
           c.database_name,
           c.query_id,
           c.plan_id,
           t.query_hash
    FROM config.change_watch_changes AS c
    LEFT JOIN collect.query_store_text AS t
      ON  t.server_id = c.server_id
      AND t.database_name = c.database_name
      AND t.query_id = c.query_id
    WHERE c.server_id = $1
      AND c.change_kind = 'plan_force'
      AND c.change_time > $2
      AND c.change_time <= $3
      AND COALESCE(upper(substring(c.description from '.* \[forcing type ([A-Za-z]*)')), '') NOT IN ('AUTO', 'NONE')
      AND NOT EXISTS
      (
          SELECT 1
          FROM config.perfcast_applied_changes AS a
          WHERE a.server_id = c.server_id
            AND a.change_class = 'plan_force'
            AND a.consumer_kind = 'query'
            AND a.consumer_key = t.query_hash
            AND a.applied_at >= c.change_time - make_interval(hours => $4)
            AND a.applied_at <= c.change_time + make_interval(hours => $4)
      )
),
counts AS
(
    SELECT (count(*) FILTER (WHERE query_hash IS NOT NULL))::integer AS offerable,
           (count(*) FILTER (WHERE query_hash IS NULL))::integer AS without_hash
    FROM forces
)
SELECT p.change_key,
       p.watch_id,
       p.change_time,
       p.description,
       p.database_name,
       p.query_id,
       p.plan_id,
       p.query_hash,
       n.offerable,
       n.without_hash
FROM counts AS n
LEFT JOIN LATERAL
(
    SELECT f.change_key,
           f.watch_id,
           f.change_time,
           f.description,
           f.database_name,
           f.query_id,
           f.plan_id,
           f.query_hash
    FROM forces AS f
    WHERE f.query_hash IS NOT NULL
    ORDER BY f.change_time DESC, f.change_key DESC
    LIMIT $5
) AS p ON true
ORDER BY p.change_time DESC, p.change_key DESC";

    private const string AppliedTimesSql = @"
SELECT applied_change_id, server_id, applied_at
FROM config.perfcast_applied_changes
WHERE applied_change_id <> $1
  AND applied_at >= $2
  AND applied_at < $3";

    private const string NamedWindowsSql = @"
SELECT server_ids, starts_at, ends_at
FROM config.investigation_change_windows
WHERE server_ids IS NOT NULL
  AND starts_at < $2
  AND ends_at > $1";

    /* The start writes the control set only on a row still recorded with no set, so a second run, or a second service, never re-chooses it. */
    private const string StartSql = @"
UPDATE config.perfcast_applied_changes
SET state = $2,
    control_server_ids = $3,
    controls_chosen_at = $4,
    ceiling_cores = $5,
    measured_at = $6,
    result = $7::jsonb
WHERE applied_change_id = $1
  AND state = 'recorded'
  AND control_server_ids IS NULL";

    /* #11179: the one lock a record's insert, a remove, the pass's reopen after a new record and a measure write each take first, in their
       own transaction, so the four never interleave. No other caller takes this key. */
    private const string WriteLockSql = "SELECT pg_advisory_xact_lock(hashtextextended('perfcast_applied_change_write', 10536))";

    /* A measurement never names the control set: the set chosen at start is kept as written. It writes only while the other records in
       the row's windows [$5, $6) are the ids it read ($7, in id order). It runs after WriteLockSql, so a record or a remove that held the
       lock has committed and is in the set it compares: one that landed after the pass's read changes the set, nothing is written, the row
       stays measuring and the next pass measures it again. A record that takes the lock after this write commits is counted by the next
       pass's reopen when its recorded_at is after this measured_at, and a remove that does reopens the written row itself. FOR KEY SHARE
       holds the window's rows until the write commits. */
    private const string MeasureSql = @"
UPDATE config.perfcast_applied_changes
SET state = $2,
    measured_at = $3,
    result = $4::jsonb
WHERE applied_change_id = $1
  AND state = 'measuring'
  AND (SELECT coalesce(array_agg(o.applied_change_id ORDER BY o.applied_change_id), '{}')
       FROM (SELECT applied_change_id
             FROM config.perfcast_applied_changes
             WHERE applied_change_id <> $1
               AND applied_at >= $5
               AND applied_at < $6
             FOR KEY SHARE) AS o) = $7::bigint[]";

    /// <summary>
    /// Records one applied change, or finds it already recorded. The insert skips a row the unique constraint already holds
    /// (<c>ON CONFLICT DO NOTHING</c>), and then the existing row is read and answered with <c>Inserted</c> false.
    /// </summary>
    public static async Task<(PerfCastAppliedChange Row, bool Inserted)> RecordAsync(
        NpgsqlDataSource postgres, int serverId, string changeClass, string consumerKind, string? consumerKey, DateTime appliedAt,
        DateTime recordedAt, string recordedBy, string? note, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await LockWritesAsync(connection, transaction, commandTimeoutSeconds, cancellationToken);
        PerfCastAppliedChange? written = null;
        await using (var insert = new NpgsqlCommand(InsertSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = changeClass });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = consumerKind });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)consumerKey ?? DBNull.Value });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(appliedAt) });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(recordedAt) });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = recordedBy });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)note ?? DBNull.Value });
            await using var reader = await insert.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                written = Read(reader);
            }
        }

        if (written is not null)
        {
            await transaction.CommitAsync(cancellationToken);
            return (written, true);
        }

        PerfCastAppliedChange? found = null;
        await using (var existing = new NpgsqlCommand(ExistingSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            existing.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            existing.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = changeClass });
            existing.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = consumerKind });
            existing.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)consumerKey ?? DBNull.Value });
            existing.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(appliedAt) });
            await using var existingReader = await existing.ExecuteReaderAsync(cancellationToken);
            if (await existingReader.ReadAsync(cancellationToken))
            {
                found = Read(existingReader);
            }
        }

        await transaction.CommitAsync(cancellationToken);
        if (found is not null)
        {
            return (found, false);
        }

        throw new InvalidOperationException("The applied change was neither written nor found: its row was removed between the insert and the read.");
    }

    /// <summary>Takes <see cref="WriteLockSql"/> in <paramref name="transaction"/>, held until it ends (#11179).</summary>
    private static async Task LockWritesAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(WriteLockSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Returns to measuring every measured row that a record made after its measurement falls inside the windows of, on the row's
    /// server or on one of its controls, and answers how many. The control set is kept, and the pass measures each again. The update runs
    /// in its own transaction after <see cref="WriteLockSql"/>, so it never takes row locks against a remove's (#11179).</summary>
    public static async Task<int> ReopenAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await LockWritesAsync(connection, transaction, commandTimeoutSeconds, cancellationToken);
        int reopened;
        await using (var command = new NpgsqlCommand(ReopenSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = AppliedChangeRules.WindowHours });
            reopened = await command.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return reopened;
    }

    /// <summary>
    /// Removes one row of one server (#10536) and, in the same transaction, returns to measuring every other row whose measurement the
    /// removed record may have changed. An id that is not on <paramref name="serverId"/> removes nothing
    /// and answers a null row. The reopened ids come back in id order.
    /// </summary>
    public static async Task<(PerfCastAppliedChange? Removed, IReadOnlyList<long> Reopened)> RemoveAsync(
        NpgsqlDataSource postgres, int serverId, long id, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        /* #11179: the lock comes before the DELETE, so two removes, a remove and the pass's reopen, or a remove and a measure write, queue
           on it instead of taking row locks in opposite orders. */
        await LockWritesAsync(connection, transaction, commandTimeoutSeconds, cancellationToken);
        PerfCastAppliedChange? removed = null;
        await using (var delete = new NpgsqlCommand(RemoveSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = id });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            await using var reader = await delete.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                removed = Read(reader);
            }
        }

        if (removed is null)
        {
            await transaction.RollbackAsync(cancellationToken);
            return (null, []);
        }

        var reopened = new List<long>();
        await using (var reopen = new NpgsqlCommand(RemoveReopenSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            reopen.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = PerformanceMonitor.Analysis.PerfCast.AppliedChangeRules.WindowHours });
            reopen.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = removed.ServerId });
            reopen.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = removed.AppliedAt });
            await using var reader = await reopen.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                reopened.Add(reader.GetInt64(0));
            }
        }

        await transaction.CommitAsync(cancellationToken);
        reopened.Sort();
        return (removed, reopened);
    }

    /// <summary>The recorded and measuring rows, at most <paramref name="limit"/>: the rows after <paramref name="resumeAfterId"/> in id
    /// order, then it and the rows before it in id order. 0 reads every row in id order.</summary>
    public static async Task<IReadOnlyList<PerfCastAppliedChange>> ReadOpenAsync(
        NpgsqlDataSource postgres, int limit, long resumeAfterId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(OpenSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = resumeAfterId });
        var rows = new List<PerfCastAppliedChange>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(Read(reader));
        }

        return rows;
    }

    /// <summary>One page of a server's rows, newest applied time first, and how many rows the server has in all.</summary>
    public static async Task<(IReadOnlyList<PerfCastAppliedChange> Rows, int Total)> ReadServerPageAsync(
        NpgsqlDataSource postgres, int serverId, int offset, int limit, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var rows = new List<PerfCastAppliedChange>();
        int total = 0;
        await using (var command = postgres.CreateCommand(ServerPageSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = offset });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(Read(reader));
                total = reader.GetInt32(15);
            }
        }

        if (rows.Count == 0 && offset > 0)
        {
            await using var count = postgres.CreateCommand(ServerCountSql);
            count.CommandTimeout = commandTimeoutSeconds;
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            total = Convert.ToInt32(await count.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        return (rows, total);
    }

    /// <summary>The digits the class record's median is rounded to (away from zero) where it is read, so far below and every reply
    /// judge and show one value.</summary>
    public const int MedianDigits = 3;

    /// <summary>Per change class over the whole store, by class name, its record: the recorded and measured counts, the measured rows with
    /// an effect number and a ceiling above 0, their median delivered fraction rounded to <see cref="MedianDigits"/> (a non-finite median
    /// is null) and so whether it is far below, in one grouped read. The one read of the class record, for every reply that shows or ranks
    /// by it.</summary>
    public static async Task<IReadOnlyList<PerfCastAppliedClassRecord>> ReadClassRecordsAsync(
        NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(ClassRecordsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        var rows = new List<PerfCastAppliedClassRecord>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            double? median = reader.IsDBNull(4) ? null : reader.GetDouble(4);
            /* #11169: PostgreSQL negates an effect of 0 to -0 and Math.Round keeps the sign, so + 0.0 turns -0 into 0 for every reply. */
            rows.Add(new PerfCastAppliedClassRecord(reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetInt32(3),
                median is double m && double.IsFinite(m) ? Math.Round(m, MedianDigits, MidpointRounding.AwayFromZero) + 0.0 : null));
        }

        return rows;
    }

    /// <summary>The hours either side of a plan force's capture inside which a <c>plan_force</c> record of its query counts as that force
    /// recorded.</summary>
    public const int SuggestionMatchHours = 24;

    /// <summary>The most plan forces one suggestions read takes, newest first, after the AUTO, NONE, recorded and no-hash forces are left
    /// out in SQL by <see cref="ChangeWatchPlanForcing.Parse"/>'s rule, so every row it takes is offered.</summary>
    public const int SuggestionReadRows = 50;

    /// <summary>
    /// #10536: the server's offerable plan forces a change watch captured in <c>(now - BackdateDays, now]</c>, the window the record tool
    /// accepts an applied time in, newest first, at most <paramref name="limit"/>. The AUTO and NONE forces (the forcing type
    /// <see cref="ChangeWatchPlanForcing.Parse"/> reads, taken in SQL by the same rule, #11188), the recorded forces and the forces without
    /// a query hash are left out before the limit, and the offerable and no-hash totals are counted over the whole window in the same
    /// statement (#11185), so the page and the offerable total come from one test. Nothing is written.
    /// </summary>
    public static async Task<PerfCastPlanForceSuggestions> ReadPlanForceSuggestionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, int limit, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var now = Utc(nowUtc);
        await using var command = postgres.CreateCommand(PlanForceSuggestionsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = now.AddDays(-AppliedChangeRules.BackdateDays) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = now });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = SuggestionMatchHours });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
        var rows = new List<PerfCastPlanForceCandidate>();
        int offerable = 0;
        int withoutHash = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* Every row carries the window's totals, and the one row with no offerable force has a NULL page. */
            offerable = reader.GetInt32(8);
            withoutHash = reader.GetInt32(9);
            if (reader.IsDBNull(0))
            {
                continue;
            }

            var change = new ChangeWatchChange(
                reader.GetString(0), "plan_force", Utc(reader.GetDateTime(2)), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetInt64(6));
            rows.Add(new PerfCastPlanForceCandidate(change, reader.GetGuid(1), reader.GetString(7)));
        }

        return new PerfCastPlanForceSuggestions(rows, offerable, withoutHash);
    }

    /// <summary>Every other row's id, server and applied time inside <c>[from, to)</c>, the row <paramref name="exceptId"/> left out.</summary>
    public static async Task<IReadOnlyList<(long Id, int ServerId, DateTime AppliedAt)>> ReadAppliedTimesAsync(
        NpgsqlDataSource postgres, long exceptId, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(AppliedTimesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = exceptId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(from) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(to) });
        var rows = new List<(long, int, DateTime)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((reader.GetInt64(0), reader.GetInt32(1), Utc(reader.GetDateTime(2))));
        }

        return rows;
    }

    /// <summary>The declared change windows that name servers (a window over every server is not read) and overlap <c>[from, to)</c>.</summary>
    public static async Task<IReadOnlyList<PerfCastNamedChangeWindow>> ReadNamedChangeWindowsAsync(
        NpgsqlDataSource postgres, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(NamedWindowsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(from) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(to) });
        var rows = new List<PerfCastNamedChangeWindow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PerfCastNamedChangeWindow(reader.GetFieldValue<int[]>(0), Utc(reader.GetDateTime(1)), Utc(reader.GetDateTime(2))));
        }

        return rows;
    }

    /// <summary>Writes the start of a recorded row: its state, its control set (null for a row unmeasured at start), when it was chosen, the
    /// ceiling and the first answer. A row no longer recorded, or one that already holds a set, is left as it is, and false is returned.</summary>
    public static async Task<bool> WriteStartAsync(
        NpgsqlDataSource postgres, long id, string state, IReadOnlyList<int>? controls, DateTime chosenAt, double? ceilingCores,
        DateTime? measuredAt, string resultJson, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(StartSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = id });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = state });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = controls is null ? DBNull.Value : new List<int>(controls).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(chosenAt) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = ceilingCores is double c && double.IsFinite(c) ? c : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = measuredAt is DateTime m ? Utc(m) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = resultJson });
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>Writes a measuring row's answer: its state, when it was measured (null while still measuring) and the answer. The control
    /// set is never written here. The write applies only while the other records in <c>[windowFrom, windowTo)</c> are
    /// <paramref name="windowIds"/>, the ids the measurement read. A row no longer measuring, or a window whose records changed since the
    /// read, is left as it is, and false is returned.</summary>
    public static async Task<bool> WriteMeasureAsync(
        NpgsqlDataSource postgres, long id, string state, DateTime? measuredAt, string resultJson, DateTime windowFrom, DateTime windowTo,
        IReadOnlyList<long> windowIds, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(windowIds);
        var ids = new List<long>(windowIds);
        ids.Sort();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await LockWritesAsync(connection, transaction, commandTimeoutSeconds, cancellationToken);
        int written;
        await using (var command = new NpgsqlCommand(MeasureSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = id });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = state });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = measuredAt is DateTime m ? Utc(m) : DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = resultJson });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(windowFrom) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(windowTo) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = ids.ToArray() });
            written = await command.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return written == 1;
    }

    /// <summary>A time as UTC: a local time is converted, an unspecified one is taken as UTC.</summary>
    public static DateTime Utc(DateTime value) =>
        value.Kind == DateTimeKind.Local ? value.ToUniversalTime() : DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static PerfCastAppliedChange Read(NpgsqlDataReader reader) => new(
        reader.GetInt64(0),
        reader.GetInt32(1),
        reader.GetString(2),
        reader.GetString(3),
        reader.IsDBNull(4) ? null : reader.GetString(4),
        Utc(reader.GetDateTime(5)),
        Utc(reader.GetDateTime(6)),
        reader.GetString(7),
        reader.IsDBNull(8) ? null : reader.GetString(8),
        reader.GetString(9),
        reader.IsDBNull(10) ? null : reader.GetDouble(10),
        reader.IsDBNull(11) ? null : reader.GetFieldValue<int[]>(11),
        reader.IsDBNull(12) ? null : Utc(reader.GetDateTime(12)),
        reader.IsDBNull(13) ? null : Utc(reader.GetDateTime(13)),
        reader.IsDBNull(14) ? null : reader.GetString(14));
}
