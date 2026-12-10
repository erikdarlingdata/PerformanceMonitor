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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The inputs a saved PerfCast projection was computed from (#10531): the model, the lookback and lookahead, the level-step choice,
/// the multipliers, and the box it is for. <paramref name="Detail"/> is a JSON object for the projection's other stated facts (the CPU count
/// changes, the level step found, the assumptions), so a field the projection adds later is kept with no schema change.</summary>
public sealed record PerfCastProjectionInputs(
    string Model,
    int LookbackDays,
    int LookaheadDays,
    string? LevelShift,
    double QueriesMultiplier,
    int? CpuCount,
    long? MemoryMb,
    string? DatabaseName = null,
    string Multipliers = "{}",
    string Detail = "{}");

/// <summary>One projected hour of one metric (<c>cpu_p95</c>, <c>cpu_mean</c> or a storage metric) with its inner 80% and outer 95% band.</summary>
public sealed record PerfCastProjectionHour(
    string Metric, DateTime HourStart, double Point, double InnerLow, double InnerHigh, double OuterLow, double OuterHigh);

/// <summary>One of the top consumers behind a bottleneck in one projected hour. <paramref name="Kind"/> is one of
/// <see cref="PerfCastSavedProjectionStore.ConsumerKinds"/>, <paramref name="Rank"/> its place within that hour and kind (1 is the largest),
/// <paramref name="Value"/> its measure (CPU ms, IO MB, size MB or wait ms) and <paramref name="Share"/> its share of that hour's total, when known.</summary>
public sealed record PerfCastProjectionConsumer(
    DateTime HourStart, string Kind, int Rank, string Name, double Value, double? Share);

/// <summary>The headroom one limit reported: today's use, the limit, the growth at which it is reached (or the most growth tried without
/// reaching it), and the date when a growth rate was given.</summary>
public sealed record PerfCastProjectionHeadroom(
    string LimitName, string Unit, double TodayUse, double LimitValue, double? ReachedAtMultiplier, double? NotReachedUpTo, DateTime? ReachedOn);

/// <summary>A saved projection's header row.</summary>
public sealed record PerfCastSavedProjection(
    long ProjectionId, int ServerId, DateTime SavedAt, string SavedBy, PerfCastProjectionInputs Inputs);

/// <summary>A saved projection with everything it holds.</summary>
public sealed record PerfCastSavedProjectionDetail(
    PerfCastSavedProjection Header,
    IReadOnlyList<PerfCastProjectionHour> Hours,
    IReadOnlyList<PerfCastProjectionConsumer> Consumers,
    IReadOnlyList<PerfCastProjectionHeadroom> Headroom);

/// <summary>
/// V338 (#10531): the saved PerfCast projections and the marks of resolved, and the one copy of the SQL over them. A saved projection keeps
/// what the user saw (its inputs, its hourly band, per hour the top consumers, per limit the headroom), so a later check can say whether it
/// came true and v2's ceilings (#10533) read the baseline the user saw. A mark of resolved is kept apart from every projection: it hides a
/// problem's highlight and never changes what a projection holds or computes.
///
/// <para>New tables an older build never reads, so rolling back past this rung loses only the saved projections and marks, which come back
/// when the newer build runs again. Every row of the four projection tables goes with its projection (<c>ON DELETE CASCADE</c>), and a
/// projection and a mark go with their server.</para>
/// </summary>
public static class PerfCastSavedProjectionStore
{
    /// <summary>The store schema version that has the tables.</summary>
    public const int Version = 338;

    /// <summary>The header table, and the viewer probe's sentinel.</summary>
    public const string Table = "config.perfcast_saved_projections";

    /// <summary>The marks of resolved.</summary>
    public const string MarksTable = "config.perfcast_problem_marks";

    /// <summary>The longest reason a mark holds.</summary>
    public const int MaxReasonLength = 500;

    /// <summary>The longest problem key a mark holds: <see cref="PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.MaxKeyLength"/>.</summary>
    public const int MaxProblemKeyLength = PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.MaxKeyLength;

    /// <summary>The most marks one read of a server returns, newest activity first.</summary>
    public const int MaxMarksRead = 500;

    /// <summary>The kinds of consumer a projected hour lists: queries and procedures by CPU share, databases by CPU, IO and size, waits by
    /// type, and SQL Server against other-process CPU.</summary>
    public static readonly IReadOnlyList<string> ConsumerKinds =
        ["query", "procedure", "database_cpu", "database_io", "database_size", "wait", "sqlserver_cpu", "other_cpu"];

    /// <summary>The DDL of the rung.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS config.perfcast_saved_projections
(
    projection_id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer NOT NULL,
    database_name text,
    saved_at timestamptz NOT NULL,
    saved_by text NOT NULL,
    model text NOT NULL,
    lookback_days integer NOT NULL,
    lookahead_days integer NOT NULL,
    level_shift text,
    queries_multiplier double precision NOT NULL,
    multipliers jsonb NOT NULL DEFAULT '{}'::jsonb,
    cpu_count integer,
    memory_mb bigint,
    detail jsonb NOT NULL DEFAULT '{}'::jsonb,
    CONSTRAINT pk_perfcast_saved_projections PRIMARY KEY (projection_id),
    CONSTRAINT fk_perfcast_saved_projections_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_perfcast_saved_projections_saved_by CHECK (btrim(saved_by) <> ''),
    CONSTRAINT ck_perfcast_saved_projections_days CHECK (lookback_days > 0 AND lookahead_days > 0)
);

CREATE INDEX IF NOT EXISTS ix_perfcast_saved_projections_server
    ON config.perfcast_saved_projections (server_id, saved_at DESC);

CREATE INDEX IF NOT EXISTS ix_perfcast_saved_projections_saved_at
    ON config.perfcast_saved_projections (saved_at);

CREATE TABLE IF NOT EXISTS config.perfcast_projection_hours
(
    projection_id bigint NOT NULL,
    metric text NOT NULL,
    hour_start timestamptz NOT NULL,
    point double precision NOT NULL,
    inner_low double precision NOT NULL,
    inner_high double precision NOT NULL,
    outer_low double precision NOT NULL,
    outer_high double precision NOT NULL,
    CONSTRAINT pk_perfcast_projection_hours PRIMARY KEY (projection_id, metric, hour_start),
    CONSTRAINT fk_perfcast_projection_hours_projection FOREIGN KEY (projection_id)
        REFERENCES config.perfcast_saved_projections (projection_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS config.perfcast_projection_consumers
(
    projection_id bigint NOT NULL,
    hour_start timestamptz NOT NULL,
    kind text NOT NULL,
    rank smallint NOT NULL,
    name text NOT NULL,
    value double precision NOT NULL,
    share double precision,
    CONSTRAINT pk_perfcast_projection_consumers PRIMARY KEY (projection_id, hour_start, kind, rank),
    CONSTRAINT fk_perfcast_projection_consumers_projection FOREIGN KEY (projection_id)
        REFERENCES config.perfcast_saved_projections (projection_id) ON DELETE CASCADE,
    CONSTRAINT ck_perfcast_projection_consumers_kind CHECK (kind IN ('query', 'procedure', 'database_cpu', 'database_io', 'database_size', 'wait', 'sqlserver_cpu', 'other_cpu'))
);

CREATE TABLE IF NOT EXISTS config.perfcast_projection_headroom
(
    projection_id bigint NOT NULL,
    limit_name text NOT NULL,
    unit text NOT NULL,
    today_use double precision NOT NULL,
    limit_value double precision NOT NULL,
    reached_at_multiplier double precision,
    not_reached_up_to double precision,
    reached_on timestamptz,
    CONSTRAINT pk_perfcast_projection_headroom PRIMARY KEY (projection_id, limit_name),
    CONSTRAINT fk_perfcast_projection_headroom_projection FOREIGN KEY (projection_id)
        REFERENCES config.perfcast_saved_projections (projection_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS config.perfcast_problem_marks
(
    mark_id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer NOT NULL,
    problem_key text NOT NULL,
    marked_at timestamptz NOT NULL,
    marked_by text NOT NULL,
    reason text,
    seen_since timestamptz,
    last_seen_at timestamptz,
    last_checked_at timestamptz,
    dismissed_again_at timestamptz,
    dismissed_again_by text,
    dismissed_again_reason text,
    CONSTRAINT pk_perfcast_problem_marks PRIMARY KEY (mark_id),
    CONSTRAINT fk_perfcast_problem_marks_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ux_perfcast_problem_marks_problem UNIQUE (server_id, problem_key),
    CONSTRAINT ck_perfcast_problem_marks_key CHECK (btrim(problem_key) <> ''),
    CONSTRAINT ck_perfcast_problem_marks_marked_by CHECK (btrim(marked_by) <> ''),
    CONSTRAINT ck_perfcast_problem_marks_dismissed CHECK (dismissed_again_at IS NULL OR (dismissed_again_reason IS NOT NULL AND btrim(dismissed_again_reason) <> '' AND dismissed_again_by IS NOT NULL AND btrim(dismissed_again_by) <> ''))
);
""";

    private const string HeaderColumns =
        "projection_id, server_id, saved_at, saved_by, model, lookback_days, lookahead_days, level_shift, queries_multiplier, cpu_count, memory_mb, database_name, multipliers::text, detail::text";

    /// <summary>A server's saved projections, newest first, at most $2, each row with the server's total count of saved projections.</summary>
    public const string ListSql = "SELECT " + HeaderColumns + ", count(*) OVER () FROM config.perfcast_saved_projections WHERE server_id = $1 ORDER BY saved_at DESC, projection_id DESC LIMIT $2";

    /// <summary>One saved projection's header by id, on its server.</summary>
    public const string HeaderSql = "SELECT " + HeaderColumns + " FROM config.perfcast_saved_projections WHERE projection_id = $1 AND server_id = $2";

    /// <summary>A projection's hours.</summary>
    public const string HoursSql =
        "SELECT metric, hour_start, point, inner_low, inner_high, outer_low, outer_high FROM config.perfcast_projection_hours WHERE projection_id = $1 ORDER BY metric, hour_start";

    /// <summary>A projection's consumers.</summary>
    public const string ConsumersSql =
        "SELECT hour_start, kind, rank, name, value, share FROM config.perfcast_projection_consumers WHERE projection_id = $1 ORDER BY hour_start, kind, rank";

    /// <summary>A projection's headroom per limit.</summary>
    public const string HeadroomSql =
        "SELECT limit_name, unit, today_use, limit_value, reached_at_multiplier, not_reached_up_to, reached_on FROM config.perfcast_projection_headroom WHERE projection_id = $1 ORDER BY limit_name";

    private const string MarkColumns =
        "mark_id, server_id, problem_key, marked_at, marked_by, reason, seen_since, last_seen_at, dismissed_again_at, dismissed_again_by, dismissed_again_reason, last_checked_at";

    /// <summary>A mark's last activity: its mark, its latest sighting or its second dismissal. A check that did not see the problem is not
    /// activity, so the rule checking every mark every run neither reorders the marks nor keeps one past its year.</summary>
    private const string LastActivity = "greatest(marked_at, last_seen_at, dismissed_again_at)";

    /// <summary>A server's marks of resolved, newest activity first, at most $2, each row with the server's total count of marks.</summary>
    public const string MarksSql = "SELECT " + MarkColumns + ", count(*) OVER () FROM config.perfcast_problem_marks WHERE server_id = $1 ORDER BY " +
        LastActivity + " DESC, mark_id DESC LIMIT $2";

    /// <summary>One server's mark of one problem.</summary>
    public const string MarkByKeySql = "SELECT " + MarkColumns + " FROM config.perfcast_problem_marks WHERE server_id = $1 AND problem_key = $2";

    /// <summary>One server's marks of the problems keyed in $2, the ones <c>get_headroom_projection</c> raises (#10531). It reads the marks
    /// that exist now: an anchored read takes each as it stood at as_of (<see cref="PerfCastProblemMark.AsOf"/>), but a mark removed after the
    /// anchor is gone and is not replayed (#10690).</summary>
    public const string MarksByKeysSql = "SELECT " + MarkColumns + " FROM config.perfcast_problem_marks WHERE server_id = $1 AND problem_key = ANY($2)";

    /// <summary>The marks the rule pass checks (#10531): every mark of a kind in $3 not checked since $1, a mark never checked first, then the
    /// oldest check, at most $2. A mark dismissed again is checked too (#10690): its sightings keep it past the year's purge while its problem
    /// is still in the data, and a second dismissal wins over every sighting, so it stays dismissed.</summary>
    public const string MarksToCheckSql = "SELECT " + MarkColumns + " FROM config.perfcast_problem_marks " +
        "WHERE (last_checked_at IS NULL OR last_checked_at < $1) AND split_part(problem_key, ':', 1) = ANY($3) " +
        "ORDER BY last_checked_at ASC NULLS FIRST, server_id, mark_id LIMIT $2";

    /// <summary>Marks one problem resolved and answers the row it wrote (#10631), so the answer is this call's mark even when another call
    /// removes it and marks the problem again before the answer is built. A problem already marked keeps its row and answers no row.</summary>
    public const string MarkSql = """
INSERT INTO config.perfcast_problem_marks (server_id, problem_key, marked_at, marked_by, reason)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, problem_key) DO NOTHING
RETURNING
""" + " " + MarkColumns;

    /// <summary>Removes one server's mark of one problem and answers the row it removed, or no row when there was no such mark. No history
    /// is kept, so a read anchored before the removal does not see the removed mark either (#10690).</summary>
    public const string RemoveMarkSql = "DELETE FROM config.perfcast_problem_marks WHERE server_id = $1 AND problem_key = $2 RETURNING " + MarkColumns;

    /// <summary>One server's mark of one problem by its id, locked for the second dismissal. A mark removed and marked again has a new id,
    /// so a dismissal of the mark that was read finds no row.</summary>
    public const string MarkForDismissSql =
        "SELECT " + MarkColumns + " FROM config.perfcast_problem_marks WHERE server_id = $1 AND problem_key = $2 AND mark_id = $3 FOR UPDATE";

    /// <summary>The second dismissal of one mark, by its id, with its reason. It sets once: a mark already dismissed again keeps the first one.
    /// <see cref="DismissAgainAsync"/> runs it only after <see cref="MarkForDismissSql"/> has locked the mark and found it came back.</summary>
    public const string DismissAgainSql = """
UPDATE config.perfcast_problem_marks
SET dismissed_again_at = $2, dismissed_again_by = $3, dismissed_again_reason = $4
WHERE mark_id = $1 AND dismissed_again_at IS NULL
""";

    /// <summary>The rule that raised a problem saw it in the data at $3: the earliest sighting at or after 7 days from the mark
    /// (<see cref="PerfCastProblemMark.ComeBackAfter"/>) is <c>seen_since</c>, the date a mark that came back names, and every sighting
    /// moves <c>last_seen_at</c> forward. A sighting is also a check, so it moves <c>last_checked_at</c> forward too. A sighting before the
    /// mark changes nothing.</summary>
    public const string RecordSeenSql = """
UPDATE config.perfcast_problem_marks
SET seen_since = CASE WHEN $3 >= marked_at + interval '7 days' THEN least(seen_since, $3) ELSE seen_since END,
    last_seen_at = greatest(last_seen_at, $3),
    last_checked_at = greatest(last_checked_at, $3)
WHERE server_id = $1 AND problem_key = $2 AND $3 >= marked_at
""";

    /// <summary>The rule that raised a problem checked the data for it at $3, whether or not it saw it: <c>last_checked_at</c> moves forward.
    /// A check before the mark changes nothing.</summary>
    public const string RecordCheckedSql = """
UPDATE config.perfcast_problem_marks
SET last_checked_at = greatest(last_checked_at, $3)
WHERE server_id = $1 AND problem_key = $2 AND $3 >= marked_at
""";

    /// <summary>Every saved projection saved before $1 goes, its rows with it.</summary>
    public const string PurgeProjectionsSql = "DELETE FROM config.perfcast_saved_projections WHERE saved_at < $1";

    /// <summary>Every mark whose last activity (marked, seen or dismissed again) is before $1 goes. A dismissed mark whose problem the rule
    /// still sees keeps a recent sighting, so it stays dismissed. It goes once its problem has not been seen for a year.</summary>
    public const string PurgeMarksSql =
        "DELETE FROM config.perfcast_problem_marks WHERE " + LastActivity + " < $1";

    /// <summary>Saves one projection with its hours, consumers and headroom in one transaction, and returns its id.</summary>
    public static async Task<long> SaveAsync(
        NpgsqlDataSource postgres, int serverId, DateTime savedAt, string savedBy, PerfCastProjectionInputs inputs,
        IReadOnlyList<PerfCastProjectionHour> hours, IReadOnlyList<PerfCastProjectionConsumer> consumers, IReadOnlyList<PerfCastProjectionHeadroom> headroom,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(inputs);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        long id;
        await using (var header = new NpgsqlCommand(
            "INSERT INTO config.perfcast_saved_projections (server_id, database_name, saved_at, saved_by, model, lookback_days, lookahead_days, level_shift, queries_multiplier, multipliers, cpu_count, memory_mb, detail)" +
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12, $13::jsonb) RETURNING projection_id", connection, transaction))
        {
            header.CommandTimeout = commandTimeoutSeconds;
            header.Parameters.AddWithValue(serverId);
            header.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)inputs.DatabaseName ?? DBNull.Value });
            header.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(savedAt) });
            header.Parameters.AddWithValue(savedBy);
            header.Parameters.AddWithValue(inputs.Model);
            header.Parameters.AddWithValue(inputs.LookbackDays);
            header.Parameters.AddWithValue(inputs.LookaheadDays);
            header.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)inputs.LevelShift ?? DBNull.Value });
            header.Parameters.AddWithValue(inputs.QueriesMultiplier);
            header.Parameters.AddWithValue(inputs.Multipliers);
            header.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)inputs.CpuCount ?? DBNull.Value });
            header.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)inputs.MemoryMb ?? DBNull.Value });
            header.Parameters.AddWithValue(inputs.Detail);
            id = (long)(await header.ExecuteScalarAsync(cancellationToken))!;
        }

        /* One round trip per table: each table's rows go as one NpgsqlBatch. */
        await using (var batch = new NpgsqlBatch(connection, transaction) { Timeout = commandTimeoutSeconds })
        {
            foreach (var hour in hours)
            {
                var command = new NpgsqlBatchCommand(
                    "INSERT INTO config.perfcast_projection_hours (projection_id, metric, hour_start, point, inner_low, inner_high, outer_low, outer_high) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)");
                command.Parameters.AddWithValue(id);
                command.Parameters.AddWithValue(hour.Metric);
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(hour.HourStart) });
                command.Parameters.AddWithValue(hour.Point);
                command.Parameters.AddWithValue(hour.InnerLow);
                command.Parameters.AddWithValue(hour.InnerHigh);
                command.Parameters.AddWithValue(hour.OuterLow);
                command.Parameters.AddWithValue(hour.OuterHigh);
                batch.BatchCommands.Add(command);
            }

            await ExecuteIfAnyAsync(batch, cancellationToken);
        }

        await using (var batch = new NpgsqlBatch(connection, transaction) { Timeout = commandTimeoutSeconds })
        {
            foreach (var consumer in consumers)
            {
                var command = new NpgsqlBatchCommand(
                    "INSERT INTO config.perfcast_projection_consumers (projection_id, hour_start, kind, rank, name, value, share) VALUES ($1, $2, $3, $4, $5, $6, $7)");
                command.Parameters.AddWithValue(id);
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(consumer.HourStart) });
                command.Parameters.AddWithValue(consumer.Kind);
                command.Parameters.AddWithValue((short)consumer.Rank);
                command.Parameters.AddWithValue(consumer.Name);
                command.Parameters.AddWithValue(consumer.Value);
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)consumer.Share ?? DBNull.Value });
                batch.BatchCommands.Add(command);
            }

            await ExecuteIfAnyAsync(batch, cancellationToken);
        }

        await using (var batch = new NpgsqlBatch(connection, transaction) { Timeout = commandTimeoutSeconds })
        {
            foreach (var limit in headroom)
            {
                var command = new NpgsqlBatchCommand(
                    "INSERT INTO config.perfcast_projection_headroom (projection_id, limit_name, unit, today_use, limit_value, reached_at_multiplier, not_reached_up_to, reached_on) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)");
                command.Parameters.AddWithValue(id);
                command.Parameters.AddWithValue(limit.LimitName);
                command.Parameters.AddWithValue(limit.Unit);
                command.Parameters.AddWithValue(limit.TodayUse);
                command.Parameters.AddWithValue(limit.LimitValue);
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)limit.ReachedAtMultiplier ?? DBNull.Value });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)limit.NotReachedUpTo ?? DBNull.Value });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = limit.ReachedOn is { } on ? Utc(on) : DBNull.Value });
                batch.BatchCommands.Add(command);
            }

            await ExecuteIfAnyAsync(batch, cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return id;
    }

    /// <summary>A server's saved projections, newest first, at most <paramref name="limit"/>, with the server's total count.</summary>
    public static async Task<PerfCastProjectionsRead> ListAsync(
        NpgsqlDataSource postgres, int serverId, int limit, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(ListSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(limit);
        var rows = new List<PerfCastSavedProjection>();
        long total = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadHeader(reader));
            total = reader.GetInt64(14);
        }

        return new PerfCastProjectionsRead(rows, (int)total);
    }

    /// <summary>One saved projection with its hours, consumers and headroom, or null when the server has no projection with that id.</summary>
    public static async Task<PerfCastSavedProjectionDetail?> GetAsync(
        NpgsqlDataSource postgres, int serverId, long projectionId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        PerfCastSavedProjection? header;
        await using (var command = postgres.CreateCommand(HeaderSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(projectionId);
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            header = await reader.ReadAsync(cancellationToken) ? ReadHeader(reader) : null;
        }

        if (header is null)
            return null;

        var hours = new List<PerfCastProjectionHour>();
        await using (var command = postgres.CreateCommand(HoursSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(projectionId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                hours.Add(new PerfCastProjectionHour(
                    reader.GetString(0), AsUtc(reader.GetDateTime(1)), reader.GetDouble(2), reader.GetDouble(3), reader.GetDouble(4), reader.GetDouble(5), reader.GetDouble(6)));
            }
        }

        var consumers = new List<PerfCastProjectionConsumer>();
        await using (var command = postgres.CreateCommand(ConsumersSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(projectionId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                consumers.Add(new PerfCastProjectionConsumer(
                    AsUtc(reader.GetDateTime(0)), reader.GetString(1), reader.GetInt16(2), reader.GetString(3), reader.GetDouble(4), reader.IsDBNull(5) ? null : reader.GetDouble(5)));
            }
        }

        var headroom = new List<PerfCastProjectionHeadroom>();
        await using (var command = postgres.CreateCommand(HeadroomSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(projectionId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                headroom.Add(new PerfCastProjectionHeadroom(
                    reader.GetString(0), reader.GetString(1), reader.GetDouble(2), reader.GetDouble(3),
                    reader.IsDBNull(4) ? null : reader.GetDouble(4), reader.IsDBNull(5) ? null : reader.GetDouble(5), reader.IsDBNull(6) ? null : AsUtc(reader.GetDateTime(6))));
            }
        }

        return new PerfCastSavedProjectionDetail(header, hours, consumers, headroom);
    }

    /// <summary>A server's marks of resolved, newest activity first, at most <paramref name="limit"/>, with the server's total count.</summary>
    public static async Task<PerfCastMarksRead> ReadMarksAsync(
        NpgsqlDataSource postgres, int serverId, int limit, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(MarksSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(limit);
        var marks = new List<PerfCastProblemMark>();
        long total = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            marks.Add(ReadMark(reader));
            total = reader.GetInt64(12);
        }

        return new PerfCastMarksRead(marks, (int)total);
    }

    /// <summary>One server's mark of one problem, or null when the problem has no mark there.</summary>
    public static async Task<PerfCastProblemMark?> ReadMarkAsync(
        NpgsqlDataSource postgres, int serverId, string problemKey, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(MarkByKeySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(problemKey);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadMark(reader) : null;
    }

    /// <summary>One server's marks of the problems keyed in <paramref name="problemKeys"/>, by key (#10531). An empty key list reads nothing.</summary>
    public static async Task<IReadOnlyDictionary<string, PerfCastProblemMark>> ReadMarksByKeysAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<string> problemKeys, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(problemKeys);
        var marks = new Dictionary<string, PerfCastProblemMark>(StringComparer.Ordinal);
        if (problemKeys.Count == 0)
        {
            return marks;
        }

        await using var command = postgres.CreateCommand(MarksByKeysSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = problemKeys.Distinct(StringComparer.Ordinal).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var mark = ReadMark(reader);
            marks[mark.ProblemKey] = mark;
        }

        return marks;
    }

    /// <summary>The marks the rule pass checks (#10531): every server's marks of <paramref name="kinds"/> not checked since
    /// <paramref name="checkedBefore"/>, dismissed again or not, a mark never checked first, then the oldest check, at most
    /// <paramref name="limit"/>.</summary>
    public static async Task<IReadOnlyList<PerfCastProblemMark>> ReadMarksToCheckAsync(
        NpgsqlDataSource postgres, DateTime checkedBefore, IReadOnlyCollection<string> kinds, int limit, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(kinds);
        await using var command = postgres.CreateCommand(MarksToCheckSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(checkedBefore) });
        command.Parameters.AddWithValue(limit);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = kinds.ToArray() });
        var marks = new List<PerfCastProblemMark>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            marks.Add(ReadMark(reader));
        }

        return marks;
    }

    private static PerfCastProblemMark ReadMark(NpgsqlDataReader reader) =>
        new(
            reader.GetInt64(0), reader.GetInt32(1), reader.GetString(2), AsUtc(reader.GetDateTime(3)), reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.IsDBNull(6) ? null : AsUtc(reader.GetDateTime(6)),
            reader.IsDBNull(7) ? null : AsUtc(reader.GetDateTime(7)),
            reader.IsDBNull(8) ? null : AsUtc(reader.GetDateTime(8)),
            reader.IsDBNull(9) ? null : reader.GetString(9),
            reader.IsDBNull(10) ? null : reader.GetString(10),
            reader.IsDBNull(11) ? null : AsUtc(reader.GetDateTime(11)));

    /// <summary>Marks a problem resolved. Answers the mark this call wrote, read from the INSERT itself (#10631), or null when the problem was
    /// already marked and nothing was written.</summary>
    public static async Task<PerfCastProblemMark?> MarkAsync(
        NpgsqlDataSource postgres, int serverId, string problemKey, DateTime markedAt, string markedBy, string? reason,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(MarkSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(problemKey);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(markedAt) });
        command.Parameters.AddWithValue(markedBy);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadMark(reader) : null;
    }

    /// <summary>Removes one server's mark of one problem. Answers the mark as it was, or null when the problem had no mark there.</summary>
    public static async Task<PerfCastProblemMark?> RemoveMarkAsync(
        NpgsqlDataSource postgres, int serverId, string problemKey, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(RemoveMarkSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(problemKey);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadMark(reader) : null;
    }

    /// <summary>Records the second dismissal of the mark <paramref name="markId"/>, one server's mark of one problem, only while that mark came
    /// back at <paramref name="dismissedAt"/>: the mark is read and locked in one transaction, <see cref="PerfCastProblemMark.StateAt"/> decides
    /// whether it came back, and the dismissal is written by its id. True when it was recorded. False, with nothing written, when the mark is
    /// gone, was removed and marked again (a new id), has not come back, or was dismissed again already.</summary>
    public static async Task<bool> DismissAgainAsync(
        NpgsqlDataSource postgres, int serverId, string problemKey, long markId, DateTime dismissedAt, string dismissedBy, string reason,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var at = Utc(dismissedAt);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        PerfCastProblemMark? mark;
        await using (var read = new NpgsqlCommand(MarkForDismissSql, connection, transaction))
        {
            read.CommandTimeout = commandTimeoutSeconds;
            read.Parameters.AddWithValue(serverId);
            read.Parameters.AddWithValue(problemKey);
            read.Parameters.AddWithValue(markId);
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            mark = await reader.ReadAsync(cancellationToken) ? ReadMark(reader) : null;
        }

        if (mark is null || mark.StateAt(at) != PerfCastMarkState.CameBack)
        {
            return false;
        }

        int written;
        await using (var update = new NpgsqlCommand(DismissAgainSql, connection, transaction))
        {
            update.CommandTimeout = commandTimeoutSeconds;
            update.Parameters.AddWithValue(markId);
            update.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = at });
            update.Parameters.AddWithValue(dismissedBy);
            update.Parameters.AddWithValue(reason);
            written = await update.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return written > 0;
    }

    /// <summary>Records that the rule that raised a marked problem saw it in the data at <paramref name="seenAt"/>.</summary>
    public static async Task RecordSeenAsync(
        NpgsqlDataSource postgres, int serverId, string problemKey, DateTime seenAt, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(RecordSeenSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(problemKey);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(seenAt) });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Records that the rule that raised a marked problem checked the data for it at <paramref name="checkedAt"/>. The rule calls it
    /// on a run that did not see the problem, and <see cref="RecordSeenAsync"/>, which records the check too, on a run that did.</summary>
    public static async Task RecordCheckedAsync(
        NpgsqlDataSource postgres, int serverId, string problemKey, DateTime checkedAt, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(RecordCheckedSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(problemKey);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = Utc(checkedAt) });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static PerfCastSavedProjection ReadHeader(NpgsqlDataReader reader) =>
        new(
            reader.GetInt64(0), reader.GetInt32(1), AsUtc(reader.GetDateTime(2)), reader.GetString(3),
            new PerfCastProjectionInputs(
                reader.GetString(4), reader.GetInt32(5), reader.GetInt32(6), reader.IsDBNull(7) ? null : reader.GetString(7), reader.GetDouble(8),
                reader.IsDBNull(9) ? null : reader.GetInt32(9), reader.IsDBNull(10) ? null : reader.GetInt64(10), reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.GetString(12), reader.GetString(13)));

    private static async Task ExecuteIfAnyAsync(NpgsqlBatch batch, CancellationToken cancellationToken)
    {
        if (batch.BatchCommands.Count > 0)
        {
            await batch.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    /// <summary>The UTC instant a time stands for: a UTC time as it is, a Local time converted (through <paramref name="localZone"/> when one
    /// is given, else <see cref="DateTime.ToUniversalTime"/>), and an Unspecified time read as UTC, the way the callers pass the clock.</summary>
    internal static DateTime Utc(DateTime value, TimeZoneInfo? localZone = null) => value.Kind switch
    {
        DateTimeKind.Utc => value,
        DateTimeKind.Local => localZone is null
            ? value.ToUniversalTime()
            : TimeZoneInfo.ConvertTimeToUtc(DateTime.SpecifyKind(value, DateTimeKind.Unspecified), localZone),
        _ => DateTime.SpecifyKind(value, DateTimeKind.Utc),
    };

    private static DateTime AsUtc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);
}

/// <summary>What a mark of resolved shows at a moment (#10531).</summary>
public enum PerfCastMarkState
{
    /// <summary>The highlight is hidden: the problem has not been in the data 7 days after the mark.</summary>
    Hidden,

    /// <summary>The problem was still in the data 7 days after the mark, so it comes back once, with the date of the mark.</summary>
    CameBack,

    /// <summary>The problem came back and was dismissed a second time with a reason. It stays dismissed.</summary>
    DismissedAgain,
}

/// <summary>One read of a server's marks: at most <see cref="PerfCastSavedProjectionStore.MaxMarksRead"/>, newest activity first, and the
/// server's total count of marks.</summary>
public sealed record PerfCastMarksRead(IReadOnlyList<PerfCastProblemMark> Marks, int Total)
{
    /// <summary>True when the server has more marks than the read returned.</summary>
    public bool Truncated => Total > Marks.Count;
}

/// <summary>One read of a server's saved projections: at most the limit asked for, newest first, and the server's total count of saved
/// projections.</summary>
public sealed record PerfCastProjectionsRead(IReadOnlyList<PerfCastSavedProjection> Projections, int Total)
{
    /// <summary>True when the server has more saved projections than the read returned.</summary>
    public bool Truncated => Total > Projections.Count;
}

/// <summary>One mark of resolved: who marked the problem, when and why, what the rule that raised it has seen since, and when that rule last
/// checked the data for it.</summary>
public sealed record PerfCastProblemMark(
    long MarkId,
    int ServerId,
    string ProblemKey,
    DateTime MarkedAt,
    string MarkedBy,
    string? Reason,
    DateTime? SeenSince,
    DateTime? LastSeenAt,
    DateTime? DismissedAgainAt,
    string? DismissedAgainBy,
    string? DismissedAgainReason,
    DateTime? LastCheckedAt = null)
{
    /// <summary>How long after the mark a problem still in the data comes back.</summary>
    public static readonly TimeSpan ComeBackAfter = TimeSpan.FromDays(7);

    /// <summary>What the mark shows at <paramref name="asOf"/>. A second dismissal wins. Otherwise the problem comes back when the rule saw it in
    /// the data at or after 7 days from the mark. The mark never changes the projection, only the highlight.</summary>
    public PerfCastMarkState StateAt(DateTime asOf)
    {
        if (DismissedAgainAt is not null)
            return PerfCastMarkState.DismissedAgain;
        var comeBackAt = MarkedAt + ComeBackAfter;
        return LastSeenAt is { } last && last >= comeBackAt && asOf >= comeBackAt
            ? PerfCastMarkState.CameBack
            : PerfCastMarkState.Hidden;
    }

    /// <summary>The mark as it stood at <paramref name="asOf"/>, for a read anchored there (#10690): null when it was made after it, and a
    /// sighting, check or second dismissal after it left out, the anchor itself counting. When the latest sighting is after the anchor, the
    /// first sighting at or after day 7 (<see cref="SeenSince"/>) stands as the latest when it was by the anchor, else there is none, which
    /// leaves the state as it was at the anchor: only a sighting at or after day 7 brings a mark back. A check after the anchor leaves no
    /// check, since an earlier one is not kept.</summary>
    public PerfCastProblemMark? AsOf(DateTime asOf)
    {
        if (MarkedAt > asOf)
            return null;
        var seenSince = SeenSince is { } first && first <= asOf ? first : (DateTime?)null;
        var dismissed = DismissedAgainAt is { } dismissedAt && dismissedAt <= asOf;
        return this with
        {
            SeenSince = seenSince,
            LastSeenAt = LastSeenAt is { } last && last <= asOf ? last : seenSince,
            LastCheckedAt = LastCheckedAt is { } checkedAt && checkedAt <= asOf ? checkedAt : null,
            DismissedAgainAt = dismissed ? DismissedAgainAt : null,
            DismissedAgainBy = dismissed ? DismissedAgainBy : null,
            DismissedAgainReason = dismissed ? DismissedAgainReason : null,
        };
    }

    /// <summary>True when the data confirms the resolution at <paramref name="asOf"/>: the rule that raised the problem checked the data for it at
    /// or after 7 days from the mark, by <paramref name="asOf"/>, and has not seen it at or after that point. A mark no rule has checked since
    /// day 7 is not confirmed yet, however old it is, and is counted apart.</summary>
    public bool ConfirmedByDataAt(DateTime asOf)
    {
        var confirmFrom = MarkedAt + ComeBackAfter;
        return LastCheckedAt is { } checkedAt && checkedAt >= confirmFrom && asOf >= checkedAt
            && (LastSeenAt is null || LastSeenAt < confirmFrom);
    }

    /// <summary>The sentence a mark that came back carries, as "marked resolved on 12-03, still in the data since 12-10", else null. The
    /// date is the first sighting at or after 7 days from the mark: a sighting inside the 7 days is not the one that brought it back.</summary>
    public string? CameBackText(DateTime asOf)
    {
        if (StateAt(asOf) != PerfCastMarkState.CameBack)
            return null;
        var since = SeenSince is { } first && first >= MarkedAt + ComeBackAfter ? first : LastSeenAt!.Value;
        return "marked resolved on " + MarkedAt.ToString("MM-dd", CultureInfo.InvariantCulture) + ", still in the data since " +
               since.ToString("MM-dd", CultureInfo.InvariantCulture);
    }
}
