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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One setting of the store, as <c>pg_settings</c> shows it to the service's own connection.</summary>
public sealed record StoreSettingReading(
    string Name,
    string? Setting,
    string? Unit,
    string? Source,
    string? SourceFile,
    int? SourceLine,
    bool? PendingRestart);

/// <summary>What one <see cref="StoreSettingChanges.CaptureAsync"/> did: change rows written, settings stored or refreshed in the last-seen state, settings dropped from it, and the state's size before the pass.</summary>
public readonly record struct StoreSettingCapture(int Changes, int Stored, int Dropped, int StateRowsBefore)
{
    /// <summary>True for the first capture on a store (or the first after the rung): the state was empty, so the pass stored a baseline and wrote no change row.</summary>
    public bool IsBaseline => StateRowsBefore == 0;
}

/// <summary>One recorded change of a store setting, newest first in a read.</summary>
public sealed record StoreSettingChange(
    long ChangeId,
    DateTime SeenAt,
    DateTime? ConfLoadTime,
    string SettingName,
    string? Unit,
    string? OldValue,
    string? NewValue,
    string? OldSource,
    string? NewSource,
    string? OldSourceFile,
    string? NewSourceFile,
    int? OldSourceLine,
    int? NewSourceLine,
    bool? OldPendingRestart,
    bool? NewPendingRestart);

/// <summary>
/// #9427: a row for each change to a store setting between service starts, with its old and new value, source and
/// <c>pending_restart</c>. <c>collect.store_setting_state</c> holds the last reading and <c>collect.store_setting_changes</c> one row per
/// change (V313, naive UTC times).
///
/// <para>A change is a value, source or <c>pending_restart</c> that differs from the state, compared NULL-safely (a role that cannot
/// read a value sees NULL, and a source file or line is NULL for a non-file source). A move of the file, line or unit alone refreshes the
/// state with no row. A new setting joins the state with no row.</para>
///
/// <para><c>pg_settings.source</c> and <c>pending_restart</c> are per backend, and the service reads on a pooled connection, so a
/// <c>session</c> and <c>override</c> flip (<see cref="ConnectionVaryingSourcesSql"/>) with the value unchanged is not a change.
/// A <c>pending_restart</c> move alone writes a row only when <c>pg_conf_load_time()</c> is later than the setting's newest change row
/// (or its first tracking), meaning a reload happened (#11217). The read lists a flag move alone only when the flag turns on after a reload
/// for a setting the command line does not fix (#11928). The read also hides stored flip rows, so no migration rewrites history.</para>
///
/// <para>The first capture on a store finds the state empty, stores every setting and writes no change row
/// (<see cref="StoreSettingCapture.IsBaseline"/>). Values go through <see cref="PgSettingRedactor.Redact"/> before the compare, so a
/// <c>primary_conninfo</c> password never lands here. The state is written only for a setting whose reading differs, because rewriting
/// 500+ rows a minute leaves that many dead row versions. Retention is <see cref="StoreSelfMetrics.RetentionDays"/>, deleted in the
/// capture that wrote a change.</para>
/// </summary>
public static class StoreSettingChanges
{
    /// <summary>The store schema version that adds the two tables. The one place the number is written.</summary>
    public const int Version = 313;

    /// <summary>Per-command timeout, in seconds. The capture runs on the one-minute pass, so it is far short of the hourly sweep's.</summary>
    public const int CaptureTimeoutSeconds = 30;

    /// <summary>The window's ceiling, in days: the retention.</summary>
    public const int RetentionDays = StoreSelfMetrics.RetentionDays;

    /// <summary>
    /// The rung (V313): two empty plain tables, no data moves. An older build never reads them.
    /// </summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS collect.store_setting_state
(
    setting_name text NOT NULL,
    setting text,
    unit text,
    source text,
    sourcefile text,
    sourceline integer,
    pending_restart boolean,
    tracked_since timestamp(6) without time zone NOT NULL,
    CONSTRAINT pk_store_setting_state PRIMARY KEY (setting_name)
);

CREATE TABLE IF NOT EXISTS collect.store_setting_changes
(
    change_id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    seen_at timestamp(6) without time zone NOT NULL,
    conf_load_time timestamp(6) without time zone,
    setting_name text NOT NULL,
    unit text,
    old_value text,
    new_value text,
    old_source text,
    new_source text,
    old_sourcefile text,
    new_sourcefile text,
    old_sourceline integer,
    new_sourceline integer,
    old_pending_restart boolean,
    new_pending_restart boolean,
    CONSTRAINT pk_store_setting_changes PRIMARY KEY (change_id)
);

CREATE INDEX IF NOT EXISTS ix_store_setting_changes_seen
    ON collect.store_setting_changes (seen_at DESC, change_id DESC);";

    /// <summary>
    /// The <c>pg_settings.source</c> values that belong to the answering backend and not the server (a session <c>SET</c> or a forced
    /// value). A pooled connection returns the same value as <c>session</c> from one backend and <c>override</c> from another.
    /// </summary>
    public const string ConnectionVaryingSourcesSql = "('session', 'override')";

    /// <summary>
    /// SQL that is true for a source move between two <see cref="ConnectionVaryingSourcesSql"/>, here from the state's source (<c>s</c>) to the
    /// reading's (<c>c</c>), for the change row. NULL-safe: a NULL source is not a connection-varying one, so a move from or to NULL is a change.
    /// </summary>
    private const string StateFlipSql = "coalesce(s.source IN " + ConnectionVaryingSourcesSql + " AND c.source IN " + ConnectionVaryingSourcesSql + ", false)";

    /// <summary>The same test for the refresh of the state, whose old row is <c>o</c>.</summary>
    private const string RefreshFlipSql = "coalesce(o.source IN " + ConnectionVaryingSourcesSql + " AND c.source IN " + ConnectionVaryingSourcesSql + ", false)";

    /// <summary>The same test over a stored change row, for the read.</summary>
    private const string StoredFlipSql = "coalesce(old_source IN " + ConnectionVaryingSourcesSql + " AND new_source IN " + ConnectionVaryingSourcesSql + ", false)";

    /// <summary>
    /// SQL that is true for a source move between two <see cref="ConnectionVaryingSourcesSql"/>, from the state's source (<c>s</c>) to the
    /// reading's (<c>c</c>). NULL-safe: a NULL source is not connection-varying.
    /// </summary>
    private static string PendingMovedSql(string alias) =>
        "(" + alias + ".pending_restart IS DISTINCT FROM c.pending_restart"
        + " AND timezone('UTC', pg_catalog.pg_conf_load_time()) > coalesce((SELECT max(h.seen_at) FROM collect.store_setting_changes AS h WHERE h.setting_name = c.name), "
        + alias + ".tracked_since))";

    /// <summary>The test for the change row, over the state's row <c>s</c>.</summary>
    private static readonly string StatePendingMovedSql = PendingMovedSql("s");

    /// <summary>The test for the refresh of the state, over the old row <c>o</c>.</summary>
    private static readonly string RefreshPendingMovedSql = PendingMovedSql("o");

    /// <summary>The server's own settings, one row each. A role that cannot read a value gets NULL for it.</summary>
    public const string ReadSettingsSql = @"
SELECT name, setting, unit, source, sourcefile, sourceline, pending_restart
FROM pg_catalog.pg_settings";

    /// <summary>
    /// One statement per capture so the change rows, state refresh and drop all see the state before the pass. <c>$1</c> to <c>$7</c> are
    /// the readings as parallel arrays (name, setting, unit, source, sourcefile, sourceline, pending_restart).
    /// </summary>
    public static readonly string CaptureSql = @"
WITH cur AS MATERIALIZED
(
    SELECT n AS name, s AS setting, u AS unit, o AS source, f AS sourcefile, l AS sourceline, p AS pending_restart
    FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::integer[], $7::boolean[]) AS t(n, s, u, o, f, l, p)
),
changed AS
(
    INSERT INTO collect.store_setting_changes
        (seen_at, conf_load_time, setting_name, unit, old_value, new_value, old_source, new_source,
         old_sourcefile, new_sourcefile, old_sourceline, new_sourceline, old_pending_restart, new_pending_restart)
    SELECT timezone('UTC', clock_timestamp()), timezone('UTC', pg_catalog.pg_conf_load_time()), c.name, c.unit,
           s.setting, c.setting, s.source, c.source, s.sourcefile, c.sourcefile, s.sourceline, c.sourceline,
           s.pending_restart, c.pending_restart
    FROM cur AS c
    JOIN collect.store_setting_state AS s ON s.setting_name = c.name
    WHERE s.setting IS DISTINCT FROM c.setting
       OR " + StatePendingMovedSql + @"
       OR (s.source IS DISTINCT FROM c.source AND NOT " + StateFlipSql + @")
    RETURNING 1
),
stored AS
(
    INSERT INTO collect.store_setting_state AS s
        (setting_name, setting, unit, source, sourcefile, sourceline, pending_restart, tracked_since)
    SELECT c.name, c.setting, c.unit, c.source, c.sourcefile, c.sourceline, c.pending_restart, timezone('UTC', clock_timestamp())
    FROM cur AS c
    LEFT JOIN collect.store_setting_state AS o ON o.setting_name = c.name
    WHERE o.setting_name IS NULL
       OR (o.setting, o.unit, o.sourcefile, o.sourceline)
          IS DISTINCT FROM (c.setting, c.unit, c.sourcefile, c.sourceline)
       OR " + RefreshPendingMovedSql + @"
       OR (o.source IS DISTINCT FROM c.source AND NOT " + RefreshFlipSql + @")
    ON CONFLICT (setting_name) DO UPDATE
    SET setting = EXCLUDED.setting,
        unit = EXCLUDED.unit,
        source = EXCLUDED.source,
        sourcefile = EXCLUDED.sourcefile,
        sourceline = EXCLUDED.sourceline,
        pending_restart = EXCLUDED.pending_restart
    RETURNING 1
),
dropped AS
(
    DELETE FROM collect.store_setting_state AS s
    WHERE NOT EXISTS (SELECT 1 FROM cur AS c WHERE c.name = s.setting_name)
    RETURNING 1
)
SELECT (SELECT count(*) FROM changed)::integer,
       (SELECT count(*) FROM stored)::integer,
       (SELECT count(*) FROM dropped)::integer,
       (SELECT count(*) FROM collect.store_setting_state)::integer";

    /// <summary>The retention delete. <c>$1</c> the cutoff (naive UTC).</summary>
    public const string RetentionDeleteSql = @"
DELETE FROM collect.store_setting_changes
WHERE seen_at < $1";

    /// <summary>Whether the rung's two tables exist, for a store the service has not migrated yet.</summary>
    public const string ShapeSql = @"
SELECT to_regclass('collect.store_setting_state') IS NOT NULL
   AND to_regclass('collect.store_setting_changes') IS NOT NULL";

    /// <summary>
    /// The state's size and the time the first setting was tracked, the "watching since" a read gives. Zero rows is no baseline yet.
    /// </summary>
    public const string StateSql = @"
SELECT count(*)::integer, min(tracked_since)
FROM collect.store_setting_state";

    /// <summary>
    /// Changes since a time, newest first. <c>$1</c> window start (naive UTC), <c>$2</c> setting name or NULL, <c>$3</c> fetch size
    /// (limit plus one). The name filter is ahead of the LIMIT. The WHERE hides two kinds of stored row so old ones never crowd real changes
    /// off a page: a source-only flip between two <see cref="ConnectionVaryingSourcesSql"/> (#10087), and a <c>pending_restart</c>-only move
    /// unless the flag went false to true after a reload (#11217) on a setting the command line does not fix (#11928). The recorder
    /// still writes some of those rows, so no migration rewrites history.
    /// </summary>
    public const string ListSql = @"
WITH h AS
(
    SELECT change_id, seen_at, conf_load_time, setting_name, unit, old_value, new_value, old_source, new_source,
           old_sourcefile, new_sourcefile, old_sourceline, new_sourceline, old_pending_restart, new_pending_restart,
           lag(seen_at) OVER (PARTITION BY setting_name ORDER BY change_id) AS previous_seen_at
    FROM collect.store_setting_changes
    WHERE ($2::text IS NULL OR lower(setting_name) = lower($2::text))
)
SELECT change_id, seen_at, conf_load_time, setting_name, unit, old_value, new_value, old_source, new_source,
       old_sourcefile, new_sourcefile, old_sourceline, new_sourceline, old_pending_restart, new_pending_restart
FROM h
WHERE seen_at >= $1
  AND NOT (old_value IS NOT DISTINCT FROM new_value
           AND old_pending_restart IS NOT DISTINCT FROM new_pending_restart
           AND " + StoredFlipSql + @")
  AND NOT (old_value IS NOT DISTINCT FROM new_value
           AND old_pending_restart IS DISTINCT FROM new_pending_restart
           AND (old_source IS NOT DISTINCT FROM new_source OR " + StoredFlipSql + @")
           AND (NOT coalesce(conf_load_time > previous_seen_at, true)
                OR NOT coalesce(new_pending_restart, false)
                OR new_source IS NOT DISTINCT FROM 'command line'))
ORDER BY seen_at DESC, change_id DESC
LIMIT $3";

    /// <summary>Reads the store's settings and redacts the values a secret can hide in.</summary>
    public static async Task<IReadOnlyList<StoreSettingReading>> ReadSettingsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var readings = new List<StoreSettingReading>();
        await using var command = new NpgsqlCommand(ReadSettingsSql, connection) { CommandTimeout = CaptureTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var name = reader.GetString(0);
            readings.Add(new StoreSettingReading(
                name,
                PgSettingRedactor.Redact(name, reader.IsDBNull(1) ? null : reader.GetString(1)),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                reader.IsDBNull(6) ? null : reader.GetBoolean(6)));
        }

        return readings;
    }

    /// <summary>
    /// One capture: read the settings, compare them with the last captured state, write a change row for each that moved, refresh the state, and prune
    /// rows past the retention when the pass wrote one. The first capture on a store writes only the baseline.
    /// </summary>
    public static async Task<StoreSettingCapture> CaptureAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var readings = await ReadSettingsAsync(connection, cancellationToken);
        return await CaptureAsync(connection, readings, cancellationToken);
    }

    /// <summary>The write half of <see cref="CaptureAsync(NpgsqlConnection, CancellationToken)"/>, over readings the caller took.</summary>
    public static async Task<StoreSettingCapture> CaptureAsync(NpgsqlConnection connection, IReadOnlyList<StoreSettingReading> readings, CancellationToken cancellationToken)
    {
        StoreSettingCapture result;
        await using (var command = new NpgsqlCommand(CaptureSql, connection) { CommandTimeout = CaptureTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = readings.Select(r => r.Name).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = readings.Select(r => r.Setting).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = readings.Select(r => r.Unit).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = readings.Select(r => r.Source).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = readings.Select(r => r.SourceFile).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = readings.Select(r => r.SourceLine).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, Value = readings.Select(r => r.PendingRestart).ToArray() });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            result = new StoreSettingCapture(reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetInt32(3));
        }

        if (result.Changes > 0)
        {
            await using var retention = new NpgsqlCommand(RetentionDeleteSql, connection) { CommandTimeout = CaptureTimeoutSeconds };
            retention.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-RetentionDays), DateTimeKind.Unspecified) });
            await retention.ExecuteNonQueryAsync(cancellationToken);
        }

        return result;
    }
}
