// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the stored <c>pg_settings</c> snapshots (#2658): the server's configuration as of the newest snapshot, and the changes between consecutive snapshots.
/// <para>Session-scoped rows are excluded here and not at collection. A row whose <c>source</c> is <c>client</c> or <c>session</c> describes the
/// collector's own connection, and the collector stores them so the evidence stays recoverable. Reporting one as a CHANGE would announce a configuration
/// change nobody made, because the collector reconnects with a different <c>application_name</c>.</para>
/// </summary>
public static class DarlingPgServerConfigReader
{
    /// <summary>
    /// The <c>source</c> values that describe THIS connection rather than the server. A list of what to exclude and not of what to keep, because
    /// PostgreSQL adds source values between majors and an unknown one is more likely a real server source.
    /// <para>Spelled out inline in both statements and not substituted, so <c>DarlingPgReadSqlParsesLiveTests</c> can run parse analysis on the SQL
    /// constants. <c>PgServerConfigTests</c> asserts both statements contain <c>NOT IN (</c> plus this exact string.</para>
    /// </summary>
    public const string SessionScopedSources = "'client', 'session', 'override'";

    public readonly record struct PgConfigRow(
        string Name,
        string? Setting,
        string? Unit,
        string? Category,
        string? Context,
        string? Source,
        string? BootValue,
        string? ResetValue,
        string? SourceFile,
        int SourceLine,
        bool PendingRestart,
        string? ShortDescription,
        bool IsDefault,
        /* #3653 (from #3541 A10): the snapshot's own clock, carried ON THE ROW so get_pg_server_config can say
           when its answer was captured without a second MAX() read that could stamp the NEXT collection.
           Every row of one call carries the same instant — the WHERE pins the newest collection_time — so
           the tool reads it off rows[0]. Naive UTC, the store's timestamp discipline. */
        DateTime CollectionTimeUtc);

    /// <summary>
    /// The paged current-config read: the rows the caller's cap admitted, and the ONE figure the page cannot supply, how many settings of the whole
    /// snapshot are not at their default (#3653, #3541 A3). <see cref="SnapshotNonDefaultCount"/> is computed on the same statement above the <c>LIMIT</c>,
    /// so it is the same number at every page size. The MCP tool asks for <c>limit + 1</c> rows to OBSERVE truncation.
    /// </summary>
    public sealed record PgConfigPage(List<PgConfigRow> Rows, int SnapshotNonDefaultCount);

    /// <summary>
    /// One row of the change feed. A server-wide row has <see cref="DatabaseName"/> and <see cref="RoleName"/> NULL and
    /// kind <c>changed</c>. An override row (#3937) has a scope name, kind <c>changed</c>, <c>set</c> or <c>reset</c>, and no
    /// unit, context or description. <see cref="PlatformResized"/> and <see cref="PlatformResizeUndecided"/> (#9500) are
    /// set in C#, never by SQL.
    /// </summary>
    public readonly record struct PgConfigChangeRow(
        DateTime ChangedAtUtc,
        string Name,
        string? OldValue,
        string? NewValue,
        string? Unit,
        string? Context,
        string? Source,
        string? ShortDescription,
        string? DatabaseName = null,
        string? RoleName = null,
        string ChangeKind = PgConfigChangeKind.Changed,
        bool PlatformResized = false,
        bool PlatformResizeUndecided = false);

    /// <summary>The three <see cref="PgConfigChangeRow.ChangeKind"/> spellings, as <see cref="ScopedConfigChangesSql"/>
    /// projects them (#3937).</summary>
    public static class PgConfigChangeKind
    {
        public const string Changed = "changed";
        public const string Set = "set";
        public const string Reset = "reset";
    }

    /// <summary>
    /// #3974: the lower bounds every <c>pg_server_config</c> TOOL read runs with, in order: the day before now, then no bound. Mirrors
    /// <c>PgTargetFactCollector.ConfigSnapshotLowerBounds</c> (#3928). These reads have no window, so the day counts back from the call. Bounding the
    /// anchor's <c>MAX(collection_time)</c> and the outer scan lets TimescaleDB plan one or two chunks and not the retained year (4.0-8.3 s cold unbounded,
    /// 0.6-21 ms bounded). The fallback keeps a target whose config collector has been dark for a day answering with its newest snapshot.
    /// </summary>
    internal static DateTime[] ConfigSnapshotLowerBounds(DateTime nowUtc) =>
        [DateTime.SpecifyKind(nowUtc - TimeSpan.FromHours(24), DateTimeKind.Unspecified), DateTime.MinValue];

    /// <summary>
    /// #7409: the default in the same base as <c>setting</c>. PostgreSQL shows <c>log_file_mode</c>, <c>unix_socket_permissions</c> and
    /// <c>data_directory_mode</c> in octal (<c>0640</c>) but reports <c>boot_val</c> in decimal (<c>384</c>). Converted in the reply statement so stored rows
    /// read right and the web page, tool and viewer agree. Four octal digits like <c>%04o</c>.
    /// </summary>
    public const string DefaultAsSettingSql = """
        CASE WHEN c.name IN ('log_file_mode', 'unix_socket_permissions', 'data_directory_mode')
                  AND c.boot_val ~ '^[0-9]{1,4}$'
             THEN lpad((((c.boot_val::int / 512) % 8) * 1000
                        + ((c.boot_val::int / 64) % 8) * 100
                        + ((c.boot_val::int / 8) % 8) * 10
                        + (c.boot_val::int % 8))::text, 4, '0')
             ELSE c.boot_val
        END
        """;

    /// <summary>
    /// #7409: true when the setting is not at its default. A source other than <c>default</c> is necessary (PostgreSQL's own verdict keeps
    /// <c>archive_command</c> and <c>commit_timestamp_buffers</c> default) but not enough: a setting written to the configuration file at the compiled-in
    /// value (<c>max_connections</c> 100, which <c>initdb</c> writes) is not a difference. Compared as text after <see cref="DefaultAsSettingSql"/>'s
    /// conversion, and NULL and '' are the same here.
    /// </summary>
    public const string DiffersFromDefaultSql = $$"""
        (coalesce(c.source, 'default') <> 'default'
         AND coalesce(c.setting, '') <> coalesce({{DefaultAsSettingSql}}, ''))
        """;

    /// <summary>
    /// The newest snapshot, session-scoped rows removed. Anchored on <c>MAX(collection_time)</c>, not a time window,
    /// which would miss an hourly collector's last run.
    /// <para>#3974: bounded below by <see cref="ConfigSnapshotLowerBounds"/> (a day first). Both scans carry
    /// <c>collection_time >= $4</c>: the outer <c>collection_time = (...)</c> excludes chunks only at run time.</para>
    /// <para>The default-view filter (<c>$2</c>) is in the statement so <c>LIMIT</c> cuts the filtered population and
    /// <c>truncated</c> means something (#3653, #3541). A pending-restart row is always in the default view.</para>
    /// <para>The non-default count is a window aggregate evaluated before <c>LIMIT</c> (#3613), so any row carries it.</para>
    /// </summary>
    public const string CurrentConfigSql = $$"""
        SELECT
            c.name,
            c.setting,
            c.unit,
            c.category,
            c.context,
            c.source,
            {{DefaultAsSettingSql}} AS boot_val,
            c.reset_val,
            c.sourcefile,
            coalesce(c.sourceline, 0),
            coalesce(c.pending_restart, false),
            c.short_desc,
            /* PostgreSQL's source decides first, and boot_val only decides among the rows source says were
                set (#7409). A text comparison alone invents non-defaults on a server nobody has configured.
                Measured: data_directory_mode reports setting '0700' against boot_val '448', the same value
                in octal and decimal; archive_command reports '(disabled)' against an empty boot_val, which
                is a display convention rather than a value; commit_timestamp_buffers reports 32 against a
                boot_val of 0, because 0 means auto-tune and the server resolved it at startup. All three
                have source = 'default', so the comparison never reaches them. Source alone is no longer
                enough either: a value written into the file at the compiled-in default has source
                'configuration file' and is not a difference. See DiffersFromDefaultSql. */
            NOT {{DiffersFromDefaultSql}} AS is_default,
            /* #3653: the stamp, on the row statement (see PgConfigRow.CollectionTimeUtc). */
            c.collection_time,
            /* #3653: the SNAPSHOT's non-default count, on the row statement and above the LIMIT, so the tool
               has a figure about the server rather than about the page (see PgConfigPage). */
            COUNT(*) FILTER (WHERE {{DiffersFromDefaultSql}}) OVER ()::int AS snapshot_non_default_count
        FROM pg_server_config AS c
        WHERE c.server_id = $1
        AND   c.collection_time >= $4
        AND   c.collection_time = (
                  SELECT MAX(collection_time)
                  FROM pg_server_config
                  WHERE server_id = $1
                  AND   collection_time >= $4)
        AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
        /* V138 (#3691): the SERVER-WIDE population. pg_server_config also holds the per-database and
           per-role overrides now, and this read is the one an operator reads as "the server's
           configuration" - a work_mem override on one database appearing in it as a second work_mem row
           would read as two conflicting server settings, and the ordering (pending first, then non-default,
           then name) would interleave them. The overrides are published separately, by the
           database_overrides section get_pg_server_config gained from OverrideSql below. Only the outer
           select needs the predicate: the MAX(collection_time) subquery above is per SERVER, not per name,
           so an override row cannot move the anchor. */
        AND   c.database_name IS NULL
        AND   c.role_name IS NULL
        /* #12642: an older snapshot also holds ALTER ROLE ALL SET as a second server-wide row, source
           'database' with no vartype (pg_settings always has one). */
        AND   NOT (coalesce(c.source, '') = 'database' AND c.vartype IS NULL)
        /* #3653: the default view's population, decided here rather than after the cut. */
        AND   ($2::boolean
               OR coalesce(c.source, 'default') <> 'default'
               OR coalesce(c.pending_restart, false))
        /* Non-default first: 415 settings sorted alphabetically is a dump, not an answer. pending_restart
           outranks even that, because it is the one row that says the file and the running server
           disagree. Then (#7409) the settings whose value differs from the default, then the ones pinned in a
           file at the default value (visible after the real differences, since somebody may have pinned one on
           purpose), then the rest. */
        ORDER BY coalesce(c.pending_restart, false) DESC,
                 CASE WHEN {{DiffersFromDefaultSql}} THEN 0
                      WHEN coalesce(c.source, 'default') <> 'default' THEN 1
                      ELSE 2 END,
                 lower(c.name), c.name
        LIMIT $3
        """;

    /// <summary>How far before a change window its baseline capture is looked for.</summary>
    public static readonly TimeSpan BaselineReach = TimeSpan.FromDays(7);

    /// <summary>
    /// Value changes between consecutive snapshots, newest first. <c>LAG</c> over the per-setting series, so a row appears only where the value moved.
    /// <para>A setting that APPEARS is not a change: <c>LAG</c> is NULL for the first snapshot of every setting, and reporting "changed from nothing to 4MB"
    /// would fabricate hundreds of changes after an upgrade and again for each extension whose GUCs appear on load. The <c>prev IS NOT NULL</c> guard prevents it.</para>
    /// </summary>
    public const string ConfigChangesSql = """
        WITH ordered AS (
            SELECT
                c.collection_time,
                c.name,
                c.setting,
                c.unit,
                c.context,
                c.source,
                c.short_desc,
                LAG(c.setting) OVER (PARTITION BY c.name ORDER BY c.collection_time) AS prev_setting,
                LAG(c.collection_time) OVER (PARTITION BY c.name ORDER BY c.collection_time) AS prev_time,
                LAG(c.source) OVER (PARTITION BY c.name ORDER BY c.collection_time) AS prev_source
            FROM pg_server_config AS c
            WHERE c.server_id = $1
            /* From the newest capture before the window ($5 is how far back to look), which the first one inside it is compared with. */
            AND   c.collection_time >= $5
            AND   c.collection_time >= coalesce((
                      SELECT max(b.collection_time)
                      FROM pg_server_config AS b
                      WHERE b.server_id = $1
                      AND   b.collection_time < $2
                      AND   b.collection_time >= $5), $2)
            AND   c.collection_time <= $3
            AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
            /* V138 (#3691): server-wide rows only, and here the reason is the WINDOW FUNCTION rather than a
               dictionary. LAG partitions by name alone, so an override row for the same setting would land
               in the server-wide row's partition and the ordering between two rows sharing a
               collection_time is arbitrary - every snapshot would then manufacture a change from the
               server value to the override's and back. This read answers what the SERVER's value did; the
               overrides' own changes - a value moving, and also an override being SET or RESET, which no
               per-key LAG can see - are ScopedConfigChangesSql's (#3937), a separate statement so this one's
               rows and their order stay exactly what they were. */
            AND   c.database_name IS NULL
            AND   c.role_name IS NULL
            /* #12642: the second ALTER ROLE ALL row of an older snapshot, see CurrentConfigSql. Left in, it
               and the setting's own row swap places and each swap reads as a change. */
            AND   NOT (coalesce(c.source, '') = 'database' AND c.vartype IS NULL)
        )
        SELECT
            collection_time,
            name,
            prev_setting,
            setting,
            unit,
            context,
            source,
            short_desc
        FROM ordered
        WHERE prev_time IS NOT NULL
        AND   collection_time >= $2
        AND   setting IS DISTINCT FROM prev_setting
        /* #12642: beside the second ALTER ROLE ALL row, an older snapshot could hold the collector's own role or
           database value where a newer one holds the ALTER ROLE ALL value. That is the collector reading it
           differently, not a change. With no second row in the previous snapshot the move is a real one. */
        AND   NOT (coalesce(source, '') = 'global'
                   AND coalesce(prev_source, '') IN ('database', 'user', 'database user')
                   AND EXISTS (
                       SELECT 1
                       FROM pg_server_config AS older
                       WHERE older.server_id = $1
                       AND   older.collection_time = ordered.prev_time
                       AND   older.name = ordered.name
                       AND   older.database_name IS NULL
                       AND   older.role_name IS NULL
                       AND   older.source = 'database'
                       AND   older.vartype IS NULL))
        ORDER BY collection_time DESC, name
        LIMIT $4
        """;

    /// <summary>
    /// Per-database and per-role override changes (#3937, V138): <c>changed</c>, <c>set</c> and <c>reset</c>, newest first.
    /// <para>Separate from <see cref="ConfigChangesSql"/>, whose text is pinned.</para>
    /// <para>Not LAG per scope: a new override is a first row and a removed one is an absent row. So this pairs each
    /// snapshot instant with the previous one and compares overrides across the pair. The instants come off the whole
    /// table so a snapshot with no override rows can still pair for a reset.</para>
    /// <para>Overrides already present when collection began are not SETs: a SET needs a previous snapshot at or after
    /// V138's <c>applied_at</c>. With no V138 stamp the compare is NULL and reports no SETs.</para>
    /// <para>Both snapshots of a pair are inside <c>[$2, $3]</c>. An override's <c>source</c> is the collector's own stamp,
    /// so the session-scoped filter is not repeated.</para>
    /// </summary>
    public const string ScopedConfigChangesSql = """
        WITH snapshots AS (
            SELECT
                s.collection_time,
                LAG(s.collection_time) OVER (ORDER BY s.collection_time) AS prev_time
            FROM (
                SELECT DISTINCT c.collection_time
                FROM pg_server_config AS c
                WHERE c.server_id = $1
                AND   c.collection_time >= $5
                AND   c.collection_time >= coalesce((
                          SELECT max(b.collection_time)
                          FROM pg_server_config AS b
                          WHERE b.server_id = $1
                          AND   b.collection_time < $2
                          AND   b.collection_time >= $5), $2)
                AND   c.collection_time <= $3
            ) AS s
        ),
        overrides AS (
            SELECT
                c.collection_time,
                c.name,
                c.database_name,
                c.role_name,
                c.setting,
                c.source
            FROM pg_server_config AS c
            WHERE c.server_id = $1
            AND   c.collection_time >= $5
            AND   c.collection_time <= $3
            AND   (c.database_name IS NOT NULL OR c.role_name IS NOT NULL)
            AND   c.name IS NOT NULL
        )
        SELECT
            cur.collection_time,
            cur.name,
            cur.database_name,
            cur.role_name,
            prev.setting AS prev_setting,
            cur.setting,
            cur.source,
            CASE WHEN prev.name IS NULL THEN 'set' ELSE 'changed' END AS change_kind
        FROM overrides AS cur
        JOIN snapshots AS s
          ON s.collection_time = cur.collection_time
        LEFT JOIN overrides AS prev
          ON prev.collection_time = s.prev_time
         AND prev.name = cur.name
         AND prev.database_name IS NOT DISTINCT FROM cur.database_name
         AND prev.role_name IS NOT DISTINCT FROM cur.role_name
        WHERE s.prev_time IS NOT NULL
        AND   s.collection_time >= $2
        AND   (   (prev.name IS NOT NULL AND prev.setting IS DISTINCT FROM cur.setting)
               OR (prev.name IS NULL
                   AND s.prev_time >= (SELECT v.applied_at
                                       FROM darling_schema_version AS v
                                       WHERE v.version = 138)))
        UNION ALL
        SELECT
            s.collection_time,
            prev.name,
            prev.database_name,
            prev.role_name,
            prev.setting AS prev_setting,
            NULL::text AS setting,
            prev.source,
            'reset' AS change_kind
        FROM overrides AS prev
        JOIN snapshots AS s
          ON s.prev_time = prev.collection_time
        WHERE s.collection_time >= $2
        AND   NOT EXISTS (
                  SELECT 1
                  FROM overrides AS cur
                  WHERE cur.collection_time = s.collection_time
                  AND   cur.name = prev.name
                  AND   cur.database_name IS NOT DISTINCT FROM prev.database_name
                  AND   cur.role_name IS NOT DISTINCT FROM prev.role_name)
        ORDER BY collection_time DESC, name, database_name NULLS FIRST, role_name NULLS FIRST
        LIMIT $4
        """;

    /// <summary>The rows alone, every setting included — the WPF Viewer's grid, which filters for itself
    /// and has no column for the snapshot count.</summary>
    public static async Task<List<PgConfigRow>> GetCurrentConfigAsync(
        NpgsqlDataSource postgres, int serverId, int limit, CancellationToken cancellationToken = default) =>
        (await GetCurrentConfigPageAsync(postgres, serverId, limit, includeDefaults: true, cancellationToken)).Rows;

    /// <summary>
    /// The paged read (#3653): up to <paramref name="limit"/> rows of the population <paramref name="includeDefaults"/> selects, pending-restart first,
    /// then non-default, then by name, and the whole snapshot's non-default count. The MCP tool passes <c>limit + 1</c> to observe truncation.
    /// </summary>
    public static async Task<PgConfigPage> GetCurrentConfigPageAsync(
        NpgsqlDataSource postgres, int serverId, int limit, bool includeDefaults,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgConfigRow>();
        var snapshotNonDefaultCount = 0;

        /* #3974: the day first, and every retained snapshot only when that found nothing. */
        foreach (var lowerBound in ConfigSnapshotLowerBounds(DateTime.UtcNow))
        {
            rows.Clear();
            snapshotNonDefaultCount = 0;
            await using var command = postgres.CreateCommand(CurrentConfigSql);
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(includeDefaults);
            command.Parameters.AddWithValue(limit);
            command.Parameters.AddWithValue(lowerBound);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                /* Identical on every row (OVER () with no partition); the last write wins with the same number. */
                snapshotNonDefaultCount = reader.GetInt32(14);
                rows.Add(new PgConfigRow(
                    reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.IsDBNull(8) ? null : reader.GetString(8),
                    reader.GetInt32(9),
                    reader.GetBoolean(10),
                    reader.IsDBNull(11) ? null : reader.GetString(11),
                    !reader.IsDBNull(12) && reader.GetBoolean(12),
                    reader.GetDateTime(13)));
            }

            if (rows.Count > 0) break;
        }

        return new PgConfigPage(rows, snapshotNonDefaultCount);
    }

    /// <summary>
    /// One per-database or per-role override in the newest snapshot (#3691, V138). Both scope fields are nullable: an
    /// override sets a database, a role, or both. A row with neither is server-wide and excluded.
    /// <para><see cref="CollectionTime"/> is the snapshot the row came from (the page's <c>captured_at</c>).</para>
    /// </summary>
    public readonly record struct PgConfigOverrideRow(
        string? DatabaseName,
        string? RoleName,
        string Name,
        string? Setting,
        DateTime CollectionTime);

    /// <summary>
    /// The newest snapshot's per-database and per-role overrides (#3691, V138), the only read that asks for them.
    /// <para>Separate from <see cref="CurrentConfigSql"/>: an override's key is scope plus name, so mixing them would put
    /// two <c>work_mem</c> rows on one page. Anchored on its own <c>MAX(collection_time)</c> so retention cannot remove a
    /// threaded instant. An override row's <c>source</c> is the scope spelling, so there is no session filter.</para>
    /// <para>#3974: the anchor is a one-row CTE bound to <c>$2</c> and LEFT JOINed to the rows, so the statement always
    /// returns its <c>collection_time</c> (with NULL override columns when there are none). <see cref="GetOverridesAsync"/>
    /// uses it to tell "no snapshot in the day" (retry wider) from "zero overrides". $1 server_id, $2 lower bound.</para>
    /// </summary>
    public const string OverrideSql = """
        WITH anchor AS (
            SELECT MAX(collection_time) AS collection_time
            FROM pg_server_config
            WHERE server_id = $1
            AND   collection_time >= $2
        )
        SELECT
            a.collection_time AS anchor_time,
            c.database_name,
            c.role_name,
            c.name,
            c.setting
        FROM anchor AS a
        LEFT JOIN pg_server_config AS c
               ON c.server_id = $1
              AND c.collection_time = a.collection_time
              AND c.collection_time >= $2
              AND (c.database_name IS NOT NULL OR c.role_name IS NOT NULL)
              AND c.name IS NOT NULL
        ORDER BY c.database_name NULLS LAST, c.role_name NULLS LAST, c.name
        """;

    /// <summary>
    /// The newest snapshot's overrides (#3691). Empty when the cluster has no <c>pg_db_role_setting</c> row and for any snapshot before V138. The tool
    /// publishes that as the ABSENCE of its section and not an empty list, since both cases are honestly reported by saying nothing.
    /// </summary>
    public static async Task<List<PgConfigOverrideRow>> GetOverridesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgConfigOverrideRow>();

        /* #3974: the day first, and every retained snapshot only when THAT bound found no snapshot at all —
           never merely when it found zero overrides, which is the common case (see OverrideSql's remark). */
        foreach (var lowerBound in ConfigSnapshotLowerBounds(DateTime.UtcNow))
        {
            rows.Clear();
            var anchorFound = false;
            await using var command = postgres.CreateCommand(OverrideSql);
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(lowerBound);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(0))
                {
                    continue; // no snapshot in this bound at all
                }

                anchorFound = true;
                if (reader.IsDBNull(3))
                {
                    continue; // a snapshot exists, but this phantom row (the LEFT JOIN's unmatched side) has no override
                }

                rows.Add(new PgConfigOverrideRow(
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    reader.GetDateTime(0)));
            }

            if (anchorFound) break;
        }

        return rows;
    }

    /// <summary>
    /// #9500: for each server-wide change (<c>$2</c> names, <c>$3</c> times), the <c>postmaster_start_time</c> from the
    /// newest <c>pg_write_stats</c> row at or before the previous snapshot and the earliest at or after the change.
    /// Equal times prove no restart between them. A start time is NULL without a row or before V139. The fifth column is
    /// the time of the row after the move, NULL when none exists yet (undecided, not a restart).
    /// </summary>
    public const string PlatformResizeProbeSql = """
        SELECT
            cand.name,
            cand.changed_at,
            ws_prev.postmaster_start_time,
            ws_new.postmaster_start_time,
            ws_new.collection_time
        FROM unnest($2::text[], $3::timestamp[]) AS cand(name, changed_at)
        CROSS JOIN LATERAL
        (
            SELECT c.collection_time
            FROM pg_server_config AS c
            WHERE c.server_id = $1
            AND   c.name = cand.name
            AND   c.collection_time < cand.changed_at
            AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
            AND   c.database_name IS NULL
            AND   c.role_name IS NULL
            AND   NOT (coalesce(c.source, '') = 'database' AND c.vartype IS NULL)
            ORDER BY c.collection_time DESC
            LIMIT 1
        ) AS prev
        LEFT JOIN LATERAL
        (
            SELECT w.postmaster_start_time
            FROM pg_write_stats AS w
            WHERE w.server_id = $1
            AND   w.collection_time <= prev.collection_time
            ORDER BY w.collection_time DESC
            LIMIT 1
        ) AS ws_prev ON true
        LEFT JOIN LATERAL
        (
            SELECT w.postmaster_start_time, w.collection_time
            FROM pg_write_stats AS w
            WHERE w.server_id = $1
            AND   w.collection_time >= cand.changed_at
            ORDER BY w.collection_time ASC
            LIMIT 1
        ) AS ws_new ON true
        """;

    /// <summary>
    /// A setting is resized by the platform (#9500) when an Aurora PostgreSQL <c>postmaster</c> setting moves with no
    /// restart: the start times before and after are known and equal (<see cref="PostmasterRestart.BothKnownAndEqual"/>).
    /// With no write-stats row after the move yet it is undecided (<see cref="PgConfigChangeRow.PlatformResizeUndecided"/>)
    /// and Change Watch reads it again.
    /// </summary>
    private static async Task<List<PgConfigChangeRow>> MarkPlatformResizedAsync(
        NpgsqlDataSource postgres, int serverId, List<PgConfigChangeRow> serverWide, CancellationToken cancellationToken)
    {
        var candidates = new List<int>();
        for (var i = 0; i < serverWide.Count; i++)
        {
            if (string.Equals(serverWide[i].Context, "postmaster", StringComparison.Ordinal))
            {
                candidates.Add(i);
            }
        }

        if (candidates.Count == 0 || !await DarlingPgIoReader.IsAuroraTargetAsync(postgres, serverId, cancellationToken))
        {
            return serverWide;
        }

        var names = new string[candidates.Count];
        var times = new DateTime[candidates.Count];
        for (var i = 0; i < candidates.Count; i++)
        {
            names[i] = serverWide[candidates[i]].Name;
            times[i] = DateTime.SpecifyKind(serverWide[candidates[i]].ChangedAtUtc, DateTimeKind.Unspecified);
        }

        var resized = new HashSet<(string Name, DateTime At)>();
        var undecided = new HashSet<(string Name, DateTime At)>();
        await using (var command = postgres.CreateCommand(PlatformResizeProbeSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = names });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = times });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                DateTime? previousStart = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
                DateTime? afterStart = reader.IsDBNull(3) ? null : reader.GetDateTime(3);
                if (PostmasterRestart.BothKnownAndEqual(previousStart, afterStart))
                {
                    resized.Add((reader.GetString(0), reader.GetDateTime(1)));
                }
                else if (previousStart is not null && reader.IsDBNull(4))
                {
                    undecided.Add((reader.GetString(0), reader.GetDateTime(1)));
                }
            }
        }

        foreach (var i in candidates)
        {
            var key = (serverWide[i].Name, serverWide[i].ChangedAtUtc);
            if (resized.Contains(key))
            {
                serverWide[i] = serverWide[i] with { PlatformResized = true };
            }
            else if (undecided.Contains(key))
            {
                serverWide[i] = serverWide[i] with { PlatformResizeUndecided = true };
            }
        }

        return serverWide;
    }

    /// <summary>
    /// The change feed (#3937): the server-wide read and the scoped read, each capped at <paramref name="limit"/>, merged newest first. At one
    /// <c>collection_time</c> the server-wide rows come first (by name) and the override rows after (by name, database, role). Each statement is asked for the
    /// full <paramref name="limit"/> because the merged first <paramref name="limit"/> can come entirely from either one, so the tool's <c>limit + 1</c>
    /// over-fetch observes truncation over the union.
    /// <para>Only changes at or after <paramref name="startUtc"/> come back. The first capture inside the window is compared with the newest
    /// one before it, looked for no further back than <paramref name="baselineReach"/> (default <see cref="BaselineReach"/>).</para>
    /// </summary>
    public static Task<List<PgConfigChangeRow>> GetConfigChangesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        GetConfigChangesAsync(postgres, serverId, startUtc, endUtc, limit, BaselineReach, cancellationToken);

    /// <summary>The same feed with its own baseline look-back: zero reads nothing before <paramref name="startUtc"/>.</summary>
    public static async Task<List<PgConfigChangeRow>> GetConfigChangesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, TimeSpan baselineReach,
        CancellationToken cancellationToken = default)
    {
        var floorUtc = startUtc - baselineReach;
        var serverWide = await ReadChangesAsync(postgres, ConfigChangesSql, scoped: false, serverId, startUtc, endUtc, limit, floorUtc, cancellationToken);
        serverWide = await MarkPlatformResizedAsync(postgres, serverId, serverWide, cancellationToken);
        var scoped = await ReadChangesAsync(postgres, ScopedConfigChangesSql, scoped: true, serverId, startUtc, endUtc, limit, floorUtc, cancellationToken);
        if (scoped.Count == 0)
        {
            return serverWide;
        }

        var merged = new List<PgConfigChangeRow>(Math.Min(limit, serverWide.Count + scoped.Count));
        int w = 0, s = 0;
        while (merged.Count < limit && (w < serverWide.Count || s < scoped.Count))
        {
            var takeServerWide = s >= scoped.Count
                || (w < serverWide.Count && serverWide[w].ChangedAtUtc >= scoped[s].ChangedAtUtc);
            merged.Add(takeServerWide ? serverWide[w++] : scoped[s++]);
        }

        return merged;
    }

    private static async Task<List<PgConfigChangeRow>> ReadChangesAsync(
        NpgsqlDataSource postgres, string sql, bool scoped, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        DateTime floorUtc, CancellationToken cancellationToken)
    {
        var rows = new List<PgConfigChangeRow>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then converts these naive columns at the store session's
           TimeZone, which silently empties the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(floorUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(scoped
                /* ScopedConfigChangesSql: collection_time, name, database_name, role_name, prev_setting,
                   setting, source, change_kind. */
                ? new PgConfigChangeRow(
                    reader.GetDateTime(0),
                    reader.GetString(1),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    Unit: null,
                    Context: null,
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    ShortDescription: null,
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.GetString(7))
                : new PgConfigChangeRow(
                    reader.GetDateTime(0),
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return rows;
    }
}
