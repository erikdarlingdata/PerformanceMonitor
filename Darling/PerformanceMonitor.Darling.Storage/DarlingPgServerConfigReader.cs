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
    /// One row of the change feed. A server-wide row has <see cref="DatabaseName"/> and <see cref="RoleName"/> both NULL and <see cref="ChangeKind"/>
    /// <c>changed</c>, the only kind that read can observe (an appearing setting is not reported and a pg_settings row never disappears). An override
    /// row (#3937) carries at least one scope name and one of <c>changed</c>, <c>set</c> (<see cref="OldValue"/> NULL) or <c>reset</c>
    /// (<see cref="NewValue"/> NULL), and no unit, context or description. <see cref="PlatformResized"/> and <see cref="PlatformResizeUndecided"/>
    /// (#9500) are set in C# by <see cref="GetConfigChangesAsync"/>, never by the SQL.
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
    /// The newest snapshot, session-scoped rows removed. Anchored on <c>MAX(collection_time)</c> for the server and not on the last N hours: a configuration
    /// read is the state now, and an hours filter would return NOTHING for a server whose hourly collector last ran just outside it.
    /// <para>#3974: bounded below by <see cref="ConfigSnapshotLowerBounds"/>, day first. Both the anchor and the outer scan carry
    /// <c>collection_time >= $4</c>, since the outer <c>collection_time = (...)</c> excludes chunks only at run time. <see cref="GetCurrentConfigPageAsync"/>
    /// falls back to every retained snapshot only when the day returned no rows.</para>
    /// <para>The default-view filter is IN the statement (#3653, #3541 A3/A13). <c>$2</c> is the tool's <c>include_defaults</c>. When false the
    /// population is the settings somebody chose plus any row waiting on a restart, and the <c>LIMIT</c> cuts THAT population, so <c>truncated</c> is
    /// not true on nearly every call (several hundred parameters against a default limit of 100). A pending-restart row stays in the default view
    /// whatever its <c>source</c>, since it says the file and the running server disagree.</para>
    /// <para>The snapshot's non-default count rides on the row statement. <c>COUNT(*) FILTER (WHERE ...) OVER ()</c> is evaluated BEFORE <c>ORDER BY</c>
    /// and <c>LIMIT</c> (the #3613 idiom), so it is the same at any page size and with or without defaults. The reader takes it off any row.</para>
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
            AND   c.collection_time >= $2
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
    /// The per-database and per-role overrides' changes (#3937, V138): an override's value moving (<c>changed</c>), one SET where the previous snapshot
    /// had none (<c>set</c>), and one RESET so the next has none (<c>reset</c>). Newest first, capped at <c>$4</c>, same window parameters as
    /// <see cref="ConfigChangesSql"/>. <see cref="GetConfigChangesAsync"/> runs both and interleaves them by <c>collection_time</c>.
    /// <para>A second statement and not a UNION ALL: the server-wide read's rows and order are a published contract and its text is pinned (the LAG
    /// partition, the <c>prev_time</c> guard, both scope columns <c>IS NULL</c>, and the scope census's assertion that it never carries the positive arm).</para>
    /// <para>Not LAG per scope: an override appearing is a first row, which <c>prev_time IS NOT NULL</c> hides, and a removed override is an ABSENT row
    /// a window never visits. So this read walks the SERVER's snapshot sequence: <c>snapshots</c> pairs each instant in the window with the one before,
    /// and each override is compared across the pair. Present in both with a different <c>setting</c> is <c>changed</c>, only in the later one is
    /// <c>set</c> (<c>prev_setting</c> NULL), only in the earlier one is <c>reset</c> (<c>setting</c> NULL). The instants come off the whole table
    /// because a snapshot holding no override rows must still exist as the pair for a reset.</para>
    /// <para>Overrides present when the collector began reading them are baseline and not SETs. Snapshots before V138 carry no override rows, so the first
    /// one after would report every existing override as "set". A SET is reported only when the snapshot compared against was taken at or after
    /// <c>darling_schema_version.applied_at</c> for version 138. A store with no V138 stamp compares against NULL and reports no SETs. RESET and
    /// value changes need no cut.</para>
    /// <para>Bounded like the server-wide read: both snapshots of every pair are inside <c>[$2, $3]</c> (the window's first snapshot has no predecessor
    /// and reports nothing), and both <c>FROM</c>s ride <c>idx_pg_server_config_time</c>. The session-scoped <c>source</c> filter is not repeated, since an
    /// override row's <c>source</c> is the collector's own <c>database</c>, <c>role</c> or <c>database+role</c> stamp. No unit, context or description is projected.</para>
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
                AND   c.collection_time >= $2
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
            AND   c.collection_time >= $2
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
        WHERE NOT EXISTS (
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
    /// One per-database or per-role override in the newest snapshot (#3691, V138): its scope, the setting's name and the text value.
    /// <para>Both scope fields are nullable because <c>pg_db_role_setting</c> has three shapes: a database with no role (<c>ALTER DATABASE ... SET</c>),
    /// a role with no database, and both. A row with neither is a server-wide <c>pg_settings</c> row, which the read excludes.</para>
    /// <para><see cref="CollectionTime"/> is the snapshot the row came from, projected because every latest-anchored read projects its anchor.
    /// The live pin asserts it equals the page's <c>captured_at</c>.</para>
    /// </summary>
    public readonly record struct PgConfigOverrideRow(
        string? DatabaseName,
        string? RoleName,
        string Name,
        string? Setting,
        DateTime CollectionTime);

    /// <summary>
    /// The newest snapshot's per-database and per-role setting overrides (#3691, V138), the ONE read that asks for the rows every other
    /// <c>pg_server_config</c> read filters out.
    /// <para>A second statement and not a relaxed filter on <see cref="CurrentConfigSql"/>: an override has a different key (scope plus name), and mixing them
    /// would put two rows named <c>work_mem</c> on one page. It also keeps the existing counts counts of the server-wide population.</para>
    /// <para>Anchored on its own <c>MAX(collection_time)</c> subquery and not on an instant passed in, because a threaded instant could name a snapshot
    /// retention has since removed.</para>
    /// <para>No session-source exclusion: an override row's <c>source</c> is the collector's scope spelling. Ordered by scope then name so a tenant's
    /// overrides read together. <c>name</c> is NOT NULL asserted, since <c>split_part</c> cannot return NULL but the schema column is nullable.</para>
    /// <para>#3974: the anchor is bound like <see cref="CurrentConfigSql"/>'s but rides its OWN column and not the row count. Most servers have no overrides,
    /// so a fallback keyed on "returned rows" would run the unbounded read on nearly every call. The anchor is a one-row CTE (<c>MAX(collection_time)</c>
    /// bound to <c>$2</c>) LEFT JOINed to the override rows, so the statement always returns the anchor's <c>collection_time</c>, with a phantom row of
    /// NULL override columns when there are none. <see cref="GetOverridesAsync"/> reads that column to tell "no snapshot in the day" (retry wider) from
    /// "a snapshot with zero overrides" (done), and drops the phantom row. $1 server_id, $2 the lower bound.</para>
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
    /// #9500: for each server-wide change (<c>$2</c> names, <c>$3</c> the snapshot times that first reported the new value), the
    /// <c>postmaster_start_time</c> of the newest <c>pg_write_stats</c> row at or before the PREVIOUS snapshot of that setting, and of the EARLIEST row at
    /// or after the snapshot that reported the move. The previous snapshot is found as <see cref="ConfigChangesSql"/>'s <c>LAG</c> finds it. Two equal start
    /// times prove no restart between them however long the gap. A row comes back only when a previous snapshot exists. A start time is NULL when no
    /// <c>pg_write_stats</c> row exists on that side or it was written before V139. The fifth column is the time of the row after the move, NULL when none
    /// exists yet (undecided, not a restart).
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
    /// A setting is RESIZED BY THE PLATFORM (#9500) when a serverless PostgreSQL target's <c>postmaster</c> setting (<c>shared_buffers</c> follows the
    /// allocated capacity) moves with no restart. A <c>postmaster</c> setting takes effect only at a restart, so a move the server's start time says had
    /// none came from the platform. All three must hold: the target is Aurora PostgreSQL, the row's context is <c>postmaster</c>, and the start times before
    /// the previous snapshot and after the move are known and equal (<see cref="PostmasterRestart.BothKnownAndEqual"/>). The context decides, not a named list.
    /// When the earlier start is known and no write-stats row exists after the move yet, the row is UNDECIDED
    /// (<see cref="PgConfigChangeRow.PlatformResizeUndecided"/>): reported unflagged, and Change Watch reads it again on its next detect.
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
    /// </summary>
    public static async Task<List<PgConfigChangeRow>> GetConfigChangesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var serverWide = await ReadChangesAsync(postgres, ConfigChangesSql, scoped: false, serverId, startUtc, endUtc, limit, cancellationToken);
        serverWide = await MarkPlatformResizedAsync(postgres, serverId, serverWide, cancellationToken);
        var scoped = await ReadChangesAsync(postgres, ScopedConfigChangesSql, scoped: true, serverId, startUtc, endUtc, limit, cancellationToken);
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
        CancellationToken cancellationToken)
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
