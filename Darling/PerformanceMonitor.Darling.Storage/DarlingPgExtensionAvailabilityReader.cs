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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>pg_extension_availability</c> (#2545): the latest state of each extension, shared by the WPF tab and MCP (#2530).
/// <para>Monitoring-relevant extensions sort first, then by state.</para>
/// <para>Rows are databases times extensions, so a large host passes the row cap (#3425), and the state order then drops
/// non-relevant <c>installed</c> rows such as <c>plpgsql</c>, making install counts look complete.
/// <see cref="InstallCensusSql"/> and the <c>database_name</c> filter answer that.</para>
/// </summary>
public static class DarlingPgExtensionAvailabilityReader
{
    /// <summary>
    /// Whether the daily <c>pg_extension_availability</c> runs of a window read other databases of server <c>$1</c> but not <c>$2</c> (#13617).
    /// They fan out over the same Excluded Databases list as the other per-database collectors and store rows for every database they read.
    /// The runs are those in <c>$3</c> to <c>$4</c>, or with none there the newest of the two days before <c>$3</c>. False with no such run,
    /// for a collector that its schedule limits to named databases (the server's list, an empty one included, wins over the fleet's), and for a database that the server's database list did not hold yet at the
    /// window's start or at that newest run.
    /// </summary>
    public const string DatabaseNotReadInWindowSql = @"
WITH newest AS (
    SELECT MAX(e.collection_time) AS t
    FROM pg_extension_availability AS e
    WHERE e.server_id = $1
    AND   e.collection_time >= $3::timestamp - interval '2 days'
    AND   e.collection_time <= $4::timestamp
    AND   e.database_name IS NOT NULL
)
SELECT EXISTS (
    SELECT 1
    FROM newest AS n
    CROSS JOIN LATERAL (
        SELECT s.collection_time AS t
        FROM pg_database_stats AS s
        WHERE s.server_id = $1
        AND   s.collection_time >= $3::timestamp - interval '3 days'
        AND   s.collection_time <= LEAST(n.t, $3::timestamp)
        ORDER BY s.collection_time DESC
        LIMIT 1) AS listed
    JOIN pg_database_stats AS d
      ON  d.server_id = $1
      AND d.collection_time >= $3::timestamp - interval '3 days'
      AND d.collection_time = listed.t
      AND d.database_name = $2
    WHERE n.t IS NOT NULL
    AND   NOT EXISTS (
        SELECT 1
        FROM pg_extension_availability AS r
        WHERE r.server_id = $1
        AND   r.collection_time >= LEAST(n.t, $3::timestamp)
        AND   r.collection_time <= n.t
        AND   r.database_name = $2)
    AND   COALESCE(cardinality(COALESCE(
        (SELECT databases FROM config.config_collector_schedules
         WHERE collector_name = 'pg_extension_availability' AND server_id = $1),
        (SELECT databases FROM config.config_collector_schedules
         WHERE collector_name = 'pg_extension_availability' AND server_id IS NULL))), 0) = 0)";

    /// <summary>
    /// The database filter, normalised (blank becomes null, padding trimmed). The row read, install census and echoed scope
    /// must share this one definition (#3425).
    /// <para>Blank means every database: selecting an empty name returns none, which reads as no inventory.</para>
    /// </summary>
    public static string? NormalizeDatabaseFilter(string? databaseName) =>
        string.IsNullOrWhiteSpace(databaseName) ? null : databaseName.Trim();

    /// <param name="State"><c>installed</c>, <c>outdated</c>, <c>available</c>, or <c>absent</c>.</param>
    /// <param name="InstalledVersion">The version created in the connected database, not the cluster. Null means "not in the
    /// database we are connected to".</param>
    /// <param name="IsMonitoringRelevant">Whether this product can use it.</param>
    public sealed record PgExtensionRow(
        string? DatabaseName,
        string ExtensionName,
        string State,
        string? InstalledVersion,
        string? DefaultVersion,
        bool IsMonitoringRelevant,
        string? Comment,
        DateTime CaptureTime);

    /* DISTINCT ON (extension_name) ordered by collection_time DESC gives the newest row per extension in one
       pass - the standard PostgreSQL idiom, and cheaper than a correlated MAX per name on a hypertable.

       The outer ORDER BY re-sorts for reading, which the inner one cannot do: DISTINCT ON requires its
       database_name leads the distinct key (#2599). installed/outdated are read from pg_extension, which
       describes the CONNECTED database only, so one row per extension per SERVER would collapse databases
       that genuinely disagree and let collection_time pick the winner.

       ORDER BY to lead with the distinct key, so picking the newest and presenting in useful order are two
       different sorts and need the subquery. Same shape as DarlingPgPlanCaptureReadinessReader.

       State order is spelled as a CASE rather than left to alphabetical, which would give
       absent, available, installed, outdated - putting the thing you cannot fix above the thing you can.

       THE CONSEQUENCE OF THAT ORDER UNDER A CAP, which is #3425: `available` ranks first because it is the
       actionable state, so every non-relevant available row on every database sorts ahead of the
       non-relevant INSTALLED ones. Measured on a five-database Aurora 17 target, that is 93 available rows
       per database against exactly one installed (plpgsql), which lands plpgsql at rows 506-510 of 510. The
       ordering is right for reading and it is the reason a truncated response drops precisely the rows an
       install census needs, so this read owes the reader InstallCensusSql beside the rows rather than a
       differently-wrong sort. */
    public const string PgExtensionAvailabilitySql = $"""
        WITH {PgCurrentCapture.ExtensionsCte}
        SELECT database_name, extension_name, state, installed_version, default_version,
               is_monitoring_relevant, comment, collection_time
        FROM (
            SELECT DISTINCT ON (database_name, extension_name)
                   database_name, extension_name, state, installed_version, default_version,
                   is_monitoring_relevant, comment, collection_time
            FROM pg_extension_availability
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            /* THE DATABASE FILTER, and it is INSIDE the DISTINCT ON scope on purpose (#3425). Rows here are
               the product of databases and extension names, and one database's slice is ~102 rows - two
               orders of magnitude under the cap - so narrowing the population is what makes a host
               completable rather than pageable. Applied before the distinct rather than after it because
               the whole point is not to materialise the other databases' rows at all.

               NULL means every database, which is what every existing caller passes. */
            AND   ($5::text IS NULL OR database_name = $5::text)
            AND   collection_time > {PgCurrentCapture.CutSql}
            ORDER BY database_name, extension_name, collection_time DESC
        ) AS latest
        ORDER BY is_monitoring_relevant DESC,
                 CASE state
                     WHEN 'available' THEN 1
                     WHEN 'outdated'  THEN 2
                     WHEN 'installed' THEN 3
                     WHEN 'absent'    THEN 4
                     ELSE 5
                 END,
                 database_name, extension_name
        LIMIT $4
        """;

    /// <summary>
    /// One row of the install census: an extension and how many of this server's databases have it versus reported it (#3425).
    /// </summary>
    /// <param name="DatabasesTotal">Databases reported in the window, the denominator, repeated on every row.</param>
    /// <param name="ExtensionNameCount">Distinct extension names reported.</param>
    /// <param name="RowsAvailable">Stored (database, extension) pairs, counted: below the product after a partial
    /// collection.</param>
    /// <param name="ExtensionName">Null on the single row of a server with no stored rows, so denominators survive.</param>
    /// <param name="DatabasesReporting">Databases with a row for this extension, below <paramref name="DatabasesTotal"/> only
    /// when collection was uneven.</param>
    /// <param name="DatabasesInstalled">Databases where it is created at the default version.</param>
    /// <param name="DatabasesOutdated">Databases where it is older than the server offers, not counted in
    /// <paramref name="DatabasesInstalled"/>.</param>
    public readonly record struct PgExtensionInstallCensusRow(
        long DatabasesTotal,
        long ExtensionNameCount,
        long RowsAvailable,
        string? ExtensionName,
        long DatabasesReporting,
        long DatabasesInstalled,
        long DatabasesOutdated);

    /* THE INSTALL CENSUS, over the POPULATION and unaffected by any row limit (#3425) — the #3278 pattern
       applied to a read whose truncation drops the rows a census needs. An aggregated row cannot be
       truncated away while its siblings survive, which is exactly what happens to plpgsql in the row list.

       ONE ROW PER EXTENSION, not per (database, extension), so the payload is bounded by how many extension
       names the PostgreSQL build offers rather than by the tenant count — 102 on the measured fleet, and a
       figure that does not grow as databases are added. That is the property that makes this fit inside the
       cap on any host, and it is why it is safe to return uncapped: the row list's problem is a PRODUCT, and
       this is one of its factors.

       ONLY EXTENSIONS SOMEBODY CREATED, via the HAVING. An install census is about what is installed; the
       available-but-not-installed rows are the actionable ones and they already sort FIRST in the row list,
       so they need no aggregate to be seen. Restricting here keeps the block at the handful of rows an
       operator reads (two on the measured target) instead of 102 mostly-zero ones.

       DISTINCT ON is what makes it a population rather than a history: this collector writes every
       extension of every database on every daily cycle, so a plain aggregate over a seven-day window would
       report seven times the installation count. Same tie-break as the row read — newest row per
       (database, extension) — so the census and the rows cannot disagree about an extension's state.

       THE SCALARS HANG OFF A ONE-ROW RELATION via LEFT JOIN ... ON true, the idiom
       DarlingPgIndexBloatReader.CoverageEvidenceSql uses: it is what lets one statement carry both a scalar
       denominator and a variable-length breakdown, and it is what keeps the denominators on a server whose
       census is empty, where an inner join would drop precisely the row that says so.

       count(DISTINCT ...) over `latest` rather than over the raw table: the raw table repeats every pair
       once per cycle, and while a DISTINCT count would survive that, reading both figures off the same
       reduced relation is what stops the two describing different populations.

       Every output column is aliased with AS — an unaliased count(*) comes back named `count`, and there are
       four of them here. $1 server_id, $2 window start, $3 window end, $4 database or NULL. */
    public const string InstallCensusSql = $"""
        WITH {PgCurrentCapture.ExtensionsCte},
        latest AS (
            SELECT DISTINCT ON (database_name, extension_name)
                   database_name, extension_name, state
            FROM pg_extension_availability
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            /* THE SAME DATABASE FILTER THE ROW READ APPLIES, so one response describes ONE scope. A census
               measured over the whole server beside rows narrowed to one database puts a denominator of
               1,632 next to a complete 102-row answer and reports it unreachable - a filtered caller told
               they cannot see what they are holding. Found in review of this change, not in theory. */
            AND   ($4::text IS NULL OR database_name = $4::text)
            AND   collection_time > {PgCurrentCapture.CutSql}
            ORDER BY database_name, extension_name, collection_time DESC
        ),
        totals AS (
            SELECT count(DISTINCT database_name)::bigint  AS databases_total,
                   count(DISTINCT extension_name)::bigint AS extension_name_count,
                   count(*)::bigint                       AS rows_available
            FROM latest
        ),
        created AS (
            SELECT latest.extension_name                                            AS extension_name,
                   count(*)::bigint                                                 AS databases_reporting,
                   count(*) FILTER (WHERE latest.state = 'installed')::bigint        AS databases_installed,
                   count(*) FILTER (WHERE latest.state = 'outdated')::bigint         AS databases_outdated
            FROM latest
            GROUP BY latest.extension_name
            HAVING count(*) FILTER (WHERE latest.state IN ('installed', 'outdated')) > 0
        )
        SELECT totals.databases_total,
               totals.extension_name_count,
               totals.rows_available,
               created.extension_name,
               created.databases_reporting,
               created.databases_installed,
               created.databases_outdated
        FROM totals
        LEFT JOIN created ON true
        ORDER BY created.databases_installed DESC NULLS LAST,
                 created.databases_outdated DESC NULLS LAST,
                 created.extension_name
        """;

    /// <summary>
    /// The install census for one server, independent of the row limit (#3425). Uses both window ends, unlike
    /// <c>DarlingPgIndexBloatReader</c>'s fixed lookback.
    /// <para>Pass the row read's <paramref name="databaseName"/> so the denominator matches the rows' scope.</para>
    /// <para>Raises rather than swallowing: an empty census would read as zero installations.</para>
    /// </summary>
    public static async Task<List<PgExtensionInstallCensusRow>> GetInstallCensusAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        string? databaseName = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgExtensionInstallCensusRow>();
        await using var command = postgres.CreateCommand(InstallCensusSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the bind, for the reason the row read documents: Kind=Utc infers
           timestamptz and the comparison against these naive columns then resolves at the store session's
           TimeZone, which east of UTC slides the window off the data — and a census that silently returned
           nothing would report zero installations on a server that has them. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        /* THROUGH THE SAME HELPER the row read uses, not a second copy of the rule: the census and the rows
           have to agree about what "no filter" means or one narrows while the other does not. */
        command.Parameters.AddWithValue(
            (object?)NormalizeDatabaseFilter(databaseName) ?? DBNull.Value);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgExtensionInstallCensusRow(
                DatabasesTotal: reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
                ExtensionNameCount: reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                RowsAvailable: reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                /* NULL on the scalars-only row a server with no stored rows produces. Kept rather than
                   skipped: that row is what carries the denominators, and dropping it would turn "we
                   looked and there is nothing installed" into the same empty list as "we did not look". */
                ExtensionName: reader.IsDBNull(3) ? null : reader.GetString(3),
                DatabasesReporting: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                DatabasesInstalled: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                DatabasesOutdated: reader.IsDBNull(6) ? 0 : reader.GetInt64(6)));
        }

        return rows;
    }

    /// <param name="databaseName">One database, or null for every database on the server (#3425). The row
    /// population is databases x extension names, so a host's whole product outgrows any row cap while ONE
    /// database's slice — 102 rows on the measured fleet — sits two orders of magnitude under it. This is
    /// what makes a sixteen-database host sixteen completable calls instead of one uncompletable one.</param>
    public static async Task<List<PgExtensionRow>> GetPgExtensionAvailabilityAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        string? databaseName = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgExtensionRow>();
        await using var command = postgres.CreateCommand(PgExtensionAvailabilitySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, same convention as every other PostgreSQL read here: Npgsql
           does not reject Kind=Utc, it infers timestamptz, and PostgreSQL then resolves the comparison
           against these NAIVE timestamp columns at the store session's TimeZone — so east of UTC the window
           slides off the data and the read returns nothing at all. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        /* $5, appended rather than inserted — renumbering four working parameter indexes inside a string is
           a silent re-aim the compiler cannot see. DBNull for the every-database case, through
           NormalizeDatabaseFilter so this bind cannot disagree with the census's or with what a surface
           echoes. Same `$n::text IS NULL` shape as DarlingPgDeadlockReader's optional hash, which this SQL
           copies because that one is live-exercised. */
        command.Parameters.AddWithValue(
            (object?)NormalizeDatabaseFilter(databaseName) ?? DBNull.Value);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgExtensionRow(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                ExtensionName: reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                State: reader.IsDBNull(2) ? "absent" : reader.GetString(2),
                InstalledVersion: reader.IsDBNull(3) ? null : reader.GetString(3),
                DefaultVersion: reader.IsDBNull(4) ? null : reader.GetString(4),
                IsMonitoringRelevant: !reader.IsDBNull(5) && reader.GetBoolean(5),
                Comment: reader.IsDBNull(6) ? null : reader.GetString(6),
                CaptureTime: reader.IsDBNull(7)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)));
        }

        return rows;
    }
}
