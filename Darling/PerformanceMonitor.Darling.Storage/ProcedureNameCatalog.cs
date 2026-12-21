/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11583: the procedure name catalog (V364, filled by the collector's procedure_stats batch). No index serves a bare
/// <c>object_name</c>, so a Custom Views panel filtered on it read every row of its window. The catalog lists each
/// (server, database, schema, object) written, so the panel reads the matching keys first and then reads
/// <c>collect.procedure_stats</c> through <see cref="ProcedureStatsNameIndex"/>.
///
/// <para>Catalog row: <c>first_seen</c> is the earliest stored <c>collection_time</c> of the name and <c>last_seen</c> its
/// latest, moved forward only when it advances by more than an hour. A window reads the name when
/// <c>last_seen &gt;= start - 1 hour</c> and <c>first_seen &lt;= end</c>.</para>
///
/// <para>Coverage row (per server): rows with a <c>collection_time</c> in [covered_from, covered_through] all have their
/// catalog row. A batch moves <c>covered_through</c> to its time, and moves <c>covered_from</c> to its time when rows exist
/// between the old <c>covered_through</c> and the batch (written by a build without the catalog) or when the batch holds a row
/// the catalog cannot key (a NULL database_name, which an equality seek never matches). A server's first batch starts its
/// coverage at its own time. The read takes the catalog route only for servers whose coverage holds over the whole window
/// and reads every other server's rows with the plain object_name predicate.</para>
/// </summary>
public static class ProcedureNameCatalog
{
    /// <summary>The schema version of the rung that creates the two tables.</summary>
    public const int Version = 364;

    /// <summary>The rung's script. An older build never reads either table and never writes them, which the coverage row detects on roll forward.</summary>
    public const string MigrationSql = @"
CREATE TABLE IF NOT EXISTS collect.procedure_name_catalog
(
    server_id integer NOT NULL,
    database_name text NOT NULL,
    schema_name text NOT NULL,
    object_name text NOT NULL,
    first_seen timestamp NOT NULL,
    last_seen timestamp NOT NULL,
    CONSTRAINT pk_procedure_name_catalog PRIMARY KEY (server_id, database_name, schema_name, object_name)
);
CREATE TABLE IF NOT EXISTS collect.procedure_name_catalog_coverage
(
    server_id integer NOT NULL,
    covered_from timestamp NOT NULL,
    covered_through timestamp NOT NULL,
    CONSTRAINT pk_procedure_name_catalog_coverage PRIMARY KEY (server_id)
);";

    /// <summary>
    /// The coverage step on the COPY's transaction. $1 server_id, $2 the batch's stored collection_time. A batch row with a NULL
    /// database_name starts the coverage one microsecond after the batch (an empty range), so a window holding it reads plain.
    /// </summary>
    public const string CoverageUpsertSql = @"
WITH b AS
(
    SELECT EXISTS (SELECT 1 FROM collect.procedure_stats AS p WHERE p.server_id = $1 AND p.collection_time = $2 AND p.database_name IS NULL) AS unkeyable
)
INSERT INTO collect.procedure_name_catalog_coverage AS c (server_id, covered_from, covered_through)
SELECT $1, CASE WHEN b.unkeyable THEN $2 + interval '1 microsecond' ELSE $2 END, $2 FROM b
ON CONFLICT (server_id) DO UPDATE SET
    covered_from = CASE
        WHEN excluded.covered_from > excluded.covered_through
          OR EXISTS (SELECT 1 FROM collect.procedure_stats AS p WHERE p.server_id = c.server_id AND p.collection_time > c.covered_through AND p.collection_time < excluded.covered_through)
        THEN GREATEST(c.covered_from, excluded.covered_from)
        ELSE c.covered_from END,
    covered_through = GREATEST(c.covered_through, excluded.covered_through)";

    /// <summary>
    /// The catalog step on the same transaction. $1 server_id, $2 the batch's stored collection_time. Reads the batch back from
    /// the table, so an import or a second batch at the same time is covered alike.
    ///
    /// <para>#11583: PostgreSQL row-locks every row an ON CONFLICT DO UPDATE conflicts with, even when its WHERE is false. The
    /// NOT EXISTS drops a key whose row needs no update (the negation of the DO UPDATE's WHERE), so that row is never locked or
    /// WAL-logged. ON CONFLICT stays for a key another transaction inserts after the filter ran.</para>
    /// </summary>
    public const string CatalogUpsertSql = @"
WITH b AS
(
    SELECT p.server_id, p.database_name, COALESCE(p.schema_name, '') AS schema_name, p.object_name,
           min(p.collection_time) AS first_seen, max(p.collection_time) AS last_seen
    FROM collect.procedure_stats AS p
    WHERE p.server_id = $1 AND p.collection_time = $2 AND p.database_name IS NOT NULL AND p.object_name IS NOT NULL
    GROUP BY p.server_id, p.database_name, COALESCE(p.schema_name, ''), p.object_name
)
INSERT INTO collect.procedure_name_catalog AS k (server_id, database_name, schema_name, object_name, first_seen, last_seen)
SELECT b.server_id, b.database_name, b.schema_name, b.object_name, b.first_seen, b.last_seen
FROM b
WHERE NOT EXISTS
(
    SELECT 1 FROM collect.procedure_name_catalog AS e
    WHERE e.server_id = b.server_id AND e.database_name = b.database_name AND e.schema_name = b.schema_name AND e.object_name = b.object_name
      AND e.last_seen >= b.last_seen - interval '1 hour' AND e.first_seen <= b.first_seen
)
ON CONFLICT (server_id, database_name, schema_name, object_name) DO UPDATE SET
    first_seen = LEAST(k.first_seen, excluded.first_seen),
    last_seen = GREATEST(k.last_seen, excluded.last_seen)
WHERE k.last_seen < excluded.last_seen - interval '1 hour' OR k.first_seen > excluded.first_seen";

    /// <summary>
    /// The collector's write on the COPY's own transaction: the coverage step, then the catalog step, for the batch stored at
    /// <paramref name="collectionTime"/>. No savepoint and no catch: a fault rolls the rows back with it, so a row is never
    /// stored without its catalog row inside the coverage. A batch of 0 rows writes nothing.
    /// </summary>
    public static async Task UpsertBatchAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime collectionTime, int rowsWritten,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        if (rowsWritten <= 0)
        {
            return;
        }

        /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` - see PgCollectorRowWriter. */
        var stamp = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified);

        foreach (var sql in new[] { CoverageUpsertSql, CatalogUpsertSql })
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }
}
