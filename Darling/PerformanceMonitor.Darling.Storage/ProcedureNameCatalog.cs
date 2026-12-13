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
/// #11583: the procedure name catalog (rung V362, filled by the collector's procedure_stats batch). A fleet Custom Views panel on
/// <c>procedure_stats</c> filtered on <c>object_name</c> reads every row of its window because no index serves a bare
/// <c>object_name</c>. The catalog lists each (server, database, schema, object) the collector has written, so the panel can read
/// the matching keys first and then read <c>collect.procedure_stats</c> through <see cref="ProcedureStatsNameIndex"/>.
///
/// <para><b>Catalog row.</b> <c>first_seen</c> is the earliest stored <c>collection_time</c> of the name, <c>last_seen</c> its latest, moved
/// forward only when it advances by more than an hour (so a name costs at most one update an hour). Every row of the name has a
/// <c>collection_time</c> in [first_seen, last_seen + 1 hour], so a window reads the name when <c>last_seen &gt;= start - 1 hour</c>
/// and <c>first_seen &lt;= end</c>.</para>
///
/// <para><b>Coverage row (per server).</b> Rows of the server with a <c>collection_time</c> in [covered_from, covered_through] all have
/// their catalog row. The batch's write moves <c>covered_through</c> to the batch's time and moves <c>covered_from</c> forward to the batch's
/// time when rows exist for the server between the old <c>covered_through</c> and the batch (rows a build without the catalog wrote:
/// a rollback, or an older host in a rolling upgrade) or when the batch holds a row the catalog cannot key (a NULL database_name,
/// which an index seek by equality can never match). A server's first catalog batch starts its coverage at its own time, so rows written
/// before the migration are outside it. The read takes the catalog route only for the servers whose coverage holds over the whole
/// window and reads every other server's rows (any server id, registered or not) with the plain object_name predicate.</para>
/// </summary>
public static class ProcedureNameCatalog
{
    /// <summary>The schema version of the rung that creates the two tables.</summary>
    public const int Version = 362;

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
    /// The coverage step, run on the COPY's transaction after the rows are in. $1 server_id, $2 the batch's stored collection_time.
    /// A batch row with a NULL database_name starts the coverage one microsecond after the batch (an empty range), so a window holding it
    /// reads plain. A gap (rows of the server after the old covered_through and before this batch) moves covered_from to the batch.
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
    /// The catalog step, run on the same transaction. $1 server_id, $2 the batch's stored collection_time. Reads the batch's rows back from the
    /// table (so an import or a second batch at the same time is covered the same way). first_seen only moves back, last_seen moves forward only
    /// when it advances by more than an hour.
    ///
    /// <para>#11583 round 2: PostgreSQL row-locks every row an ON CONFLICT DO UPDATE conflicts with, even when the DO UPDATE's WHERE is false, so
    /// a batch of names the catalog already holds locked and WAL-logged every one of its rows for no change. The NOT EXISTS drops a grouped key
    /// whose existing row needs no update (the exact negation of the DO UPDATE's WHERE), so that row is never reached. A key that is new, or
    /// whose row needs the update, passes and ends as before, and ON CONFLICT stays for a key another transaction inserts after the filter ran.</para>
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
    /// The collector's write, on the COPY's own transaction right after the totals upsert: the coverage step, then the catalog step, for the
    /// batch stored at <paramref name="collectionTime"/> (every row of a batch carries that one stored time). No savepoint and no catch: a fault
    /// throws out of the batch and the transaction rolls the rows back with it, so a row can never be stored without its catalog row inside the
    /// coverage. A batch of 0 rows writes nothing.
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
