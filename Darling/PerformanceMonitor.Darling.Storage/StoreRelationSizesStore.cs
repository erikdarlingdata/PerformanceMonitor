/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using static PerformanceMonitor.Darling.Storage.DarlingStoreTableHealthReader;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One size pass of the store and the time it finished (naive UTC, from the clock the service runs on).</summary>
public sealed record MeasuredSizePass(RelationSizePass Pass, DateTime MeasuredAtUtc);

/// <summary>What one <see cref="StoreRelationSizesStore.WriteAsync"/> changed: relation rows deleted, and rows inserted or updated (rows already equal are not counted).</summary>
public readonly record struct StoreRelationSizesWrite(int Deleted, int Upserted);

/// <summary>
/// The newest measured size of every relation Store Health sizes, stored so the Viewer's first open shows them at once
/// (#9374, V301). <c>collect.store_relation_sizes_latest</c> is keyed by <c>rel_oid</c>, so a recreated relation never
/// inherits an old size. It has <see cref="RelationSizePass"/>'s columns, and there is no retention.
/// <para><see cref="WriteAsync"/> is one transaction and deletes rows not in the pass, upserts it and rewrites only changed rows (no dead row versions).
/// The measured time has its own one-row table for the same reason.</para>
/// </summary>
public static class StoreRelationSizesStore
{
    /// <summary>The store schema version that adds the two tables.</summary>
    public const int Version = 301;

    /// <summary>
    /// The rung (V301): two empty plain tables, no data moves. The latest table is <c>fillfactor = 80</c> so the size columns,
    /// which no index covers, update in place (HOT) and the primary key's index does not grow.
    /// </summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS collect.store_relation_sizes_latest
(
    rel_oid bigint NOT NULL,
    schema_name text NOT NULL,
    rel_name text NOT NULL,
    parent_oid bigint NOT NULL,
    main_bytes bigint NOT NULL,
    other_forks_bytes bigint NOT NULL,
    toast_bytes bigint NOT NULL,
    CONSTRAINT pk_store_relation_sizes_latest PRIMARY KEY (rel_oid)
)
WITH (fillfactor = 80);

CREATE TABLE IF NOT EXISTS collect.store_relation_sizes_measured
(
    only_row boolean NOT NULL DEFAULT true,
    measured_at timestamp(6) without time zone NOT NULL,
    CONSTRAINT pk_store_relation_sizes_measured PRIMARY KEY (only_row),
    CONSTRAINT ck_store_relation_sizes_measured_one_row CHECK (only_row)
);";

    private const string DeleteGoneSql = @"
DELETE FROM collect.store_relation_sizes_latest AS l
WHERE NOT (l.rel_oid = ANY($1::bigint[]))
   OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class AS c WHERE c.oid = l.rel_oid::oid)";

    private const string UpsertSql = @"
INSERT INTO collect.store_relation_sizes_latest AS l
    (rel_oid, schema_name, rel_name, parent_oid, main_bytes, other_forks_bytes, toast_bytes)
SELECT s.rel_oid, n.nspname, c.relname, s.parent_oid, s.main_bytes, s.other_forks_bytes, s.toast_bytes
FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[])
        AS s(rel_oid, parent_oid, main_bytes, other_forks_bytes, toast_bytes)
JOIN pg_catalog.pg_class AS c ON c.oid = s.rel_oid::oid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
LEFT JOIN collect.store_relation_sizes_latest AS o ON o.rel_oid = s.rel_oid
WHERE o.rel_oid IS NULL
   OR (o.schema_name, o.rel_name, o.parent_oid, o.main_bytes, o.other_forks_bytes, o.toast_bytes)
      IS DISTINCT FROM (n.nspname, c.relname, s.parent_oid, s.main_bytes, s.other_forks_bytes, s.toast_bytes)
ON CONFLICT (rel_oid) DO UPDATE
SET schema_name = EXCLUDED.schema_name,
    rel_name = EXCLUDED.rel_name,
    parent_oid = EXCLUDED.parent_oid,
    main_bytes = EXCLUDED.main_bytes,
    other_forks_bytes = EXCLUDED.other_forks_bytes,
    toast_bytes = EXCLUDED.toast_bytes
WHERE (l.schema_name, l.rel_name, l.parent_oid, l.main_bytes, l.other_forks_bytes, l.toast_bytes)
      IS DISTINCT FROM
      (EXCLUDED.schema_name, EXCLUDED.rel_name, EXCLUDED.parent_oid, EXCLUDED.main_bytes, EXCLUDED.other_forks_bytes, EXCLUDED.toast_bytes)";

    private const string StampSql = @"
INSERT INTO collect.store_relation_sizes_measured (only_row, measured_at)
VALUES (true, $1)
ON CONFLICT (only_row) DO UPDATE SET measured_at = EXCLUDED.measured_at";

    private const string ReadSql = @"
SELECT l.rel_oid, l.parent_oid, l.main_bytes, l.other_forks_bytes, l.toast_bytes
FROM collect.store_relation_sizes_latest AS l";

    private const string ReadStampSql = "SELECT measured_at FROM collect.store_relation_sizes_measured";

    /// <summary>
    /// Replaces the stored sizes with <paramref name="measured"/> in one transaction. Unchanged relations are left out of the
    /// upsert's SELECT so they are neither locked nor rewritten (#9374, a DO UPDATE ... WHERE alone still locks every
    /// conflicting row). Returns how many relation rows were deleted and how many inserted or updated.
    /// </summary>
    public static async Task<StoreRelationSizesWrite> WriteAsync(
        NpgsqlDataSource postgres, MeasuredSizePass measured, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(measured);
        var pass = measured.Pass;
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RelationSizes, cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        int deleted;
        await using (var delete = new NpgsqlCommand(DeleteGoneSql, connection, transaction))
        {
            delete.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            AddArray(delete, pass.Oids);
            deleted = await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        int upserted;
        await using (var upsert = new NpgsqlCommand(UpsertSql, connection, transaction))
        {
            upsert.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            AddArray(upsert, pass.Oids);
            AddArray(upsert, pass.Parents);
            AddArray(upsert, pass.Main);
            AddArray(upsert, pass.OtherForks);
            AddArray(upsert, pass.Toast);
            upserted = await upsert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (var stamp = new NpgsqlCommand(StampSql, connection, transaction))
        {
            stamp.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            stamp.Parameters.Add(new NpgsqlParameter
            {
                Value = DateTime.SpecifyKind(measured.MeasuredAtUtc, DateTimeKind.Unspecified),
                NpgsqlDbType = NpgsqlDbType.Timestamp,
            });
            await stamp.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new StoreRelationSizesWrite(deleted, upserted);
    }

    /// <summary>
    /// The stored sizes and their measured time, for the presized reads
    /// (<see cref="DarlingStoreTableHealthReader.GetAsync(NpgsqlDataSource, DateTime, RelationSizePass, CancellationToken)"/> and
    /// <see cref="DarlingStoreTableHealthReader.GetIndexesAsync(NpgsqlDataSource, RelationSizePass, CancellationToken)"/>).
    /// Null for a store behind V301 or never written, so the caller reads live. Stamp and rows are read in one snapshot.
    /// </summary>
    public static Task<MeasuredSizePass?> ReadLastSizesAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken = default) =>
        ReadLastSizesAsync(postgres, afterStamp: null, cancellationToken);

    /// <summary>The read of <see cref="ReadLastSizesAsync(NpgsqlDataSource, CancellationToken)"/>, with <paramref name="afterStamp"/> awaited between
    /// the stamp statement and the rows statement. A test commits a write there to prove the two statements share one snapshot (#9374).</summary>
    internal static async Task<MeasuredSizePass?> ReadLastSizesAsync(
        NpgsqlDataSource postgres, Func<CancellationToken, Task>? afterStamp, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RelationSizes, cancellationToken).ConfigureAwait(false);
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);

            DateTime measuredAt;
            await using (var stamp = new NpgsqlCommand(ReadStampSql, connection, transaction))
            {
                stamp.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                var value = await stamp.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (value is not DateTime stored)
                {
                    return null;
                }

                measuredAt = DateTime.SpecifyKind(stored, DateTimeKind.Utc);
            }

            if (afterStamp is not null)
            {
                await afterStamp(cancellationToken).ConfigureAwait(false);
            }

            var oids = new List<long>();
            var parents = new List<long>();
            var main = new List<long>();
            var other = new List<long>();
            var toast = new List<long>();
            await using (var command = new NpgsqlCommand(ReadSql, connection, transaction))
            {
                command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    oids.Add(reader.GetInt64(0));
                    parents.Add(reader.GetInt64(1));
                    main.Add(reader.GetInt64(2));
                    other.Add(reader.GetInt64(3));
                    toast.Add(reader.GetInt64(4));
                }
            }

            return oids.Count == 0
                ? null
                : new MeasuredSizePass(
                    new RelationSizePass(oids.ToArray(), parents.ToArray(), main.ToArray(), other.ToArray(), toast.ToArray()),
                    measuredAt);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return null;
        }
    }

    private static void AddArray(NpgsqlCommand command, long[] values) =>
        command.Parameters.Add(new NpgsqlParameter { Value = values, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
}
