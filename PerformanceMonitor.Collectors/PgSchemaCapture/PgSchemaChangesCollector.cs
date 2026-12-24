/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #12809: the change log of a PostgreSQL target's schema, <c>pg_schema_changes</c>. The pass runs through <c>DarlingPgSchemaCapture</c>, which compares
/// the catalog with the stored state and writes one row per change. <see cref="BuildQuery"/> is only a connection probe and <see cref="ReadAsync"/> is not used.
/// </summary>
public sealed class PgSchemaChangesCollector : PostgresCollectorDefinitionBase<PgSchemaChangesCollector.Row>
{
    public static PgSchemaChangesCollector Instance { get; } = new();

    private PgSchemaChangesCollector()
    {
    }

    /// <summary>One change row. <paramref name="Change"/> is what the diff found.</summary>
    public readonly record struct Row(PgSchemaChange Change);

    public override string Name => "pg_schema_changes";

    public override string TargetTable => "pg_schema_changes";

    /// <summary>Darling only: Lite does not collect it (#12809).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target, a standby too.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new("SELECT current_database()::text");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new NotSupportedException("pg_schema_changes runs through DarlingPgSchemaCapture");

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("object_kind", CollectorColumnType.Varchar),
        new CollectorColumn("object_oid", CollectorColumnType.BigInt),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("object_name", CollectorColumnType.Varchar),
        new CollectorColumn("parent_name", CollectorColumnType.Varchar),
        new CollectorColumn("change_kind", CollectorColumnType.Varchar),
        new CollectorColumn("previous_name", CollectorColumnType.Varchar),
        new CollectorColumn("detail", CollectorColumnType.Varchar),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(writer);
        var change = row.Change;

        writer
            .Value(change.DatabaseName)
            .Value(change.Kind)
            .Value(change.Oid)
            .Value(change.Schema)
            .Value(change.Name)
            .Value(change.ParentName)
            .Value(change.ChangeKind)
            .Value(change.PreviousName)
            .Value(change.Detail);
    }
}
