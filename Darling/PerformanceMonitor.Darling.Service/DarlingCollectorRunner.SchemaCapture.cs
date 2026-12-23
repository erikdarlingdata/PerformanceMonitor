/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>#7643: what the schema pass (<see cref="DarlingSchemaCapture"/>) takes from the runner: its store, its logger and its test seams.</summary>
public sealed partial class DarlingCollectorRunner
{
    private ISchemaCaptureSource? _schemaSource;
    private IColumnStatsSource? _columnStatsSource;

    /// <summary>The store the runner writes to.</summary>
    internal NpgsqlDataSource Store => _postgres;

    internal ILogger? Logger => _logger;

    /// <summary>Where the schema pass opens its connections to a monitored server. Replaced by a test; the SQL Server one otherwise.</summary>
    internal ISchemaCaptureSource SchemaSource
    {
        get => _schemaSource ??= new SqlSchemaCaptureSource(this);
        set => _schemaSource = value;
    }

    /// <summary>Where the <c>column_stats</c> run (#8798) opens its connections to a monitored server. Replaced by a test; the SQL Server one otherwise.</summary>
    internal IColumnStatsSource ColumnStatsSource
    {
        get => _columnStatsSource ??= new SqlColumnStatsSource(this);
        set => _columnStatsSource = value;
    }

    /// <summary>The pass budget and the per-database budget of the schema pass and of the <c>column_stats</c> run, replaced by a test. Null in production: five minutes and 120 seconds.</summary>
    internal (TimeSpan Pass, TimeSpan Database)? SchemaBudgetsForTests { get; set; }

    /// <summary>#11788: the period of the schema pass's periodic full read in days; 0 or less is off.</summary>
    internal int SchemaFullReadDays => _schemaFullReadDays();

    /// <summary>
    /// The servers whose disabled collector was last found to leave no session to drop (#7643): the store showed none, or the drop ran. The
    /// disable path asks the store once per server and then not again, until a pass runs for it and forgets the entry.
    /// </summary>
    private readonly ConcurrentDictionary<int, byte> _schemaSessionSettled = new();

    internal bool SchemaSessionSettled(int serverId) => _schemaSessionSettled.ContainsKey(serverId);

    internal void SettleSchemaSession(int serverId) => _schemaSessionSettled[serverId] = 0;

    internal void UnsettleSchemaSession(int serverId) => _schemaSessionSettled.TryRemove(serverId, out _);

    /// <summary>
    /// When the schema pass last started each database's work, by server and database name (#7643). The pass orders its databases by this
    /// and the stored "seen in scope" stamp, oldest first, so a database whose read fails every pass still goes to the back once tried.
    /// Process-only: after a restart the stored stamps alone order the databases.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database), DateTime> _schemaAttempts = new();

    internal DateTime? SchemaAttemptedAt(int serverId, string database) =>
        _schemaAttempts.TryGetValue((serverId, database), out var at) ? at : null;

    internal void NoteSchemaAttempt(int serverId, string database, DateTime at) => _schemaAttempts[(serverId, database)] = at;

    /// <summary>Writes the pass rows of one run with the same writer every collector's rows go through.</summary>
    internal Task<int> WriteSchemaPassRowsAsync(
        NpgsqlConnection pgConnection, List<SchemaObjectsCollector.PassRow> rows, ServerRuntime server, DateTime collectionTime, CancellationToken cancellationToken)
    {
        var context = new CollectorContext
        {
            ServerId = server.ServerId,
            ServerName = server.StorageName,
            CollectionTime = collectionTime,
            Deltas = _deltas,
            Target = server.Target,
        };

        return WriteBatchAsync(pgConnection, SchemaObjectsCollector.Instance, rows, server, collectionTime, context, cancellationToken);
    }

    /// <summary>
    /// #12809: the change rows of one database of the PostgreSQL schema pass, inside the caller's transaction. It copies once on that
    /// connection: a re-attempt on another connection would commit rows without their state.
    /// </summary>
    internal Task<int> WritePgSchemaPassRowsAsync(
        NpgsqlConnection pgConnection, List<PgSchemaChangesCollector.Row> rows, ServerRuntime server, DateTime collectionTime, CancellationToken cancellationToken)
    {
        var context = new CollectorContext
        {
            ServerId = server.ServerId,
            ServerName = server.StorageName,
            CollectionTime = collectionTime,
            Deltas = _deltas,
            Target = server.Target,
        };

        return CopyBatchOnceAsync(pgConnection, PgSchemaChangesCollector.Instance, rows, server, collectionTime, context, cancellationToken);
    }

    /// <summary>Writes the run rows of one <c>column_stats</c> run (#8798) with the same writer every collector's rows go through.</summary>
    internal Task<int> WriteColumnStatsRunRowsAsync(
        NpgsqlConnection pgConnection, List<ColumnStatsCollector.RunRow> rows, ServerRuntime server, DateTime collectionTime, CancellationToken cancellationToken)
    {
        var context = new CollectorContext
        {
            ServerId = server.ServerId,
            ServerName = server.StorageName,
            CollectionTime = collectionTime,
            Deltas = _deltas,
            Target = server.Target,
        };

        return WriteBatchAsync(pgConnection, ColumnStatsCollector.Instance, rows, server, collectionTime, context, cancellationToken);
    }
}
