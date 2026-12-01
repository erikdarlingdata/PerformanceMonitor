/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #10177: whether the store has <see cref="PgTableTuning.ProcedureStatsServerRestartRowIndexName"/>, the per-server partial index over
/// the zero-interval rows of <c>collect.procedure_stats</c>. The Top Procedures grid ranks from the hourly rollup only where this index
/// and <see cref="ProcedureStatsNameIndex"/> both exist: its ranking pass reads the whole hours' zero-interval rows of one server, which
/// the cross-server restart-row index (<see cref="PgTableTuning.ProcedureStatsRestartRowIndexName"/>) answers by walking every server's.
/// Presence is asked and remembered the way <see cref="ProcedureStatsNameIndex.IsPresentAsync"/> does.
/// </summary>
public static class ProcedureStatsServerRestartRowIndex
{
    /// <summary>One boolean: the index exists and is valid, false for a store that has no such index.</summary>
    public const string PresentSql =
        "SELECT COALESCE((SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass('"
        + PgSchemaGenerator.CollectSchema + "." + PgTableTuning.ProcedureStatsServerRestartRowIndexName + "')), FALSE)";

    private static readonly object s_found = new();

    /// <summary>The data sources whose store was seen to have the index.</summary>
    private static readonly ConditionalWeakTable<NpgsqlDataSource, object> s_present = new();

    /// <summary>
    /// Whether the store behind <paramref name="postgres"/> has the index. A store that has it is remembered for the life of the data
    /// source. A store that lacks it is asked again on the next call, so an index built by a later start is picked up without a
    /// restart. A probe that fails answers false, which is the read that needs no index.
    /// </summary>
    public static async ValueTask<bool> IsPresentAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        if (s_present.TryGetValue(postgres, out _))
        {
            return true;
        }

        try
        {
            await using var command = postgres.CreateCommand(PresentSql);
            command.CommandTimeout = ProcedureStatsNameIndex.ProbeTimeoutSeconds;
            if (await command.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return false;
            }
        }
        catch (NpgsqlException) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        s_present.TryAdd(postgres, s_found);
        return true;
    }
}
