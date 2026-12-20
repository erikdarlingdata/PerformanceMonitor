/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12320: the status gate of the query detail window (#12273). Without it every part with no row read <c>empty</c>, an all-clear for a collector that never
/// ran in the window. The service's <c>DarlingMcpPgStatementTools.QueryDetailGateAsync</c> decides in the same order, from classes the viewer does not
/// reference, so this is the viewer's copy built from what it already has: the engine note, the collector's latest named skip, and the successful runs
/// in the window (<see cref="CollectorRunFacts"/>, shared with the service).
/// </summary>
public static class ViewerPgQueryDetailGate
{
    /// <summary>
    /// The status and sentence for one part's collector, or null for an analysis pass that finished in the window (the part then reads <c>empty</c> with its
    /// own text). The order is the service's: the analysis pass is its own log row and never a collector run, then <c>not_collected</c> (the engine never
    /// collects it, or the collector runs only on an Aurora or RDS endpoint and this target has no run of it, a permanent gap), then <c>precondition</c> (the collector's latest run was a named skip), then <c>empty</c> when it ran in the window
    /// and <c>unavailable</c> when it did not. Each read is a delegate so one that is not needed is not made.
    /// </summary>
    internal static async Task<(string Status, string Message)?> DecideAsync(
        string collector, string serverName, int hoursBack, string? engineNote,
        Func<Task<string?>> readPreconditionNote, Func<Task<CollectorRunFacts>> readRunFacts, Func<Task<bool>> readAnalysisPassRan,
        Func<Task<string?>>? readRdsEndpointGap = null)
    {
        if (collector == PgQueryDetailRead.AnalysisPassCollector)
        {
            return await readAnalysisPassRan()
                ? null
                : (PgQueryDetailStatus.Unavailable, $"No analysis pass finished on {serverName} in this window, so there is nothing to say about this statement's findings from one.");
        }

        if (engineNote is not null)
        {
            return (PgQueryDetailStatus.NotCollected, engineNote);
        }

        /* #12055: a collector gated to an Aurora or RDS endpoint (pg_wait_insights) is shut out of a self-hosted target, which the engine note cannot tell from RDS. The
           run record can, and the service's gate asks it at the same place. */
        if (readRdsEndpointGap is not null && await readRdsEndpointGap() is { } rdsOnly)
        {
            return (PgQueryDetailStatus.NotCollected, rdsOnly);
        }

        if (await readPreconditionNote() is { } precondition)
        {
            return (PgQueryDetailStatus.Precondition, precondition);
        }

        var facts = await readRunFacts();
        return facts.RanFoundNothing(collector, hoursBack, "rows for this statement", null, false, null) is { } ran
            ? (PgQueryDetailStatus.Empty, ran)
            : (PgQueryDetailStatus.Unavailable, $"The {collector} collector recorded no successful run on {serverName} in this window, so there is nothing to say about this statement from it.");
    }
}

public sealed partial class ViewerDataService
{
    /// <summary>Successful runs of one collector inside a window, and the rows they stored (the facts <see cref="CollectorRunFacts.RanFoundNothing"/> words an
    /// empty part from). $1 server_id, $2 collector_name, $3/$4 window (naive UTC). Twin of the service's <c>DarlingCollectorRunFactsReader.RunsInWindowSql</c>.</summary>
    internal const string PgQueryDetailRunsInWindowSql = """
        SELECT COUNT(*), MIN(collection_time), SUM(rows_collected)
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   status = 'SUCCESS'
        AND   collection_time > $3
        AND   collection_time <= $4
        """;

    /// <summary>A scheduled analysis pass finished (ANALYZED) for the server inside the window. The pass writes its own log row, never SUCCESS
    /// (<see cref="AnalysisPassRow"/>). Twin of the service's <c>AnalysisPassRanInWindowSql</c>. $1 server_id, $2 collector, $3 status, $4/$5 window (naive UTC).</summary>
    internal const string PgQueryDetailAnalysisPassSql = """
        SELECT EXISTS (
            SELECT 1
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   status = $3
            AND   collection_time > $4
            AND   collection_time <= $5)
        """;

    /// <summary>
    /// The gate <see cref="PgQueryDetailRead.ReadAsync"/> asks for each part with no row (#12320): <see cref="ViewerPgQueryDetailGate.DecideAsync"/> over
    /// this server's engine note, its collector's latest outcome and its runs in the window.
    /// </summary>
    internal PgQueryDetailGate CreatePgQueryDetailGate(DarlingServer server, DateTime startUtc, DateTime endUtc)
    {
        var hoursBack = (int)Math.Max(1, Math.Round((endUtc - startUtc).TotalHours));
        HashSet<string>? rdsEndpointRan = null;
        return (collector, cancellationToken) => ViewerPgQueryDetailGate.DecideAsync(
            collector, server.DisplayName, hoursBack,
            ViewerServerTab.EngineGapNote(server.DisplayName, server.EngineEdition, server.EngineKind, collector, server.AwsRdsKind),
            async () =>
            {
                try
                {
                    var (status, errorMessage, observedUtc) = await GetLatestCollectorOutcomeAsync(server.ServerId, collector, cancellationToken);
                    return ViewerServerTab.CollectorOutcomeNote(server.DisplayName, collector, status, errorMessage, observedUtc);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* The service's gate makes no precondition claim when this read fails either. */
                    return null;
                }
            },
            () => ReadPgQueryDetailRunFactsAsync(server.ServerId, collector, startUtc, endUtc, cancellationToken),
            () => ReadPgQueryDetailAnalysisPassRanAsync(server.ServerId, startUtc, endUtc, cancellationToken),
            async () =>
            {
                /* The collectors of the stock kind that run only on an RDS endpoint and ran in the two days before the window end, read once per gate. */
                try
                {
                    rdsEndpointRan ??= await GetPostgresRdsEndpointRunsAsync(server.ServerId, server.EngineKind, endUtc, cancellationToken);
                    return RdsEndpointGap(server, collector, rdsEndpointRan);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    return null;
                }
            });
    }

    private async Task<CollectorRunFacts> ReadPgQueryDetailRunFactsAsync(
        int serverId, string collector, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(PgQueryDetailRunsInWindowSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<string> { TypedValue = collector });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return CollectorRunFacts.None;
        }

        var runs = reader.GetInt64(0);
        DateTime? first = reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
        long? rows = reader.IsDBNull(2) ? null : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
        return new CollectorRunFacts(runs, runs, null, null, first, rows);
    }

    private async Task<bool> ReadPgQueryDetailAnalysisPassRanAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(PgQueryDetailAnalysisPassSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<string> { TypedValue = AnalysisPassRow.CollectorName });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<string> { TypedValue = AnalysisPassRow.Analyzed });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) is true;
    }
}
