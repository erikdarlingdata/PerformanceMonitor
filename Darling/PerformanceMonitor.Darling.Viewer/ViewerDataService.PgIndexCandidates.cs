/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The Viewer's read of the ranked index candidates (#12277 part C), and the one registry fact its "Check selected" button needs.</summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// The ranked candidates of one server for a window, the state each source read in, and a sentence for each part of the read that failed. <paramref name="Candidates"/> is every
    /// candidate built, not only the ones the panel lists.
    /// </summary>
    public sealed record PgIndexCandidateRead(
        List<PgIndexCandidates.Candidate> Candidates,
        List<PgIndexCandidateComposition.SourceResult> Sources,
        List<string> Notes);

    /// <summary>
    /// The candidates <c>get_pg_index_candidates</c> ranks, from the same composition (<see cref="PgIndexCandidateComposition.ComposeAsync"/>): the newest qualstats predicate rows and the
    /// newest foreign key capture of the window, the stored indexes and the write rate of the tables they name, and the state each source read in (#12277). Only the answer for a source that
    /// returned no rows is this surface's own (<see cref="PgIndexSourceMissAsync"/>), because the service's envelope helpers are not referenced here.
    /// </summary>
    public async Task<PgIndexCandidateRead> GetPgIndexCandidatesAsync(
        int serverId, string serverName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var composed = await PgIndexCandidateComposition.ComposeAsync(
            _dataSource, serverId, startUtc, endUtc, null, DarlingPgIndexCandidateReader.MaxPredicates,
            (source, collector, s, e, ct) => PgIndexSourceMissAsync(_dataSource, serverId, serverName, source, collector, s, e, ct),
            cancellationToken);
        return new PgIndexCandidateRead(composed.Ranked, composed.Sources, composed.Warnings);
    }

    /// <summary>
    /// The state of a source that returned no rows, as the service words it: the engine gate (<c>not_collected</c>), then the collector's named skip or failed run (<c>precondition</c>), then
    /// <c>empty</c> when the collector logged a clean run in the window, else <c>unavailable</c>. The engine and run facts are the stored ones the service reads (the same SQL, the same
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/> and <see cref="CollectorRuntimePrecondition.CollectionOutcomeMessage"/>), and an Aurora target's extension census comes from the one shared read (<see cref="ExtensionsNotOffered.ForCollectorAsync"/>, #12336). A read that fails makes no claim, so the source falls
    /// to <c>unavailable</c>, which is never an all-clear.
    /// </summary>
    internal static async Task<PgIndexCandidateComposition.SourceResult> PgIndexSourceMissAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string source, string collector, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        try
        {
            var engineRead = false;
            var engineEdition = CollectorEngineCapability.UnknownEngineEdition;
            string? engineKind = null;
            var awsRdsKind = AwsRdsKind.None;
            var sqlMajorVersion = 0;
            var postgresMajorVersion = 0;
            bool? postgresIsInRecovery = null;
            await using (var command = postgres.CreateCommand(CollectorOutcomeStatements.ServerEngineGateSql))
            {
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                if (await reader.ReadAsync(ViewerReadScope.Effective(cancellationToken)))
                {
                    engineEdition = reader.IsDBNull(0) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(0);
                    engineKind = reader.IsDBNull(1) ? null : reader.GetString(1);
                    awsRdsKind = CollectorEngineCapability.AwsRdsKindOf(!reader.IsDBNull(2) && reader.GetBoolean(2), !reader.IsDBNull(3) && reader.GetBoolean(3));
                    sqlMajorVersion = reader.IsDBNull(4) ? 0 : reader.GetInt32(4);
                    postgresMajorVersion = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
                    postgresIsInRecovery = reader.IsDBNull(6) ? null : reader.GetBoolean(6);
                    engineRead = true;
                }
            }

            if (engineRead)
            {
                /* #12336: an Aurora target's stored extension census says whether it offers pg_qualstats, as the service's gate asks it (the same shared read), so an Aurora
                   server without the extension is not_collected here and never an "empty" read. */
                var notOffered = await ExtensionsNotOffered.ForCollectorAsync(
                    postgres, serverId, engineKind, collector, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
                var message = CollectorEngineCapability.NotCollectedMessage(
                    serverName, engineEdition, engineKind, collector, awsRdsKind, notOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery);
                if (message is not null)
                    return new PgIndexCandidateComposition.SourceResult(source, "not_collected", message, 0);
            }

            await using (var command = postgres.CreateCommand(CollectorOutcomeStatements.LatestCollectorOutcomeSql))
            {
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collector });
                await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                if (await reader.ReadAsync(ViewerReadScope.Effective(cancellationToken)))
                {
                    var message = CollectorRuntimePrecondition.CollectionOutcomeMessage(
                        serverName, collector,
                        reader.IsDBNull(0) ? null : reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
                    if (message is not null)
                        return new PgIndexCandidateComposition.SourceResult(source, CollectorRuntimePrecondition.StatusWord, message, 0);
                }
            }

            await using (var command = postgres.CreateCommand(CollectorOutcomeStatements.CleanRunInWindowSql))
            {
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collector });
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
                if (await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) is DateTime ranAt)
                {
                    return new PgIndexCandidateComposition.SourceResult(
                        source, "empty",
                        $"The {collector} collector completed a clean run at {PgIndexCandidateComposition.Format(DateTime.SpecifyKind(ranAt, DateTimeKind.Utc))} and stored nothing for the window.", 0);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A diagnostic that throws makes no claim: the source reads unavailable below, as the service's does. */
        }

        return new PgIndexCandidateComposition.SourceResult(
            source, "unavailable",
            $"No {collector} row in the window and no clean run of the {collector} collector is logged in it, so this is NOT an all-clear. The Collection Log shows its runs.", 0);
    }

    /// <summary>
    /// Whether the server's registry row names a hypothetical-index login. The Viewer's role can read the login NAME and not its password reference, so a name is what it can test: a row
    /// with a name and no usable reference still gets the service's own refusal when the command runs. Null when the column cannot be read (a store older than the login's rung).
    /// </summary>
    public async Task<bool?> HasHypotheticalIndexLoginAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = _dataSource.CreateCommand(
                "SELECT COALESCE(btrim(hypothetical_index_username), '') <> '' FROM config.config_monitored_servers WHERE server_id = $1");
            command.CommandTimeout = ViewerCommandDeadlines.CommandPlaneSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            return await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) is true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }
}
