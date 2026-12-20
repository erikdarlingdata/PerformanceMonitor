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
    /// <summary>The ranked candidates of one server for a window, and a sentence for each part of the read that failed.</summary>
    public sealed record PgIndexCandidateRead(List<PgIndexCandidates.Candidate> Candidates, List<string> Notes);

    /// <summary>
    /// The candidates <c>get_pg_index_candidates</c> ranks, read the same way: the newest qualstats predicate rows and the newest foreign key capture of the window, the stored
    /// indexes and the write rate of the tables they name, ranked by <see cref="PgIndexCandidates.Build"/>. The MCP tool wraps these reads in its status envelope, which lives in the
    /// service (the Viewer does not reference it), so the reads are composed here from the Storage and Analysis pieces both use. A part that fails costs its rows or its figure and
    /// is named in <see cref="PgIndexCandidateRead.Notes"/>.
    /// </summary>
    public async Task<PgIndexCandidateRead> GetPgIndexCandidatesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var notes = new List<string>();

        List<DarlingPgIndexCandidateReader.QualstatsRow> qualstats = [];
        try
        {
            var read = await DarlingPgIndexCandidateReader.ReadQualstatsAsync(_dataSource, serverId, startUtc, endUtc, null, cancellationToken);
            qualstats = read.Rows;
            if (read.Truncated)
            {
                notes.Add($"More than {DarlingPgIndexCandidateReader.MaxPredicates} predicate rows matched, so the ranking covers the busiest {DarlingPgIndexCandidateReader.MaxPredicates}.");
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            notes.Add($"The predicate read failed: {ex.Message}");
        }

        var foreignKeys = new List<DarlingPgIndexGapsReader.PgIndexGapRow>();
        try
        {
            var gaps = await DarlingPgIndexGapsReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, null, null, cancellationToken);
            foreignKeys = gaps.Where(g => g.Kind == PgIndexGapsCollector.KindForeignKey).ToList();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            notes.Add($"The foreign key read failed: {ex.Message}");
        }

        var tables = qualstats.Select(q => PgIndexCandidates.TableKey(q.DatabaseName, q.SchemaName, q.TableName))
            .Concat(foreignKeys.Select(f => PgIndexCandidates.TableKey(f.DatabaseName, f.SchemaName, f.TableName)))
            .Where(t => t.Item1.Length > 0 && t.Item2.Length > 0 && t.Item3.Length > 0)
            .Distinct()
            .ToList();

        List<DarlingPgIndexCandidateReader.ExistingIndexRow> existing = [];
        var rates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>();
        if (tables.Count > 0)
        {
            try
            {
                existing = await DarlingPgIndexCandidateReader.ReadExistingIndexesAsync(
                    _dataSource, serverId, startUtc, endUtc,
                    tables.Select(t => ((string?)t.Item1, (string?)t.Item2, (string?)t.Item3)).ToList(), cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                notes.Add($"The existing indexes could not be read ({ex.Message}), so overlap is unknown.");
            }

            try
            {
                rates = await PgIndexCandidateRates.ReadAsync(_dataSource, serverId, endUtc, tables, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                notes.Add($"The table write counters could not be read ({ex.Message}), so the write cost is blank.");
            }
        }

        return new PgIndexCandidateRead(PgIndexCandidates.Build(qualstats, foreignKeys, existing, rates), notes);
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
