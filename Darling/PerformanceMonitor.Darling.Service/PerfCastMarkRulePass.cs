/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>What one rule pass over the marks of resolved did (#10531).</summary>
/// <param name="Seen">Marks whose problem the rule still raised: a sighting, which counts as a check, was recorded.</param>
/// <param name="Checked">Marks whose problem the rule did not raise: a check was recorded.</param>
/// <param name="Skipped">Marks whose key the rule did not evaluate (no counted CPU hour, a file the storage projection left out or does not
/// hold, a key no rule makes): nothing was recorded.</param>
/// <param name="Deferred">Marks the pass did not reach before its deadline or because their server's read failed.</param>
/// <param name="Failed">Servers whose read or write threw.</param>
/// <param name="DeadlineReached">True when the deadline stopped the pass with marks left.</param>
internal sealed record PerfCastMarkRulePassResult(int Seen, int Checked, int Skipped, int Deferred, int Failed, bool DeadlineReached);

/// <summary>
/// #10531: the rule pass over PerfCast marks of resolved, on the hourly store-maintenance tick after the projection check pass. For each server
/// with a mark that was not checked in the last <see cref="RecheckAfter"/>, dismissed again or not (#10690: a dismissed mark's sightings keep it
/// past the year's purge while its problem is still in the data), it runs the rules that raise the marked
/// kinds through <c>get_headroom_projection</c>'s own path with its default inputs, as of now
/// (<see cref="DarlingMcpHeadroomTools.RaisedProblemsAsync"/>), and records a sighting
/// (<see cref="PerfCastSavedProjectionStore.RecordSeenAsync"/>) for a problem still raised or a check
/// (<see cref="PerfCastSavedProjectionStore.RecordCheckedAsync"/>) for one the rule evaluated and did not raise. A mark whose key the rule
/// did not evaluate (a section with no data, a file left out of the projection, a key no rule makes) records nothing, so a gap in
/// collection never reads as a resolution. A sighting at or after 7 days from the mark brings the
/// problem back once, and a check at or after 7 days with no sighting since is the data confirming the resolution. The MCP read never writes:
/// only this pass, under the service's own role, records sightings and checks.
/// </summary>
internal static class PerfCastMarkRulePass
{
    /// <summary>How long a checked mark waits for its next check.</summary>
    public static readonly TimeSpan RecheckAfter = TimeSpan.FromHours(20);

    /// <summary>The pass's deadline. It stops there and the next hourly pass resumes with the marks it did not reach.</summary>
    public static readonly TimeSpan Budget = TimeSpan.FromSeconds(60);

    /// <summary>The kinds whose rule is wired into <c>get_headroom_projection</c>: CPU and storage. A mark of another kind is not read.</summary>
    public static readonly IReadOnlyList<string> WiredKinds = [PerfCastProblemKinds.Cpu, PerfCastProblemKinds.Storage];

    /// <summary>The most marks one pass reads. Marks are made by hand, so one pass reaches every due mark of a store.</summary>
    internal const int MaxMarksRead = 5000;

    /// <summary>The statement timeout of the pass's own reads and writes, the MCP read deadline's 30 s. The deadline token bounds them too.</summary>
    private const int StatementSeconds = 30;

    private const string ServerNameSql =
        "SELECT server_name, coalesce(nullif(btrim(display_name), ''), server_name) FROM servers WHERE server_id = $1";

    /// <summary>Runs one pass as of <paramref name="nowUtc"/>, bounded by <paramref name="budget"/> on <paramref name="clock"/>.</summary>
    /// <param name="raise">The rules' read for one server. Null in the service, which reads <see cref="DarlingMcpHeadroomTools.RaisedProblemsAsync"/>.</param>
    /// <param name="afterServer">Runs after each server, so a test can hold the pass there. Null in the service.</param>
    [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "A failure on one server is logged and counted, never thrown.")]
    public static async Task<PerfCastMarkRulePassResult> RunPassAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, TimeSpan budget, TimeProvider clock, ILogger logger, CancellationToken cancellationToken,
        Func<int, CancellationToken, Task<PerfCastRaisedProblems>>? raise = null, Func<int, CancellationToken, Task>? afterServer = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(logger);
        var started = clock.GetTimestamp();
        using var deadline = new CancellationTokenSource(budget, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        var token = linked.Token;
        var now = PerfCastSavedProjectionStore.Utc(nowUtc);
        raise ??= (serverId, ct) => ReadRaisedAsync(postgres, serverId, now, logger, ct);
        int seen = 0, checkedCount = 0, skipped = 0, failed = 0, done = 0;
        IReadOnlyList<PerfCastProblemMark> due = [];
        bool PastDeadline() => clock.GetElapsedTime(started) >= budget || deadline.IsCancellationRequested;

        try
        {
            due = await PerfCastSavedProjectionStore.ReadMarksToCheckAsync(postgres, now - RecheckAfter, WiredKinds, MaxMarksRead, StatementSeconds, token);
            foreach (var server in InPassOrder(due, now))
            {
                if (PastDeadline())
                {
                    break;
                }

                try
                {
                    var raised = await raise(server.Key, token);
                    if (raised.StorageFailure is not null)
                    {
                        logger.LogWarning("PerfCast mark rules: server {ServerId}'s storage read failed, so its storage marks wait for the next pass: {Message}", server.Key, raised.StorageFailure);
                    }

                    foreach (var mark in server)
                    {
                        if (PastDeadline())
                        {
                            break;
                        }

                        if (!raised.Checks(mark.ProblemKey))
                        {
                            skipped++;
                        }
                        else if (raised.Keys.Contains(mark.ProblemKey))
                        {
                            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, server.Key, mark.ProblemKey, now, StatementSeconds, token);
                            seen++;
                        }
                        else
                        {
                            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, server.Key, mark.ProblemKey, now, StatementSeconds, token);
                            checkedCount++;
                        }

                        done++;
                    }

                    if (afterServer is not null)
                    {
                        await afterServer(server.Key, token);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failed++;
                    logger.LogWarning("PerfCast mark rules: server {ServerId} could not be checked; the next pass retries: {Message}", server.Key, ex.Message);
                }
            }
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            /* The deadline cut a statement short. What was recorded stays, and the next pass resumes from it. */
        }

        var deferred = due.Count - done;
        var deadlineReached = PastDeadline() && deferred > 0;
        logger.LogInformation(
            "PerfCast mark rules: {Seen} still in the data, {Checked} not raised, {Skipped} not evaluated (no data for the problem, or a key no rule makes), {Deferred} left for the next pass, {Failed} servers failed",
            seen, checkedCount, skipped, deferred, failed);
        return new PerfCastMarkRulePassResult(seen, checkedCount, skipped, deferred, failed, deadlineReached);
    }

    /// <summary>The due marks by server, in server id order turned by the hour of <paramref name="now"/>, so each hourly pass starts at the next
    /// server. A server whose read takes the whole deadline is first once in every n passes, not every pass, and every other server is
    /// reached.</summary>
    internal static List<IGrouping<int, PerfCastProblemMark>> InPassOrder(IReadOnlyList<PerfCastProblemMark> due, DateTime now)
    {
        var servers = due.GroupBy(m => m.ServerId).OrderBy(g => g.Key).ToList();
        if (servers.Count < 2)
            return servers;
        var start = (int)((now.Ticks / TimeSpan.TicksPerHour) % servers.Count);
        return [.. servers.Skip(start), .. servers.Take(start)];
    }

    private static async Task<PerfCastRaisedProblems> ReadRaisedAsync(NpgsqlDataSource postgres, int serverId, DateTime now, ILogger logger, CancellationToken token)
    {
        string name, display;
        await using (var command = postgres.CreateCommand(ServerNameSql))
        {
            command.CommandTimeout = StatementSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(token);
            if (!await reader.ReadAsync(token))
            {
                /* A mark of a server no longer registered: nothing raises its problems, and nothing is recorded. */
                return PerfCastRaisedProblems.None;
            }

            name = reader.GetString(0);
            display = reader.GetString(1);
        }

        return await DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (serverId, name, display), now, token, logger);
    }
}
