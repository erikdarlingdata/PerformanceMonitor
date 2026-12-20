/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// #12277 part B: the batch form of <see cref="HypotheticalIndexExperiment"/>. One sign-in and one read-only transaction check several
/// index candidates: for each, the hypothetical index is created, every statement it serves is planned with <c>EXPLAIN (GENERIC_PLAN)</c>
/// (no ANALYZE, so nothing runs), the total cost is read before and after, and the hypothetical index is dropped before the next candidate.
///
/// <para>Everything the single check does to keep the monitored server safe is reused, not copied: the same planning SQL
/// (<see cref="HypotheticalIndexExperiment.ExplainAsync"/>), the same single-statement and SELECT-only guards on the statement text, the same
/// statement timeout, the same command deadlines, the same read-only transaction that is rolled back, and the same <c>hypopg_reset()</c>
/// in the <c>finally</c>. The plan before is read once per statement and shared by every candidate that serves it.</para>
///
/// <para><b>A failed EXPLAIN does not end the batch.</b> PostgreSQL aborts a transaction on any error, so each EXPLAIN and each hypothetical
/// index creation runs under a savepoint that is rolled back on failure. The failing statement is reported on its own line with the reason,
/// and the others are still checked. hypopg keeps its indexes in the session, not in the transaction, so a rolled back savepoint does not
/// undo a created index: the reset after each candidate does.</para>
///
/// <para><b>One time budget for the whole batch</b> (<see cref="TimeBudgetSeconds"/>), because the command has one lease and every EXPLAIN may
/// take up to <see cref="HypotheticalIndexExperiment.StatementTimeoutSeconds"/>. A candidate that cannot start inside it is reported
/// <c>refused</c> with that reason, not left out.</para>
/// </summary>
public static class HypotheticalIndexBatch
{
    /// <summary>Candidate status: the planner used the index in at least one statement, and the cost change is reported.</summary>
    public const string Checked = "checked";

    /// <summary>Candidate status: every statement was planned and none of the plans uses the hypothetical index. A result, not a failure.</summary>
    public const string NotUsed = "not_used";

    /// <summary>Candidate status: none of the statements it serves could be planned, so the index was not tried.</summary>
    public const string Unplannable = "unplannable";

    /// <summary>Candidate status: nothing was tried, and the reason says why (text that is not a plain CREATE INDEX, an old server, no time left,
    /// hypopg not installed).</summary>
    public const string Refused = "refused";

    /// <summary>
    /// How long the batch may keep starting work. The command's lease is five minutes without a heartbeat (see
    /// <see cref="HypotheticalIndexExperiment.ForwardCommandTimeoutSeconds"/>), the open may take 15 s, and the last EXPLAIN started before
    /// the budget may run <see cref="HypotheticalIndexExperiment.StatementTimeoutSeconds"/> past it, plus the reset. 150 s leaves the rest of
    /// the lease for those.
    /// </summary>
    public const int TimeBudgetSeconds = 150;

    /// <summary>One statement a candidate serves. <paramref name="Text"/> is null when the store holds none for the queryid.</summary>
    public sealed record StatementInput(string QueryId, string? Text);

    /// <summary>One candidate: the hypothetical index statement composed by <see cref="HypotheticalIndexBatchRequest.TryComposeStatement"/>
    /// (null with <paramref name="Problem"/> when the text was refused), the candidate's own text as sent, and the statements it serves.</summary>
    public sealed record CandidateInput(
        string CreateStatement, string? HypotheticalStatement, string? Problem, IReadOnlyList<StatementInput> Statements);

    /// <summary>One statement's line. The costs are null unless the statement was planned both ways.</summary>
    public sealed record StatementLine(
        string QueryId, string Status, double? CostBefore, double? CostAfter, bool UsesIndex, string? Reason);

    /// <summary>One candidate's result. The costs are summed over the statements that were planned both ways.</summary>
    public sealed record CandidateResult(
        string CreateStatement, string Status, string? Reason, double? CostBefore, double? CostAfter, double? SavingPct,
        string? HypotheticalIndexName, IReadOnlyList<StatementLine> Statements);

    private readonly record struct Before(double Cost, string? Reason);

    /// <summary>Runs the batch on an OPEN connection that is the hypothetical-index login's. Returns one result per candidate, in order.
    /// <paramref name="clock"/> is the time source of the budget (null for the system clock).</summary>
    public static async Task<IReadOnlyList<CandidateResult>> RunAsync(
        NpgsqlConnection connection,
        IReadOnlyList<CandidateInput> candidates,
        int postgresMajorVersion,
        TimeProvider? clock = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(candidates);
        clock ??= TimeProvider.System;

        if (postgresMajorVersion < HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan)
        {
            var reason = $"This server is PostgreSQL {postgresMajorVersion}, and EXPLAIN (GENERIC_PLAN) arrived in "
                + $"{HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan}. Stored statement text is normalized, so without it there is no way to plan it that "
                + "does not invent parameter values. Refused rather than guessed, and nothing was sent to the server.";
            return candidates.Select(c => Result(c, Refused, reason)).ToList();
        }

        /* Nothing to send when no candidate is usable: no sign-in's worth of work, and no transaction. */
        if (candidates.All(c => c.HypotheticalStatement is null))
        {
            return candidates.Select(c => Result(c, Refused, c.Problem)).ToList();
        }

        var started = clock.GetTimestamp();
        var results = new List<CandidateResult>(candidates.Count);
        var beforeByQuery = new Dictionary<string, Before>(StringComparer.Ordinal);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var hypopgSchema = "pg_catalog";

        try
        {
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "SET TRANSACTION READ ONLY", cancellationToken);
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction,
                $"SET LOCAL statement_timeout = '{HypotheticalIndexExperiment.StatementTimeoutSeconds}s'", cancellationToken);

            (hypopgSchema, var applicationSearchPath) = await HypotheticalIndexExperiment.ReadExperimentNamesAsync(connection, transaction, cancellationToken);
            await HypotheticalIndexExperiment.ScalarTextAsync(connection, transaction,
                "SELECT pg_catalog.set_config('pm.search_path', $1, true)", applicationSearchPath, cancellationToken);

            foreach (var candidate in candidates)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (candidate.HypotheticalStatement is null)
                {
                    results.Add(Result(candidate, Refused, candidate.Problem));
                    continue;
                }

                if (clock.GetElapsedTime(started).TotalSeconds >= TimeBudgetSeconds)
                {
                    results.Add(Result(candidate, Refused,
                        $"The batch used its {TimeBudgetSeconds} second budget before this candidate. Check it in a request of its own."));
                    continue;
                }

                results.Add(await CheckCandidateAsync(
                    connection, transaction, hypopgSchema, candidate, beforeByQuery, cancellationToken));
            }

            return results;
        }
        finally
        {
            /* The single check's cleanup, for the same reasons: the rollback does not remove a hypopg index, the reset does, and neither may
               replace the failure the caller is about to see. */
            try
            {
                await transaction.RollbackAsync(CancellationToken.None);
            }
            catch (Exception)
            {
                /* The transaction is already gone, which is what this block wanted. */
            }

            try
            {
                await using var reset = new NpgsqlCommand(PgOwnStatement.Mark($"SELECT {hypopgSchema}.hypopg_reset()"), connection)
                {
                    CommandTimeout = HypotheticalIndexExperiment.ResetCommandTimeoutSeconds,
                };
                await reset.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch (Exception)
            {
                /* Same reasoning as above. */
            }
        }
    }

    private static async Task<CandidateResult> CheckCandidateAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string hypopgSchema, CandidateInput candidate,
        Dictionary<string, Before> beforeByQuery, CancellationToken cancellationToken)
    {
        var lines = new List<StatementLine>();
        var planned = new List<(StatementInput Statement, double Before)>();

        /* The plan today, once per statement: a statement two candidates serve is planned once. */
        foreach (var statement in candidate.Statements)
        {
            var refusal = StatementRefusal(statement.Text);
            if (refusal is not null)
            {
                lines.Add(new StatementLine(statement.QueryId, Unplannable, null, null, false, refusal));
                continue;
            }

            if (!beforeByQuery.TryGetValue(statement.QueryId, out var before))
            {
                var (plan, failure) = await ExplainUnderSavepointAsync(connection, transaction, statement.Text!, cancellationToken);
                before = failure is null && HypotheticalIndexExperiment.TotalCost(plan) > 0
                    ? new Before(HypotheticalIndexExperiment.TotalCost(plan), null)
                    : new Before(0, failure ?? "the plan could not be read");
                beforeByQuery[statement.QueryId] = before;
            }

            if (before.Reason is not null)
            {
                lines.Add(new StatementLine(statement.QueryId, Unplannable, null, null, false, before.Reason));
                continue;
            }

            planned.Add((statement, before.Cost));
        }

        if (planned.Count == 0)
        {
            return new CandidateResult(
                candidate.CreateStatement, Unplannable, "None of the statements this candidate serves could be planned, so the index was not tried.",
                null, null, null, null, Ordered(candidate, lines));
        }

        /* hypopg_create_index under a savepoint: a candidate on a table the login cannot read, or no hypopg at all, is this candidate's
           refusal and not the end of the batch. */
        string? indexName;
        try
        {
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "SAVEPOINT pm_candidate", cancellationToken);
            indexName = await HypotheticalIndexExperiment.ScalarTextAsync(connection, transaction,
                $"SELECT indexname FROM {hypopgSchema}.hypopg_create_index($1)", candidate.HypotheticalStatement!, cancellationToken);
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "RELEASE SAVEPOINT pm_candidate", cancellationToken);
        }
        catch (PostgresException ex)
        {
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "ROLLBACK TO SAVEPOINT pm_candidate", cancellationToken);
            return new CandidateResult(
                candidate.CreateStatement, Refused, $"The hypothetical index could not be created: {Describe(ex)}",
                null, null, null, null, Ordered(candidate, lines));
        }

        if (indexName is null)
        {
            return new CandidateResult(
                candidate.CreateStatement, Refused, "hypopg did not return the index it created, so the plans cannot be matched to it.",
                null, null, null, null, Ordered(candidate, lines));
        }

        double costBefore = 0;
        double costAfter = 0;
        var anyUsed = false;
        var comparedAny = false;
        try
        {
            foreach (var (statement, before) in planned)
            {
                var (plan, failure) = await ExplainUnderSavepointAsync(connection, transaction, statement.Text!, cancellationToken);
                var after = HypotheticalIndexExperiment.TotalCost(plan);
                if (failure is not null || after <= 0)
                {
                    lines.Add(new StatementLine(statement.QueryId, Unplannable, null, null, false,
                        failure ?? "the plan with the index could not be read"));
                    continue;
                }

                var uses = plan!.Contains(indexName, StringComparison.Ordinal);
                anyUsed |= uses;
                comparedAny = true;
                costBefore += before;
                costAfter += after;
                lines.Add(new StatementLine(statement.QueryId, "planned", before, after, uses, null));
            }
        }
        finally
        {
            /* One index at a time: the next candidate is tested alone, never on top of this one. */
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, $"SELECT {hypopgSchema}.hypopg_reset()", CancellationToken.None);
        }

        if (!comparedAny)
        {
            return new CandidateResult(
                candidate.CreateStatement, Unplannable, "None of the statements could be planned with the index, so no cost was compared.",
                null, null, null, indexName, Ordered(candidate, lines));
        }

        var saving = costBefore > 0 ? Math.Round((costBefore - costAfter) / costBefore * 100, 1) : 0;
        return anyUsed
            ? new CandidateResult(candidate.CreateStatement, Checked, null, costBefore, costAfter, saving, indexName, Ordered(candidate, lines))
            : new CandidateResult(
                candidate.CreateStatement, NotUsed,
                "The planner did not use this index in any statement, so it would cost write throughput and disk and change none of these plans.",
                costBefore, costAfter, 0, indexName, Ordered(candidate, lines));
    }

    /// <summary>The lines in the order the request named the statements: a statement refused before planning, or one that fails to plan, would otherwise come first.</summary>
    private static IReadOnlyList<StatementLine> Ordered(CandidateInput candidate, List<StatementLine> lines)
        => lines.OrderBy(l => candidate.Statements.ToList().FindIndex(x => x.QueryId == l.QueryId)).ToList();

    /// <summary>Why a statement is not planned, or null: no stored text, not one statement, or not a SELECT. The single check's guards, in the same order.</summary>
    private static string? StatementRefusal(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return "no statement text is stored for this queryid";
        }

        if (!HypotheticalIndexExperiment.IsSingleStatement(text))
        {
            return "the stored text is not exactly one PostgreSQL statement, so it is not planned";
        }

        if (!HypotheticalIndexExperiment.IsSelectStatement(text))
        {
            return "only SELECT statements are tested (the check login holds no write grants)";
        }

        return null;
    }

    /// <summary>The plan, or the reason it could not be made. A server error rolls back to the savepoint, so the transaction stays usable.</summary>
    private static async Task<(string? Plan, string? Failure)> ExplainUnderSavepointAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string text, CancellationToken cancellationToken)
    {
        await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "SAVEPOINT pm_explain", cancellationToken);
        try
        {
            var plan = await HypotheticalIndexExperiment.ExplainAsync(connection, transaction, text, cancellationToken);
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "RELEASE SAVEPOINT pm_explain", cancellationToken);
            return (plan, null);
        }
        catch (PostgresException ex)
        {
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "ROLLBACK TO SAVEPOINT pm_explain", cancellationToken);
            return (null, Describe(ex));
        }
    }

    private static string Describe(PostgresException ex)
        => $"{CustomAlertEvaluator.SanitizeDisplayText(ex.MessageText, 300)} (SQLSTATE {ex.SqlState})";

    private static CandidateResult Result(CandidateInput candidate, string status, string? reason)
        => new(candidate.CreateStatement, status, reason, null, null, null, null, []);
}
