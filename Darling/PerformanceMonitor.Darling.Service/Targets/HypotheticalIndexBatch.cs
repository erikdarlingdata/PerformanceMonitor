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
/// index candidates: for each, the hypothetical index is created, every statement it serves is planned with <c>EXPLAIN (GENERIC_PLAN)</c>,
/// the total cost is read before and after, and the index is dropped before the next candidate.
/// <para>The safety measures are the single check's own (<see cref="HypotheticalIndexExperiment.ExplainAsync"/>, the SELECT-only guards,
/// statement timeout, command deadlines, the rolled-back read-only transaction, <c>hypopg_reset()</c> in the <c>finally</c>). The plan before
/// is read once per statement and shared.</para>
/// <para>A failed EXPLAIN does not end the batch. PostgreSQL aborts a transaction on any error, so each EXPLAIN and index creation runs under
/// a savepoint rolled back on failure. hypopg keeps its indexes in the session, not the transaction, so the reset after each candidate
/// removes them, not the rollback.</para>
/// <para>One time budget (<see cref="TimeBudgetSeconds"/>) covers the batch because the command has one lease. It is checked before every
/// statement, not once per candidate (#12330). A statement starts only when the time used plus its client deadline
/// (<see cref="HypotheticalIndexExperiment.ForwardCommandTimeoutSeconds"/>) stays under it. A candidate cut part way, or never started, is
/// reported <c>budget</c>.</para>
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

    /// <summary>Candidate status: the time budget ran out before the candidate was finished or started (#12330). The statements it did finish
    /// are listed, and no cost is compared. Check it in a request of its own.</summary>
    public const string OverBudget = "budget";

    /// <summary>
    /// How long the batch may keep starting work. <c>DarlingCommandExecutor.StaleCommandTimeout</c> reclaims the command 300 s after its last
    /// heartbeat. A statement starts only when the time used plus its client deadline stays under this budget. Worst case: 15 s to open the
    /// connection, this budget, one candidate reset (20 s) and the final <c>hypopg_reset()</c>
    /// (<see cref="HypotheticalIndexExperiment.ResetCommandTimeoutSeconds"/>, 120 s): 15 + 120 + 20 + 120 = 275 s, under the lease. At 150 s the sum is 305 s.
    /// </summary>
    public const int TimeBudgetSeconds = 120;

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

    /// <summary>The batch's time budget: whether one more statement may start (#12330).</summary>
    private sealed class Allowance(TimeProvider clock, long started)
    {
        public bool CanStartStatement
            => clock.GetElapsedTime(started).TotalSeconds + HypotheticalIndexExperiment.ForwardCommandTimeoutSeconds < TimeBudgetSeconds;
    }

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

        var allowance = new Allowance(clock, clock.GetTimestamp());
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

                if (!allowance.CanStartStatement)
                {
                    results.Add(Result(candidate, OverBudget, BudgetReason(0, "before it started")));
                    continue;
                }

                results.Add(await CheckCandidateAsync(
                    connection, transaction, hypopgSchema, candidate, beforeByQuery, allowance, cancellationToken));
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
        Dictionary<string, Before> beforeByQuery, Allowance allowance, CancellationToken cancellationToken)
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
                if (!allowance.CanStartStatement)
                {
                    return new CandidateResult(
                        candidate.CreateStatement, OverBudget, BudgetReason(lines.Count, "while planning the statements today"),
                        null, null, null, null, Ordered(candidate, lines));
                }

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
        if (!allowance.CanStartStatement)
        {
            return new CandidateResult(
                candidate.CreateStatement, OverBudget, BudgetReason(lines.Count, "before the hypothetical index was created"),
                null, null, null, null, Ordered(candidate, lines));
        }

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
        var cutByBudget = false;
        try
        {
            foreach (var (statement, before) in planned)
            {
                if (!allowance.CanStartStatement)
                {
                    cutByBudget = true;
                    break;
                }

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

        if (cutByBudget)
        {
            /* The costs are left out: a sum over some of the statements is not the saving of the index. */
            return new CandidateResult(
                candidate.CreateStatement, OverBudget, BudgetReason(lines.Count, "while planning the statements with the index"),
                null, null, null, indexName, Ordered(candidate, lines));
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

    private static string BudgetReason(int finished, string where)
        => $"The batch used its {TimeBudgetSeconds} second budget {where} ({finished} statement(s) of this candidate were finished). No saving is reported. "
            + "Check this candidate in a request of its own.";

    /// <summary>The lines in the order the request named the statements: a statement refused before planning, or one that fails to plan, would otherwise come first.</summary>
    private static List<StatementLine> Ordered(CandidateInput candidate, List<StatementLine> lines)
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
