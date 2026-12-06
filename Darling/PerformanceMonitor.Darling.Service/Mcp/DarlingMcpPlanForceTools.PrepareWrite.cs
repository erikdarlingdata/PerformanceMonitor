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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Remediation;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The prepare step and the write step of the plan tools (#7108, child d0 of #6980): force and unforce, evict, recompile, plan guide create and plan guide drop.
/// <para><b>Prepare</b> runs every check the tool ran inline before it wrote: the store owner's server row, the excluded database, the server's state read,
/// the block reason and the executor's dry run. It takes stored facts (the server id and the parsed target fields) and a permit, never the
/// <c>agent_action</c> text, and it returns the facts that decide the change (see <see cref="PlanPrepared{T}"/>). A refusal is journaled through the
/// <see cref="PlanRefusalSink"/> the caller passes, so the agent's path journals as it always did and a later caller can journal elsewhere.</para>
/// <para><b>Write</b> takes those facts and makes the change. Where the design's binding table says the write checks the statement, it builds the
/// statement from the permit's own target and refuses with <see cref="StatementChanged"/> when it is not the prepared one. The tools call prepare
/// and then write, so every tool answers as it did before the split.</para>
/// </summary>
public sealed partial class DarlingMcpPlanForceTools
{
    /// <summary>The write would run another statement than the one prepared. Nothing is written.</summary>
    internal const string StatementChanged = "statement_changed";

    /// <summary>Journals one refusal reason of a prepare step. The agent's path writes it with the call's request and agent.</summary>
    internal delegate Task PlanRefusalSink(string reason, CancellationToken ct);

    /// <summary>
    /// What a prepare step returns. <see cref="Facts"/> is set when every check passed; <see cref="Executor"/> is the executor the write step uses.
    /// <see cref="Answer"/> is the answer the tool gives now: always set for a refusal or a failure, and set for a passed dry run when the caller asked for one.
    /// <see cref="Permit"/> is the permit the write runs with when the prepare step changed it: a force or unforce runs in the database as the store spells it,
    /// so a caller's spelling that differs by case alone is replaced. Null when the permit passed in is the one to write with.
    /// </summary>
    internal sealed record PlanPrepared<T>(T? Facts, SqlServerRemediationExecutor? Executor, string? Answer, ServerActionPermit? Permit = null) where T : class
    {
        internal static PlanPrepared<T> End(string answer) => new(null, null, answer);
    }

    /// <summary>
    /// Force or unforce. Binding: <see cref="Statement"/>, <see cref="ForcedPlanId"/> (the plan of the query forced now) and <see cref="IsForced"/> (the asked plan). <see cref="Before"/> is the image the journal keeps.
    /// <see cref="ProposalPlanHash"/> is the plan a force proposal stores for its press (<see cref="ProposalPlanHashFor"/>), not binding; null on an unforce.
    /// </summary>
    internal sealed record ForcePlanFacts(bool Force, string Database, long QueryId, long PlanId, string Statement, long? ForcedPlanId, bool IsForced, PlanForceState Before,
        string? ProposalPlanHash = null);

    /// <summary>Evict. Binding: <see cref="Statement"/>; the dry run proved the handle is cached. <see cref="Before"/> comes from statistics that change every minute, so it is not binding.</summary>
    internal sealed record EvictPlanFacts(string Handle, string Statement, object Before, string[] Warnings);

    /// <summary>Recompile. Binding: <see cref="Statement"/> and <see cref="ObjectType"/>. <see cref="Before"/> is the journal image.</summary>
    internal sealed record RecompileModuleFacts(string Database, string Module, string Statement, string? ObjectType, object Before);

    /// <summary>Plan guide create. Binding: <see cref="Statement"/>. <see cref="Before"/> is the journal image.</summary>
    internal sealed record CreatePlanGuideFacts(string Database, PlanGuideDefinition Definition, string Statement, object Before);

    /// <summary>Plan guide drop. Binding: <see cref="Guide"/>, the full definition read, which the drop itself checks again on the server.</summary>
    internal sealed record DropPlanGuideFacts(string Database, string GuideName, PlanGuideDefinition Guide, bool Disabled, string Statement, object Before);

    /// <summary>
    /// Reads the server row, refuses an excluded database (when <paramref name="database"/> is set) and builds the executor, in the order the tools always did.
    /// <c>ExcludedDatabases</c> is the server entry's exclusion list, for a prepare step that names other databases to the caller.
    /// </summary>
    private static async Task<(SqlServerRemediationExecutor? Executor, string? Answer, string[]? ExcludedDatabases)> OpenExecutorAsync(NpgsqlDataSource owner, ILogger logger, int serverId,
        string serverDisplayName, string? database, PlanRefusalSink onRefusal, CancellationToken ct)
    {
        var row = await ReadServerRowAsync(owner, serverId, ct);
        if (row is null)
            return (null, Answer("failed", "server_row_missing", $"{serverDisplayName} has no row in the monitored-server settings."), null);

        /* A database the server's entry excludes is one Darling does not act in (#5632). Refused before the dry run reads anything. */
        if (database is not null && IsExcludedDatabase(row.ExcludedDatabases, database))
        {
            await onRefusal(AzureDatabaseExcluded, ct);
            return (null, DarlingAgentActionGate.RefusalAnswer(ExcludedDatabaseRefusal(database)), row.ExcludedDatabases);
        }

        return (new SqlServerRemediationExecutor(serverId, row.Server, row.UserName, row.SecretSlot, logger), null, row.ExcludedDatabases);
    }

    /// <summary>The refusal the executor's dry run gave, journaled, and its answer. A failure is only answered.</summary>
    private static async Task<string> DryNotDoneAsync(RemediationResult dry, bool dryRun, string statement, object? before, PlanRefusalSink onRefusal, CancellationToken ct)
    {
        if (dry.Outcome == RemediationOutcome.Refused && dry.Reason is not null)
            await onRefusal(dry.Reason, ct);
        return Answer(dry.Outcome == RemediationOutcome.Refused ? "refused" : "failed", dry.Reason, dry.Message,
            new { dry_run = dryRun, statement = dry.Statement ?? statement, before });
    }

    private static RemediationResult StatementChangedResult(string action, string prepared, string now) =>
        new(RemediationOutcome.Refused, action, false, false, StatementChanged,
            $"The statement this change would run is not the one that was prepared (prepared: {prepared} now: {now}). Nothing was written.");

    // ---- force and unforce ----

    /// <summary>A force or unforce names a database, query_id and plan_id that no Query Store row Darling collected for that server holds together. Nothing is run.</summary>
    internal const string PlanNotCollected = "plan_not_collected";

    /// <summary>
    /// The query behind the query_id on the server is not the one whose rows Darling collected: its <c>query_hash</c> matches none the store holds for the triple. A database
    /// restored or re-created inside the store's window restarts its Query Store ids, so the same pair then names another query's plan. Nothing is run.
    /// </summary>
    internal const string PlanQueryChanged = "plan_query_changed";

    /// <summary>
    /// One collected (database, query_hash, query_plan_hash) of the pair. <see cref="QueryHash"/> and <see cref="QueryPlanHash"/> are the <c>0x</c> text the collector
    /// stores; each is null on a row that carries none.
    /// </summary>
    internal sealed record CollectedPlan(string Database, string? QueryHash, string? QueryPlanHash = null);

    /// <summary>
    /// The databases of one server whose collected Query Store rows hold the (query_id, plan_id) pair, with each distinct <c>query_hash</c> and <c>query_plan_hash</c>
    /// those rows carry: the raw <c>query_store_stats</c> rows and the <c>query_store_interval_wide</c> table, which keeps
    /// <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/> days. A pair whose rows have aged out of both is not collected. A plan_id the store collected
    /// under two <c>query_plan_hash</c> values (Query Store reuses an id after its ids restart) comes back as one row per hash.
    /// </summary>
    internal const string CollectedPlanDatabasesSql = @"
SELECT database_name, query_hash, query_plan_hash FROM collect.query_store_stats WHERE server_id = $1 AND query_id = $2 AND plan_id = $3
UNION
SELECT database_name, query_hash, query_plan_hash FROM collect.query_store_interval_wide WHERE server_id = $1 AND query_id = $2 AND plan_id = $3
ORDER BY database_name, query_hash, query_plan_hash";

    internal static async Task<IReadOnlyList<CollectedPlan>> ReadCollectedPlansAsync(NpgsqlDataSource postgres, int serverId, long queryId, long planId, CancellationToken ct)
    {
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await using var command = new NpgsqlCommand(CollectedPlanDatabasesSql, connection) { CommandTimeout = McpCommandDeadlines.ReadSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        var rows = new List<CollectedPlan>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            rows.Add(new CollectedPlan(reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
        return rows;
    }

    /// <summary>
    /// The plan behind the plan_id on the server is not one the store collected under that plan_id: its <c>query_plan_hash</c> is none the collected rows carry. Query
    /// Store reuses a plan_id after its ids restart, so the same id can name another plan than the one a row or a card described. Nothing is run.
    /// </summary>
    internal const string PlanHashChanged = "plan_hash_changed";

    /// <summary>
    /// The store collected the plan_id under two or more <c>query_plan_hash</c> values and the call did not say which plan it means. Nothing is run. The call names
    /// the plan by passing <c>expected_plan_hash</c>.
    /// </summary>
    internal const string PlanHashAmbiguous = "plan_hash_ambiguous";

    /// <summary>The call's <c>expected_plan_hash</c> is not the <c>query_plan_hash</c> of the plan the server has behind the plan_id now. Nothing is run.</summary>
    internal const string PlanHashNotExpected = "plan_hash_not_expected";

    /// <summary>
    /// The force's plan-hash check, on the plan the server has behind the plan_id (<paramref name="liveHash"/>), against the <c>query_plan_hash</c> values the store
    /// collected for the (database, query_id, plan_id) triple (<paramref name="collectedHashes"/>) and the plan the call named (<paramref name="expectedHash"/>, null
    /// when it named none). Hashes are the <c>0x</c> text on every side, compared with case ignored, as <see cref="CollectedQueryMatches"/> compares a query_hash.
    /// <list type="bullet">
    /// <item>A named hash that is not the live one refuses (<see cref="PlanHashNotExpected"/>).</item>
    /// <item>A live hash that is none of the collected ones refuses (<see cref="PlanHashChanged"/>).</item>
    /// <item>A triple collected under two or more hashes refuses unless the call named the live one (<see cref="PlanHashAmbiguous"/>).</item>
    /// </list>
    /// No live hash (the plan is not on the server, which the block check refuses on its own, or the server reports none for it) and no collected hash (every row
    /// carries none, so the store says nothing about which plan the triple belonged to) leave nothing to compare, so a call that names no hash is not refused for them.
    /// A call that names a hash is never run on a plan nothing confirms: with no live hash it is refused as <see cref="PlanHashNotExpected"/>, and with no collected
    /// hash as <see cref="PlanHashChanged"/>, the live hash being none of the collected ones.
    /// </summary>
    internal static (string Reason, string Message)? PlanHashRefusal(string serverDisplayName, string database, long queryId, long planId,
        IEnumerable<string?> collectedHashes, string? liveHash, string? expectedHash)
    {
        var known = collectedHashes.Where(hash => hash is not null).Select(hash => hash!).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        var carried = known.Count == 0 ? "none" : string.Join(", ", known);
        if (liveHash is null)
            return expectedHash is null
                ? null
                : (PlanHashNotExpected,
                    $"expected_plan_hash {expectedHash} cannot be confirmed against the plan behind plan_id {planId} for query {queryId} in {database} on {serverDisplayName}: the server reports no query_plan_hash for it, and the collected rows carry {carried}. Read the query again with get_query_store_top and pass the ids of a current row. Nothing was run.");
        if (expectedHash is not null && !string.Equals(expectedHash, liveHash, StringComparison.OrdinalIgnoreCase))
            return (PlanHashNotExpected,
                $"expected_plan_hash {expectedHash} is not the plan behind plan_id {planId} for query {queryId} in {database} on {serverDisplayName} now: the server's query_plan_hash is {liveHash}, and the collected rows carry {carried}. Read the query again with get_query_store_top and pass the hash of the plan you mean. Nothing was run.");
        if (known.Count == 0 && expectedHash is not null)
            return (PlanHashChanged,
                $"Darling has no query_plan_hash for plan_id {planId} of query {queryId} in {database} on {serverDisplayName}: the collected rows carry none, so expected_plan_hash {expectedHash} cannot be checked against the store. The server's plan behind plan_id {planId} now has query_plan_hash {liveHash}. To force that plan, call again without expected_plan_hash. Nothing was run.");
        if (known.Count > 0 && !known.Contains(liveHash, StringComparer.OrdinalIgnoreCase))
            return (PlanHashChanged,
                $"The plan behind plan_id {planId} for query {queryId} in {database} on {serverDisplayName} is not one Darling collected under that plan_id: the server's query_plan_hash is {liveHash}, and the collected rows carry {carried}. Query Store reuses a plan_id after its ids restart, so the same plan_id can name another plan than the one the row or card described. Read the query again with get_query_store_top and pass the ids of a current row. Nothing was run.");
        if (known.Count >= 2 && expectedHash is null)
            return (PlanHashAmbiguous,
                $"Darling collected plan_id {planId} for query {queryId} in {database} on {serverDisplayName} under {known.Count} different plans (query_plan_hash {carried}), because Query Store reuses a plan_id after its ids restart. The server's plan behind it now has query_plan_hash {liveHash}. Pass expected_plan_hash with the hash of the plan you mean. It must equal {liveHash} for the force to run. Nothing was run.");
        return null;
    }

    /// <summary>
    /// The plan a force proposal stores for its press, after <see cref="PlanHashRefusal"/> passed: the hash the call named, else the live hash when the collected rows carry
    /// it. The press runs the plan-hash check with it as the named hash, so a plan_id that names another plan by the press is refused as plan_hash_not_expected even when
    /// the rows of the proposal's plan have aged out of the store. A live hash the collected rows do not carry (they carry none) is not stored: the press would refuse it
    /// as a hash the store cannot check, where the call that named none runs.
    /// </summary>
    internal static string? ProposalPlanHashFor(string? expectedHash, string? liveHash, IEnumerable<string?> collectedHashes) =>
        expectedHash ?? (liveHash is not null && collectedHashes.Any(hash => string.Equals(hash, liveHash, StringComparison.OrdinalIgnoreCase)) ? liveHash : null);

    /// <summary>
    /// Whether the query the server has behind the ids is one the store collected the pair for: true when <paramref name="serverHash"/> equals one of
    /// <paramref name="collectedHashes"/> (the <c>0x</c> text on both sides, case ignored), and when either side has no hash to compare (no collected row
    /// carries one, or the server has no row for the query, which the server-state check refuses on its own).
    /// </summary>
    internal static bool CollectedQueryMatches(IEnumerable<string?> collectedHashes, string? serverHash)
    {
        if (serverHash is null)
            return true;
        var known = collectedHashes.Where(hash => hash is not null).ToList();
        return known.Count == 0 || known.Contains(serverHash, StringComparer.OrdinalIgnoreCase);
    }

    internal static string PlanQueryChangedMessage(string serverDisplayName, string database, long queryId, long planId, IEnumerable<string?> collectedHashes, string serverHash) =>
        $"The query behind query_id {queryId} in {database} on {serverDisplayName} is not the one Darling collected plan {planId} for: the server's query_hash is {serverHash}, and the collected rows carry {string.Join(", ", collectedHashes.Where(hash => hash is not null).Distinct(StringComparer.OrdinalIgnoreCase))}. Query Store ids restart when a database is restored or re-created, so the same query_id and plan_id now name another query's plan. Read the query again with get_query_store_top and pass the ids from a current row. Nothing was run.";

    /// <summary>
    /// The collected spelling of <paramref name="database"/> among <paramref name="collected"/>: the name that matches exactly, else the one name that matches
    /// without regard to case. Null when none matches, and when two or more match by case alone and none exactly: on a server whose collation is case-sensitive
    /// those are two databases, and the caller's spelling picks neither.
    /// </summary>
    internal static string? CollectedSpelling(IReadOnlyList<string> collected, string database)
    {
        if (collected.Contains(database, StringComparer.Ordinal))
            return database;
        var byCase = SpelledAsByCase(collected, database);
        return byCase.Count == 1 ? byCase[0] : null;
    }

    private static List<string> SpelledAsByCase(IReadOnlyList<string> collected, string database) =>
        collected.Where(name => string.Equals(name, database, StringComparison.OrdinalIgnoreCase)).ToList();

    /// <summary>
    /// The refusal's message: the collected spellings that differ from the caller's by case alone, when there are two or more; else the databases the store
    /// does hold the pair for, when it holds it for any; else that the rows may have aged out.
    /// </summary>
    internal static string PlanNotCollectedMessage(string serverDisplayName, string database, long queryId, long planId, IReadOnlyList<string> collected)
    {
        var byCase = SpelledAsByCase(collected, database);
        if (byCase.Count > 1)
            return $"Darling has collected plan {planId} for query {queryId} on {serverDisplayName} in {string.Join(" and ", byCase)}, which differ from {database} by case alone. On a server whose collation is case-sensitive those are different databases, and the same pair names an unrelated plan of an unrelated query in each. Pass database_name spelled exactly as the get_query_store_top row the ids came from spells it. Nothing was run.";
        return collected.Count > 0
            ? $"Darling has collected plan {planId} for query {queryId} on {serverDisplayName} in {string.Join(", ", collected)}, not in {database}. Query Store ids are per-database sequences, so the same pair names an unrelated plan of an unrelated query in another database. Pass the database_name of the get_query_store_top row the ids came from. Nothing was run."
            : $"Darling has not collected plan {planId} for query {queryId} in {database} on {serverDisplayName}: no Query Store row Darling collected for that server holds that database, query_id and plan_id together. The store keeps those rows for about {QueryStoreIntervalPartitions.WideHorizonDays} days after the plan was last collected, so a plan last seen before that has aged out and cannot be checked here. Pass the three values from one get_query_store_top row. Nothing was run.";
    }

    /// <summary>
    /// <paramref name="postgres"/> is the store's read data source: its collected Query Store rows decide whether <paramref name="database"/>, <paramref name="queryId"/> and
    /// <paramref name="planId"/> name one plan Darling collected on this server, before the server is read. The server is then read, and written, in the database
    /// as the store spells it: the returned <see cref="PlanPrepared{T}.Permit"/> carries that spelling when the caller's differs from it by case alone. The server's
    /// <c>query_hash</c> must be one the collected rows carry (<see cref="PlanQueryChanged"/> otherwise), so ids a restore renumbered reach no other query's plan.
    /// <para>A force also checks the plan: the server's <c>query_plan_hash</c> for the plan_id must be one the collected rows carry under that plan_id, and when the
    /// store collected the plan_id under two or more hashes the call must name the live one in <paramref name="expectedPlanHash"/> (<see cref="PlanHashRefusal"/>).
    /// An unforce runs no plan-hash check: removing a force is the way back and stays open.</para>
    /// </summary>
    internal static async Task<PlanPrepared<ForcePlanFacts>> PrepareForcePlanAsync(NpgsqlDataSource postgres, NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit, int serverId,
        string serverDisplayName, bool force, string database, long queryId, long planId, bool dryRun, PlanRefusalSink onRefusal, string? expectedPlanHash, CancellationToken ct)
    {
        var (executor, ended, excluded) = await OpenExecutorAsync(owner, logger, serverId, serverDisplayName, database, onRefusal, ct);
        if (ended is not null)
            return PlanPrepared<ForcePlanFacts>.End(ended);

        /* The store's own rows decide whether the three values name one collected plan. Query Store ids are per-database sequences from 1, so the pair alone exists in
           nearly every database on the server, and the server's check (the pair exists in the named database) cannot tell a wrong database from the right one.
           A database the server's entry excludes is one Darling does not act in, so it is not among the names the refusal offers. */
        var collectedRows = (await ReadCollectedPlansAsync(postgres, serverId, queryId, planId, ct)).Where(row => !IsExcludedDatabase(excluded, row.Database)).ToList();
        var collected = collectedRows.Select(row => row.Database).Distinct(StringComparer.Ordinal).ToList();
        if (CollectedSpelling(collected, database) is not { } spelling)
        {
            await onRefusal(PlanNotCollected, ct);
            return PlanPrepared<ForcePlanFacts>.End(Answer("refused", PlanNotCollected, PlanNotCollectedMessage(serverDisplayName, database, queryId, planId, collected), new { dry_run = dryRun }));
        }

        /* The server is read and written in the database as the store spells it. On a server whose collation is case-sensitive, Sales and SALES are two databases,
           and the collected row came from the one the store names; the caller's spelling, in the permit and the statement, would reach the other. */
        var changedPermit = string.Equals(spelling, database, StringComparison.Ordinal) ? null : permit.WithDatabase(spelling);
        permit = changedPermit ?? permit;

        /* The before state, read on the server. */
        var before = await executor!.ReadPlanStateAsync(permit, queryId, planId, ct);
        if (before.State is not { } beforeState)
        {
            /* The before read could not finish: a refusal of the remediation code (no login, a slot that cannot be read) is journaled; a failure is only answered. */
            if (before.Outcome == RemediationOutcome.Refused && before.Reason is not null)
                await onRefusal(before.Reason, ct);
            return PlanPrepared<ForcePlanFacts>.End(Answer(before.Outcome == RemediationOutcome.Refused ? "refused" : "failed", before.Reason, before.Message));
        }

        /* The store's rows prove the pair was collected; the server's query_hash proves the query behind the query_id is still the one those rows came from. A database
           restored or re-created inside the store's window restarts its Query Store ids, and a force or unforce of the old ids would pin or release another query's plan. */
        var collectedHashes = collectedRows.Where(row => string.Equals(row.Database, spelling, StringComparison.Ordinal)).Select(row => row.QueryHash).ToList();
        if (!CollectedQueryMatches(collectedHashes, beforeState.QueryHash))
        {
            await onRefusal(PlanQueryChanged, ct);
            return PlanPrepared<ForcePlanFacts>.End(Answer("refused", PlanQueryChanged,
                PlanQueryChangedMessage(serverDisplayName, beforeState.Database, queryId, planId, collectedHashes, beforeState.QueryHash!), new { dry_run = dryRun, before = beforeState }));
        }

        if (BlockReason(beforeState, force) is { } block)
        {
            await onRefusal(block.Reason, ct);
            return PlanPrepared<ForcePlanFacts>.End(Answer("refused", block.Reason, block.Message, new { dry_run = dryRun, before = beforeState }));
        }

        /* The query is the one the rows came from, but a plan_id can still name another plan: Query Store reuses an id after its ids restart, so the store may hold the
           plan_id under two plans, and the server holds only the newest. A force pins the plan the server has behind the id, so the plan the caller means (the hash it names, or
           the only hash the store collected) must be that one. An unforce removes a force and stays open. */
        string? proposalPlanHash = null;
        if (force)
        {
            var collectedPlanHashes = collectedRows.Where(row => string.Equals(row.Database, spelling, StringComparison.Ordinal)).Select(row => row.QueryPlanHash).ToList();
            if (PlanHashRefusal(serverDisplayName, beforeState.Database, queryId, planId, collectedPlanHashes, beforeState.RequestedPlan?.QueryPlanHash, expectedPlanHash) is { } hashRefusal)
            {
                await onRefusal(hashRefusal.Reason, ct);
                return PlanPrepared<ForcePlanFacts>.End(Answer("refused", hashRefusal.Reason, hashRefusal.Message, new { dry_run = dryRun, before = beforeState }));
            }

            proposalPlanHash = ProposalPlanHashFor(expectedPlanHash, beforeState.RequestedPlan?.QueryPlanHash, collectedPlanHashes);
        }

        var statement = PlanForceStatement.For(beforeState.Database, queryId, planId, force);
        var facts = new ForcePlanFacts(force, beforeState.Database, queryId, planId, statement, beforeState.ForcedPlan?.PlanId, beforeState.RequestedPlan!.IsForced, beforeState,
            proposalPlanHash);
        if (!dryRun)
            return new PlanPrepared<ForcePlanFacts>(facts, executor, null, changedPermit);

        /* A dry run runs the executor's own checks and journals nothing. */
        var dry = force
            ? await executor.ForcePlanAsync(permit, queryId, planId, dryRun: true, ct)
            : await executor.UnforcePlanAsync(permit, queryId, planId, dryRun: true, ct);
        return ForceDryRunPrepared(dry, facts, executor, changedPermit);
    }

    /// <summary>
    /// The prepare result after a force or unforce dry run. A dry run that does not pass ends with its answer and no facts or executor, as the other prepares
    /// do, so a caller cannot key on facts of a change that was refused or failed. <paramref name="permit"/> is the permit the prepare step changed, when it did.
    /// </summary>
    internal static PlanPrepared<ForcePlanFacts> ForceDryRunPrepared(RemediationResult dry, ForcePlanFacts facts, SqlServerRemediationExecutor executor, ServerActionPermit? permit = null)
    {
        var state = facts.Before;
        if (dry.Outcome != RemediationOutcome.Done)
            return PlanPrepared<ForcePlanFacts>.End(Answer(dry.Outcome == RemediationOutcome.Refused ? "refused" : "failed", dry.Reason, dry.Message,
                new { dry_run = true, statement = facts.Statement, before = state }));
        return new PlanPrepared<ForcePlanFacts>(facts, executor,
            Answer("dry_run", null, dry.Message, new { dry_run = true, statement = dry.Statement ?? facts.Statement, before = state }), permit);
    }

    /// <summary>
    /// Makes the change. Checks the statement: the one the permit's database gives must be the one prepared. The statement is built from the permit's database
    /// and the facts' own ids, so this check catches a different database only. A caller that approves a stored change compares the fresh prepare facts with the stored binding.
    /// </summary>
    internal static Task<RemediationResult> WriteForcePlanAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, ForcePlanFacts facts, CancellationToken ct)
    {
        if (permit.Database is { Length: > 0 } database)
        {
            var now = PlanForceStatement.For(database, facts.QueryId, facts.PlanId, facts.Force);
            if (!string.Equals(now, facts.Statement, StringComparison.Ordinal))
                return Task.FromResult(StatementChangedResult(facts.Force ? "force_plan" : "unforce_plan", facts.Statement, now));
        }

        return facts.Force
            ? executor.ForcePlanAsync(permit, facts.QueryId, facts.PlanId, dryRun: false, ct)
            : executor.UnforcePlanAsync(permit, facts.QueryId, facts.PlanId, dryRun: false, ct);
    }

    // ---- evict ----

    internal static async Task<PlanPrepared<EvictPlanFacts>> PrepareEvictPlanAsync(NpgsqlDataSource postgres, NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit,
        int serverId, string serverDisplayName, string handle, bool dryRun, PlanRefusalSink onRefusal, CancellationToken ct)
    {
        var (executor, ended, _) = await OpenExecutorAsync(owner, logger, serverId, serverDisplayName, null, onRefusal, ct);
        if (ended is not null)
            return PlanPrepared<EvictPlanFacts>.End(ended);

        /* The before image comes from the store, not the server: what Darling collected for this handle in the last 24 hours. */
        var (statements, objectName) = await DarlingPlanEvictStore.ReadBeforeAsync(postgres, serverId, handle, DateTime.UtcNow, ct);
        var warnings = EvictWarnings(statements.Count);
        var before = new { plan_handle = handle, object_name = objectName, statements };
        var statement = PlanEvictStatement.For(handle);

        /* The executor's own checks run on a dry run and before a write: edition, the grant, and that the handle is cached now. */
        var dry = await executor!.EvictPlanAsync(permit, handle, dryRun: true, ct);
        if (dry.Outcome != RemediationOutcome.Done)
        {
            if (dry.Outcome == RemediationOutcome.Refused && dry.Reason is not null)
                await onRefusal(dry.Reason, ct);
            return PlanPrepared<EvictPlanFacts>.End(Answer(dry.Outcome == RemediationOutcome.Refused ? "refused" : "failed", dry.Reason, dry.Message,
                new { dry_run = dryRun, statement = dry.Statement ?? statement, before, warnings }));
        }

        var facts = new EvictPlanFacts(handle, statement, before, warnings);
        return new PlanPrepared<EvictPlanFacts>(facts, executor, dryRun
            ? Answer("dry_run", null, dry.Message + " An eviction has no undo.", new { dry_run = true, statement = dry.Statement ?? statement, before, warnings })
            : null);
    }

    internal static Task<RemediationResult> WriteEvictPlanAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, EvictPlanFacts facts, CancellationToken ct)
    {
        /* The statement is rebuilt from the permit's own handle, so this check catches a permit for another handle only (#7108). */
        if (PlanEvictStatement.TryNormalize(permit.Id, out var normal) && PlanEvictStatement.For(normal) is { } now
            && !string.Equals(now, facts.Statement, StringComparison.Ordinal))
            return Task.FromResult(StatementChangedResult("evict_plan", facts.Statement, now));
        return executor.EvictPlanAsync(permit, facts.Handle, dryRun: false, ct);
    }

    // ---- recompile ----

    internal static async Task<PlanPrepared<RecompileModuleFacts>> PrepareRecompileModuleAsync(NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit, int serverId,
        string serverDisplayName, string database, string module, bool dryRun, PlanRefusalSink onRefusal, CancellationToken ct)
    {
        var (executor, ended, _) = await OpenExecutorAsync(owner, logger, serverId, serverDisplayName, database, onRefusal, ct);
        if (ended is not null)
            return PlanPrepared<RecompileModuleFacts>.End(ended);
        var statement = ModuleRecompileStatement.For(database, module);

        /* The executor's own checks run on a dry run and before a write: the name resolves, it is a procedure, function or trigger, the grant. */
        var dry = await executor!.RecompileModuleAsync(permit, module, dryRun: true, ct);
        /* The journal and the answer name the object the server resolved (its schema and name), not the input text. Before it resolves, only the input is known. */
        var resolvedModule = dry.ObjectSchema is null || dry.ObjectName is null
            ? module
            : "[" + dry.ObjectSchema.Replace("]", "]]", StringComparison.Ordinal) + "].[" + dry.ObjectName.Replace("]", "]]", StringComparison.Ordinal) + "]";
        var before = new { database, module = resolvedModule, schema = dry.ObjectSchema, name = dry.ObjectName, object_type = dry.ObjectType };
        if (dry.Outcome != RemediationOutcome.Done)
            return PlanPrepared<RecompileModuleFacts>.End(await DryNotDoneAsync(dry, dryRun, statement, before, onRefusal, ct));

        var facts = new RecompileModuleFacts(database, module, statement, dry.ObjectType, before);
        return new PlanPrepared<RecompileModuleFacts>(facts, executor, dryRun
            ? Answer("dry_run", null, dry.Message + " A recompile has no undo.", new { dry_run = true, statement = dry.Statement ?? statement, before })
            : null);
    }

    internal static Task<RemediationResult> WriteRecompileModuleAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, RecompileModuleFacts facts, CancellationToken ct)
    {
        /* The statement is rebuilt from the permit's own database and module, so this check catches a permit for another target only (#7108). */
        if (permit.Database is { Length: > 0 } database && permit.Id is { Length: > 0 } module)
        {
            var now = ModuleRecompileStatement.For(database, module);
            if (!string.Equals(now, facts.Statement, StringComparison.Ordinal))
                return Task.FromResult(StatementChangedResult("recompile_module", facts.Statement, now));
        }

        return executor.RecompileModuleAsync(permit, facts.Module, dryRun: false, ct);
    }

    // ---- plan guide create ----

    internal static async Task<PlanPrepared<CreatePlanGuideFacts>> PrepareCreatePlanGuideAsync(NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit, int serverId,
        string serverDisplayName, string database, PlanGuideDefinition definition, bool dryRun, PlanRefusalSink onRefusal, CancellationToken ct)
    {
        var (executor, ended, _) = await OpenExecutorAsync(owner, logger, serverId, serverDisplayName, database, onRefusal, ct);
        if (ended is not null)
            return PlanPrepared<CreatePlanGuideFacts>.End(ended);
        var statementText = PlanGuideStatement.Create(database, definition);

        /* The executor's own checks run on a dry run and before a write: the name is free, an OBJECT guide's module resolves and holds the statement, the grants. */
        var dry = await executor!.CreatePlanGuideAsync(permit, definition, dryRun: true, ct);
        var before = new
        {
            database,
            guide = GuideCreateImage(definition),
            cached_matches = dry.CachedMatches,
        };
        if (dry.Outcome != RemediationOutcome.Done)
            return PlanPrepared<CreatePlanGuideFacts>.End(await DryNotDoneAsync(dry, dryRun, statementText, before, onRefusal, ct));

        var facts = new CreatePlanGuideFacts(database, definition, statementText, before);
        return new PlanPrepared<CreatePlanGuideFacts>(facts, executor, dryRun
            ? Answer("dry_run", null, dry.Message + " A person can undo the create from Agent changes: the undo drops the guide.",
                new { dry_run = true, statement = dry.Statement ?? statementText, before, matches = dry.CachedMatches })
            : null);
    }

    internal static Task<RemediationResult> WriteCreatePlanGuideAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, CreatePlanGuideFacts facts, CancellationToken ct)
    {
        /* The statement is rebuilt from the permit's own target plus the facts' ids, so this check catches a different database only (#7108). */
        if (permit.Database is { Length: > 0 } database)
        {
            var now = PlanGuideStatement.Create(database, facts.Definition);
            if (!string.Equals(now, facts.Statement, StringComparison.Ordinal))
                return Task.FromResult(StatementChangedResult("create_plan_guide", facts.Statement, now));
        }

        return executor.CreatePlanGuideAsync(permit, facts.Definition, dryRun: false, ct);
    }

    // ---- plan guide drop ----

    internal static async Task<PlanPrepared<DropPlanGuideFacts>> PrepareDropPlanGuideAsync(NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit, int serverId,
        string serverDisplayName, string database, string guideName, bool dryRun, PlanRefusalSink onRefusal, CancellationToken ct)
    {
        var (executor, ended, _) = await OpenExecutorAsync(owner, logger, serverId, serverDisplayName, database, onRefusal, ct);
        if (ended is not null)
            return PlanPrepared<DropPlanGuideFacts>.End(ended);
        var statementText = PlanGuideStatement.Drop(database, guideName);

        /* One batch in the request's database reads the guide, and the executor refuses a missing guide and a missing grant before anything is dropped. */
        var dry = await executor!.DropPlanGuideAsync(permit, guideName, expected: null, dryRun: true, ct);
        if (dry.Outcome != RemediationOutcome.Done || dry.Guide is null)
            return PlanPrepared<DropPlanGuideFacts>.End(await DryNotDoneAsync(dry, dryRun, statementText, new { database }, onRefusal, ct));

        var read = dry.Guide;

        /* The Undo re-creates the guide through the create's own checks, so a guide that would not pass them (hints or statement over the 4,000,000-character cap,
           an OBJECT guide on a module name that does not normalize) is not dropped: the drop could not be undone. Refused on a dry run as well as a write, before the gate's permit is used. */
        var (undoable, _, undoMessage) = PlanGuideDefinition.TryCreate(read.Name, read.Statement, read.Type, read.ModuleOrBatch, read.Params, read.Hints);
        if (undoable is null)
        {
            var notUndoable = "Plan guide " + guideName + " was not dropped: its definition does not pass the checks a create makes ("
                + undoMessage!.Replace(" Nothing was run.", "", StringComparison.Ordinal) + "), so the Undo could not re-create it. Nothing was run.";
            await onRefusal(GuideNotUndoable, ct);
            return PlanPrepared<DropPlanGuideFacts>.End(Answer("refused", GuideNotUndoable, notUndoable, new { dry_run = dryRun, statement = dry.Statement ?? statementText, before = new { database } }));
        }

        var disabled = dry.GuideDisabled == true;
        var before = new { database, guide = GuideImage(read, disabled) };
        var facts = new DropPlanGuideFacts(database, guideName, read, disabled, statementText, before);
        return new PlanPrepared<DropPlanGuideFacts>(facts, executor, dryRun
            ? Answer("dry_run", null, dry.Message + " A person can undo the drop from Agent changes: the undo re-creates the guide from the definition journaled with the drop.",
                new { dry_run = true, statement = dry.Statement ?? statementText, before })
            : null);
    }

    /// <summary>Makes the change. The drop runs only while the guide still holds the full definition prepared (<c>guide_changed</c> otherwise), which is the binding's check.</summary>
    internal static Task<RemediationResult> WriteDropPlanGuideAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, DropPlanGuideFacts facts, CancellationToken ct) =>
        executor.DropPlanGuideAsync(permit, facts.GuideName, facts.Guide, dryRun: false, ct);
}
