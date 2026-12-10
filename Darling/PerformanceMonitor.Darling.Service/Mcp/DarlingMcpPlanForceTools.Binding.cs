/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The binding of each Level 3 tool (#7109): the facts a proposal stores and a press compares. Both sides build them here from the prepare step's
/// result, so they cannot drift apart. A press that read the same facts gets the same keys and values, and any real change shows as a changed key.
/// What changes every minute and does not decide the change (evict's before image from collected statistics, the journal images) stays out.
/// </summary>
public sealed partial class DarlingMcpPlanForceTools
{
    /// <summary>Force and unforce: the statement, the plan forced now and whether the asked plan is forced.</summary>
    internal static JsonObject ForcePlanBinding(ForcePlanFacts facts) =>
        BindingObject(new { statement = facts.Statement, forced_plan_id = facts.ForcedPlanId, is_forced = facts.IsForced });

    /// <summary>The key a force proposal's target stores the plan the call named under (<see cref="ForceProposalTarget"/>), which the press reads back.</summary>
    internal const string ExpectedPlanHashKey = "expected_plan_hash";

    /// <summary>
    /// A force proposal's stored target: the database, query and plan, and the plan's hash (<paramref name="namedPlanHash"/>) under <see cref="ExpectedPlanHashKey"/> when there
    /// is one: the hash the call named, or with none named the live hash when the collected rows carry it (<c>ProposalPlanHashFor</c>). The press prepares the force again
    /// from it, so it runs the same plan-hash check. With no hash (none named and none collected) the target stores the three values alone.
    /// </summary>
    internal static object ForceProposalTarget(string database, long queryId, long planId, string? namedPlanHash) =>
        namedPlanHash is null
            ? (object)new { database, query_id = queryId, plan_id = planId }
            : new { database, query_id = queryId, plan_id = planId, expected_plan_hash = namedPlanHash };

    /// <summary>Evict: the statement. The dry run proved the handle is cached. The before image is not binding.</summary>
    internal static JsonObject EvictPlanBinding(EvictPlanFacts facts) => BindingObject(new { statement = facts.Statement });

    /// <summary>Recompile: the statement and the object type the server reported.</summary>
    internal static JsonObject RecompileModuleBinding(RecompileModuleFacts facts) =>
        BindingObject(new { statement = facts.Statement, object_type = facts.ObjectType });

    /// <summary>Create plan guide: the statement.</summary>
    internal static JsonObject CreatePlanGuideBinding(CreatePlanGuideFacts facts) => BindingObject(new { statement = facts.Statement });

    /// <summary>Drop plan guide: the full definition read on the server, its disabled flag and the statement.</summary>
    internal static JsonObject DropPlanGuideBinding(DropPlanGuideFacts facts) =>
        BindingObject(new { guide = GuideImage(facts.Guide), disabled = facts.Disabled, statement = facts.Statement });

    /// <summary>
    /// SQL Server and Azure kill: the session, its login time and <c>last_request_end_time</c> (UTC, with the server-local values the kill batch
    /// compares), its status, open transaction count and the database it is in. A session that ran a new batch since the proposal has a new last end
    /// time, and one that moved to another database has a new database id, so the press ends the proposal <c>superseded</c>. A batch or a move
    /// between the confirming press and the write is refused by the kill batch itself.
    /// </summary>
    internal static JsonObject SqlKillBindingObject(SqlKillBinding binding) => BindingObject(new
    {
        session_id = binding.SessionId,
        login_time = binding.LoginTimeUtc,
        login_time_server_local = binding.LoginTimeServerLocal,
        last_request_end_time = binding.LastRequestEndTimeUtc,
        last_request_end_time_server_local = binding.LastRequestEndTimeServerLocal,
        status = binding.Status,
        open_transaction_count = binding.OpenTransactionCount,
        database_id = binding.DatabaseId,
    });

    /// <summary>PostgreSQL kill: the binding as <see cref="PgKillBindingImage"/> shapes it.</summary>
    internal static JsonObject PgKillBindingObject(PgKillBinding binding) => BindingObject(PgKillBindingImage(binding));

    private static JsonObject BindingObject(object image) => JsonSerializer.SerializeToNode(image, McpHelpers.JsonOptions)!.AsObject();
}
