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
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One action and target that ran on a server (#14548), with how often and when last. <paramref name="Item"/> is the query id of a force or
/// unforce, the query hash of an eviction, the module of a recompile and the digest of the guided statement of a plan guide.
/// A kill has a login, program and database, or none of them: that row counts every kill on the server.
/// </summary>
public sealed record RepeatedServerAction(string Kind, string? Database, string? Item, string? GuideName, string? Login, string? Program,
    int Runs, DateTime LastUtc)
{
    public bool IsEveryKill => Kind == AgentChangeKinds.SessionKill && Login is null;
}

public sealed partial class InvestigationRequestStore
{
    /* #14548: bounded by ix_investigation_journal_time, then the called row by its key. Only action_done means the server changed. An eviction
       counts once for each query hash its plan held, and its record names no database. $1 server, $2 since. */
    internal const string RepeatedActionsSql = @"
WITH runs AS (
    SELECT c.journal_id, d.event_time AS run_at, c.detail->>'kind' AS kind, c.detail->'before' AS b
    FROM config.investigation_journal AS d
    JOIN config.investigation_journal AS c
      ON c.journal_id = CASE WHEN d.detail->>'called_id' ~ '^[0-9]{1,18}$' THEN (d.detail->>'called_id')::bigint END
    LEFT JOIN config.investigation_requests AS r ON r.request_id = c.request_id
    WHERE d.event = 'action_done'
      AND d.event_time >= $2
      AND d.server_id = $1
      AND c.event = 'action_called'
      AND r.practice_of IS NULL
), kills AS (
    SELECT kind, run_at,
           nullif(coalesce(b->'session'->>'database_name', b->'session'->>'database'), '') AS db,
           nullif(b->'session'->>'login_name', '') AS login,
           nullif(coalesce(b->'session'->>'program_name', b->'session'->>'application_name'), '') AS program
    FROM runs
    WHERE kind = '" + AgentChangeKinds.SessionKill + @"'
), targets AS (
    SELECT kind, run_at, b->>'database' AS db, b->>'query_id' AS item, NULL::text AS guide, NULL::text AS login, NULL::text AS program
    FROM runs
    WHERE kind IN ('" + AgentChangeKinds.PlanForce + "', '" + AgentChangeKinds.PlanUnforce + @"')
      AND b->>'database' IS NOT NULL AND b->>'query_id' IS NOT NULL
    UNION ALL
    SELECT kind, run_at, NULL, hash, NULL, NULL, NULL
    FROM (
        SELECT DISTINCT r.journal_id, r.kind, r.run_at, s.value->>'query_hash' AS hash
        FROM runs AS r
        CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(r.b->'statements') = 'array' THEN r.b->'statements' ELSE '[]'::jsonb END) AS s
        WHERE r.kind = '" + AgentChangeKinds.PlanEvict + @"') AS e
    WHERE hash IS NOT NULL
    UNION ALL
    SELECT kind, run_at, b->>'database', b->>'module', NULL, NULL, NULL
    FROM runs
    WHERE kind = '" + AgentChangeKinds.ModuleRecompile + @"'
      AND b->>'database' IS NOT NULL AND b->>'module' IS NOT NULL
    UNION ALL
    SELECT kind, run_at, b->>'database',
           encode(sha256(convert_to((b->'guide'->>'statement') || chr(31) || coalesce(b->'guide'->>'module_or_batch', ''), 'UTF8')), 'hex'),
           b->'guide'->>'name', NULL, NULL
    FROM runs
    WHERE kind IN ('" + AgentChangeKinds.PlanGuideCreate + "', '" + AgentChangeKinds.PlanGuideDrop + @"')
      AND b->>'database' IS NOT NULL AND b->'guide'->>'statement' IS NOT NULL
    UNION ALL
    SELECT kind, run_at, db, NULL, NULL, login, program
    FROM kills
    WHERE db IS NOT NULL AND login IS NOT NULL AND program IS NOT NULL
    UNION ALL
    SELECT kind, run_at, NULL, NULL, NULL, NULL, NULL
    FROM kills
)
SELECT kind, (array_agg(db ORDER BY run_at DESC))[1], (array_agg(item ORDER BY run_at DESC))[1], (array_agg(guide ORDER BY run_at DESC))[1],
       login, program, count(*)::int, max(run_at) AS last_at
FROM targets
GROUP BY kind, lower(db), lower(item), login, program
ORDER BY last_at DESC, kind, lower(db), lower(item), login, program";

    /* The query hashes of a pending eviction's plan, from the same rows and the same 24 hours the eviction's own record is built from. */
    private const string PlanQueryHashesSql = @"
SELECT DISTINCT query_hash
FROM collect.query_stats
WHERE server_id = $1 AND upper(plan_handle) = upper($2) AND collection_time >= $3 AND query_hash IS NOT NULL";

    /// <summary>Every action and target that ran on a server since <paramref name="sinceUtc"/> (#14548), newest first. A run by an agent and a
    /// run a person approved both count, and so does one undone later. A run whose record names no target is left out.</summary>
    public async Task<IReadOnlyList<RepeatedServerAction>> RepeatedActionsAsync(int serverId, DateTime sinceUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<RepeatedServerAction>();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, RepeatedActionsSql, P(serverId), P(sinceUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        string? Value(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
        while (await reader.ReadAsync(cancellationToken))
            rows.Add(new RepeatedServerAction(reader.GetString(0), Value(1), Value(2), Value(3), Value(4), Value(5), reader.GetInt32(6),
                DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)));
        return rows;
    }

    /// <summary>
    /// The line a person who approves reads when the proposal's action already ran on its target (#14548), or null: for a first run, a proposal
    /// that is not pending, and a target the store cannot name. It holds a count and a time, never collected text.
    /// </summary>
    public async Task<string?> RepeatedRunLineAsync(ActionProposalRow proposal, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(proposal);
        if (proposal.State != ProposalStates.Pending)
            return null;
        var kind = ChangeKindForTool(proposal.Tool);
        var runs = (await RepeatedActionsAsync(proposal.ServerId, proposal.ProposedAt.AddDays(-InvestigationRepeatedAction.Days), cancellationToken))
            .Where(r => r.Kind == kind).ToList();
        if (runs.Count == 0)
            return null;

        var target = JsonNode.Parse(proposal.TargetJson) as JsonObject ?? [];
        /* A kill proposal stores the session id and no login, so its line counts every kill on the server. */
        if (kind == AgentChangeKinds.SessionKill)
            return runs.Find(r => r.IsEveryKill) is { } kills ? InvestigationRepeatedAction.KillText(kills.Runs) + LastText(kills) : null;

        string? database = null;
        IReadOnlyList<string> items;
        if (kind == AgentChangeKinds.PlanEvict)
        {
            items = await PlanQueryHashesAsync(proposal, Value(target, "plan_handle"), cancellationToken);
        }
        else
        {
            database = Value(target, "database");
            var guide = kind == AgentChangeKinds.PlanGuideDrop ? (JsonNode.Parse(proposal.BindingJson) as JsonObject)?["guide"] : target["definition"];
            var item = kind switch
            {
                AgentChangeKinds.ModuleRecompile => Value(target, "module"),
                AgentChangeKinds.PlanGuideCreate or AgentChangeKinds.PlanGuideDrop => GuideDigest(guide as JsonObject),
                _ => Value(target, "query_id"),
            };
            if (database is null || item is null)
                return null;
            items = [item];
        }

        var match = runs.Where(r => string.Equals(r.Database, database, StringComparison.OrdinalIgnoreCase)
                && items.Contains(r.Item, StringComparer.OrdinalIgnoreCase))
            .MaxBy(r => r.Runs);
        return match is null
            ? null
            : string.Create(CultureInfo.InvariantCulture,
                $"Ran {match.Runs} {(match.Runs == 1 ? "time" : "times")} on this target in the last {InvestigationRepeatedAction.Days} days") + LastText(match);
    }

    /// <inheritdoc cref="ISlackThreadRowSource.ProposalRepeatLineAsync"/>
    public async Task<string?> ProposalRepeatLineAsync(Guid proposalId, CancellationToken cancellationToken = default) =>
        await GetProposalAsync(proposalId, cancellationToken) is { } proposal ? await RepeatedRunLineAsync(proposal, cancellationToken) : null;

    private static string LastText(RepeatedServerAction run) =>
        ", last on " + run.LastUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC.";

    private static string? Value(JsonObject? o, string name) =>
        o?[name] is JsonValue v ? (v.TryGetValue(out string? s) ? s : v.ToJsonString()) : null;

    /// <summary>The plan guide key of <see cref="RepeatedActionsSql"/>, over the same two fields.</summary>
    private static string? GuideDigest(JsonObject? guide) => Value(guide, "statement") is { } statement
        ? Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(statement + "\u001f" + Value(guide, "module_or_batch"))))
        : null;

    private async Task<IReadOnlyList<string>> PlanQueryHashesAsync(ActionProposalRow proposal, string? planHandle, CancellationToken cancellationToken)
    {
        var hashes = new List<string>();
        if (planHandle is null)
            return hashes;
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, PlanQueryHashesSql, P(proposal.ServerId), PText(planHandle),
            new NpgsqlParameter<DateTime>
            {
                TypedValue = DateTime.SpecifyKind(proposal.ProposedAt.AddHours(-24), DateTimeKind.Unspecified),
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
            });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            hashes.Add(reader.GetString(0));
        return hashes;
    }
}
