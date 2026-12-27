/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

public sealed partial class InvestigationRequestStore
{
    /// <summary>The evidence section a plan-force check carries (#5632, step 8).</summary>
    public const string ForceCheckEvidenceSection = "plan_force_check";

    /// <summary>The most checks one force gets: two after Query Store passes, then one an hour for 24 hours.</summary>
    public const int MaxForceChecks = 26;

    /// <summary>
    /// Journals <c>action_done</c> with <c>recorded_late</c> for a force whose reply was lost and which the server shows forced
    /// on a re-read (#5632), so <see cref="DueForceChecksSql"/> opens its checks. It runs on a fresh connection with no
    /// cancellation and skips a call that already has its <c>action_done</c>.
    /// </summary>
    public Task<bool> RecordForceTookEffectAsync(Guid requestId, int serverId, string agentId, long calledId, string? afterJson, string note) =>
        RecordLateDoneAsync(requestId, serverId, "agent:" + agentId, calledId, afterJson, note, Now());

    /// <summary>Hours after the force that the last hourly check is due (check 26); nothing opens after one more hour.</summary>
    public const int ForceCheckLastDueHours = 24;

    /// <summary>The hours after the force past which no check opens.</summary>
    public const int ForceCheckStopHours = 25;

    /// <summary>The hours before the force that a check's "before" numbers cover.</summary>
    public const int ForceCheckBeforeHours = 24;

    /// <summary>How long before the force the state read starts, so the collector's capture just before the force is in its window.</summary>
    public const int ForceCheckCaptureLeadMinutes = 30;

    /// <summary>The plans a check lists on each side.</summary>
    public const int ForceCheckPlansShown = 10;

    /// <summary>
    /// The forces an agent made that may still get a check (#5632). $1 now. One row per <c>action_done</c> of an agent-called
    /// <c>plan_force</c> within 25 hours, not undone, with no later done unforce or force of the same query, and no check whose
    /// numbers showed it removed. A <c>query_store</c> pass's <c>collection_time</c> is when the run was logged, after it
    /// finished, so its start is that minus its <c>duration_ms</c>.
    /// </summary>
    internal static readonly string DueForceChecksSql = @"
SELECT c.journal_id, c.request_id, c.server_id,
       COALESCE(c.detail->'before'->>'database', c.detail->'target'->>'database'),
       c.detail->'before'->>'query_id',
       COALESCE(c.detail->'before'->>'plan_id', c.detail->'target'->>'id'),
       d.event_time,
       (c.detail->'before'->'forced_plan')::text,
       COALESCE((SELECT max(f.force_check_no) FROM config.investigation_requests AS f WHERE f.force_check_of = c.journal_id), 0)::int,
       EXISTS (SELECT 1 FROM config.investigation_requests AS f WHERE f.force_check_of = c.journal_id AND f.state IN ('open', 'claimed')),
       (SELECT array_agg(q.pass_start ORDER BY q.pass_start) FROM (
            SELECT l.collection_time - make_interval(secs => COALESCE(l.duration_ms, 0) / 1000.0) AS pass_start
            FROM collect.collection_log AS l
            WHERE l.server_id = c.server_id AND l.collector_name = 'query_store' AND l.status = 'SUCCESS'
              AND l.collection_time >= (d.event_time AT TIME ZONE 'UTC')
              AND l.collection_time - make_interval(secs => COALESCE(l.duration_ms, 0) / 1000.0) >= (d.event_time AT TIME ZONE 'UTC')
              AND l.collection_time <= ($1 AT TIME ZONE 'UTC')
            ORDER BY l.collection_time LIMIT 2) AS q)
FROM config.investigation_journal AS c
JOIN LATERAL (
    SELECT x.journal_id, x.event_time FROM config.investigation_journal AS x
    WHERE x.request_id = c.request_id AND x.event = 'action_done' AND x.detail->>'called_id' = c.journal_id::text
    ORDER BY x.journal_id DESC LIMIT 1) AS d ON true
WHERE c.event = 'action_called'
  AND c.detail->>'kind' = '" + AgentChangeKinds.PlanForce + @"'
  AND c.actor LIKE 'agent:%'
  AND c.event_time >= $1 - interval '" + (ForceCheckStopHours + 1) + @" hours'
  AND d.event_time >= $1 - interval '" + ForceCheckStopHours + @" hours'
  AND d.event_time <= $1
  AND c.request_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM config.investigation_journal AS u
                  WHERE u.request_id = c.request_id AND u.event = 'action_undone' AND u.detail->>'called_id' = c.journal_id::text)
  AND NOT EXISTS (
      SELECT 1 FROM config.investigation_journal AS c2
      JOIN config.investigation_journal AS d2
        ON d2.request_id = c2.request_id AND d2.event = 'action_done' AND d2.detail->>'called_id' = c2.journal_id::text
      WHERE c2.event = 'action_called'
        AND c2.detail->>'kind' IN ('" + AgentChangeKinds.PlanForce + @"', '" + AgentChangeKinds.PlanUnforce + @"')
        AND c2.server_id = c.server_id
        AND c2.journal_id <> c.journal_id
        AND c2.event_time >= c.event_time
        AND COALESCE(c2.detail->'before'->>'database', c2.detail->'target'->>'database') = COALESCE(c.detail->'before'->>'database', c.detail->'target'->>'database')
        AND c2.detail->'before'->>'query_id' = c.detail->'before'->>'query_id'
        AND d2.journal_id > d.journal_id)
  AND NOT EXISTS (
      SELECT 1 FROM config.investigation_requests AS f
      JOIN config.investigation_evidence AS e ON e.request_id = f.request_id AND e.section = '" + ForceCheckEvidenceSection + @"'
      WHERE f.force_check_of = c.journal_id AND e.content->>'state' = 'removed')
ORDER BY d.event_time, c.journal_id
LIMIT 100";

    /// <summary>
    /// A check request (rule 4), copied from the request that placed the force as <see cref="OpenFollowUpSql"/> copies a
    /// follow-up. It sets <c>force_check_of</c> and never <c>follow_up_of</c>, so the placing request keeps its one follow-up.
    /// A second open of the same check answers no row. $1 new id, $2 source request, $3 now, $4 called id, $5 check number.
    /// </summary>
    internal const string OpenForceCheckSql = @"
INSERT INTO config.investigation_requests
    (request_id, route_id, server_id, server_name, family, first_metric, story_path_hash, first_alert_at, last_alert_at,
     window_until, opened_at, expires_at, lease_minutes, autonomy_level, alert_count, max_severity, force_check_of, force_check_no, trigger_kind, chat_thread_of)
SELECT $1, r.route_id, r.server_id, r.server_name, r.family, r.first_metric, r.story_path_hash, r.first_alert_at, r.last_alert_at,
       r.window_until, $3, $3 + (r.expires_at - r.opened_at), r.lease_minutes, r.autonomy_level, r.alert_count, r.max_severity, $4, $5,
       " + ChatKindCopySql + @"
FROM config.investigation_requests AS r
WHERE r.request_id = $2
ON CONFLICT (force_check_of, force_check_no) WHERE force_check_of IS NOT NULL DO NOTHING
RETURNING route_id, server_id, server_name";

    /// <summary>The check number due, and why. Check 1 and 2 follow the first two <c>query_store</c> passes that began after the force; check
    /// n from 3 to 26 is due at T + (n - 2) hours; nothing is due after T + 25 hours. Of the checks due, the highest not yet opened.</summary>
    internal static (int No, string Trigger)? DueForceCheck(DateTime forcedAt, DateTime now, DateTime[] passStarts, int highestOpened)
    {
        if (now > forcedAt.AddHours(ForceCheckStopHours))
            return null;

        var due = 0;
        var trigger = "first_pass";
        if (passStarts.Length >= 1)
            due = 1;
        if (passStarts.Length >= 2)
        {
            due = 2;
            trigger = "second_pass";
        }

        var hours = (int)Math.Floor((now - forcedAt).TotalHours);
        if (hours >= 1)
        {
            var hourly = Math.Min(hours + 2, MaxForceChecks);
            if (hourly > due)
            {
                due = hourly;
                trigger = "hourly";
            }
        }

        return due > highestOpened ? (due, trigger) : null;
    }

    private sealed record ForceCheckCandidate(long CalledId, Guid RequestId, int ServerId, string Database, long QueryId, long PlanId,
        DateTime ForcedAt, string? BeforeForcedPlan, int HighestOpened, bool HasOpen, DateTime[] PassStarts);

    /// <summary>The longest the reads of one check may take together (#13433).</summary>
    internal TimeSpan ForceCheckReadLimit { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>The most passes a check that keeps failing is left out between two attempts (#13433).</summary>
    private const int MaxForceCheckPassesSkipped = 9;

    /// <summary>How long into its checks a sweep still starts another one (#13433). With the limit of one check, a sweep spends at most half
    /// of its 60-second interval on them.</summary>
    internal TimeSpan ForceChecksStartWithin { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>The failed attempts of each force's due check since the last one that opened, and the passes it still sits out, by called id
    /// (#13433). A check is tried again on the next pass after its first failure, then sits out one pass more after each one.</summary>
    private readonly ConcurrentDictionary<long, (int Count, int Skip)> _forceCheckFailures = new();

    /// <summary>The forces that may get a check (<see cref="DueForceChecksSql"/>).</summary>
    private async Task<List<ForceCheckCandidate>> ForceCheckCandidatesAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime now,
        CancellationToken cancellationToken)
    {
        var candidates = new List<ForceCheckCandidate>();
        await using (var command = Command(connection, transaction, DueForceChecksSql, P(now)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(3) || reader.IsDBNull(4) || reader.IsDBNull(5)
                    || !long.TryParse(reader.GetString(4), NumberStyles.Integer, CultureInfo.InvariantCulture, out var queryId)
                    || !long.TryParse(reader.GetString(5), NumberStyles.Integer, CultureInfo.InvariantCulture, out var planId))
                {
                    continue;
                }

                candidates.Add(new ForceCheckCandidate(reader.GetInt64(0), reader.GetGuid(1), reader.GetInt32(2), reader.GetString(3), queryId, planId,
                    DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc), reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.GetInt32(8), reader.GetBoolean(9),
                    reader.IsDBNull(10) ? [] : reader.GetFieldValue<DateTime[]>(10)));
            }
        }

        return candidates;
    }

    /// <summary>
    /// The plan-force check sweep (#5632): reads and opens each check that is due, at most one per force, and none while an earlier check of
    /// that force is open or claimed. A check that failed before goes after the others, one that failed twice or more sits out some sweeps, and one that fails or is not reached stays due (#13433).
    /// It never counts against the route's caps and never changes a force. Returns the checks opened.
    /// </summary>
    private async Task<int> SweepForceChecksAsync(List<InvestigationSweepFailure> failures, DateTime now, CancellationToken cancellationToken)
    {
        var candidates = await SweepStepAsync("the list of plan force checks", failures,
            (connection, transaction) => ForceCheckCandidatesAsync(connection, transaction, now, cancellationToken), cancellationToken);
        if (candidates is null)
        {
            return 0;
        }

        foreach (var gone in _forceCheckFailures.Keys.Except(candidates.Select(c => c.CalledId)).ToList())
        {
            _forceCheckFailures.TryRemove(gone, out _);
        }

        var opened = 0;
        var started = Stopwatch.GetTimestamp();
        var first = true;
        foreach (var candidate in candidates.OrderBy(c => _forceCheckFailures.GetValueOrDefault(c.CalledId).Count))
        {
            if (candidate.HasOpen || DueForceCheck(candidate.ForcedAt, now, candidate.PassStarts, candidate.HighestOpened) is not { } due)
            {
                continue;
            }

            var failedBefore = _forceCheckFailures.GetValueOrDefault(candidate.CalledId);
            if (failedBefore.Skip > 0)
            {
                _forceCheckFailures[candidate.CalledId] = (failedBefore.Count, failedBefore.Skip - 1);
                continue;
            }

            if (!first && Stopwatch.GetElapsedTime(started) >= ForceChecksStartWithin)
            {
                break;
            }

            first = false;
            var step = string.Create(CultureInfo.InvariantCulture, $"plan force check {due.No} of query {candidate.QueryId} on server {candidate.ServerId}");
            var failed = failures.Count;
            /* #13139: the numbers are read on connections of their own, while the sweep holds none and has no transaction open. */
            if (await ReadForceCheckAsync(candidate, due.No, due.Trigger, step, failures, now, cancellationToken) is { } content)
            {
                opened += await SweepStepAsync(step, failures,
                    (connection, transaction) => OpenForceCheckAsync(connection, transaction, candidate, due.No, content, now, cancellationToken), cancellationToken);
            }

            if (failures.Count > failed)
            {
                _forceCheckFailures[candidate.CalledId] = (failedBefore.Count + 1, Math.Min(failedBefore.Count, MaxForceCheckPassesSkipped));
            }
            else
            {
                _forceCheckFailures.TryRemove(candidate.CalledId, out _);
            }
        }

        return opened;
    }

    /// <summary>One check's numbers inside <see cref="ForceCheckReadLimit"/>, or null when the read failed.</summary>
    private async Task<JsonObject?> ReadForceCheckAsync(ForceCheckCandidate candidate, int no, string trigger, string step,
        List<InvestigationSweepFailure> failures, DateTime now, CancellationToken cancellationToken)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(ForceCheckReadLimit);
        try
        {
            return await ForceCheckContentAsync(candidate, no, trigger, now, limit.Token);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            failures.Add(new InvestigationSweepFailure(step, ex is OperationCanceledException
                ? new TimeoutException($"The reads of the check took longer than {ForceCheckReadLimit.TotalSeconds:0.#} seconds.", ex)
                : ex));
            return null;
        }
    }

    /// <summary>Opens one check request with its numbers. Returns 1, or 0 when another sweep opened the same check first.</summary>
    private async Task<int> OpenForceCheckAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, ForceCheckCandidate candidate, int no,
        JsonObject content, DateTime now, CancellationToken cancellationToken)
    {
        var checkId = Guid.NewGuid();
        int routeId, serverId;
        string serverName;
        await using (var insert = Command(connection, transaction, OpenForceCheckSql, P(checkId), P(candidate.RequestId), P(now),
            P(candidate.CalledId), P((short)no)))
        await using (var returned = await insert.ExecuteReaderAsync(cancellationToken))
        {
            if (!await returned.ReadAsync(cancellationToken))
            {
                return 0;
            }

            routeId = returned.GetInt32(0);
            serverId = returned.GetInt32(1);
            serverName = returned.GetString(2);
        }

        /* #7659: a check of a chat request keeps its askers; an alert request has none to copy. */
        await ExecAsync(connection, transaction, CopyAskersSql, cancellationToken, P(checkId), P(candidate.RequestId));

        await ExecAsync(connection, transaction, CopyFollowUpAlertsSql, cancellationToken, P(checkId), P(candidate.RequestId));
        content["force"]!["server_name"] = serverName;
        await ExecAsync(connection, transaction, EvidenceUpsertSql, cancellationToken,
            P(checkId), P(ForceCheckEvidenceSection), P("ready"), P(content.ToJsonString()), P(now));
        await JournalAsync(connection, transaction, now, checkId, routeId, serverId, InvestigationEvents.FollowUp, "service", null,
            new JsonObject
            {
                ["force_check_of"] = candidate.CalledId,
                ["check_no"] = no,
                ["trigger"] = InvestigationEvents.ForceCheckTrigger,
            }.ToJsonString(),
            InvestigationEvents.ForceCheckOnceKey(candidate.CalledId, no), cancellationToken);
        return 1;
    }

    private static string Iso(DateTime? value) =>
        value is null ? null! : DateTime.SpecifyKind(value.Value, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    private static double? Ms(double? microseconds) => microseconds is null ? null : Math.Round(microseconds.Value / 1000.0, 3);

    /// <summary>One plan's numbers for a check: executions, CPU and duration per execution (milliseconds), the largest duration, and the gap
    /// between the largest and the average (a wide gap is a sign of parameter sensitivity).</summary>
    internal static JsonObject PlanNumbers(long planId, DarlingForcedPlanStateReader.Ran run)
    {
        var avgDuration = Ms(run.AvgDurationUs);
        var maxDuration = Ms(run.MaxDurationUs);
        return new JsonObject
        {
            ["plan_id"] = planId,
            ["executions"] = run.Executions,
            ["avg_cpu_ms"] = Ms(run.AvgCpuUs),
            ["avg_duration_ms"] = avgDuration,
            ["max_duration_ms"] = maxDuration,
            ["max_over_avg_duration"] = avgDuration is > 0 && maxDuration is not null ? Math.Round(maxDuration.Value / avgDuration.Value, 2) : null,
            ["first_interval_start"] = Iso(run.FirstExecution),
            ["last_execution"] = Iso(run.LastExecution),
        };
    }

    /// <summary>
    /// One plan's numbers since the force (#13434): those of the intervals that began after it, and apart from them, under
    /// <c>mixed_interval</c>, those of the interval the force falls in. Executions are 0 only where <paramref name="othersCounted"/> says that
    /// an interval after the force is stored and this plan has none, else null.
    /// </summary>
    private static JsonObject SincePlanNumbers(long planId, DarlingForcedPlanStateReader.PlanSince? since, bool othersCounted)
    {
        var numbers = PlanNumbers(planId, since?.After ?? new DarlingForcedPlanStateReader.Ran(0, null));
        if (since?.After is null && (since?.Mixed is not null || !othersCounted))
            numbers["executions"] = null;
        if (since?.Mixed is { } mixed)
        {
            var held = PlanNumbers(planId, mixed);
            held.Remove("plan_id");
            numbers["mixed_interval"] = held;
        }

        return numbers;
    }

    private static string StateWord(ForcedPlanState state) => state switch
    {
        ForcedPlanState.Working => "working",
        ForcedPlanState.NotExercised => "not_exercised",
        ForcedPlanState.Ignored => "ignored",
        ForcedPlanState.Failing => "failing",
        ForcedPlanState.UnknownPlanNotCollected => "unknown_plan_not_collected",
        _ => "removed",
    };

    /// <summary>The caveat every check carries: stored stats are per Query Store interval.</summary>
    public const string ForceCheckIntervalCaveat =
        "Stored Query Store stats are per interval (60 minutes by default), and the interval the force falls in holds executions from before and after it. "
        + "The stored numbers cannot split them, so 'since the force' counts only intervals whose first execution is after it, and the numbers of the other one are apart, under mixed_interval.";

    /// <summary>What a check says when no interval after the force is stored yet (#13434).</summary>
    internal const string NoIntervalSinceForceNote =
        "No stored Query Store interval began after the force yet, so there are no numbers since the force.";

    /// <summary>
    /// The numbers of one check (#5632), frozen at open, with the gap between average and maximum duration of the forced plan
    /// on both sides of the force. <c>force.server_name</c> is filled in when the check opens.
    /// </summary>
    private async Task<JsonObject> ForceCheckContentAsync(ForceCheckCandidate force, int checkNo, string trigger, DateTime now,
        CancellationToken cancellationToken)
    {
        var read = await DarlingForcedPlanStateReader.ReadAsync(_dataSource, force.ServerId, DatabaseFilter.One(force.Database), force.QueryId,
            force.ForcedAt.AddMinutes(-ForceCheckCaptureLeadMinutes), now, new Dictionary<(string Database, long PlanId), DateTime> { [(force.Database, force.PlanId)] = force.ForcedAt },
            _commandTimeoutSeconds, cancellationToken: cancellationToken);
        var fact = read.Plans.FirstOrDefault(p => p.PlanId == force.PlanId && string.Equals(p.DatabaseName, force.Database, StringComparison.Ordinal));
        var before = await DarlingForcedPlanStateReader.ReadWindowAsync(_dataSource, force.ServerId, force.Database, force.QueryId,
            force.ForcedAt.AddHours(-ForceCheckBeforeHours), force.ForcedAt, _commandTimeoutSeconds, cancellationToken);

        JsonObject? forcedBefore = null;
        long? forcedBeforeId = null;
        if (force.BeforeForcedPlan is not null && JsonNode.Parse(force.BeforeForcedPlan) is JsonObject previous)
        {
            forcedBefore = previous;
            forcedBeforeId = previous["plan_id"] is JsonValue pid && pid.TryGetValue(out long id) ? id : null;
        }

        /* The old plan: the plan forced before, else the one with the most executions before the force other than the forced plan. */
        var oldPlan = forcedBeforeId is not null && forcedBeforeId != force.PlanId
            ? forcedBeforeId
            : before.Where(p => p.PlanId != force.PlanId).Select(p => (long?)p.PlanId).FirstOrDefault();

        var since = await DarlingForcedPlanStateReader.ReadSinceForceAsync(_dataSource, force.ServerId, force.Database, force.QueryId,
            force.ForcedAt, now, _commandTimeoutSeconds, cancellationToken);
        var anyAfter = since.Values.Any(p => p.After is not null);
        JsonObject SinceNumbers(long planId) => SincePlanNumbers(planId, since.GetValueOrDefault(planId), anyAfter);

        var sincePlans = new JsonArray();
        JsonObject? forcedSince = null;
        if (fact is not null)
        {
            forcedSince = SinceNumbers(fact.PlanId);
            sincePlans.Add(forcedSince.DeepClone());
            /* #6160: a variant is the force running under a new plan id, listed after the forced plan and marked, never counted as another plan. */
            foreach (var variant in fact.VariantPlans.Take(ForceCheckPlansShown - 1))
            {
                var numbers = SinceNumbers(variant.PlanId);
                numbers["variant_of_forced"] = true;
                sincePlans.Add(numbers);
            }

            /* A definite other plan is the evidence for IGNORED, which beats an unknown, so other plans are listed before the unknown ones and
               an unknown can't push them out of the shown plans. */
            foreach (var other in fact.OtherPlans.Take(Math.Max(0, ForceCheckPlansShown - sincePlans.Count)))
                sincePlans.Add(SinceNumbers(other.PlanId));

            /* #6221: a later plan whose stored XML is not there yet is neither a variant nor another plan; it is listed, marked, and the state says so. */
            foreach (var unknown in fact.UnknownPlans.Take(Math.Max(0, ForceCheckPlansShown - sincePlans.Count)))
            {
                var numbers = SinceNumbers(unknown.PlanId);
                numbers["plan_xml_not_stored"] = true;
                sincePlans.Add(numbers);
            }
        }
        else
        {
            /* The collector has not captured the force yet (a check can open before the forced-plans pass): the plans' own numbers, so the check
               still shows what ran. The forced plan comes first, so the cut never drops it. */
            foreach (var planId in since.OrderByDescending(p => p.Key == force.PlanId)
                         .ThenByDescending(p => (p.Value.After?.Executions ?? 0) + (p.Value.Mixed?.Executions ?? 0)).ThenBy(p => p.Key)
                         .Select(p => p.Key).Take(ForceCheckPlansShown))
            {
                var numbers = SinceNumbers(planId);
                if (planId == force.PlanId)
                    forcedSince = numbers;
                sincePlans.Add(numbers);
            }
        }

        var beforePlans = new JsonArray();
        foreach (var plan in before.Take(ForceCheckPlansShown))
            beforePlans.Add(PlanNumbers(plan.PlanId, plan.Run));
        var forcedBeforeRun = before.FirstOrDefault(p => p.PlanId == force.PlanId);

        var state = fact is null ? "not_captured" : StateWord(fact.State);
        return new JsonObject
        {
            ["state"] = state,
            ["force"] = new JsonObject
            {
                ["server_id"] = force.ServerId,
                ["server_name"] = null,
                ["database"] = force.Database,
                ["query_id"] = force.QueryId,
                ["plan_id"] = force.PlanId,
                ["forced_at"] = Iso(force.ForcedAt),
                ["request_id"] = force.RequestId.ToString("D"),
                ["called_id"] = force.CalledId,
                ["plan_forced_before"] = forcedBefore?.DeepClone(),
            },
            ["check"] = new JsonObject { ["no"] = checkNo, ["of"] = MaxForceChecks, ["trigger"] = trigger, ["opened_at"] = Iso(now) },
            ["since_force"] = new JsonObject
            {
                ["from"] = Iso(force.ForcedAt),
                ["to"] = Iso(now),
                ["forced_plan"] = forcedSince?.DeepClone(),
                ["plans"] = sincePlans,
                ["note"] = anyAfter ? null : NoIntervalSinceForceNote + (checkNo < MaxForceChecks ? " A later check can have them." : ""),
                /* From the fact, not the shown list: with many variants listed first, another plan can fall off the list (#6160). */
                ["other_plans_ran"] = fact is not null ? fact.OtherPlans.Count > 0 : sincePlans.Any(p => p is JsonObject o && o["plan_id"] is JsonValue v && v.TryGetValue(out long id) && id != force.PlanId && o["variant_of_forced"] is null),
                ["variant_plans_ran"] = sincePlans.Any(p => p is JsonObject o && o["variant_of_forced"] is not null),
                /* #6221: later plans that ran whose stored XML is not there, so a variant or another plan is not known. The check stays open to the
                   next one (only a removed force closes the sweep). */
                ["unknown_plans_ran"] = fact is not null && fact.UnknownPlans.Count > 0,
                ["unknown_reason"] = fact?.UnknownReason,
                ["stats_complete"] = read.StatsComplete,
            },
            ["before_force"] = new JsonObject
            {
                ["from"] = Iso(force.ForcedAt.AddHours(-ForceCheckBeforeHours)),
                ["to"] = Iso(force.ForcedAt),
                ["old_plan_id"] = oldPlan,
                ["old_plan_reason"] = forcedBeforeId is not null && forcedBeforeId != force.PlanId ? "forced_before" : oldPlan is null ? null : "most_executions",
                ["old_plan"] = oldPlan is long o && before.FirstOrDefault(p => p.PlanId == o) is { } old ? PlanNumbers(old.PlanId, old.Run) : null,
                ["forced_plan"] = forcedBeforeRun is null ? null : PlanNumbers(forcedBeforeRun.PlanId, forcedBeforeRun.Run),
                ["plans"] = beforePlans,
            },
            ["duration_gap"] = new JsonObject
            {
                ["since_force_max_over_avg"] = forcedSince?["max_over_avg_duration"]?.DeepClone(),
                ["before_force_max_over_avg"] = forcedBeforeRun is null ? null : PlanNumbers(forcedBeforeRun.PlanId, forcedBeforeRun.Run)["max_over_avg_duration"]?.DeepClone(),
            },
            ["failures"] = new JsonObject
            {
                ["force_failure_count"] = fact?.FailureCount,
                ["last_force_failure_reason"] = fact?.FailureReason,
            },
            ["plan_guide"] = fact?.PlanGuide is { } guide
                ? new JsonObject { ["name"] = guide.Name, ["enabled"] = guide.Enabled, ["scope"] = guide.Scope }
                : null,
            ["interval_caveat"] = ForceCheckIntervalCaveat,
        };
    }
}
