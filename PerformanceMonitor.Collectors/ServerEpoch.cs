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
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Identity-epoch detection for a server's cumulative counters (#3653 A5). Delta families subtract from a baseline
/// cached under <c>server_id</c>. A restart, a failover or re-pointed endpoint, or <c>pg_stat_statements_reset()</c>
/// leaves it describing another instance, and a counter that ROSE slips past the reset branch.
/// <para>The epoch pair: <c>sqlserver_start_time</c> and <c>@@SERVERNAME</c>, <c>stats_reset</c> for PostgreSQL
/// statements, <c>pg_postmaster_start_time()</c> for Aurora waits. It is compared with the LAST PERSISTED pair in
/// <c>collector_state</c> (#3614), so a restart while the host was down is caught. On a change the carrier forgets
/// the affected baselines before subtracting.</para>
/// <para>Unknown is not different: only a value-to-different-value change is an epoch, and null never overwrites a
/// known value (<see cref="Merge"/>). <c>sqlserver_start_time</c> is null without VIEW SERVER STATE and absent on
/// Azure SQL DB.</para>
/// <para>SQL Server carriers: <c>wait_stats</c> runs first and observes before its <c>WritePayload</c> (#3694), and
/// <c>cpu_utilization</c> covers it being disabled. Neither reads the pair on Azure SQL DB. Each compares under its
/// own name, so <see cref="ObserveInstance"/> remembers the identity last forgotten to: a second
/// <c>ClearServer</c> would cost families another (0, 0) pass. The memo is not persisted.</para>
/// <para>Not done: with <c>wait_stats</c> off, collector order leaves the #3694 residue.</para>
/// </summary>
public static class ServerEpoch
{
    /// <summary>
    /// One observed identity: the instance's start time and its name, either unknown. For the statements epoch only
    /// <see cref="StartTime"/> is used (it carries <c>stats_reset</c>). The start time is compared as the target reported it, a
    /// local <c>datetime2</c> from SQL Server or a UTC <c>timestamptz</c> from PostgreSQL, never converted.
    /// </summary>
    public readonly record struct Stamp(DateTime? StartTime, string? Name)
    {
        /// <summary>Neither component known — nothing to persist and nothing to compare.</summary>
        public bool IsEmpty => !StartTime.HasValue && Name is null;
    }

    /* The collector_state keys the carriers write, under their own collector_name. Whole keys, not
       *KeyPrefix constants: one row per server, never per database, so the prune census that governs
       per-database prefixes does not apply and no prune is owed. The store keeps them for the life of the
       server_id, as it does default_trace_events' trace-file path. */

    /// <summary>The persisted instance identity (<see cref="Serialize"/> form) for a SQL Server target.</summary>
    public const string IdentityStateKey = "identity_epoch";

    /// <summary>The instance identity the latest epoch change REPLACED — old beside new, so the store carries both sides of the most recent discontinuity without a rung.</summary>
    public const string IdentityPreviousStateKey = "identity_epoch_previous";

    /// <summary>The persisted <c>pg_stat_statements_info.stats_reset</c> for a PostgreSQL target's statements family.</summary>
    public const string StatementsStateKey = "statements_epoch";

    /// <summary>The last observed cumulative <c>pg_stat_statements_info.dealloc</c> (eviction passes) for a PostgreSQL target.</summary>
    public const string StatementsDeallocStateKey = "statements_dealloc";

    /// <summary>The <c>stats_reset</c> the latest statements epoch change replaced.</summary>
    public const string StatementsPreviousStateKey = "statements_epoch_previous";

    /// <summary>The persisted <c>pg_postmaster_start_time()</c> for an Aurora PostgreSQL target's wait family (<c>pg_wait_stats</c>).</summary>
    public const string PostmasterStateKey = "postmaster_epoch";

    /// <summary>The postmaster start time the latest wait-family epoch change replaced.</summary>
    public const string PostmasterPreviousStateKey = "postmaster_epoch_previous";

    /* The measurement labels — counts, per CollectorMeasurement's grammar. Rendered as `identity_epoch_changes=1`
       onto the carrier run's collection_log.error_message by both hosts (#3161): that row, with its
       collection_time, IS the discontinuity marker in the store. A count of one, because a run observes one
       identity; the label is what a reader keys on. */

    /// <summary>Count of instance identity changes this run observed (0 or 1).</summary>
    public const string IdentityChangesMeasurement = "identity_epoch_changes";

    /// <summary>Count of statements-epoch changes this run observed (0 or 1).</summary>
    public const string StatementsChangesMeasurement = "statements_epoch_changes";

    /// <summary>Count of pg_stat_statements eviction passes since the previous run (0 means known, none).</summary>
    public const string StatementsDeallocMeasurement = "statements_dealloc";

    /// <summary>Count of postmaster-epoch (Aurora wait family) changes this run observed (0 or 1).</summary>
    public const string PostmasterChangesMeasurement = "postmaster_epoch_changes";

    private const char Separator = '|';

    /* The identity each calculator's baselines were last forgotten TO, per server (the "two carriers, one
       forget" paragraph above). Keyed on the calculator instance through a ConditionalWeakTable rather than
       held in a static map: the memo describes THAT calculator's cache, so it must live and die with it — a
       test's fresh calculator or a host that rebuilt its runtime starts with no memo and forgets on first
       sight, and nothing here pins a calculator in memory. One entry per server_id; a ConcurrentDictionary
       because Darling runs its server bodies concurrently against one calculator. A Stamp, not the serialized
       text, so the check is IsNewEpoch's own "unknown is not different" rule: a second observer whose
       reading agrees on every component both sides know has nothing to forget. */
    private static readonly ConditionalWeakTable<ICollectorDeltaCalculator, ConcurrentDictionary<int, Stamp>> s_forgottenTo = new();

    /// <summary>
    /// True when some component of <paramref name="current"/> is KNOWN on both sides and differs from <paramref name="prior"/>.
    /// Unknown on either side is no evidence, and neither is a null prior. Names compare case-insensitively because
    /// <c>@@SERVERNAME</c> is a SQL Server identifier.
    /// </summary>
    public static bool IsNewEpoch(Stamp? prior, Stamp current)
    {
        if (!prior.HasValue)
        {
            return false;
        }

        var p = prior.Value;

        var startTimeMoved = p.StartTime.HasValue && current.StartTime.HasValue
            && p.StartTime.Value != current.StartTime.Value;
        var nameMoved = p.Name is not null && current.Name is not null
            && !string.Equals(p.Name, current.Name, StringComparison.OrdinalIgnoreCase);

        return startTimeMoved || nameMoved;
    }

    /// <summary>
    /// The identity to persist after an observation: each component is the current one when known, otherwise the prior one. A
    /// permission-poor or Azure pass that observes nothing so never erases a known start time.
    /// </summary>
    public static Stamp Merge(Stamp? prior, Stamp current)
        => new(current.StartTime ?? prior?.StartTime, current.Name ?? prior?.Name);

    /// <summary>
    /// The stored form: <c>start-time|name</c>, the start time in round-trip (<c>O</c>) form so its ticks and
    /// its Kind survive the text, either component empty when unknown. Culture-invariant on both sides.
    /// </summary>
    public static string Serialize(Stamp stamp)
    {
        var start = stamp.StartTime.HasValue
            ? stamp.StartTime.Value.ToString("O", CultureInfo.InvariantCulture)
            : string.Empty;

        return start + Separator + (stamp.Name ?? string.Empty);
    }

    /// <summary>
    /// Reads a <see cref="Serialize"/>d identity back. False on a null, empty or malformed value, which the caller treats as "no
    /// prior": an unreadable prior can only make one observation late, never manufacture an epoch.
    /// </summary>
    public static bool TryParse(string? text, out Stamp stamp)
    {
        stamp = default;
        if (string.IsNullOrEmpty(text))
        {
            return false;
        }

        var separator = text.IndexOf(Separator, StringComparison.Ordinal);
        if (separator < 0)
        {
            return false;
        }

        var startText = text[..separator];
        var name = separator + 1 < text.Length ? text[(separator + 1)..] : null;

        DateTime? startTime = null;
        if (startText.Length > 0)
        {
            if (!DateTime.TryParseExact(startText, "O", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed))
            {
                return false;
            }

            startTime = parsed;
        }

        stamp = new Stamp(startTime, name);
        return true;
    }

    /// <summary>
    /// The collectors that persist the instance identity (<see cref="IdentityStateKey"/>), in the order a reader tries them.
    /// <c>cpu_utilization</c> keeps carrying it when an operator turns <c>wait_stats</c> off.
    /// </summary>
    public static readonly IReadOnlyList<string> IdentityCarrierCollectors = new[] { "wait_stats", "cpu_utilization" };

    /// <summary>
    /// The <c>@@SERVERNAME</c> in one carrier's persisted state (<see cref="IdentityStateKey"/>), or null when the state
    /// has no identity row or the row holds no name. This is the last name the instance reported, not a live one.
    /// </summary>
    public static string? LastKnownName(IReadOnlyDictionary<string, string> state)
    {
        ArgumentNullException.ThrowIfNull(state);

        return state.TryGetValue(IdentityStateKey, out var text) && TryParse(text, out var stamp) && !string.IsNullOrWhiteSpace(stamp.Name)
            ? stamp.Name
            : null;
    }

    /// <summary>
    /// The last-known <c>@@SERVERNAME</c> of one registration: the first carrier in <see cref="IdentityCarrierCollectors"/> whose
    /// state holds a name decides. Null when none does.
    /// </summary>
    /// <param name="readCarrierState">Reads one carrier's persisted state, given the carrier's collector name. A failed read
    /// returns no state, which reads as no name.</param>
    public static async Task<string?> LastKnownNameAsync(Func<string, Task<Dictionary<string, string>>> readCarrierState)
    {
        ArgumentNullException.ThrowIfNull(readCarrierState);

        foreach (var carrier in IdentityCarrierCollectors)
        {
            var name = LastKnownName(await readCarrierState(carrier));
            if (name is not null)
            {
                return name;
            }
        }

        return null;
    }

    /// <summary>
    /// The instance-identity observation for SQL Server, compared with the CALLING collector's
    /// <see cref="IdentityStateKey"/>. On an epoch it forgets every baseline and pass window
    /// (<see cref="ICollectorDeltaCalculator.ClearServer"/>) unless the other carrier already did this pass, records
    /// <see cref="IdentityChangesMeasurement"/> and the replaced pair. Persists only on change. True when the pair moved.
    /// </summary>
    public static bool ObserveInstance(CollectorContext context, Stamp current)
    {
        ArgumentNullException.ThrowIfNull(context);

        var prior = Prior(context, IdentityStateKey);
        var changed = IsNewEpoch(prior, current);
        if (changed)
        {
            /* IsNewEpoch is false on a null prior, so this is the known pair the epoch replaces. */
            var replaced = prior.GetValueOrDefault();
            var forgottenTo = s_forgottenTo.GetOrCreateValue(context.Deltas);
            if (!forgottenTo.TryGetValue(context.ServerId, out var known) || IsNewEpoch(known, current))
            {
                context.Deltas.ClearServer(
                    context.ServerId,
                    "identity epoch changed. " + DescribeChange(replaced, current)
                    + ": every delta baseline and pass window for this server was forgotten, so this pass re-baselines "
                    + "and the next reports the first interval measured on the instance the connection now reaches");
                /* What was observed, not the merge with the prior: the prior's components describe the OLD
                   instance, and a component the new one has not reported yet stays unknown here so a later
                   observer that does know it compares against nothing rather than against a guess. */
                forgottenTo[context.ServerId] = current;
            }
            else
            {
                /* Already on this identity; a component that only this observer knows joins the memo. */
                forgottenTo[context.ServerId] = Merge(known, current);
            }

            context.Measure(IdentityChangesMeasurement, 1);
            context.PendingState[IdentityPreviousStateKey] = Serialize(replaced);
        }

        Persist(context, IdentityStateKey, prior, current);
        return changed;
    }

    /// <summary>
    /// The statements-epoch observation: <c>pg_stat_statements_info.stats_reset</c> (null before 1.9 / PG 14), which
    /// moves on reset, an unsaved crash, or another instance. It says nothing about other counters, so only
    /// <paramref name="groups"/> are forgotten. Returns true on an epoch.
    /// </summary>
    public static bool ObserveStatements(CollectorContext context, DateTime? statsReset, params string[] groups)
    {
        ArgumentNullException.ThrowIfNull(context);

        var current = new Stamp(statsReset, null);
        var prior = Prior(context, StatementsStateKey);
        var changed = IsNewEpoch(prior, current);
        if (changed)
        {
            var replaced = prior.GetValueOrDefault();
            context.Deltas.ClearGroups(
                context.ServerId,
                "pg_stat_statements epoch changed: stats_reset " + Describe(replaced.StartTime) + " → " + Describe(current.StartTime)
                + ": the pg_statement_stats baselines and pass window were forgotten, so this pass re-baselines the "
                + "family and the next reports the first interval measured against the reset counters",
                groups);
            context.Measure(StatementsChangesMeasurement, 1);
            context.PendingState[StatementsPreviousStateKey] = Serialize(replaced);
        }

        Persist(context, StatementsStateKey, prior, current);
        return changed;
    }

    /// <summary>
    /// #4677: records pg_stat_statements eviction passes since the last pass as the <see cref="StatementsDeallocMeasurement"/>
    /// count on this run's collection_log row, and stages the cumulative value. Null records nothing. The first known value only
    /// seeds. After an epoch change, or when the counter went down, the count is the current value because dealloc restarted from
    /// zero.
    /// </summary>
    public static void ObserveStatementsDealloc(CollectorContext context, long? dealloc, bool epochChanged)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (!dealloc.HasValue)
        {
            return;
        }

        var current = dealloc.Value;
        if (context.State.TryGetValue(StatementsDeallocStateKey, out var text)
            && long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var prior))
        {
            context.Measure(StatementsDeallocMeasurement, epochChanged || current < prior ? current : current - prior);
        }

        var serialized = current.ToString(CultureInfo.InvariantCulture);
        if (!context.State.TryGetValue(StatementsDeallocStateKey, out var stored)
            || !string.Equals(stored, serialized, StringComparison.Ordinal))
        {
            context.PendingState[StatementsDeallocStateKey] = serialized;
        }
    }

    /// <summary>
    /// The postmaster-epoch observation for Aurora waits: <c>aurora_stat_system_waits()</c> restarts with the
    /// postmaster, while <c>stats_reset</c> does NOT move on a clean restart. A start-time epoch would be wrong for
    /// statements, so each family forgets only its own groups (#3694). NULL is unknown. Returns true on an epoch.
    /// </summary>
    public static bool ObservePostmaster(CollectorContext context, DateTime? postmasterStartTime, params string[] groups)
    {
        ArgumentNullException.ThrowIfNull(context);

        var current = new Stamp(postmasterStartTime, null);
        var prior = Prior(context, PostmasterStateKey);
        var changed = IsNewEpoch(prior, current);
        if (changed)
        {
            var replaced = prior.GetValueOrDefault();
            context.Deltas.ClearGroups(
                context.ServerId,
                "postmaster epoch changed: pg_postmaster_start_time " + Describe(replaced.StartTime) + " → " + Describe(current.StartTime)
                + ": the pg_wait_stats baselines and pass window were forgotten, so this pass re-baselines the "
                + "family and the next reports the first interval measured on the restarted instance",
                groups);
            context.Measure(PostmasterChangesMeasurement, 1);
            context.PendingState[PostmasterPreviousStateKey] = Serialize(replaced);
        }

        Persist(context, PostmasterStateKey, prior, current);
        return changed;
    }

    private static Stamp? Prior(CollectorContext context, string stateKey)
        => context.State.TryGetValue(stateKey, out var text) && TryParse(text, out var parsed) && !parsed.IsEmpty
            ? parsed
            : null;

    /* Change-only: the carrier runs every minute on every target, and a state upsert per run per server
       would be a store write the product did not make before — on Lite's single-writer DuckDB in
       particular. Writing only when the merged text differs from the stored text makes the steady state
       zero writes; a first sighting, a component becoming known, and an epoch are the three passes that
       write. */
    private static void Persist(CollectorContext context, string stateKey, Stamp? prior, Stamp current)
    {
        var merged = Merge(prior, current);
        if (merged.IsEmpty)
        {
            return;
        }

        var text = Serialize(merged);
        context.State.TryGetValue(stateKey, out var stored);
        if (!string.Equals(text, stored, StringComparison.Ordinal))
        {
            context.PendingState[stateKey] = text;
        }
    }

    /// <summary>Said after a SQL Server start-time pair (#5644 W20 leftover). <c>sqlserver_start_time</c> is the target's LOCAL clock
    /// and the host does not know its offset, so the pair is not UTC and must not be written as an instant with a "Z": the web's
    /// <c>localizeIsoText</c> would shift it by the server's UTC offset and show a start time that never happened. The banner names the clock
    /// instead, so a reader does not take the pair for the browser's zone or for UTC.</summary>
    internal const string ServerClockNote = " (server clock)";

    /// <summary>
    /// The sides of an identity change that moved, for a banner or log line (#5644): "start time A → B" and/or "server name X → Y".
    /// A side that did not change is left out. "Moved" is <see cref="IsNewEpoch"/>'s own test. When neither side moved, both
    /// pairs are printed.
    /// </summary>
    public static string DescribeChange(Stamp replaced, Stamp current)
    {
        var parts = new List<string>(2);
        if (replaced.StartTime.HasValue && current.StartTime.HasValue
            && replaced.StartTime.Value != current.StartTime.Value)
        {
            parts.Add("start time " + Describe(replaced.StartTime) + " → " + Describe(current.StartTime) + ServerClockNote);
        }

        if (replaced.Name is not null && current.Name is not null
            && !string.Equals(replaced.Name, current.Name, StringComparison.OrdinalIgnoreCase))
        {
            parts.Add("server name " + Describe(replaced.Name) + " → " + Describe(current.Name));
        }

        if (parts.Count == 0)
        {
            parts.Add("start time " + Describe(replaced.StartTime) + " → " + Describe(current.StartTime) + ServerClockNote);
            parts.Add("server name " + Describe(replaced.Name) + " → " + Describe(current.Name));
        }

        return string.Join(", ", parts);
    }

    private static string Describe(DateTime? value)
        => value.HasValue ? value.Value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) : "unknown";

    private static string Describe(string? value)
        => string.IsNullOrEmpty(value) ? "unknown" : value;
}
