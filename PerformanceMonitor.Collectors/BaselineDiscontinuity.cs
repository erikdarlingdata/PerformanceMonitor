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
using System.Text.Json.Serialization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One baseline discontinuity rendered from the store (#3653 A5): the instant a carrier collector saw a monitored server's
/// identity epoch move and forgot the affected delta baselines, so a step across <see cref="At"/> is not a change in the workload.
/// </summary>
/// <param name="At">The carrier run's <c>collection_log.collection_time</c>, naive UTC in the store's frame. Each surface converts for display.</param>
/// <param name="Reason">One word from <see cref="BaselineDiscontinuities.Reasons"/> saying what moved.</param>
/// <param name="Detail">Which facts moved and to what where the store still holds them, and which collector runs marked it.</param>
public sealed record BaselineDiscontinuity(DateTime At, string Reason, string Detail);

/// <summary>
/// The wire shape of one entry in a trend payload's <c>discontinuities[]</c>, the same three keys on both SKUs. <c>at</c> is
/// the store's naive-UTC instant printed as UTC with the trailing Z (#11487), as the points' <c>time</c> beside it prints.
/// </summary>
public sealed record BaselineDiscontinuityPayload(
    [property: JsonPropertyName("at")] string At,
    [property: JsonPropertyName("reason")] string Reason,
    [property: JsonPropertyName("detail")] string Detail);

/// <summary>
/// The read side of identity-epoch detection (#3653 A5): how a trend surface finds the discontinuities inside its window.
/// <see cref="ServerEpoch"/> is the write side: a carrier collector compares the pair of facts a target reports about itself
/// against the pair persisted under its own name, forgets the affected baselines on a change, measures
/// <c>identity_epoch_changes=1</c> (or the statements / postmaster sibling) onto its run's <c>collection_log</c> note through
/// the #3161 seam, and persists the new pair with the replaced one beside it.
///
/// <para><b>Only the count survives per event.</b> The <c>collection_log</c> row says WHEN (<c>collection_time</c>), WHO
/// (<c>collector_name</c>) and WHICH epoch (the label). WHAT moved is not on the row. <c>collector_state</c> holds one pair per
/// carrier (<see cref="ServerEpoch.IdentityStateKey"/> beside <see cref="ServerEpoch.IdentityPreviousStateKey"/>) for the LATEST
/// change only. So an identity event's reason is derived from the pair when the pair's <c>updated_at</c> is within
/// <see cref="PairMatchTolerance"/> of the row, and is the generic <see cref="IdentityReason"/> otherwise. A specific word for
/// every event needs the pair persisted per event, which is a schema rung.</para>
///
/// <para><b>Reason vocabulary.</b> An instance-identity epoch splits by which half of the <see cref="ServerEpoch.Stamp"/> moved
/// under the write side's "unknown is not different" rule: start time alone is <see cref="RestartReason"/>, name alone is
/// <see cref="RenameReason"/>, both is <see cref="FailoverReason"/> (a different instance, as with a moved AG listener or
/// Multi-AZ endpoint, which #3694 built the pair to catch). The statements epoch is <see cref="StatsResetReason"/> and the
/// postmaster epoch is <see cref="PostmasterRestartReason"/>.</para>
///
/// <para><b>Two carriers, one event, one marker.</b> Both SQL Server carriers (<c>wait_stats</c> and <c>cpu_utilization</c>)
/// compare against their OWN persisted pair, so the pass that first sees an epoch writes two marker rows minutes apart, and
/// #3705's memo makes only the first forget. <see cref="Compose"/> folds them by the rule that a carrier observes one event
/// once: walking a family's markers in time order, an observation joins the open cluster when its collector has not yet
/// contributed to it, and opens a new one when it has. No time tolerance decides this, because the gap is however long the
/// collectors between them took. The rendered instant is the FIRST observation, where the forget happened. A carrier that
/// failed at its store write and observed the same change again yields two markers, each a true observation.</para>
///
/// <para><b>One SQL text, both stores.</b> <see cref="MarkerRowsSql"/> and <see cref="IdentityPairSql"/> run unchanged under
/// Npgsql on Darling (the <c>collect,config,public</c> search path resolves the bare table names) and DuckDB.NET on Lite. The
/// <c>LIKE</c> arms are a PREFILTER, because <c>_</c> is a single-character wildcard and the pattern admits a label it does not
/// name, so <see cref="CollectorMeasurementNote.TryReadCount"/>, the token-exact inverse, decides in C#. The pair read is
/// skipped when no identity marker was found.</para>
/// </summary>
public static class BaselineDiscontinuities
{
    /// <summary>The trailing key every trend payload carries on both SKUs — an array, empty when the window holds no discontinuity.</summary>
    public const string PayloadKey = "discontinuities";

    /// <summary>The instance restarted: <c>sqlserver_start_time</c> moved and <c>@@SERVERNAME</c> did not.</summary>
    public const string RestartReason = "restart";

    /// <summary>The instance was renamed: <c>@@SERVERNAME</c> moved and the start time did not.</summary>
    public const string RenameReason = "rename";

    /// <summary>The connection reaches a different instance: both the name and the start time moved — a listener or endpoint that failed over, or a registration re-pointed at another host.</summary>
    public const string FailoverReason = "failover";

    /// <summary>The instance identity moved, and the store no longer holds this event's old/new pair, so which half moved is not recoverable (see the class remarks).</summary>
    public const string IdentityReason = "identity";

    /// <summary><c>pg_stat_statements_info.stats_reset</c> moved: the statements family's counters were reset.</summary>
    public const string StatsResetReason = "stats_reset";

    /// <summary><c>pg_postmaster_start_time()</c> moved: PostgreSQL restarted, and Aurora's wait counters with it.</summary>
    public const string PostmasterRestartReason = "postmaster_restart";

    /// <summary>Every word <see cref="BaselineDiscontinuity.Reason"/> can carry, so a census can pin the vocabulary closed.</summary>
    public static readonly IReadOnlyList<string> Reasons = new[]
    {
        RestartReason, RenameReason, FailoverReason, IdentityReason, StatsResetReason, PostmasterRestartReason,
    };

    /// <summary>
    /// The one sentence every trend tool's description gains on both SKUs, naming the key and what a reader should do with it.
    /// Kept short (#3898) because each of the sixteen descriptions pays for every character.
    /// </summary>
    public const string DescriptionSentence =
        " discontinuities[] lists each baseline discontinuity in the window as { at, reason, detail } (reason: restart, failover, rename, identity, stats_reset, postmaster_restart): the delta baselines were reset at that instant, so a step across it is the instrument re-baselining, not the workload changing. Empty when none.";

    /// <summary>
    /// How far a carrier's persisted pair may sit from the marker row it belongs to and still be read as that event's pair.
    /// The two are written seconds apart on Darling, and on Lite by the run's duration (the row carries the run's START time).
    /// Ten minutes is past either and short of a further epoch overwriting the pair. A pair further away takes the generic reason.
    /// </summary>
    public static readonly TimeSpan PairMatchTolerance = TimeSpan.FromMinutes(10);

    /// <summary>
    /// The marker rows for one server inside a window: every <c>collection_log</c> row whose note carries one of the three epoch
    /// labels. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> the window (naive UTC, both sides inclusive). Oldest first, then by
    /// collector, so <see cref="Compose"/>'s walk is deterministic. <b>Only four collectors can write a label</b>
    /// (<see cref="ServerEpoch.ObserveInstance"/> from <c>cpu_utilization</c> and <c>wait_stats</c>,
    /// <see cref="ServerEpoch.ObserveStatements"/> from <c>pg_statement_stats</c>,
    /// <see cref="ServerEpoch.ObservePostmaster"/> from <c>pg_wait_stats</c>), so the read names them and lets
    /// <c>idx_collection_log_watermark</c> narrow it on Darling (#8570). A fifth carrier must be added here. The names are read
    /// from each collector's <c>Instance.Name</c> at run time (hence <c>static readonly</c>), and the labels are joined by
    /// concatenation, so a rename fails at compile time.
    /// </summary>
    public static readonly string MarkerRowsSql =
        "SELECT collection_time, collector_name, error_message\n"
        + "FROM collection_log\n"
        + "WHERE server_id = $1\n"
        + "AND   collection_time >= $2\n"
        + "AND   collection_time <= $3\n"
        + "AND   collector_name IN ('" + CpuUtilizationCollector.Instance.Name + "', '" + WaitStatsCollector.Instance.Name
        + "', '" + PgStatementStatsCollector.Instance.Name + "', '" + PgWaitStatsCollector.Instance.Name + "')\n"
        + "AND   error_message IS NOT NULL\n"
        + "AND   (error_message LIKE '%" + ServerEpoch.IdentityChangesMeasurement + "=%'\n"
        + "   OR  error_message LIKE '%" + ServerEpoch.StatementsChangesMeasurement + "=%'\n"
        + "   OR  error_message LIKE '%" + ServerEpoch.PostmasterChangesMeasurement + "=%')\n"
        + "ORDER BY collection_time, collector_name";

    /// <summary>
    /// The instance-identity pairs every carrier on one server has persisted, current beside replaced, with the instant each was
    /// written. <c>$1</c> server_id. No collector filter: naming the carriers would be a second roster to keep in step with
    /// <c>CollectorStateContractTests</c>.
    /// </summary>
    public const string IdentityPairSql =
        "SELECT collector_name, state_key, state_value, updated_at\n"
        + "FROM collector_state\n"
        + "WHERE server_id = $1\n"
        + "AND   state_key IN ('" + ServerEpoch.IdentityStateKey + "', '" + ServerEpoch.IdentityPreviousStateKey + "')";

    /// <summary>One <see cref="MarkerRowsSql"/> row as the store returned it.</summary>
    public readonly record struct MarkerRow(DateTime CollectionTime, string CollectorName, string? Note);

    /// <summary>One <see cref="IdentityPairSql"/> row as the store returned it.</summary>
    public readonly record struct StateRow(string CollectorName, string StateKey, string StateValue, DateTime UpdatedAt);

    /// <summary>
    /// The rendered sentence for the two desktop viewers and the web page (#7416):
    /// <c>SQL Server restarted at 2026-09-20 03:12. Rates start over there.</c> The reason word picks what happened, and a word
    /// outside the closed vocabulary reads "Collection started again". <paramref name="displayAt"/> is the instant ALREADY
    /// converted to the surface's display clock. <paramref name="offsetSuffix"/> is the caller's UTC offset when the wall time
    /// happens twice in the display zone (<c>DisplayZone.AmbiguousOffsetSuffix</c>, #4766), so the two markers of a repeated hour
    /// read differently. <c>null</c> adds nothing.
    /// </summary>
    public static string Sentence(DateTime displayAt, string reason, string? offsetSuffix = null)
        => WhatHappened(reason) + " at " + displayAt.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)
            + (offsetSuffix is null ? "" : " " + offsetSuffix) + ". Rates start over there.";

    private static string WhatHappened(string reason) => reason switch
    {
        RestartReason => "SQL Server restarted",
        PostmasterRestartReason => "PostgreSQL restarted",
        FailoverReason => "The connection reached a different server",
        RenameReason => "SQL Server was renamed",
        IdentityReason => "SQL Server restarted, was renamed, or the connection reached another server",
        StatsResetReason => "Statistics were reset",
        _ => "Collection started again",
    };

    /// <summary>The payload projection — <see cref="BaselineDiscontinuityPayload"/> per item, oldest first, each <c>at</c> UTC with the trailing Z (#11487).</summary>
    public static IReadOnlyList<BaselineDiscontinuityPayload> ToPayload(IReadOnlyList<BaselineDiscontinuity> items)
    {
        ArgumentNullException.ThrowIfNull(items);
        var payload = new BaselineDiscontinuityPayload[items.Count];
        for (var i = 0; i < items.Count; i++)
        {
            payload[i] = new BaselineDiscontinuityPayload(
                McpHelpers.FormatUtcInstant(items[i].At),
                items[i].Reason,
                items[i].Detail);
        }

        return payload;
    }

    /// <summary>
    /// Which half of the identity moved between the replaced pair and the persisted one, under
    /// <see cref="ServerEpoch.IsNewEpoch"/>'s rule that a component unknown on either side is no evidence.
    /// <see cref="IdentityReason"/> only for a pair that agrees on every known component, which means the store's two rows are
    /// from different events.
    /// </summary>
    public static string DeriveIdentityReason(ServerEpoch.Stamp replaced, ServerEpoch.Stamp current)
    {
        var startMoved = replaced.StartTime.HasValue && current.StartTime.HasValue
            && replaced.StartTime.Value != current.StartTime.Value;
        var nameMoved = replaced.Name is not null && current.Name is not null
            && !string.Equals(replaced.Name, current.Name, StringComparison.OrdinalIgnoreCase);

        if (startMoved && nameMoved)
        {
            return FailoverReason;
        }

        if (nameMoved)
        {
            return RenameReason;
        }

        return startMoved ? RestartReason : IdentityReason;
    }

    /// <summary>
    /// The discontinuities a window holds, from the marker rows and the persisted pairs the two SQL texts returned. The whole
    /// read-side rule lives here so the three store readers only execute SQL. Oldest first. Empty for no rows.
    /// </summary>
    public static IReadOnlyList<BaselineDiscontinuity> Compose(IReadOnlyList<MarkerRow> rows, IReadOnlyList<StateRow> state)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(state);

        if (rows.Count == 0)
        {
            return Array.Empty<BaselineDiscontinuity>();
        }

        var observations = new List<Observation>();
        foreach (var row in rows)
        {
            if (string.IsNullOrEmpty(row.CollectorName))
            {
                continue;
            }

            foreach (var label in Labels)
            {
                if (CollectorMeasurementNote.TryReadCount(row.Note, label, out var count) && count > 0)
                {
                    observations.Add(new Observation(row.CollectionTime, row.CollectorName, label));
                }
            }
        }

        if (observations.Count == 0)
        {
            return Array.Empty<BaselineDiscontinuity>();
        }

        /* The identity reason from the pair, for each carrier's LATEST identity marker only (the class
           remarks): the pair describes the most recent change under that carrier's name, and an older marker
           of the same carrier is a change the pair no longer describes. */
        var latestIdentityByCollector = observations
            .Where(o => o.Label == ServerEpoch.IdentityChangesMeasurement)
            .GroupBy(o => o.Collector, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.Max(o => o.At), StringComparer.Ordinal);

        var resolved = new List<Resolved>(observations.Count);
        foreach (var o in observations)
        {
            resolved.Add(Resolve(o, latestIdentityByCollector, state));
        }

        var result = new List<BaselineDiscontinuity>();
        foreach (var family in resolved.GroupBy(r => r.Label, StringComparer.Ordinal))
        {
            result.AddRange(Cluster(family.OrderBy(r => r.At).ThenBy(r => r.Collector, StringComparer.Ordinal).ToList()));
        }

        result.Sort((a, b) => a.At.CompareTo(b.At));
        return result;
    }

    private static readonly string[] Labels =
    {
        ServerEpoch.IdentityChangesMeasurement,
        ServerEpoch.StatementsChangesMeasurement,
        ServerEpoch.PostmasterChangesMeasurement,
    };

    private readonly record struct Observation(DateTime At, string Collector, string Label);

    private readonly record struct Resolved(DateTime At, string Collector, string Label, string Reason, string Detail, bool Specific);

    private static Resolved Resolve(Observation o, Dictionary<string, DateTime> latestIdentityByCollector, IReadOnlyList<StateRow> state)
    {
        if (o.Label == ServerEpoch.StatementsChangesMeasurement)
        {
            return new Resolved(o.At, o.Collector, o.Label, StatsResetReason,
                "pg_stat_statements_info.stats_reset moved. The statements family's counters were reset (pg_stat_statements_reset(), a crash the extension's saved statistics did not survive, or an endpoint now reaching an instance with its own history), and its delta baselines were forgotten and re-established on the next pass",
                Specific: true);
        }

        if (o.Label == ServerEpoch.PostmasterChangesMeasurement)
        {
            return new Resolved(o.At, o.Collector, o.Label, PostmasterRestartReason,
                "pg_postmaster_start_time() moved. PostgreSQL restarted (or the endpoint now reaches a different instance), so the in-memory wait counters started from zero and the wait family's delta baselines were forgotten and re-established on the next pass",
                Specific: true);
        }

        /* Identity: the pair, if it is this event's. */
        if (latestIdentityByCollector.TryGetValue(o.Collector, out var latest) && latest == o.At
            && TryReadPair(state, o.Collector, o.At, out var replaced, out var current))
        {
            var reason = DeriveIdentityReason(replaced, current);
            return new Resolved(o.At, o.Collector, o.Label, reason,
                "instance identity changed. " + ServerEpoch.DescribeChange(replaced, current)
                + "; every delta baseline for this server was forgotten and re-established on the next pass",
                Specific: reason != IdentityReason);
        }

        return new Resolved(o.At, o.Collector, o.Label, IdentityReason,
            "instance identity changed (sqlserver_start_time or @@SERVERNAME moved) and every delta baseline for this server was forgotten and re-established on the next pass; the old and new pair for THIS event is not stored (collector_state holds only the latest change's pair), so whether this was a restart, a rename or a failover is not recoverable from the store",
            Specific: false);
    }

    private static bool TryReadPair(IReadOnlyList<StateRow> state, string collector, DateTime at, out ServerEpoch.Stamp replaced, out ServerEpoch.Stamp current)
    {
        replaced = default;
        current = default;
        StateRow? previousRow = null;
        StateRow? currentRow = null;
        foreach (var row in state)
        {
            if (!string.Equals(row.CollectorName, collector, StringComparison.Ordinal))
            {
                continue;
            }

            if (row.StateKey == ServerEpoch.IdentityPreviousStateKey)
            {
                previousRow = row;
            }
            else if (row.StateKey == ServerEpoch.IdentityStateKey)
            {
                currentRow = row;
            }
        }

        if (previousRow is not StateRow previous || currentRow is not StateRow now)
        {
            return false;
        }

        /* The replaced pair is written only on an epoch, so ITS updated_at dates the event; the current pair is
           also rewritten when a component merely becomes known, so its instant proves nothing. */
        if ((previous.UpdatedAt - at).Duration() > PairMatchTolerance)
        {
            return false;
        }

        return ServerEpoch.TryParse(previous.StateValue, out replaced) && !replaced.IsEmpty
            && ServerEpoch.TryParse(now.StateValue, out current) && !current.IsEmpty;
    }

    /* The class remarks' clustering rule: one family's observations, oldest first; a collector observes one
       event once, so a repeat of a collector already in the open cluster is the next event. */
    private static IEnumerable<BaselineDiscontinuity> Cluster(List<Resolved> family)
    {
        var open = new List<Resolved>();
        foreach (var r in family)
        {
            if (open.Count > 0 && open.Any(m => string.Equals(m.Collector, r.Collector, StringComparison.Ordinal)))
            {
                yield return Fold(open);
                open = new List<Resolved>();
            }

            open.Add(r);
        }

        if (open.Count > 0)
        {
            yield return Fold(open);
        }
    }

    private static BaselineDiscontinuity Fold(List<Resolved> members)
    {
        /* The most specific account any member could give, else the first member's generic one. Two members
           with different specific words would be two carriers disagreeing about one transition, which the
           write side's merge rule does not produce; the first in time order is taken. */
        var leadIndex = members.FindIndex(m => m.Specific);
        var lead = leadIndex >= 0 ? members[leadIndex] : members[0];

        var observedBy = string.Join(", ", members.Select(m => m.Collector));
        var detail = lead.Detail + "; observed by " + observedBy
            + (members.Count > 1
                ? " (" + members.Count.ToString(CultureInfo.InvariantCulture) + " collector runs marked one epoch; the instant shown is the first)"
                : string.Empty);

        return new BaselineDiscontinuity(members[0].At, lead.Reason, detail);
    }
}
