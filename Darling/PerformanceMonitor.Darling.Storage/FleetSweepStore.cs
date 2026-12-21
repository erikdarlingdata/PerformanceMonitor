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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One completed sweep — the run row of <c>collect.fleet_sweep_runs</c>. Timestamps are
/// UTC on both sides of the store; the store writes them naive and tags them Utc on read.</summary>
public sealed record FleetSweepRun(
    long SweepId,
    DateTime SweptAtUtc,
    DateTime SpanStartUtc,
    DateTime SpanEndUtc,
    long? PreviousSweepId,
    bool AlertsEnabled,
    int ServersExpected,
    int ServersReported,
    bool InstrumentsAlive,
    string InstrumentLivenessJson,
    string ReportJson);

/// <summary>One server's verdict inside one sweep. <c>PreviousBand</c> is null on a first sweep and
/// on a server the previous sweep did not carry; <c>BandReason</c> is the spec's "reason for every
/// non-Healthy card" and is null exactly when the band needs no defending.</summary>
public sealed record FleetSweepServerVerdict(
    int ServerId,
    string ServerName,
    string Band,
    string? PreviousBand,
    string? BandReason,
    string? VerdictJson);

/// <summary>One would-have-paged ledger entry: under <c>alerts_enabled: false</c>, a condition the
/// alert engine would have delivered, carried with its evidence so the mute stays auditable.</summary>
public sealed record FleetSweepWouldHavePagedEntry(
    int ServerId,
    string AlertFamily,
    string EvidenceJson);

/// <summary>One would-have-paged ledger row inside a span of sweeps, for the daily rollup (#3466), keyed to the sweep that recorded it so the rollup can say
/// how many sweeps a mute covered. Server names resolve separately (<see cref="FleetSweepStore.GetSweepServerNamesBySpanSql"/>) so one names map serves the ledger
/// and the watch events the sweep documents carry by bare id.</summary>
public sealed record FleetSweepLedgerSpanEntry(
    long SweepId,
    int ServerId,
    string AlertFamily);

/// <summary>One watch item's stored row — the full image, because the engine reads the row, runs
/// <see cref="FleetSweepWatchStateMachine.Advance"/>, and hands the result back whole.</summary>
public sealed record FleetSweepWatchItem(
    int ServerId,
    string ItemKey,
    string Condition,
    string State,
    int ConsecutiveHits,
    int ConsecutiveMisses,
    long FirstSeenSweepId,
    long LastSeenSweepId,
    long? OpenedSweepId,
    long? ClosedSweepId,
    DateTime FirstSeenAtUtc,
    DateTime LastSeenAtUtc,
    string? EvidenceJson);

/// <summary>
/// The fleet sweep's state store (#3466): the sweep-over-sweep memory the alert engine is not. Four tables in <c>collect</c> (the run, its per-server verdicts,
/// its would-have-paged ledger and the watch-item worklist), the writer the sweep engine calls and the readers the web feed and MCP surface call.
/// The V123 rung concatenates <see cref="CreateTablesSql"/> (the V38/V121 idiom), so the store's shape and these statements cannot drift.
/// <para>Rows, not a rendered artifact: a run row per sweep (immutable, so no UPDATE touches the run or its children here) and a watch-item worklist that carries condition state across sweeps.</para>
/// <para>The per-server verdicts are a normalized child table because the engine joins sweep N-1's verdicts to sweep N's per server, the web timeline renders cards by key,
/// and the daily rollup ranks a day's worst episodes across sweeps. A JSON block can be rendered but not joined.</para>
/// <para>Instrument liveness is a verdict column (<c>instruments_alive</c>, which the timeline and connect-level reads band on) beside its evidence block
/// (<c>instrument_liveness_json</c>, so a reader can disagree with the boolean). Both are NOT NULL: a sweep that did not prove its instruments cannot be written,
/// so an empty ledger with a dead reader renders as a loud failure, never a green sweep (#3464).</para>
/// <para>The would-have-paged ledger is rows, not a count. Under <c>alerts_enabled: false</c> the sweep still runs and carries what would have paged, per server and family.
/// Rows keyed (sweep_id, server_id, alert_family) let the daily rollup count and rank them in SQL and let an operator audit one afternoon's mute without deserializing every document.</para>
/// <para>The watch-item table is a worklist, not a series. One row per (server_id, item_key): re-sightings advance the row's state machine (<see cref="FleetSweepWatchStateMachine"/>),
/// first-seen stamps are written once and never touched by the upsert, and per-sweep history lives in the sweep documents. <c>server_id</c> 0 is the fleet-scope sentinel for items
/// about the fleet, and it can sit in the PRIMARY KEY where the mute registry's NULL-means-global cannot.</para>
/// <para>Plain tables, none a hypertable. They are absent from <c>CollectorCatalog</c>, so <see cref="TimescaleSupport"/>'s catalog-driven conversion and <c>DarlingRetention</c>'s
/// catalog purge never reach them (as for <c>collect.store_metrics</c> and <c>collect.oversized_plan_backlog</c>). The run table is a time series but small, and its children key on
/// <c>sweep_id</c>, while a hypertable's unique constraint must include the partitioning column.</para>
/// <para>Retention: runs and their children prune on <c>swept_at</c> at the base data horizon (<c>DarlingRetention.DataRetentionBaseDays</c>), and watch items prune on
/// <c>last_seen_at</c> so an episode still carried never loses its row.</para>
/// <para>No ACL work: the <c>collect</c> schema carries blanket SELECT for admin, viewer and mcp (re-asserted every managed start, with <c>ALTER DEFAULT PRIVILEGES</c> for new tables),
/// and the engine writes as the service owner. A GRANT in the rung would be an unreviewed ACL decision (<c>FleetSweepStateRungTests</c> pins its absence).</para>
/// <para>Postgres discipline (PgCollectorRowWriter, PgFindingStore): timestamps are written naive-UTC Kind-Unspecified and tagged Utc on read, "now" is always the caller's bound parameter,
/// and SQL is exposed const so the rung tests pin the dialect.</para>
/// </summary>
public static class FleetSweepStore
{
    /// <summary>
    /// The command deadline for this store's own statements, its own constant for the <see cref="OversizedPlanBacklog.CommandTimeoutSeconds"/> reason: an inherited Npgsql
    /// default is the defect class <see cref="StorageCommandDeadlines"/> closes. Every statement is a key-matched write or a small read on loopback, and the run INSERT
    /// carries the rendered report document, bounded by the renderer. 30 s is far above the work yet low enough that a stalled write is reported rather than held across a sweep slot.
    /// </summary>
    public const int CommandTimeoutSeconds = 30;

    /// <summary>The run table, schema-qualified — every site here is explicit so a read from a
    /// differently-configured session cannot land somewhere else.</summary>
    public const string RunsTableName = "collect.fleet_sweep_runs";

    /// <summary>See <see cref="RunsTableName"/>.</summary>
    public const string VerdictsTableName = "collect.fleet_sweep_server_verdicts";

    /// <summary>See <see cref="RunsTableName"/>.</summary>
    public const string WouldHavePagedTableName = "collect.fleet_sweep_would_have_paged";

    /// <summary>See <see cref="RunsTableName"/>.</summary>
    public const string WatchItemsTableName = "collect.fleet_sweep_watch_items";

    /// <summary>The fleet-scope sentinel for watch items about the fleet rather than one member —
    /// no monitored server has id 0, the same reasoning the fleet self-alerts' synthetic subject
    /// rests on, and unlike a NULL it can live in the PRIMARY KEY.</summary>
    public const int FleetScopeServerId = 0;

    /// <summary>
    /// The DDL, owned here and concatenated into the V123 rung (the V38/V121 idiom), so the store's shape and the statements below cannot drift.
    /// <para>One index per table, the primary key. The run reads are latest and by-span over dozens of rows a day, the children's reads lead on <c>sweep_id</c>,
    /// and the watch reads lead on state or scan a small worklist. An index for an unmeasured ORDER BY would be a guess. If the by-span read gets slow, add <c>(swept_at)</c> on the run table.</para>
    /// <para>No foreign keys from the children to the run, as for every collect-schema relationship (servers to collector rows, findings to incidents): the writer's single transaction
    /// makes a sweep atomic and retention prunes on the same horizon, so a constraint would only order every future prune.</para>
    /// </summary>
    public const string CreateTablesSql = @"
CREATE TABLE IF NOT EXISTS collect.fleet_sweep_runs
(
    sweep_id bigint NOT NULL,
    swept_at timestamp NOT NULL,
    span_start timestamp NOT NULL,
    span_end timestamp NOT NULL,
    previous_sweep_id bigint,
    alerts_enabled boolean NOT NULL,
    servers_expected integer NOT NULL,
    servers_reported integer NOT NULL,
    instruments_alive boolean NOT NULL,
    instrument_liveness_json text NOT NULL,
    report_json text NOT NULL,
    CONSTRAINT pk_fleet_sweep_runs PRIMARY KEY (sweep_id)
);

CREATE TABLE IF NOT EXISTS collect.fleet_sweep_server_verdicts
(
    sweep_id bigint NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    band text NOT NULL,
    previous_band text,
    band_reason text,
    verdict_json text,
    CONSTRAINT pk_fleet_sweep_server_verdicts PRIMARY KEY (sweep_id, server_id)
);

CREATE TABLE IF NOT EXISTS collect.fleet_sweep_would_have_paged
(
    sweep_id bigint NOT NULL,
    server_id integer NOT NULL,
    alert_family text NOT NULL,
    evidence_json text NOT NULL,
    CONSTRAINT pk_fleet_sweep_would_have_paged PRIMARY KEY (sweep_id, server_id, alert_family)
);

CREATE TABLE IF NOT EXISTS collect.fleet_sweep_watch_items
(
    server_id integer NOT NULL,
    item_key text NOT NULL,
    condition text NOT NULL,
    state text NOT NULL,
    consecutive_hits integer NOT NULL DEFAULT 0,
    consecutive_misses integer NOT NULL DEFAULT 0,
    first_seen_sweep_id bigint NOT NULL,
    last_seen_sweep_id bigint NOT NULL,
    opened_sweep_id bigint,
    closed_sweep_id bigint,
    first_seen_at timestamp NOT NULL,
    last_seen_at timestamp NOT NULL,
    evidence_json text,
    CONSTRAINT pk_fleet_sweep_watch_items PRIMARY KEY (server_id, item_key)
);";

    /// <summary>One completed sweep's run row. INSERT only — a sweep document is immutable once
    /// written, so no statement in this file updates it.</summary>
    public const string InsertRunSql = @"
INSERT INTO collect.fleet_sweep_runs
(sweep_id, swept_at, span_start, span_end, previous_sweep_id, alerts_enabled,
 servers_expected, servers_reported, instruments_alive, instrument_liveness_json, report_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11);";

    /// <summary>One server's verdict under a run. INSERT only, same immutability as the run.</summary>
    public const string InsertVerdictSql = @"
INSERT INTO collect.fleet_sweep_server_verdicts
(sweep_id, server_id, server_name, band, previous_band, band_reason, verdict_json)
VALUES ($1, $2, $3, $4, $5, $6, $7);";

    /// <summary>One would-have-paged ledger entry under a run. INSERT only.</summary>
    public const string InsertWouldHavePagedSql = @"
INSERT INTO collect.fleet_sweep_would_have_paged
(sweep_id, server_id, alert_family, evidence_json)
VALUES ($1, $2, $3, $4);";

    /// <summary>
    /// One watch item's advanced state. The engine is authoritative for every mutable column (it read the row, ran <see cref="FleetSweepWatchStateMachine.Advance"/>
    /// and hands back the full image), so the conflict arm takes EXCLUDED wholesale, with two exceptions. The first-seen pair is never in the DO UPDATE, as the item's birth record
    /// (the backlog's <c>captured_at</c> rule). And <c>evidence_json</c> keeps the standing evidence when the engine passes null: a MISS sweep has no fresh evidence, and overwriting
    /// it would leave a carried item citing no instrument when an operator asks why it is still open.
    /// </summary>
    public const string UpsertWatchItemSql = @"
INSERT INTO collect.fleet_sweep_watch_items AS w
(server_id, item_key, condition, state, consecutive_hits, consecutive_misses,
 first_seen_sweep_id, last_seen_sweep_id, opened_sweep_id, closed_sweep_id,
 first_seen_at, last_seen_at, evidence_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT ON CONSTRAINT pk_fleet_sweep_watch_items DO UPDATE SET
    condition = EXCLUDED.condition,
    state = EXCLUDED.state,
    consecutive_hits = EXCLUDED.consecutive_hits,
    consecutive_misses = EXCLUDED.consecutive_misses,
    last_seen_sweep_id = EXCLUDED.last_seen_sweep_id,
    opened_sweep_id = EXCLUDED.opened_sweep_id,
    closed_sweep_id = EXCLUDED.closed_sweep_id,
    last_seen_at = EXCLUDED.last_seen_at,
    evidence_json = COALESCE(EXCLUDED.evidence_json, w.evidence_json);";

    /// <summary>The shared run column list, written once so the three run reads cannot drift from
    /// each other or from the single reader that maps them.</summary>
    private const string RunColumns = @"
SELECT sweep_id, swept_at, span_start, span_end, previous_sweep_id, alerts_enabled,
       servers_expected, servers_reported, instruments_alive, instrument_liveness_json, report_json
FROM collect.fleet_sweep_runs";

    /// <summary>The newest completed sweep — the engine's diff anchor and the timeline's landing
    /// row. Ordered on the sweep instant with the id as tiebreak, not on the id alone: ids are
    /// generator-issued and time-ordered today, but the ORDER BY states the semantic ("newest
    /// sweep") rather than trusting the generator's implementation detail.</summary>
    public const string GetLatestRunSql = RunColumns + @"
ORDER BY swept_at DESC, sweep_id DESC
LIMIT 1;";

    /// <summary>
    /// The runs inside a caller-supplied span, newest first, the web feed's configurable-span read. Both bounds are the caller's (#2506): a read with a start and no end cannot be anchored,
    /// and "now" belongs to the caller's clock, not a bare <c>now()</c> in the store's time zone.
    /// </summary>
    public const string GetRunsBySpanSql = RunColumns + @"
WHERE swept_at > $1
AND   swept_at <= $2
ORDER BY swept_at DESC, sweep_id DESC;";

    /// <summary>One sweep's run row by id — the web feed's detail read (lane 3), for the timeline
    /// click-through and the deep link. Same column list as the other two run reads, so the one
    /// mapper serves all three.</summary>
    public const string GetRunSql = RunColumns + @"
WHERE sweep_id = $1;";

    /// <summary>One sweep's per-server verdicts, in a stable render order.</summary>
    public const string GetVerdictsSql = @"
SELECT server_id, server_name, band, previous_band, band_reason, verdict_json
FROM collect.fleet_sweep_server_verdicts
WHERE sweep_id = $1
ORDER BY server_name, server_id;";

    /// <summary>One sweep's would-have-paged ledger.</summary>
    public const string GetWouldHavePagedSql = @"
SELECT server_id, alert_family, evidence_json
FROM collect.fleet_sweep_would_have_paged
WHERE sweep_id = $1
ORDER BY server_id, alert_family;";

    /// <summary>
    /// Every would-have-paged ledger row across a span of sweeps, the daily rollup's read (#3466). Joined to the run table because the span lives on the run's <c>swept_at</c>,
    /// and both bounds are the caller's (#2506). Rows exist only under master-off sweeps, so no <c>alerts_enabled</c> predicate is needed.
    /// </summary>
    public const string GetWouldHavePagedBySpanSql = @"
SELECT w.sweep_id, w.server_id, w.alert_family
FROM collect.fleet_sweep_would_have_paged w
JOIN collect.fleet_sweep_runs r ON r.sweep_id = w.sweep_id
WHERE r.swept_at > $1
AND   r.swept_at <= $2
ORDER BY w.sweep_id, w.server_id, w.alert_family;";

    /// <summary>
    /// The (server_id, server_name) pairs the span's sweeps carried verdicts for, one names map for the rollup's render because the sweep documents carry watch events
    /// and ledger rows by bare id. GROUP BY because a server appears once per sweep and the render needs it once.
    /// <para>The ORDER BY makes the map deterministic: a server renamed mid-span carries two names for one server_id and the reader builds its map last-write-wins,
    /// so each pair's newest sighting comes LAST (ascending on when it was last swept, run id as the tiebreak, <see cref="GetLatestRunSql"/>'s rule) (#3473).</para>
    /// </summary>
    public const string GetSweepServerNamesBySpanSql = @"
SELECT v.server_id, v.server_name
FROM collect.fleet_sweep_server_verdicts v
JOIN collect.fleet_sweep_runs r ON r.sweep_id = v.sweep_id
WHERE r.swept_at > $1
AND   r.swept_at <= $2
GROUP BY v.server_id, v.server_name
ORDER BY v.server_id, MAX(r.swept_at), MAX(r.sweep_id);";

    /// <summary>
    /// Every (server_id, server_name) pair the retained sweep history holds a verdict for, the watch-item worklist's names map (#3482). No span: a carried item can outlive its
    /// server's presence in the fleet (a departure is a miss, and misses are evaluations), so the newest sweep's verdicts cannot name it and any span would be a guess.
    /// The whole history is bounded by the base horizon that prunes the worklist itself.
    /// <para>Same dedup and ordering contract as <see cref="GetSweepServerNamesBySpanSql"/>: a renamed server's newest sighting comes last so the newest name wins the last-write-wins map.</para>
    /// </summary>
    public const string GetSweepServerNamesSql = @"
SELECT v.server_id, v.server_name
FROM collect.fleet_sweep_server_verdicts v
JOIN collect.fleet_sweep_runs r ON r.sweep_id = v.sweep_id
GROUP BY v.server_id, v.server_name
ORDER BY v.server_id, MAX(r.swept_at), MAX(r.sweep_id);";

    /// <summary>The shared watch-item column list — one list, one reader, the run-read rule.</summary>
    private const string WatchItemColumns = @"
SELECT server_id, item_key, condition, state, consecutive_hits, consecutive_misses,
       first_seen_sweep_id, last_seen_sweep_id, opened_sweep_id, closed_sweep_id,
       first_seen_at, last_seen_at, evidence_json
FROM collect.fleet_sweep_watch_items";

    /// <summary>Watch items in one state — the web/MCP single-state read.</summary>
    public const string GetWatchItemsByStateSql = WatchItemColumns + @"
WHERE state = $1
ORDER BY last_seen_at DESC, server_id, item_key;";

    /// <summary>
    /// Watch items that are open OR carried, the presentation surfaces' "open right now" default view, in one statement (#3466). The open state lasts exactly one sweep
    /// (the next evaluation moves an open item to carried or toward closed), so <c>open</c> alone would hide every standing episode. One statement keeps both halves at one instant
    /// with one ORDER BY. Both literals come from the state machine's constants (the <see cref="GetActiveWatchItemsSql"/> rule). Pending is absent because an unconfirmed first sighting
    /// is what the hysteresis bars withhold, and closed is the history the caller asks for by name.
    /// </summary>
    public const string GetOpenAndCarriedWatchItemsSql = WatchItemColumns + @"
WHERE state IN ('" + FleetSweepWatchStateMachine.Open + "', '" + FleetSweepWatchStateMachine.Carried + @"')
ORDER BY last_seen_at DESC, server_id, item_key;";

    /// <summary>
    /// Every watch item the engine must evaluate on a sweep: everything not closed, because a pending item's entry count and an open item's exit count both advance on sweeps that
    /// do not sight them (a miss is an evaluation). The state literal comes from <see cref="FleetSweepWatchStateMachine.Closed"/> so the statement and the state machine agree.
    /// </summary>
    public const string GetActiveWatchItemsSql = WatchItemColumns + @"
WHERE state <> '" + FleetSweepWatchStateMachine.Closed + @"'
ORDER BY server_id, item_key;";

    /// <summary>
    /// Persists one completed sweep (the run row, its per-server verdicts, its would-have-paged ledger and every watch-item transition) in one transaction.
    /// <para>It throws (the <c>PgFindingStore.InsertFindingsAsync</c> discipline, #2448). A run row without its verdicts reads as a fleet with no servers, verdicts without the ledger
    /// read as a clean mute, and watch transitions committed without their run would advance hysteresis counters against a sweep the store denies happened.
    /// Rolling back leaves the previous sweep as the newest complete one, and the throw makes the engine report the failure rather than announce a sweep the store does not hold.</para>
    /// </summary>
    public static async Task RecordSweepAsync(
        NpgsqlDataSource postgres,
        FleetSweepRun run,
        IReadOnlyList<FleetSweepServerVerdict> verdicts,
        IReadOnlyList<FleetSweepWouldHavePagedEntry> wouldHavePaged,
        IReadOnlyList<FleetSweepWatchItem> watchItems,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(verdicts);
        ArgumentNullException.ThrowIfNull(wouldHavePaged);
        ArgumentNullException.ThrowIfNull(watchItems);

        /* The connection open is the last cancellation point — the #2443 shape. Past it the sweep
           persists whole; cancelling between child rows would manufacture exactly the partial
           document the transaction exists to prevent. */
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(CancellationToken.None).ConfigureAwait(false);

        await using (var command = new NpgsqlCommand(InsertRunSql, connection, transaction)
        {
            CommandTimeout = CommandTimeoutSeconds,
        })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = run.SweepId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(run.SweptAtUtc) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(run.SpanStartUtc) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(run.SpanEndUtc) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)run.PreviousSweepId ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = run.AlertsEnabled });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = run.ServersExpected });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = run.ServersReported });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = run.InstrumentsAlive });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = run.InstrumentLivenessJson });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = run.ReportJson });
            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }

        if (verdicts.Count > 0)
        {
            await using var command = new NpgsqlCommand(InsertVerdictSql, connection, transaction)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };

            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = run.SweepId });
            var serverId = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
            var serverName = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var band = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var previousBand = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var bandReason = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var verdictJson = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            foreach (var verdict in verdicts)
            {
                serverId.Value = verdict.ServerId;
                serverName.Value = verdict.ServerName;
                band.Value = verdict.Band;
                previousBand.Value = (object?)verdict.PreviousBand ?? DBNull.Value;
                bandReason.Value = (object?)verdict.BandReason ?? DBNull.Value;
                verdictJson.Value = (object?)verdict.VerdictJson ?? DBNull.Value;
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        if (wouldHavePaged.Count > 0)
        {
            await using var command = new NpgsqlCommand(InsertWouldHavePagedSql, connection, transaction)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };

            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = run.SweepId });
            var serverId = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
            var alertFamily = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var evidenceJson = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            foreach (var entry in wouldHavePaged)
            {
                serverId.Value = entry.ServerId;
                alertFamily.Value = entry.AlertFamily;
                evidenceJson.Value = entry.EvidenceJson;
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        if (watchItems.Count > 0)
        {
            await using var command = new NpgsqlCommand(UpsertWatchItemSql, connection, transaction)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };

            var serverId = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
            var itemKey = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var condition = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var state = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            var hits = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
            var misses = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
            var firstSeenSweep = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
            var lastSeenSweep = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
            var openedSweep = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
            var closedSweep = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
            var firstSeenAt = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp });
            var lastSeenAt = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp });
            var evidenceJson = command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            foreach (var item in watchItems)
            {
                serverId.Value = item.ServerId;
                itemKey.Value = item.ItemKey;
                condition.Value = item.Condition;
                state.Value = item.State;
                hits.Value = item.ConsecutiveHits;
                misses.Value = item.ConsecutiveMisses;
                firstSeenSweep.Value = item.FirstSeenSweepId;
                lastSeenSweep.Value = item.LastSeenSweepId;
                openedSweep.Value = (object?)item.OpenedSweepId ?? DBNull.Value;
                closedSweep.Value = (object?)item.ClosedSweepId ?? DBNull.Value;
                firstSeenAt.Value = AsNaive(item.FirstSeenAtUtc);
                lastSeenAt.Value = AsNaive(item.LastSeenAtUtc);
                evidenceJson.Value = (object?)item.EvidenceJson ?? DBNull.Value;
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// The newest completed sweep, or null when the store holds none, which the caller must say in its document ("no previous sweep persisted"), never treat as a quiet first day.
    /// <para>It throws on a store fault, unlike the presentation reads below: this is the engine's diff anchor, and a fault swallowed into null would make sweep N diff against nothing
    /// and restate absolutes, a sweep that reads healthier because the store failed (#2448). Only the caller can render "empty" versus "unreadable".</para>
    /// </summary>
    public static async Task<FleetSweepRun?> GetLatestSweepAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetLatestRunSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadRun(reader) : null;
    }

    /// <summary>
    /// Every watch item that is not closed, the engine's evaluation set. Throws on a store fault for <see cref="GetLatestSweepAsync"/>'s reason: an unreadable worklist degraded to empty
    /// would silently reset every hysteresis counter to "first sighting" on the next sweep.
    /// </summary>
    public static async Task<List<FleetSweepWatchItem>> GetActiveWatchItemsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var items = new List<FleetSweepWatchItem>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetActiveWatchItemsSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            items.Add(ReadWatchItem(reader));
        }

        return items;
    }

    /// <summary>
    /// One sweep's per-server verdicts for the engine's diff, the same statement as <see cref="GetServerVerdictsAsync"/> but its own method: this is sweep N's join target
    /// for previous-band and transition computation, and a fault swallowed into empty would make every server read as NEW, the misreading <see cref="GetLatestSweepAsync"/> throws to prevent.
    /// The engine has no degraded rendering, so it throws and the sweep fails loudly. The presentation read throws too since #4315 (a document with a section silently missing).
    /// </summary>
    public static async Task<List<FleetSweepServerVerdict>> GetServerVerdictsForEngineAsync(
        NpgsqlDataSource postgres, long sweepId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var verdicts = new List<FleetSweepServerVerdict>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetVerdictsSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sweepId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            verdicts.Add(ReadVerdict(reader));
        }

        return verdicts;
    }

    /// <summary>
    /// The runs inside a span for the daily rollup (#3466), the same statement as <see cref="GetSweepsBySpanAsync"/> but its own method: the rollup posts nothing on an empty day,
    /// so a store fault swallowed into an empty list would become a permanently quiet channel. The throw lands in the evaluator's catch, which counts it on the swallowed-read surface (#3013)
    /// and skips the tick without consuming the daily interval. The presentation read throws too since #4315 (an empty timeline reading as a quiet span).
    /// </summary>
    public static async Task<List<FleetSweepRun>> GetSweepsBySpanForRollupAsync(
        NpgsqlDataSource postgres,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var runs = new List<FleetSweepRun>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetRunsBySpanSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanStartUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanEndUtc) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            runs.Add(ReadRun(reader));
        }

        return runs;
    }

    /// <summary>The span's would-have-paged ledger rows — the daily rollup's read. Throws on a store
    /// fault, for <see cref="GetSweepsBySpanForRollupAsync"/>'s reason: a mute's cost degraded to an
    /// empty list would render the one day the ledger exists for as a clean one.</summary>
    public static async Task<List<FleetSweepLedgerSpanEntry>> GetWouldHavePagedBySpanAsync(
        NpgsqlDataSource postgres,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var entries = new List<FleetSweepLedgerSpanEntry>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetWouldHavePagedBySpanSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanStartUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanEndUtc) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            entries.Add(new FleetSweepLedgerSpanEntry(
                reader.GetInt64(0),
                reader.GetInt32(1),
                reader.GetString(2)));
        }

        return entries;
    }

    /// <summary>The span's (server_id, server_name) map — the daily rollup's names for the ids the
    /// sweep documents and ledger rows carry bare. Throws on a store fault like its two rollup
    /// siblings; a missing name degrades in the RENDER (to the bare id, honestly), never here.</summary>
    public static async Task<Dictionary<int, string>> GetSweepServerNamesBySpanAsync(
        NpgsqlDataSource postgres,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var names = new Dictionary<int, string>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetSweepServerNamesBySpanSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanStartUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanEndUtc) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            /* Last-write-wins on purpose, PAIRED with the statement's ORDER BY: the SQL delivers a
               renamed server's names oldest-first within its id, so the overwrite is what keeps the
               NEWEST name. Change either half and the winning spelling goes nondeterministic again. */
            names[reader.GetInt32(0)] = reader.GetString(1);
        }

        return names;
    }

    /// <summary>The whole retained history's (server_id, server_name) map, the presentation surfaces' names for the watch-item worklist, whose rows can outlive their server's presence
    /// in the fleet (see <see cref="GetSweepServerNamesSql"/>). Logs and degrades to empty on a fault, unlike the throwing span sibling above: a failed lookup costs the names
    /// (the render falls back to the bare id), never the worklist it decorates.</summary>
    public static async Task<Dictionary<int, string>> GetSweepServerNamesAsync(
        NpgsqlDataSource postgres,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var names = new Dictionary<int, string>();

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(GetSweepServerNamesSql, connection)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };

            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                /* Last-write-wins on purpose, PAIRED with the statement's ORDER BY — the span
                   sibling's contract: the newest sighting arrives last, so the overwrite keeps the
                   newest name. Change either half and the winning spelling goes nondeterministic. */
                names[reader.GetInt32(0)] = reader.GetString(1);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogError("[FleetSweepStore] GetSweepServerNamesAsync failed: {Message}", ex.Message);
        }

        return names;
    }

    /// <summary>
    /// The worklist's names map (#3482), gated on the worklist naming a server: one read of the retained verdict history (<see cref="GetSweepServerNamesAsync"/>),
    /// skipped when the worklist is empty or all fleet-scope. The web feed, <c>get_sweep_reports</c> and the Viewer's Fleet Sweeps tab (#6390) all call it, so names join on one rule.
    /// </summary>
    public static async Task<Dictionary<int, string>> GetWatchItemNamesAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<FleetSweepWatchItem> items,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(items);

        return items.Any(item => item.ServerId != FleetScopeServerId)
            ? await GetSweepServerNamesAsync(postgres, logger, cancellationToken).ConfigureAwait(false)
            : new Dictionary<int, string>();
    }

    /// <summary>
    /// The runs inside a span, newest first, for the web feed's timeline and <c>get_sweep_reports</c>'s timeline half. Throws on a store fault (#4315): an empty list on a fault
    /// could not be told from a quiet span and read healthier than an unreachable store. The caller's backstop (the web pipeline's #4276 handler, or <c>get_sweep_reports</c>'s catch) answers loudly.
    /// </summary>
    public static async Task<List<FleetSweepRun>> GetSweepsBySpanAsync(
        NpgsqlDataSource postgres,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var runs = new List<FleetSweepRun>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetRunsBySpanSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanStartUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = AsNaive(spanEndUtc) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            runs.Add(ReadRun(reader));
        }

        return runs;
    }

    /// <summary>
    /// One sweep's run row by id, or null when no such sweep exists. Throws on a store fault, like the engine reads and unlike the span read: this serves the web feed's detail route,
    /// and a fault swallowed into null would answer as a 404, telling an operator a sweep the store holds does not exist. Null means exactly "absent".
    /// </summary>
    public static async Task<FleetSweepRun?> GetSweepAsync(
        NpgsqlDataSource postgres, long sweepId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetRunSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sweepId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadRun(reader) : null;
    }

    /// <summary>One sweep's per-server verdicts, the sweep document's presentation read. Throws on a store fault (#4315): an empty section while the rest of the document
    /// rendered clean is the "quiet is not clean" misreading, so the caller fails the whole document rather than publish one with a section silently missing.</summary>
    public static async Task<List<FleetSweepServerVerdict>> GetServerVerdictsAsync(
        NpgsqlDataSource postgres, long sweepId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var verdicts = new List<FleetSweepServerVerdict>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetVerdictsSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sweepId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            verdicts.Add(ReadVerdict(reader));
        }

        return verdicts;
    }

    /// <summary>One sweep's would-have-paged ledger — presentation read. THROWS on a store fault
    /// (#4315), the <see cref="GetServerVerdictsAsync"/> posture: an unreadable ledger used to
    /// degrade to an empty list, which on a muted sweep is indistinguishable from the honest "nothing
    /// would have paged" — the one answer this ledger must never give by accident.</summary>
    public static async Task<List<FleetSweepWouldHavePagedEntry>> GetWouldHavePagedAsync(
        NpgsqlDataSource postgres, long sweepId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var entries = new List<FleetSweepWouldHavePagedEntry>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetWouldHavePagedSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sweepId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            entries.Add(new FleetSweepWouldHavePagedEntry(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetString(2)));
        }

        return entries;
    }

    /// <summary>Watch items in one state, a presentation read. Throws on a store fault (#4315): an empty list reads as "nothing in this state" rather than "the store could not answer".
    /// The state names are <see cref="FleetSweepWatchStateMachine"/>'s constants, and an unknown state matches nothing.</summary>
    public static async Task<List<FleetSweepWatchItem>> GetWatchItemsByStateAsync(
        NpgsqlDataSource postgres, string state, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(state);

        var items = new List<FleetSweepWatchItem>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetWatchItemsByStateSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = state });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            items.Add(ReadWatchItem(reader));
        }

        return items;
    }

    /// <summary>Watch items open or carried — the "open right now" default view. THROWS on a store
    /// fault (#4315), the <see cref="GetWatchItemsByStateAsync"/> posture: this is the worklist's
    /// default view, so degrading it to empty on a fault used to read as "nothing open", the same
    /// misreading a fault must never resemble.</summary>
    public static async Task<List<FleetSweepWatchItem>> GetOpenAndCarriedWatchItemsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var items = new List<FleetSweepWatchItem>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(GetOpenAndCarriedWatchItemsSql, connection)
        {
            CommandTimeout = CommandTimeoutSeconds,
        };

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            items.Add(ReadWatchItem(reader));
        }

        return items;
    }

    /// <summary>Maps one run row — ordinals match <see cref="RunColumns"/>, the one list every run
    /// read shares.</summary>
    private static FleetSweepRun ReadRun(NpgsqlDataReader reader)
    {
        return new FleetSweepRun(
            reader.GetInt64(0),
            AsUtc(reader.GetDateTime(1)),
            AsUtc(reader.GetDateTime(2)),
            AsUtc(reader.GetDateTime(3)),
            reader.IsDBNull(4) ? null : reader.GetInt64(4),
            reader.GetBoolean(5),
            reader.GetInt32(6),
            reader.GetInt32(7),
            reader.GetBoolean(8),
            reader.GetString(9),
            reader.GetString(10));
    }

    /// <summary>Maps one verdict row — ordinals match <see cref="GetVerdictsSql"/>, the one statement
    /// both the engine read and the presentation read execute.</summary>
    private static FleetSweepServerVerdict ReadVerdict(NpgsqlDataReader reader)
    {
        return new FleetSweepServerVerdict(
            reader.GetInt32(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5));
    }

    /// <summary>Maps one watch-item row — ordinals match <see cref="WatchItemColumns"/>.</summary>
    private static FleetSweepWatchItem ReadWatchItem(NpgsqlDataReader reader)
    {
        return new FleetSweepWatchItem(
            reader.GetInt32(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.GetString(3),
            reader.GetInt32(4),
            reader.GetInt32(5),
            reader.GetInt64(6),
            reader.GetInt64(7),
            reader.IsDBNull(8) ? null : reader.GetInt64(8),
            reader.IsDBNull(9) ? null : reader.GetInt64(9),
            AsUtc(reader.GetDateTime(10)),
            AsUtc(reader.GetDateTime(11)),
            reader.IsDBNull(12) ? null : reader.GetString(12));
    }

    /// <summary>Kind-Unspecified for writes — Npgsql 6+ infers timestamptz from Kind=Utc and
    /// silently zone-shifts (see PgCollectorRowWriter).</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>Columns are written as naive UTC; tag them Utc on read so the kind is explicit.</summary>
    private static DateTime AsUtc(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Utc);
}
