/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Where the two DOCUMENT-class self-alerts, the collector-cost digest (#3443) and the fleet-sweep daily rollup (#3466), record
/// that a copy was DELIVERED, so their once-a-day gate outlives the process that fired them (#3580).
///
/// <para><b>The question is "was one delivered today", not "did I send one today".</b> An in-memory gate re-delivers both
/// documents on the first tick after any restart. A delivery that FAILED must still be retried after a restart, so the
/// evaluator writes a stamp only when the deliverer reports a disposition other than
/// <see cref="PerformanceMonitor.Notifications.AlertDelivery.ChannelFailed"/>, reads it back before firing, and skips while the
/// stamp is inside the document's interval. A failed delivery writes nothing, so the next tick retries.</para>
///
/// <para><b>The store may throw and the evaluator isolates.</b> The evaluator is the one place that knows what a missing answer
/// means for the gate (fall back to the process-memory gate, warn, count the read into the #3013 swallowed-read census), so a
/// fake that throws exercises the real fallback path.</para>
/// </summary>
public interface ISelfAlertDeliveryStampStore
{
    /// <summary>The UTC slot the latest delivery of the document keyed <paramref name="stateKey"/> served (at or
    /// before the send, less than one interval before it; #4652), or
    /// <c>null</c> when no delivery has ever been stamped (a fresh store, or a document that has only ever
    /// failed to deliver).</summary>
    Task<DateTime?> GetDeliveredAtUtcAsync(string stateKey, CancellationToken cancellationToken);

    /// <summary>Records the slot the delivery of the document keyed <paramref name="stateKey"/> served,
    /// <paramref name="deliveredAtUtc"/>, replacing any earlier stamp. A stamp written before slots were recorded
    /// holds a send instant, which is simply the first slot.</summary>
    Task RecordDeliveredAtUtcAsync(string stateKey, DateTime deliveredAtUtc, CancellationToken cancellationToken);
}

/// <summary>
/// <see cref="ISelfAlertDeliveryStampStore"/> over <c>collect.collector_state</c> (V44), the store's general key/value state
/// table, under a fleet-sentinel <c>server_id</c> and an owner name of its own. It needs no migration (#3580).
///
/// <para><b><c>server_id = 0</c></b> is the fleet sentinel the store already uses for the fleet-wide retention run record
/// (<c>DarlingObservability.FleetServerId</c>) and for fleet-scope watch items (<c>FleetSweepStore.FleetScopeServerId</c>). Server
/// ids are FNV-1a hashes of a storage name, so no monitored server is registered at 0. The column is <c>integer NOT NULL</c>
/// and part of the primary key, so it is a sentinel and not a NULL.</para>
///
/// <para><b><c>collector_name = 'self_alert'</c></b> is an owner name that is not a collector definition's, like
/// <c>QueryStoreBackfill</c>, so no collector's declared-key read or per-database prune reaches it. Every prune in
/// <c>DarlingCollectorRunner</c> is scoped to a real <c>server_id</c> and a collector's own name. The table carries no
/// retention by design, because this is state and not facts.</para>
///
/// <para><b>The stamp is the value, as ISO 8601 round-trip text, and <c>updated_at</c> is the write time.</b> The stamp is the
/// evaluator's clock at the fire (the <c>utcNow</c> seam, so a test can place it). The column is <c>text</c>, and the "O" format
/// carries its <c>Z</c>, so the read gets <see cref="DateTimeKind.Utc"/> back without a <c>SpecifyKind</c>. A value that does not
/// parse reads as no stamp, with a warning, and the next successful delivery overwrites the row.</para>
///
/// <para>Queries are schema-qualified like the V44 DDL and <c>FleetSweepStore</c>, because the live test hands this store a
/// scratch database whose connection string has no search path.</para>
/// </summary>
public sealed class PgSelfAlertDeliveryStampStore : ISelfAlertDeliveryStampStore
{
    /// <summary>See the class remarks: the fleet-wide sentinel both existing fleet-scope writers use.</summary>
    public const int FleetServerId = DarlingObservability.FleetServerId;

    /// <summary>See the class remarks: the owner name, deliberately not a collector definition's.</summary>
    public const string StateCollectorName = "self_alert";

    /// <summary>The digest's stamp key — one fixed row, the document's one fixed in-memory key made
    /// durable. The value is the slot the latest delivery served (#4652).</summary>
    public const string CostDigestStateKey = "digest_delivered_at";

    /// <summary>The fleet-sweep rollup's stamp key; the value is the slot the latest delivery served.</summary>
    public const string FleetSweepRollupStateKey = "sweep_rollup_delivered_at";

    /// <summary>The Daily Health Report's stamp key (#7041). The value is the instant of the latest delivery; the gate compares its local date in the report's zone with today's.</summary>
    public const string DailyHealthReportStateKey = "daily_health_report_delivered_at";

    /// <summary>The analysis singles digest's stamp key (#3712) — the third daily document, same shape.</summary>
    public const string AnalysisSinglesDigestStateKey = "singles_digest_delivered_at";

    /// <summary>The daily retained-history audit's stamp key (#5450). The value is the UTC slot of the audit pass
    /// that ran, 01:00Z of the day it ran on, so a restart on the same day finds the day already audited.</summary>
    public const string HistoryAuditStateKey = "history_audit_slot";

    /// <summary>The alert pass's own deadline (<c>DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds</c>),
    /// because this read runs inside it: a stamp read that outlives the pass's budget is a stamp read that
    /// should have failed toward the memory gate.</summary>
    internal const int CommandTimeoutSeconds = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;

    internal const string GetSql = @"
SELECT state_value
FROM collect.collector_state
WHERE server_id = $1
AND   collector_name = $2
AND   state_key = $3";

    internal const string UpsertSql = @"
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    public PgSelfAlertDeliveryStampStore(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    public async Task<DateTime?> GetDeliveredAtUtcAsync(string stateKey, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(stateKey);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(GetSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = FleetServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StateCollectorName });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = stateKey });

        var result = await command.ExecuteScalarAsync(cancellationToken);
        if (result is not string text)
        {
            return null;
        }

        if (!DateTime.TryParseExact(text, "O", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var stamp))
        {
            _logger?.LogWarning(
                "Self-alert delivery stamp {Key} holds '{Value}', which is not a round-trip UTC instant; treating it as no stamp",
                stateKey, text);
            return null;
        }

        /* "O" with its Z parses straight to Kind=Utc; a hand-written value carrying an offset lands as Local
           and is converted rather than trusted, so the caller's `now - stamp` is a UTC-to-UTC subtraction
           either way. */
        return stamp.Kind == DateTimeKind.Utc ? stamp : stamp.ToUniversalTime();
    }

    public async Task RecordDeliveredAtUtcAsync(string stateKey, DateTime deliveredAtUtc, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(stateKey);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(UpsertSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = FleetServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StateCollectorName });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = stateKey });
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            /* Stamped Utc before formatting so the text always carries Z — a Kind-Unspecified caller value
               would otherwise format without a zone and read back as Unspecified. */
            Value = DateTime.SpecifyKind(deliveredAtUtc, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture),
        });
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            /* Naive UTC, Kind-Unspecified — the product-wide PG `timestamp` discipline (PgAlertStateStore.
               NaiveUtcNow, the runner's own SaveCollectorStateAsync): binding Kind=Utc against a `timestamp`
               column does not fail, Npgsql infers timestamptz and PostgreSQL casts it into the SERVER's zone,
               so the row lands silently offset while every other timestamp in the store is UTC. */
            Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified),
        });

        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
