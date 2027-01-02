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
/// Where the collector-cost digest (#3443) and the fleet-sweep daily rollup (#3466) record a delivered copy, so their
/// once-a-day gate outlives the process (#3580).
///
/// <para>The gate asks "was one delivered today". A stamp is written only for a disposition other than
/// <see cref="PerformanceMonitor.Notifications.AlertDelivery.ChannelFailed"/>, so failures retry after a restart.</para>
///
/// <para>The store may throw; the evaluator falls back to the memory gate, warns and counts the swallowed read (#3013).</para>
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

    /// <summary>Records a delivery's slot and the end of the span it covered (#14647), both or neither: a slot without its
    /// span end makes the next document repeat the span.</summary>
    Task RecordDeliveredSpanAsync(
        string stateKey, DateTime deliveredAtUtc, string spanEndKey, DateTime spanEndUtc, CancellationToken cancellationToken);
}

/// <summary>
/// <see cref="ISelfAlertDeliveryStampStore"/> over <c>collect.collector_state</c> (V44), with no migration (#3580).
///
/// <para><c>server_id = 0</c> is the fleet sentinel (no server hashes to it) and <c>collector_name = 'self_alert'</c> is no
/// collector's, so prunes, scoped to real server and collector, never reach it. No retention: this is state.</para>
///
/// <para>The value is the evaluator's clock at the fire in "O" format, so it reads back as UTC. An unparsable value reads
/// as no stamp with a warning. Queries are schema-qualified because tests use a database with no search path.</para>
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

    /// <summary>Where the last delivered analysis singles digest's span ended (#14647). The next span starts there.</summary>
    public const string AnalysisSinglesDigestSpanEndStateKey = "singles_digest_span_end";

    /// <summary>Where the last delivered fleet-sweep rollup's span ended (#14647). The next span starts there.</summary>
    public const string FleetSweepRollupSpanEndStateKey = "sweep_rollup_span_end";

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
        await UpsertAsync(connection, transaction: null, stateKey, deliveredAtUtc, cancellationToken);
    }

    public async Task RecordDeliveredSpanAsync(
        string stateKey, DateTime deliveredAtUtc, string spanEndKey, DateTime spanEndUtc, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(stateKey);
        ArgumentException.ThrowIfNullOrEmpty(spanEndKey);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await UpsertAsync(connection, transaction, stateKey, deliveredAtUtc, cancellationToken);
        await UpsertAsync(connection, transaction, spanEndKey, spanEndUtc, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    private static async Task UpsertAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string stateKey, DateTime valueUtc, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(UpsertSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = FleetServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StateCollectorName });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = stateKey });
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            /* Stamped Utc before formatting so the text always carries Z — a Kind-Unspecified caller value
               would otherwise format without a zone and read back as Unspecified. */
            Value = DateTime.SpecifyKind(valueUtc, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture),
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
