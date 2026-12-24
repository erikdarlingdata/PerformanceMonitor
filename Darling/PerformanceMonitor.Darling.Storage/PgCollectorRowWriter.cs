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
using System.Text;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Adapts the collector definitions' positional row writes onto Postgres binary COPY. The host opens one binary import per collection batch
/// (<see cref="CopyCommandFor"/>), writes the prefix columns, then hands the writer to the definition's WritePayload. Column order is the contract.
/// Every DateTime is written with DateTimeKind.Unspecified: since Npgsql 6.0 a Kind=Utc DateTime maps to timestamptz and throws against
/// `timestamp without time zone` (https://www.npgsql.org/doc/types/datetime.html).
/// </summary>
public sealed class PgCollectorRowWriter : ICollectorRowWriter
{
    /// <summary>The active binary importer; the host sets this once per COPY batch.</summary>
    public NpgsqlBinaryImporter? Importer { get; set; }

    private NpgsqlBinaryImporter Target
        => Importer ?? throw new InvalidOperationException("Importer not set: open a binary import first.");

    private IReadOnlyDictionary<int, PayloadDimensions.PayloadDimension> _diversionPlan =
        new Dictionary<int, PayloadDimensions.PayloadDimension>();

    private PayloadDimensionBatch? _dimensions;

    private int _payloadIndex;

    /// <summary>
    /// True between <see cref="BeginPayload"/> and <see cref="EndPayload"/>, the only span in which a written value is a payload value. The
    /// host writes each row's prefix through the same overloads before <see cref="BeginPayload"/>, so the hour-ledger tally (#4605) observes
    /// only inside it.
    /// </summary>
    private bool _inPayload;

    /// <summary>
    /// Routes the large text payloads of this collector into the hash-keyed dimension tables instead of inline (#1767). The host sets this
    /// once per COPY batch from the same schema it built <see cref="CopyCommandFor(ICollectorSchemaInfo)"/> from: the plan decides which
    /// payload positions carry a digest, and the COPY column list must name the digest columns at exactly those positions. Unset writes
    /// every payload inline.
    /// </summary>
    public void UseDimensions(
        IReadOnlyDictionary<int, PayloadDimensions.PayloadDimension> diversionPlan,
        PayloadDimensionBatch dimensions)
    {
        _diversionPlan = diversionPlan ?? throw new ArgumentNullException(nameof(diversionPlan));
        _dimensions = dimensions ?? throw new ArgumentNullException(nameof(dimensions));
    }

    private HashSet<int> _jsonPayloadIndexes = new();

    /// <summary>
    /// The payload positions that are <see cref="CollectorColumnType.Json"/> (#12363): a string written there goes to the binary COPY as
    /// <c>jsonb</c>, the column's own type, because a COPY refuses a text value for a jsonb column. Derived from the definition's own
    /// <c>PayloadColumns</c>, so the writer and the table cannot disagree.
    /// </summary>
    public void UseJsonColumns(ICollectorSchemaInfo schema)
    {
        ArgumentNullException.ThrowIfNull(schema);
        _jsonPayloadIndexes = schema.PayloadColumns
            .Select((column, index) => (column, index))
            .Where(x => x.column.Type == CollectorColumnType.Json)
            .Select(x => x.index)
            .ToHashSet();
    }

    /// <summary>
    /// Opens one row's payload run: the diversion plan is indexed by payload column ordinal, so the counter restarts after the prefix
    /// columns. Call immediately before the definition's WritePayload. It also opens the window in which the ledger tally
    /// (<see cref="CountNonZeroAt"/>) watches writes, because the prefix's own integers are not payload values and are never tallied (#4605).
    /// </summary>
    public void BeginPayload()
    {
        _payloadIndex = 0;
        _inPayload = true;
    }

    /// <summary>
    /// The payload position whose integer value this writer tallies, or -1 when it tallies none (#4605). The hour ledger needs, per batch, how
    /// many rows were written with a <c>sample_interval_seconds</c> other than 0. The writer sees the value the COPY really sends, and the
    /// position comes from the same <c>PayloadColumns</c> list as the COPY's column list
    /// (<see cref="QueryStatsHourLedgerWriter.IntervalPayloadIndex"/>), so the two cannot disagree.
    /// </summary>
    private int _countedPayloadIndex = -1;

    private long _countedNonZero;

    private long _countedWrites;

    /// <summary>
    /// Starts tallying the integer values written at payload position <paramref name="payloadIndex"/>, from zero (#4605). The host calls it
    /// once per COPY attempt, before the first row, on the attempt's own writer, so a re-attempt starts from zero.
    /// </summary>
    public void CountNonZeroAt(int payloadIndex)
    {
        if (payloadIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(payloadIndex), payloadIndex, "A payload position is zero or more.");
        }

        _countedPayloadIndex = payloadIndex;
        _countedNonZero = 0;
        _countedWrites = 0;
    }

    /// <summary>
    /// How many values written at the watched position were not 0 (#4605). A NULL counts: it is the rollup's own
    /// <c>sample_interval_seconds IS DISTINCT FROM 0</c> population, which includes rows from before the column existed.
    /// </summary>
    public long NonZeroCounted => _countedNonZero;

    /// <summary>
    /// How many times the watched position was written as an integer (#4605). The host compares it with the rows it wrote: a row that wrote
    /// the position through another overload would be missing from <see cref="NonZeroCounted"/>, and a silently undercounted ledger is the
    /// error this tally must not make.
    /// </summary>
    public long CountedWrites => _countedWrites;

    private void Observe(int index, int? value)
    {
        /* Only payload positions: the host writes its prefix through these same overloads before BeginPayload, and on a
           fresh writer the first row's server_id (a Value(int)) would otherwise sit at position 1 or 2 (#4605). */
        if (!_inPayload || index != _countedPayloadIndex)
        {
            return;
        }

        _countedWrites++;

        /* Lifted comparison: a NULL is not 0, so it is counted, as the rollup counts it. */
        if (value != 0)
        {
            _countedNonZero++;
        }
    }

    /// <summary>
    /// Closes one row's payload run and asserts the positional contract the binary COPY rests on: the definition must have written exactly
    /// one value per declared payload column. A drift shifts every later column, and with a diversion plan active would hash the wrong
    /// column. Checked for every collector because without it the failure is an opaque Npgsql type error several columns downstream.
    /// </summary>
    public void EndPayload(int expectedPayloadColumns)
    {
        _inPayload = false;
        if (_payloadIndex != expectedPayloadColumns)
        {
            throw new InvalidOperationException(
                $"Collector wrote {_payloadIndex} payload values but declares {expectedPayloadColumns} payload " +
                "columns. WritePayload and PayloadColumns must stay in lockstep; column ORDER is the COPY contract.");
        }
    }

    /// <summary>Maps an engine-neutral collector column type to its binary-COPY parameter type.</summary>
    public static NpgsqlDbType DbTypeFor(CollectorColumnType type)
    {
        switch (type)
        {
            case CollectorColumnType.BigInt: return NpgsqlDbType.Bigint;
            case CollectorColumnType.Integer: return NpgsqlDbType.Integer;
            case CollectorColumnType.SmallInt: return NpgsqlDbType.Smallint;
            case CollectorColumnType.Varchar: return NpgsqlDbType.Text;
            case CollectorColumnType.Timestamp: return NpgsqlDbType.Timestamp;
            case CollectorColumnType.Double: return NpgsqlDbType.Double;
            case CollectorColumnType.Decimal: return NpgsqlDbType.Numeric;
            case CollectorColumnType.Boolean: return NpgsqlDbType.Boolean;
            case CollectorColumnType.Guid: return NpgsqlDbType.Uuid;
            case CollectorColumnType.Json: return NpgsqlDbType.Jsonb;
            default:
                throw new ArgumentOutOfRangeException(nameof(type), type, "Unmapped collector column type");
        }
    }

    /// <summary>The binary COPY command for a collector's table, prefix columns first in host write order (no id for
    /// running_jobs). A dimension-diverted payload column (#1767) is named by its digest column, derived from the schema,
    /// so command and writer share one plan and no overload can write payloads inline.</summary>
    public static string CopyCommandFor(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        var diversionPlan = PayloadDimensions.DiversionPlanFor(schema);

        var sb = new StringBuilder();
        sb.Append("COPY ").Append(schema.TargetTable).Append(" (");

        if (schema.IncludesCollectionId)
        {
            sb.Append(schema.PrefixIdColumnName).Append(", ");
        }

        sb.Append(schema.PrefixTimeColumnName).Append(", server_id, server_name");

        for (var i = 0; i < schema.PayloadColumns.Count; i++)
        {
            sb.Append(", ").Append(
                diversionPlan.TryGetValue(i, out var dimension)
                    ? dimension.DigestColumn
                    : schema.PayloadColumns[i].Name);
        }

        sb.Append(") FROM STDIN (FORMAT BINARY)");
        return sb.ToString();
    }

    /// <summary>Naive-UTC storage: strip the Kind so Npgsql accepts the value for `timestamp`.</summary>
    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>
    /// Captured text made storable. Postgres `text` cannot hold NUL (0x00), which SQL Server NVARCHAR allows: one NUL fails the whole
    /// COPY batch with 22021 (#1614). A lone UTF-16 surrogate (half a pair, for example left by a cut in SQL) has no UTF-8 form, so
    /// Npgsql throws while it binds the value and the batch is lost the same way (#12893). NULs are removed and each lone surrogate
    /// becomes U+FFFD. Every collector string funnels through <see cref="Value(string?)"/>. Text with neither is returned as the same
    /// instance, after vectorised scans only (plans are megabytes long).
    /// </summary>
    public static string StorableText(string value)
    {
        var surrogate = value.AsSpan().IndexOfAnyInRange('\uD800', '\uDFFF');
        if (surrogate >= 0)
        {
            value = ReplaceLoneSurrogates(value, surrogate);
        }

        return value.Replace("\0", string.Empty);
    }

    private static string ReplaceLoneSurrogates(string value, int start)
    {
        char[]? chars = null;
        for (var i = start; i < value.Length; i++)
        {
            if (!char.IsSurrogate(value[i]))
            {
                continue;
            }

            if (char.IsHighSurrogate(value[i]) && i + 1 < value.Length && char.IsLowSurrogate(value[i + 1]))
            {
                i++;
                continue;
            }

            chars ??= value.ToCharArray();
            chars[i] = '\uFFFD';
        }

        return chars is null ? value : new string(chars);
    }

    /// <summary>
    /// Consumes one payload position. Every value-writing entry point calls this exactly once, so the ordinal stays aligned with the declared
    /// payload columns that the diversion plan and <see cref="EndPayload"/> key off.
    /// </summary>
    private int NextPayloadIndex() => _payloadIndex++;

    /// <summary>
    /// Writes a text payload, diverting it into its dimension table when this position declares one: the row stores the content digest and
    /// the text is accumulated for the batch's dim upsert (#1767). The text is made storable before hashing so the digest keys the bytes the dim
    /// holds. A NULL payload stays NULL.
    /// </summary>
    public ICollectorRowWriter Value(string? value)
    {
        var index = NextPayloadIndex();

        if (_diversionPlan.Count > 0 && _diversionPlan.TryGetValue(index, out var dimension))
        {
            if (value is null)
            {
                Target.WriteNull();
                return this;
            }

            var payload = StorableText(value);
            var digest = PayloadDimensions.Digest(payload);

            var dimensions = _dimensions ?? throw new InvalidOperationException(
                "A diversion plan is set but no dimension batch. Call UseDimensions with both.");
            dimensions.Add(dimension.DimTable, digest, payload);

            Target.Write(digest, NpgsqlDbType.Bytea);
            return this;
        }

        if (value is null) { Target.WriteNull(); } else { Target.Write(StorableText(value), _jsonPayloadIndexes.Contains(index) ? NpgsqlDbType.Jsonb : NpgsqlDbType.Text); }
        return this;
    }

    /// <summary>A payload the store already holds: with <paramref name="knownDigest"/> set and <paramref name="content"/>
    /// null, the digest is written with no dim insert and joins the batch's touch set so the dim row stays alive.
    /// Otherwise <see cref="Value(string?)"/>. A malformed digest (64-hex of <see cref="PayloadDimensions.Digest"/>) throws,
    /// as does one at a position with no diverted payload.</summary>
    public ICollectorRowWriter PayloadOrDigest(string? content, string? knownDigest)
    {
        if (knownDigest is null || content is not null)
        {
            return Value(content);
        }

        var digest = ParseKnownDigest(knownDigest);
        if (!_diversionPlan.TryGetValue(_payloadIndex, out var dimension))
        {
            throw new InvalidOperationException(
                "A known payload digest needs a diverted payload position. This position has none, so the row would be written with no plan.");
        }

        var dimensions = _dimensions ?? throw new InvalidOperationException(
            "A diversion plan is set but no dimension batch. Call UseDimensions with both.");
        NextPayloadIndex();
        dimensions.AddTouch(dimension.DimTable, digest);
        Target.Write(digest, NpgsqlDbType.Bytea);
        return this;
    }

    private static byte[] ParseKnownDigest(string knownDigest)
    {
        byte[] digest;
        try
        {
            digest = Convert.FromHexString(knownDigest);
        }
        catch (FormatException ex)
        {
            throw new ArgumentException("A known payload digest must be hex text.", nameof(knownDigest), ex);
        }

        if (digest.Length != PayloadDimensions.DigestLengthBytes)
        {
            throw new ArgumentException(
                $"A known payload digest must be {PayloadDimensions.DigestLengthBytes} bytes, got {digest.Length}.",
                nameof(knownDigest));
        }

        return digest;
    }

    public ICollectorRowWriter Value(long value)
    {
        NextPayloadIndex();
        Target.Write(value, NpgsqlDbType.Bigint);
        return this;
    }

    public ICollectorRowWriter Value(long? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Bigint); }
        return this;
    }

    public ICollectorRowWriter Value(int value)
    {
        Observe(NextPayloadIndex(), value);
        Target.Write(value, NpgsqlDbType.Integer);
        return this;
    }

    public ICollectorRowWriter Value(int? value)
    {
        Observe(NextPayloadIndex(), value);
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Integer); }
        return this;
    }

    public ICollectorRowWriter Value(short value)
    {
        NextPayloadIndex();
        Target.Write(value, NpgsqlDbType.Smallint);
        return this;
    }

    public ICollectorRowWriter Value(short? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Smallint); }
        return this;
    }

    public ICollectorRowWriter Value(double value)
    {
        NextPayloadIndex();
        Target.Write(value, NpgsqlDbType.Double);
        return this;
    }

    public ICollectorRowWriter Value(double? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Double); }
        return this;
    }

    public ICollectorRowWriter Value(decimal value)
    {
        NextPayloadIndex();
        Target.Write(value, NpgsqlDbType.Numeric);
        return this;
    }

    public ICollectorRowWriter Value(decimal? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Numeric); }
        return this;
    }

    public ICollectorRowWriter Value(bool value)
    {
        NextPayloadIndex();
        Target.Write(value, NpgsqlDbType.Boolean);
        return this;
    }

    public ICollectorRowWriter Value(bool? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Boolean); }
        return this;
    }

    public ICollectorRowWriter Value(DateTime value)
    {
        NextPayloadIndex();
        Target.Write(Naive(value), NpgsqlDbType.Timestamp);
        return this;
    }

    public ICollectorRowWriter Value(DateTime? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(Naive(value.Value), NpgsqlDbType.Timestamp); }
        return this;
    }

    public ICollectorRowWriter Value(Guid? value)
    {
        NextPayloadIndex();
        if (value is null) { Target.WriteNull(); } else { Target.Write(value.Value, NpgsqlDbType.Uuid); }
        return this;
    }

    public ICollectorRowWriter NullValue()
    {
        NextPayloadIndex();
        Target.WriteNull();
        return this;
    }
}
