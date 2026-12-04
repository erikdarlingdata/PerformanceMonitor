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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #10413: the per-database fingerprint of the plan correction recommendation set that last shipped in full, and
/// the rules for when the collector may skip an unchanged set instead of shipping it again.
///
/// <para>One <c>collector_state</c> key per database, <c>pcfp:&lt;database&gt;</c>, copying the
/// <c>checkdb:&lt;database&gt;</c> pattern of <c>database_protection</c> (#8865). The value is
/// <c>&lt;sha256 hex&gt;|&lt;collection_time of the last full ship&gt;</c>. A key rebuilt as prefix + database name
/// is what lets <see cref="QueryStorePerDatabaseState.PrunableKeys"/> retire a dropped database's key.</para>
///
/// <para>The collector stages the value in <see cref="CollectorContext.StagedItemState"/>, so it saves only after
/// that database's rows were written. A database whose write failed keeps its older fingerprint and the next run
/// ships in full again, which is the safe direction.</para>
///
/// <para>A full ship is forced once the stored time is <see cref="ForcedFullShipAge"/> old. The skipped rows are
/// rebuilt by the readers from the last full ship, so this bounds how stale the carried columns get, and keeps a
/// full ship near the heartbeats the retention and window reads depend on.</para>
/// </summary>
public static class PlanCorrectionFingerprintState
{
    /// <summary>
    /// The key prefix, <c>pcfp:&lt;database&gt;</c>. Declared by <see cref="PlanCorrectionCollector.StateKeys"/> because the
    /// hosts load state only for a definition that declares a key, and then load every key under its name.
    /// </summary>
    public const string FingerprintKeyPrefix = "pcfp:";

    /// <summary>The stored full-ship time at which the fingerprint stops counting, so the next run ships in full.</summary>
    public static readonly TimeSpan ForcedFullShipAge = TimeSpan.FromMinutes(60);

    /// <summary>The state key for one database.</summary>
    public static string KeyFor(string databaseName) => FingerprintKeyPrefix + databaseName;

    /// <summary>The value stored after a full ship: the new fingerprint and this run's collection_time.</summary>
    public static string Format(string fingerprint, DateTime fullShipTime) =>
        fingerprint + "|" + Unspecified(fullShipTime).ToString("o", CultureInfo.InvariantCulture);

    /// <summary>Parses a stored value. False when it is absent or not in the shape <see cref="Format"/> writes.</summary>
    public static bool TryParse(string? value, out string fingerprint, out DateTime fullShipTime)
    {
        fingerprint = "";
        fullShipTime = default;

        if (string.IsNullOrEmpty(value))
        {
            return false;
        }

        var separator = value.IndexOf('|', StringComparison.Ordinal);
        if (separator <= 0)
        {
            return false;
        }

        if (!DateTime.TryParse(
                value.AsSpan(separator + 1),
                CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind,
                out var parsed))
        {
            return false;
        }

        fingerprint = value[..separator];
        fullShipTime = Unspecified(parsed);
        return true;
    }

    /// <summary>
    /// The fingerprint the query compares against, or null for a full ship: null when no state exists for the
    /// database (a first run, a restart that lost the store, an unreadable value), and null when the stored full-ship
    /// time is <see cref="ForcedFullShipAge"/> old or more. A stored time after <paramref name="now"/> is treated as
    /// stale too: a clock set back would otherwise keep carrying past the bound.
    /// </summary>
    public static string? OldFingerprint(IReadOnlyDictionary<string, string> state, string databaseName, DateTime now)
    {
        ArgumentNullException.ThrowIfNull(state);

        if (!state.TryGetValue(KeyFor(databaseName), out var value)
            || !TryParse(value, out var fingerprint, out var fullShipTime))
        {
            return null;
        }

        var age = Unspecified(now) - fullShipTime;
        return age < TimeSpan.Zero || age >= ForcedFullShipAge ? null : fingerprint;
    }

    /// <summary>The time of the last full ship a carried row points at, or null when the state does not hold one.</summary>
    public static DateTime? FullShipTime(IReadOnlyDictionary<string, string> state, string databaseName)
    {
        ArgumentNullException.ThrowIfNull(state);

        return state.TryGetValue(KeyFor(databaseName), out var value) && TryParse(value, out _, out var fullShipTime)
            ? fullShipTime
            : null;
    }

    /// <summary>
    /// Store times are timestamps without a zone, and the values the collector reads from the engine come back
    /// unspecified. The context's collection time is UTC, so the kind is dropped on both sides of every comparison
    /// and before a value is written.
    /// </summary>
    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
