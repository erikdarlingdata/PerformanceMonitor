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

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// How the console connection uses TLS, in the words a PostgreSQL target's encrypt mode already means: <c>Optional</c> asks for TLS and goes on
/// without it when the server says no, <c>Require</c> fails without TLS and accepts any certificate, <c>VerifyFull</c> checks chain and host name.
/// </summary>
internal enum PgBouncerTlsMode
{
    Optional,
    Require,
    VerifyFull,
}

/// <summary>Where and how to sign in to PgBouncer's admin console. <see cref="ToString"/> never shows the password.</summary>
internal sealed record PgBouncerConsoleOptions(string Host, int Port, string Username, string Password, PgBouncerTlsMode TlsMode)
{
    /// <summary>A PEM file of trusted roots for <see cref="PgBouncerTlsMode.VerifyFull"/>. Null uses the system's trust store.</summary>
    public string? RootCertificate { get; init; }

    public override string ToString() =>
        $"{Username}@{Host}:{Port.ToString(CultureInfo.InvariantCulture)} (TLS {TlsMode})";
}

/// <summary>The only statements the client can send. No method takes SQL text, so an admin login cannot be made to PAUSE or SET.</summary>
internal enum PgBouncerCommand
{
    Version,
    Config,
    Databases,
    Pools,
    Stats,
    Clients,
}

internal enum PgBouncerStatus
{
    Ok,
    RefusedLogin,
    NoConsole,
    Unreachable,
}

/// <summary>The time limits of one call. The defaults are the product's; a test passes shorter ones.</summary>
internal sealed record PgBouncerLimits(TimeSpan Connect, TimeSpan Command, TimeSpan Total)
{
    public static readonly PgBouncerLimits Default = new(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(20));
}

/// <summary>One row, read by column name, so a column a PgBouncer version lacks is null and a new one is ignored.</summary>
internal sealed class PgBouncerRow
{
    private readonly IReadOnlyDictionary<string, int> _columns;
    private readonly string?[] _values;

    public PgBouncerRow(IReadOnlyDictionary<string, int> columns, string?[] values)
    {
        _columns = columns;
        _values = values;
    }

    public string? GetText(string column) => _columns.TryGetValue(column, out var index) ? _values[index] : null;

    public long? GetLong(string column) =>
        long.TryParse(GetText(column), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value : null;
}

/// <summary>What one SHOW answered. <see cref="Error"/> is the server's refusal (no rows), <see cref="Truncated"/> says a row or byte cap stopped it.</summary>
internal sealed record PgBouncerResult(IReadOnlyList<PgBouncerRow> Rows, string? Error, bool Truncated);

/// <summary>One call's outcome. <see cref="Results"/> holds only the commands that were answered before the call ended.</summary>
internal sealed record PgBouncerReading(
    PgBouncerStatus Status, string Message, string? Version, IReadOnlyDictionary<PgBouncerCommand, PgBouncerResult> Results);
