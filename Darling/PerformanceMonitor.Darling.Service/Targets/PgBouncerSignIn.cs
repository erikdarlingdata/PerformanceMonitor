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
using Npgsql;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>Turns a server entry's <c>pgBouncer</c> settings into the console client's options (#12844).</summary>
internal static class PgBouncerSignIn
{
    /// <summary>
    /// One options value per address, in the order listed, or none when the entry has no PgBouncer address. The password is
    /// resolved once per call, and the resolver's exception goes to the caller. <paramref name="resolvePassword"/> is the
    /// product's resolver unless a test counts the reads.
    /// </summary>
    public static IReadOnlyList<PgBouncerConsoleOptions> ConsoleOptions(
        MonitoredServer server, Func<MonitoredServer, string>? resolvePassword = null)
    {
        ArgumentNullException.ThrowIfNull(server);
        if (PgBouncerSettings.Normalize(server.PgBouncer) is not { } text || PgBouncerSettings.Parse(text) is not { } addresses)
        {
            return [];
        }

        var password = (resolvePassword ?? DarlingSecrets.ResolvePgBouncerPassword)(server);
        var username = PgBouncerSettings.Normalize(server.PgBouncerUsername) ?? "";
        var tls = TlsMode(server);
        return addresses.Select(a => new PgBouncerConsoleOptions(a.Host, a.Port, username, password, tls)).ToList();
    }

    /// <summary>An explicit Strict always checks the certificate. Any other mode, or the entry's when PgBouncer's is blank, is read as a
    /// PostgreSQL target's is.</summary>
    private static PgBouncerTlsMode TlsMode(MonitoredServer server)
    {
        var mode = PgBouncerSettings.Normalize(server.PgBouncerEncryptMode);
        if (string.Equals(mode, "Strict", StringComparison.OrdinalIgnoreCase))
        {
            return PgBouncerTlsMode.VerifyFull;
        }

        return MonitoredServerConnection.PostgresSslMode(mode ?? server.EncryptMode, server.TrustServerCertificate) switch
        {
            SslMode.Prefer => PgBouncerTlsMode.Optional,
            SslMode.Require => PgBouncerTlsMode.Require,
            _ => PgBouncerTlsMode.VerifyFull,
        };
    }
}
