/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The login and connection for the PostgreSQL hypothetical-index check (#6170).
/// <para>Planning a <c>pg_stat_statements</c> statement can evaluate a function a database role created, under the
/// planning login's roles. The monitoring login usually holds <c>pg_monitor</c> or <c>pg_read_all_stats</c>, so the check
/// uses its own login (name plus <c>env:</c> or <c>file:</c> password reference per server). Unset refuses the check:
/// no fallback to the monitoring login.</para>
/// </summary>
internal static class HypotheticalIndexLogin
{
    /// <summary>What a DBA sees in <c>pg_stat_activity.application_name</c> for the check's connection.</summary>
    public const string ApplicationName = "PerformanceMonitorDarling-HypotheticalIndex";

    /// <summary>The grants the login needs, as one sentence the refusals and the docs share.</summary>
    public const string GrantsText = HypotheticalIndexLoginText.GrantsText;

    /// <summary>What the check's sign-in needs from the server, and what to change when the server does not offer it. The rule the remediation login follows.</summary>
    public const string SignInRule =
        "The hypothetical-index login signs in with SCRAM-SHA-256 only (set password_encryption = 'scram-sha-256', set the login's password again, "
        + "and give it a scram-sha-256 line in pg_hba.conf). It always signs in over TLS, so TLS must be turned on at the server (ssl = on): "
        + "channel binding needs TLS, and so does a certificate verified in full. Unless the server entry verifies the server's certificate in full "
        + "(encryption not Optional and Trust server certificate off), the sign-in also needs SCRAM channel binding.";

    /// <summary>
    /// The TLS mode of the check's sign-in: the monitoring connection's, except <see cref="SslMode.Prefer"/>, <see cref="SslMode.Allow"/> and
    /// <see cref="SslMode.Disable"/> become Require. The check requires SCRAM channel binding unless the certificate is verified in full, and
    /// both exist only on TLS, so a sign-in without TLS ends in the channel binding refusal, which replaces the reason TLS failed (#10242).
    /// Require, VerifyCA and VerifyFull are kept.
    /// </summary>
    public static SslMode CheckSslMode(SslMode monitoringSslMode) =>
        (monitoringSslMode is SslMode.Prefer or SslMode.Allow or SslMode.Disable) ? SslMode.Require : monitoringSslMode;

    /// <summary>
    /// The check's connection string, or why there is none. Host, port, database, TLS mode (<see cref="CheckSslMode"/>),
    /// timeouts and the search_path pin are the monitoring connection's. The password is resolved on the Darling host by
    /// <see cref="DarlingSecrets.ResolveHypotheticalIndexPassword"/> (a reference to a service secret is refused) and never
    /// put in a message.
    /// <para>Built explicitly so no monitoring-string setting reaches sign-in: SCRAM-SHA-256 only (<c>RequireAuth</c>) and
    /// channel binding unless the certificate is verified in full. A server asking for clear text, MD5 or no password is
    /// refused before the password is sent.</para>
    /// <para><paramref name="databaseName"/> is the candidate table's database (#12307), or the monitoring one when blank.
    /// The builder quotes it, and the login's CONNECT grants decide access.</para>
    /// </summary>
    public static (string? ConnectionString, string? Refusal) Resolve(
        MonitoredServer server, string monitoringConnectionString, string? databaseName = null)
    {
        ArgumentNullException.ThrowIfNull(server);
        var displayName = server.DisplayName;
        var userName = server.HypotheticalIndexUsername;
        var reference = server.HypotheticalIndexEncryptedPassword;
        if (string.IsNullOrWhiteSpace(userName) || string.IsNullOrWhiteSpace(reference))
        {
            return (null, HypotheticalIndexLoginText.NoLogin(displayName));
        }

        if (!DarlingSecretSource.IsReference(reference))
        {
            return (null,
                $"The hypothetical-index login on '{displayName}' has a stored password. The check uses an env:NAME or file:path reference to the "
                + "password only, and never a stored password. Set hypotheticalIndexEncryptedPassword to a reference.");
        }

        string password;
        try
        {
            password = DarlingSecrets.ResolveHypotheticalIndexPassword(server);
        }
        catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
        {
            /* The exception text can carry the file path, and a path is as private as the reference. */
            return (null,
                $"The password reference for the hypothetical-index login on '{displayName}' could not be read: the reference is refused "
                + "(it names a file or variable the service keeps its own secrets in), the environment variable is not set, or the file is "
                + "missing, unreadable or empty.");
        }

        var monitoring = new NpgsqlConnectionStringBuilder(monitoringConnectionString);
        var sslMode = CheckSslMode(monitoring.SslMode);
        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = monitoring.Host,
            Database = string.IsNullOrWhiteSpace(databaseName) ? monitoring.Database : databaseName.Trim(),
            Username = userName.Trim(),
            /* Not trimmed here: the value is exactly what DarlingSecretSource.Resolve returns, as for every other server secret (it trims a file's contents; an environment variable is used as set). */
            Password = password,
            ApplicationName = ApplicationName,
            Timeout = monitoring.Timeout,
            CommandTimeout = monitoring.CommandTimeout,
            /* A rare action on a login that is not for sharing: no pooled connection outlives it. */
            Pooling = false,
            /* The monitoring connection's startup options, which carry the search_path pin CreatePinnedConnection checks. */
            Options = monitoring.Options,
            SslMode = sslMode,
            RequireAuth = "ScramSHA256",
            ChannelBinding = sslMode == SslMode.VerifyFull ? ChannelBinding.Prefer : ChannelBinding.Require,
        };
        if (monitoring.Port > 0)
        {
            builder.Port = monitoring.Port;
        }

        return (builder.ConnectionString, null);
    }
}
