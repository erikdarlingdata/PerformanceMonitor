/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Microsoft.Data.SqlClient;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Builds the SqlClient connection string for a monitored server, mirroring Lite's ServerConnection.BuildConnectionString (MARS on,
/// 15-second connect budget, Encrypt fail-closed to Mandatory for unknown modes). Only the ApplicationName differs.
/// </summary>
public static class MonitoredServerConnection
{
    /// <summary>Test seam: the SQL Server connect timeout in seconds, for the current async flow. Production never sets it.</summary>
    internal static readonly System.Threading.AsyncLocal<int?> SqlConnectTimeoutSeam = new();

    public static string BuildConnectionString(MonitoredServer server, string? resolvedPassword = null)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        if (server.IsPostgres)
        {
            return BuildPostgresConnectionString(server, resolvedPassword);
        }

        var builder = new SqlConnectionStringBuilder
        {
            /* tcp: so SqlClient never falls back to a named pipe over SMB with this process's Windows credentials (#6352). */
            DataSource = PerformanceMonitor.Common.ServerHostSetting.TcpDataSource(server.Host),
            InitialCatalog = string.IsNullOrWhiteSpace(server.Database) ? "master" : server.Database,
            ApplicationName = PerformanceMonitor.Common.MonitorApplicationNames.Darling,
            ConnectTimeout = SqlConnectTimeoutSeam.Value ?? 15,
            CommandTimeout = 60,
            TrustServerCertificate = server.TrustServerCertificate,
            MultipleActiveResultSets = true,
            ApplicationIntent = server.ReadOnlyIntent ? ApplicationIntent.ReadOnly : ApplicationIntent.ReadWrite,
            MultiSubnetFailover = server.MultiSubnetFailover,
        };

        /* Encrypt fail-closed: unknown/blank modes get Mandatory, matching Lite. */
        builder.Encrypt = server.EncryptMode?.Trim().ToUpperInvariant() switch
        {
            "STRICT" => SqlConnectionEncryptOption.Strict,
            "OPTIONAL" => SqlConnectionEncryptOption.Optional,
            _ => SqlConnectionEncryptOption.Mandatory,
        };

        if (server.UsesSqlAuth)
        {
            builder.UserID = server.Username;
            builder.Password = resolvedPassword
                ?? throw new InvalidOperationException($"Server '{server.DisplayName}' uses sql auth but no password was resolved.");
        }
        else if (server.UsesServicePrincipal)
        {
            /* Microsoft Entra service principal (non-interactive), mirroring Lite's ApplyAuthentication: the
               application/client id is the user, the client secret is the password — resolved from
               EncryptedPassword exactly like a SQL password (RequiresResolvedSecret covers both). #3484. */
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryServicePrincipal;
            builder.UserID = server.Username;
            builder.Password = resolvedPassword
                ?? throw new InvalidOperationException($"Server '{server.DisplayName}' uses service-principal auth but no client secret was resolved.");
        }
        else if (server.UsesManagedIdentity)
        {
            /* Azure managed identity (non-interactive), mirroring Lite: no secret. A user-assigned identity
               names its client id in Username; a system-assigned one leaves it blank. #3484. */
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryManagedIdentity;
            if (!string.IsNullOrWhiteSpace(server.Username))
            {
                builder.UserID = server.Username;
            }
        }
        else
        {
            builder.IntegratedSecurity = true;
        }

        return builder.ConnectionString;
    }

    /// <summary>
    /// #6254: the connection string for reading Query Store from the readable replica, or null with no replica, a PostgreSQL
    /// target or <paramref name="isAzureSqlDatabase"/> (Lite's gate). It is <see cref="BuildConnectionString"/> with the host
    /// replaced and <c>ApplicationIntent=ReadOnly</c>. The one place the replica connection is built. Opens nothing.
    /// <para>The replica comes from <see cref="MonitoredServer.ConnectionIdentity"/>, which the password seal is opened with
    /// (<see cref="PasswordBinding.ForServer"/>), and the password from the same server object, so a password opened for one
    /// replica host cannot be sent to another. A stored <c>env:</c>/<c>file:</c> reference has no seal, so it is used only when
    /// darling.json declares it. A refused or unresolvable password throws <see cref="InvalidOperationException"/>.</para>
    /// </summary>
    public static string? BuildQueryStoreReplicaConnectionString(MonitoredServer server, bool isAzureSqlDatabase, IPasswordKeyRing? ring = null)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        if (server.IsPostgres || isAzureSqlDatabase
            || QueryStoreReplicaSetting.Normalize(server.ConnectionIdentity.QueryStoreReplica) is not { } replica)
        {
            return null;
        }

        /* The last gate, for a value that reached the store without the surfaces' check (a direct write to the table). */
        if (QueryStoreReplicaSetting.Refusal(replica) is { } replicaRefusal)
        {
            throw new InvalidOperationException($"servers['{server.DisplayName}'].queryStoreReplica: {replicaRefusal}");
        }

        var password = DarlingSecrets.ResolveReplicaPassword(server, ring);
        var builder = new SqlConnectionStringBuilder(BuildConnectionString(server, password))
        {
            DataSource = PerformanceMonitor.Common.ServerHostSetting.TcpDataSource(replica),
            ApplicationIntent = ApplicationIntent.ReadOnly,
        };

        return builder.ConnectionString;
    }

    /// <summary>
    /// The connection string for a #2138 REMEDIATION action, on the server's opt-in remediation identity (always SQL auth).
    /// <para>A separate function, not a flag, which would put the write identity one mistyped argument from every collector.</para>
    /// <para>The ApplicationName is the server-side audit trail (<c>sys.dm_exec_sessions</c>, XE). No MARS, and a 30-second
    /// command budget for a single statement. PostgreSQL targets throw: reaching here skipped the engine gate (#2213).</para>
    /// </summary>
    public static string BuildRemediationConnectionString(
        MonitoredServer server, string resolvedRemediationPassword)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        if (string.IsNullOrWhiteSpace(resolvedRemediationPassword))
        {
            throw new ArgumentException(
                "A remediation connection requires the remediation credential's password.",
                nameof(resolvedRemediationPassword));
        }

        if (server.IsPostgres)
        {
            throw new InvalidOperationException(
                $"Server '{server.DisplayName}' is a PostgreSQL target; Query Store plan remediation is a " +
                "SQL Server concept and this call site should have been engine-gated.");
        }

        if (!server.HasRemediationCredential)
        {
            throw new InvalidOperationException(
                $"Server '{server.DisplayName}' has no remediation credential, so no remediation connection " +
                "can be built for it.");
        }

        var builder = new SqlConnectionStringBuilder
        {
            /* tcp: so SqlClient never falls back to a named pipe over SMB with this process's Windows credentials (#6352). */
            DataSource = PerformanceMonitor.Common.ServerHostSetting.TcpDataSource(server.Host),
            InitialCatalog = string.IsNullOrWhiteSpace(server.Database) ? "master" : server.Database,
            ApplicationName = RemediationApplicationName,
            ConnectTimeout = 15,
            CommandTimeout = 30,
            TrustServerCertificate = server.TrustServerCertificate,
            MultipleActiveResultSets = false,
            /* Never ReadOnly, whatever the server's ReadOnlyIntent says. A remediation connection routed to
               a read-only secondary by an intent hint would fail the write with a message about the replica
               rather than about the routing, and the monitoring entry's intent is a COLLECTION preference
               that has no business steering a write. */
            ApplicationIntent = ApplicationIntent.ReadWrite,
            MultiSubnetFailover = server.MultiSubnetFailover,
        };

        builder.Encrypt = server.EncryptMode?.Trim().ToUpperInvariant() switch
        {
            "STRICT" => SqlConnectionEncryptOption.Strict,
            "OPTIONAL" => SqlConnectionEncryptOption.Optional,
            _ => SqlConnectionEncryptOption.Mandatory,
        };

        builder.UserID = server.RemediationUsername;
        builder.Password = resolvedRemediationPassword;

        return builder.ConnectionString;
    }

    /// <summary>
    /// The <c>ApplicationName</c> a remediation connection presents. A constant because a DBA on the far end filters on it and a test asserts
    /// the remediation and collection connections do not share it.
    /// </summary>
    public const string RemediationApplicationName = "PerformanceMonitorDarling-Remediation";

    /// <summary>
    /// The PostgreSQL connection string: TLS required unless relaxed. A read replica is a separate endpoint, so point the entry
    /// at its host, not ApplicationIntent. Integrated auth is rejected: a Windows service account to Aurora is not a configured
    /// path and would fail later, less clearly.
    /// </summary>
    private static string BuildPostgresConnectionString(MonitoredServer server, string? resolvedPassword)
    {
        if (!server.UsesSqlAuth)
        {
            throw new InvalidOperationException(
                $"Server '{server.DisplayName}' is a PostgreSQL target, which requires auth \"sql\" with a username "
                + "and password (integrated/Kerberos auth is not supported for PostgreSQL targets).");
        }

        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = server.Host,
            /* "postgres" is the maintenance database every cluster has. Per-database collectors
               override this; the connect probe and every instance-wide view work from here. */
            Database = string.IsNullOrWhiteSpace(server.Database) ? "postgres" : server.Database,
            Username = server.Username,
            Password = resolvedPassword
                ?? throw new InvalidOperationException($"Server '{server.DisplayName}' uses sql auth but no password was resolved."),
            ApplicationName = "PerformanceMonitorDarling",
            Timeout = 15,
            CommandTimeout = 60,
            /* Same fail-closed intent as the SQL Server path: anything but an explicit opt-out gets
               TLS. TrustServerCertificate maps to VerifyFull-vs-Require rather than to disabling TLS —
               Aurora presents an RDS CA that a stock trust store does not know, which is the case
               TrustServerCertificate exists to cover. */
            SslMode = PostgresSslMode(server.EncryptMode, server.TrustServerCertificate),
        };

        if (server.Port > 0)
        {
            builder.Port = server.Port;
        }

        builder.Options = PinSearchPath(builder.Options);

        /* #6143: Npgsql's own Search Path keyword is sent as a separate startup parameter, which the server applies
           after the -c options and so would replace the pin. Cleared explicitly, whatever the stored string said. */
        builder.SearchPath = null;

        return builder.ConnectionString;
    }

    /// <summary>The TLS rule of a PostgreSQL target, which the PgBouncer console sign-in (#12844) follows too.</summary>
    internal static SslMode PostgresSslMode(string? encryptMode, bool trustServerCertificate) =>
        encryptMode?.Trim().ToUpperInvariant() == "OPTIONAL"
            ? SslMode.Prefer
            : trustServerCertificate ? SslMode.Require : SslMode.VerifyFull;

    /// <summary>The startup option every monitoring connection to a PostgreSQL target carries (#6143).</summary>
    public const string PinnedSearchPathOption = "-c search_path=pg_catalog,pg_temp";

    /// <summary>
    /// Adds <see cref="PinnedSearchPathOption"/> to a connection's startup <c>Options</c>, keeping the others (#6143).
    /// <para>Otherwise a database or role <c>search_path</c> decides how unqualified names in collector SQL resolve. The pin is
    /// always LAST because a later <c>-c search_path=...</c> wins, even over an option that contains the pin's text.</para>
    /// </summary>
    public static string PinSearchPath(string? options)
    {
        if (string.IsNullOrWhiteSpace(options))
        {
            return PinnedSearchPathOption;
        }

        var trimmed = options.TrimEnd();
        return EndsWithPinOption(trimmed) ? trimmed : trimmed + " " + PinnedSearchPathOption;
    }

    /* True when the pin is the whole string or its last two tokens: preceded by whitespace that no backslash escapes
       (the server splits options on unescaped whitespace, so an escaped space would join the pin to the token before). */
    /// <summary>Whether <paramref name="options"/> ends with <see cref="PinnedSearchPathOption"/> as its own option, as
    /// <see cref="PinSearchPath"/> leaves it (#6143).</summary>
    internal static bool CarriesPin(string? options) =>
        !string.IsNullOrWhiteSpace(options) && EndsWithPinOption(options.TrimEnd());

    private static bool EndsWithPinOption(string options)
    {
        if (!options.EndsWith(PinnedSearchPathOption, StringComparison.Ordinal))
        {
            return false;
        }

        var start = options.Length - PinnedSearchPathOption.Length;
        if (start == 0)
        {
            return true;
        }

        if (!DarlingServerConnector.IsPgListSpace(options[start - 1]))
        {
            return false;
        }

        var backslashes = 0;
        for (var i = start - 2; i >= 0 && options[i] == '\\'; i--)
        {
            backslashes++;
        }

        return backslashes % 2 == 0;
    }
}
