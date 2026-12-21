/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Microsoft.Data.SqlClient;
using Npgsql;

namespace PerformanceMonitor.Darling.Remediation;

/// <summary>
/// The parts of a monitored SQL Server's entry that decide how a connection is made (#5632), copied as values from the service's
/// <c>MonitoredServerConnection</c> because this assembly does not reference the service.
/// </summary>
public sealed record RemediationServer(
    string Host,
    string? Database = null,
    string? EncryptMode = null,
    bool TrustServerCertificate = false,
    bool MultiSubnetFailover = false,
    int Port = 0);

/// <summary>
/// Builds the remediation connection (#5632): the posture of the service's <c>BuildRemediationConnectionString</c> (same host, TLS
/// and certificate settings, SQL authentication, 15-second connect and 30-second command budgets, no MARS, never read-only intent)
/// with the remediation login and an application name that says so.
/// </summary>
public static class RemediationConnection
{
    /// <summary>What a DBA sees in <c>sys.dm_exec_sessions.program_name</c>. Pinned equal to the service's constant.</summary>
    public const string ApplicationName = "PerformanceMonitorDarling-Remediation";

    internal static string BuildConnectionString(RemediationServer server, RemediationLogin login, string? databaseOverride = null)
    {
        var builder = new SqlConnectionStringBuilder
        {
            /* tcp: so SqlClient never falls back to a named pipe over SMB with this process's Windows credentials (#6352). */
            DataSource = PerformanceMonitor.Common.ServerHostSetting.TcpDataSource(server.Host),
            InitialCatalog = !string.IsNullOrWhiteSpace(databaseOverride) ? databaseOverride
                : string.IsNullOrWhiteSpace(server.Database) ? "master" : server.Database,
            ApplicationName = ApplicationName,
            ConnectTimeout = 15,
            CommandTimeout = 30,
            TrustServerCertificate = server.TrustServerCertificate,
            MultipleActiveResultSets = false,
            /* A remediation is rare and its login is not for sharing: no pooled connection outlives the action. */
            Pooling = false,
            ApplicationIntent = ApplicationIntent.ReadWrite,
            MultiSubnetFailover = server.MultiSubnetFailover,
            UserID = login.UserName,
            Password = login.Secret,
        };

        builder.Encrypt = server.EncryptMode?.Trim().ToUpperInvariant() switch
        {
            "STRICT" => SqlConnectionEncryptOption.Strict,
            "OPTIONAL" => SqlConnectionEncryptOption.Optional,
            _ => SqlConnectionEncryptOption.Mandatory,
        };
        return builder.ConnectionString;
    }

    /// <summary>The database the PostgreSQL remediation connection always opens (#5632). The server entry's own database is not used.</summary>
    public const string PostgresDatabase = "postgres";

    /// <summary>
    /// The search_path the PostgreSQL remediation connection signs in with (#5632). A setting sent at sign-in outranks ALTER DATABASE
    /// or ALTER ROLE, so no such setting can put another schema's functions or operators ahead of built-ins, for the remediation
    /// statements or Npgsql's start-up queries.
    /// </summary>
    public const string PostgresSearchPathOption = "-c search_path=pg_catalog,pg_temp";

    /// <summary>
    /// The remediation connection to a monitored PostgreSQL server (#5632): the monitoring connection's host and port, the TLS rule
    /// of <see cref="PostgresSslMode"/>, the remediation login, 15-second connect and 30-second command budgets, no pooling, and an
    /// application name that says so in <c>pg_stat_activity.application_name</c>. Because its login can end sessions it differs
    /// from the monitoring connection:
    /// <list type="bullet">
    /// <item>It always opens <c>postgres</c>: pg_stat_activity and pg_terminate_backend are cluster-wide, and a database somebody
    /// else owns never applies its settings here.</item>
    /// <item>It sets <c>search_path</c> to <c>pg_catalog, pg_temp</c> at sign-in (<see cref="PostgresSearchPathOption"/>).</item>
    /// <item>Npgsql type loading is off (<c>Server Compatibility Mode=NoTypeLoading</c>), so the first statement is the caller's own,
    /// which reads the search_path (<see cref="PerformanceMonitor.Common.PostgresSearchPathPin.ReadSql"/>) and refuses to go on unless
    /// it is pinned (<see cref="PerformanceMonitor.Common.PostgresSearchPathPin"/>). Statements then use built-in types only (or cast
    /// to text).</item>
    /// <item>SCRAM-SHA-256 only: a server that asks for a clear text or MD5 password, or none, is refused before the password is
    /// sent.</item>
    /// <item>Unless the certificate is verified in full, SCRAM channel binding is required, which ties the sign-in to the TLS session.
    /// It needs TLS, so a server without TLS is refused and the connection never retries without it (see
    /// <see cref="PostgresSslMode"/>).</item>
    /// </list>
    /// </summary>
    internal static string BuildPostgresConnectionString(RemediationServer server, RemediationLogin login)
    {
        var sslMode = PostgresSslMode(server);
        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = server.Host,
            Database = PostgresDatabase,
            Username = login.UserName,
            Password = login.Secret,
            ApplicationName = ApplicationName,
            Timeout = 15,
            CommandTimeout = 30,
            Pooling = false,
            Options = PostgresSearchPathOption,
            SslMode = sslMode,
            RequireAuth = "ScramSHA256",
            ChannelBinding = sslMode == SslMode.VerifyFull ? ChannelBinding.Prefer : ChannelBinding.Require,
        };
        if (server.Port > 0)
            builder.Port = server.Port;
        /* The keyword, not the ServerCompatibilityMode property: that property is obsolete (CS0618), and a connection built from a string has
           no data source to configure. Npgsql reads it as the same switch as EnableTypeLoading(false). */
        builder["Server Compatibility Mode"] = "NoTypeLoading";
        return builder.ConnectionString;
    }

    /// <summary>
    /// The TLS mode of the PostgreSQL remediation connection. The certificate is verified in full only when the entry asks for
    /// encryption beyond Optional and does not trust the server certificate. Every other entry requires TLS because SCRAM channel
    /// binding exists only on TLS. <see cref="SslMode.Prefer"/> is never used (#10242): after any TLS-attempt failure before the
    /// server's last sign-in message, Npgsql reopens without TLS, that attempt can only end in the channel binding refusal, and the
    /// refusal replaces the real reason. A wrong password is such a failure. A refused CONNECT (42501 or 3D000) comes after that
    /// message and is replaced only when a TLS attempt loses the server's answer to a reset.
    /// </summary>
    internal static SslMode PostgresSslMode(RemediationServer server) =>
        server.EncryptMode?.Trim().ToUpperInvariant() == "OPTIONAL" || server.TrustServerCertificate ? SslMode.Require : SslMode.VerifyFull;
}
