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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>Which optional group of grants a <see cref="GrantEntry"/> belongs to.</summary>
public enum GrantSet
{
    /// <summary>What every SQL Server target needs (the first block of docs/permissions.md).</summary>
    Base,

    /// <summary>The per-database grants the FinOps Index Analysis tab needs (sp_IndexCleanup).</summary>
    FinOps,

    /// <summary>The database-level SELECT the opt-in column_stats collector needs (#8798), only in the databases the operator lists.</summary>
    ColumnStats,

    /// <summary>Azure SQL Database: a contained user and database-scoped grants, since there are no server logins.</summary>
    AzureSqlDatabase,
}

/// <summary>Where a grant is made.</summary>
public enum GrantScope
{
    /// <summary>In master, on the server.</summary>
    Server,

    /// <summary>In msdb, for the SQL Agent job tables.</summary>
    Msdb,

    /// <summary>In every user database (the FinOps grants).</summary>
    EachDatabase,

    /// <summary>Only in the databases the operator names (the column_stats grant), never in every database.</summary>
    ListedDatabases,

    /// <summary>In the one database an Azure SQL Database entry connects to.</summary>
    Database,
}

/// <summary>
/// One grant. <see cref="Required"/> is false for grants docs/permissions.md marks "Optional": the script includes them, the connection test does not warn.
/// <see cref="RdsRefused"/> marks a grant Amazon RDS refuses its master user (#6889), left out of the RDS script. <see cref="ObjectCreatedOnFirstUse"/>
/// marks an msdb table SQL Server creates on first use of a feature (dbo.cdc_jobs): a GRANT on it raises error 15151, so <see cref="Statement"/> guards it with OBJECT_ID.
/// </summary>
public sealed record GrantEntry(
    GrantSet Set, GrantScope Scope, string Permission, string? OnObject, bool Required, string Why, bool RdsRefused = false,
    bool ObjectCreatedOnFirstUse = false,
    /* True for a server grant Google Cloud SQL refuses its sqlserver login (error 4613), with or without AS CustomerDbRootRole. */
    bool CloudSqlRefused = false)
{
    /// <summary>
    /// The statement that grants this to <paramref name="principal"/> (a bare name, bracket-quoted here). For an object the server creates
    /// on first use, the GRANT sits inside <c>IF OBJECT_ID(N'...') IS NOT NULL BEGIN ... END;</c>.
    /// </summary>
    public string Statement(string principal, GrantPlatform platform = GrantPlatform.SqlServer)
    {
        /* #13192: on Cloud SQL the sqlserver login can grant server permissions only as this role. */
        var grantor = platform == GrantPlatform.CloudSql && Scope == GrantScope.Server ? " AS CustomerDbRootRole" : "";
        var grant = GrantPrefix + MonitoringGrantScript.QuoteName(principal) + grantor + ";";
        return ObjectCreatedOnFirstUse
            ? "IF OBJECT_ID(N'" + OnObject + "') IS NOT NULL\nBEGIN\n    " + grant + "\nEND;"
            : grant;
    }

    /// <summary>The statement up to the principal: <c>GRANT ... TO </c>, for a script that quotes the principal itself.</summary>
    public string GrantPrefix => OnObject is null ? $"GRANT {Permission} TO " : $"GRANT {Permission} ON {OnObject} TO ";
}

/// <summary>Where the SQL Server runs, when that changes which grants its administrator can give.</summary>
public enum GrantPlatform
{
    /// <summary>A server whose administrator can give every grant.</summary>
    SqlServer,

    /// <summary>Amazon RDS for SQL Server (#6889).</summary>
    AwsRds,

    /// <summary>Google Cloud SQL for SQL Server (#13192).</summary>
    CloudSql,
}

/// <summary>The kind of principal a script creates.</summary>
public enum GrantPrincipalKind
{
    /// <summary>A SQL Server login with a password (SQL authentication).</summary>
    SqlLogin,

    /// <summary>A Windows login: the service account, the machine account or a gMSA.</summary>
    WindowsLogin,

    /// <summary>A Microsoft Entra identity, created FROM EXTERNAL PROVIDER (Azure).</summary>
    ExternalProvider,
}

/// <summary>Who the script grants to, and the comment lines that explain the choice.</summary>
public sealed record GrantPrincipal(GrantPrincipalKind Kind, string Name, IReadOnlyList<string> Notes, bool IsPlaceholder = false);

/// <summary>What the principal choice reads. Pure data, so the choice is testable without a machine.</summary>
public sealed record GrantPrincipalInputs(
    string? Auth,
    string? Username,
    string? Host,
    /* The account the Darling service runs as, when the caller can read it; null when it cannot tell. */
    string? ServiceAccount,
    /* The machine the service runs on, and its domain (NetBIOS), as the caller sees them. */
    string MachineName,
    string? DomainName,
    /* True when the caller looked for the service on its own machine and found none (the Viewer on another machine): the service's account
       is unknown, so a Windows-authentication script names a placeholder rather than the caller's own machine account. */
    bool ServiceNotOnThisMachine = false);

/// <summary>
/// #6472: the monitoring login and grants as one list in code and the script built from it, the Darling reading of docs/permissions.md (the human-readable copy).
/// The CLI (<c>--grant-script</c>), the Viewer's Copy grant script button and the connection test's missing grant warning all read it.
/// </summary>
public static class MonitoringGrantScript
{
    /// <summary>The Windows service's virtual account, the principal for a SQL Server on the same machine.</summary>
    public const string ServiceVirtualAccount = @"NT SERVICE\PerformanceMonitor Darling";

    /// <summary>The Windows service's registered name; the key under <c>HKLM\SYSTEM\CurrentControlSet\Services</c>.</summary>
    public const string ServiceName = "PerformanceMonitor Darling";

    /// <summary>The Windows account the script names when the caller cannot tell what the service runs as.</summary>
    public const string PlaceholderServiceAccount = @"DOMAIN\your-service-account";

    /// <summary>The value the script sets 'blocked process threshold (s)' to. It matches the literal 5 that DarlingXeSessions and Lite's blocked process report setup set: they do not read this constant.</summary>
    public const int BlockedProcessThresholdSeconds = 5;

    /// <summary>The login name the script uses when the server entry names none.</summary>
    public const string PlaceholderLogin = "YourLogin";

    /// <summary>Every grant, in the order the script emits them.</summary>
    public static readonly IReadOnlyList<GrantEntry> All = new GrantEntry[]
    {
        new(GrantSet.Base, GrantScope.Server, "VIEW SERVER STATE", null, true,
            "Server-scoped DMVs, the required core. Also implies VIEW DATABASE STATE in every database."),
        new(GrantSet.Base, GrantScope.Server, "CONNECT ANY DATABASE", null, true,
            "Enter every current and future database, with no per-database users to maintain.", RdsRefused: true, CloudSqlRefused: true),
        new(GrantSet.Base, GrantScope.Server, "VIEW ANY DEFINITION", null, true,
            "Catalog visibility. Catalog views hide rows instead of raising an error, so without this the index, object, identity column capacity and availability group collectors see nothing. The identity check also stops on a database where it is missing, rather than report it clean."),
        new(GrantSet.Base, GrantScope.Server, "ALTER ANY EVENT SESSION", null, true,
            "The deadlock, blocked-process, attention and schema-changes Extended Events sessions."),
        new(GrantSet.Base, GrantScope.Server, "ALTER TRACE", null, false,
            "Optional: the default-trace collector reads sys.traces. ALTER TRACE is not read-only; withhold it and the collector records a permissions skip."),
        new(GrantSet.Base, GrantScope.Server, "ALTER SETTINGS", null, false,
            "Optional: lets the login change any server option. Needed only if you want the service to set 'blocked process threshold (s)' to 5 itself when it is 0, because the script below sets it.", RdsRefused: true, CloudSqlRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysjobs", false, "Optional: SQL Agent job monitoring and failed-job alerts. Direct table grants, not SQLAgentReaderRole."),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysjobsteps", false, "Optional: names the Agent job and step on a Long-Running Query alert.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysjobactivity", false, "Optional: SQL Agent job monitoring."),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysjobhistory", false, "Optional: SQL Agent job monitoring."),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysjobschedules", false, "Optional: SQL Agent job monitoring.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.syscategories", false, "Optional: SQL Agent job monitoring.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysalerts", false, "Optional: SQL Server Agent alert definitions and counters (not read on Azure SQL Managed Instance or Amazon RDS).", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.sysnotifications", false, "Optional: the operators each Agent alert notifies.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.syssessions", false, "Optional: SQL Agent job monitoring.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "EXECUTE", "dbo.agent_datetime", false, "Optional: SQL Agent job monitoring.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.backupset", false, "Optional: the last full and log backup per database. Without it the database_protection collector records a permissions skip.", RdsRefused: true),
        new(GrantSet.Base, GrantScope.Msdb, "SELECT", "dbo.cdc_jobs", false,
            "Optional: leaves CDC capture jobs out of the query snapshots and the Long-Running Query alert. msdb grants public no SELECT on this table, and creates it the first time CDC is configured, so the grant is guarded: run the script again after CDC is first enabled.",
            RdsRefused: true, ObjectCreatedOnFirstUse: true),
        new(GrantSet.FinOps, GrantScope.EachDatabase, "VIEW DATABASE STATE", null, true, "FinOps Index Analysis runs sp_IndexCleanup in each database you inspect."),
        new(GrantSet.FinOps, GrantScope.EachDatabase, "VIEW DEFINITION", null, true, "FinOps Index Analysis."),
        new(GrantSet.FinOps, GrantScope.EachDatabase, "SELECT", "sys.sql_expression_dependencies", true,
            "FinOps Index Analysis. Only db_owner has this by default, and VIEW DEFINITION does not include it."),
        new(GrantSet.ColumnStats, GrantScope.ListedDatabases, "SELECT", null, true,
            "The column_stats collector reads each statistic's density vector with DBCC SHOW_STATISTICS, which needs SELECT on the table's columns. The grant is database-wide, because SQL Server has no narrower one that covers tables created later."),
        new(GrantSet.AzureSqlDatabase, GrantScope.Database, "VIEW DATABASE STATE", null, true, "The database-scoped DMVs."),
        new(GrantSet.AzureSqlDatabase, GrantScope.Database, "VIEW DEFINITION", null, true,
            "The database-scoped form of catalog visibility: without it sys.tables, sys.indexes and sys.identity_columns return no rows."),
        new(GrantSet.AzureSqlDatabase, GrantScope.Database, "ALTER ANY DATABASE EVENT SESSION", null, true,
            "Lets the service create its Extended Events sessions in the database."),
    };

    /// <summary>The server-scoped grants the connection test checks: the required base grants.</summary>
    public static IReadOnlyList<GrantEntry> RequiredServerGrants { get; } =
        All.Where(e => e.Set == GrantSet.Base && e.Scope == GrantScope.Server && e.Required).ToList();

    /// <summary>The server-scoped grants the connection test checks on Amazon RDS: <see cref="RequiredServerGrants"/> without the ones RDS refuses (#6889).</summary>
    public static IReadOnlyList<GrantEntry> RequiredRdsServerGrants { get; } =
        RequiredServerGrants.Where(e => !e.RdsRefused).ToList();

    /// <summary>The server-scoped grants the connection test checks on Google Cloud SQL: <see cref="RequiredServerGrants"/> without the ones it refuses (#13192).</summary>
    public static IReadOnlyList<GrantEntry> RequiredCloudSqlServerGrants { get; } =
        RequiredServerGrants.Where(e => !e.CloudSqlRefused).ToList();

    /// <summary>The database-scoped grants the connection test checks on an Azure SQL Database.</summary>
    public static IReadOnlyList<GrantEntry> RequiredAzureGrants { get; } =
        All.Where(e => e.Set == GrantSet.AzureSqlDatabase && e.Required).ToList();

    /// <summary>Brackets a name for T-SQL: <c>]</c> doubles.</summary>
    public static string QuoteName(string name) => "[" + name.Replace("]", "]]", StringComparison.Ordinal) + "]";

    private static readonly System.Buffers.SearchValues<char> s_hostCut = System.Buffers.SearchValues.Create(",\\");

    private static string Literal(string value) => "N'" + value.Replace("'", "''", StringComparison.Ordinal) + "'";

    /// <summary>
    /// True when <paramref name="host"/> (<c>tcp:</c> prefix, <c>,port</c> and <c>\instance</c> allowed) names the machine <paramref name="machineName"/>:
    /// a dot, (local), localhost, a loopback address, the machine name, or the name with a domain suffix.
    /// </summary>
    public static bool IsSameMachine(string? host, string machineName)
    {
        var text = (host ?? "").Trim();
        if (text.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase))
        {
            text = text[4..];
        }

        var cut = text.AsSpan().IndexOfAny(s_hostCut);
        if (cut >= 0)
        {
            text = text[..cut];
        }

        text = text.Trim();
        if (text.Length == 0)
        {
            return false;
        }

        return text is "." or "(local)" or "localhost" or "127.0.0.1" or "::1" or "[::1]"
            || text.Equals(machineName, StringComparison.OrdinalIgnoreCase)
            || text.StartsWith(machineName + ".", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// True for an Azure SQL Database host (<c>name.database.windows.net</c>). A Managed Instance host also ends that way but carries a DNS zone label
    /// (<c>name.zone.database.windows.net</c>), works like on-premises, and is not matched.
    /// </summary>
    public static bool IsAzureSqlDatabaseHost(string? host)
    {
        var text = BareHost(host);
        const string suffix = ".database.windows.net";
        return text.Length > suffix.Length
            && text.EndsWith(suffix, StringComparison.OrdinalIgnoreCase)
            && text.IndexOf('.', StringComparison.Ordinal) == text.Length - suffix.Length;
    }

    /// <summary>
    /// #6889: true when <paramref name="host"/> is an Amazon RDS endpoint (<c>name.id.region.rds.amazonaws.com</c>, the China suffix too), which takes the RDS script form.
    /// A custom DNS name in front of an RDS instance is not recognized: the CLI's <c>--rds</c> covers it.
    /// </summary>
    public static bool IsAwsRdsHost(string? host)
    {
        var text = BareHost(host);
        return text.EndsWith(".rds.amazonaws.com", StringComparison.OrdinalIgnoreCase)
            || text.EndsWith(".rds.amazonaws.com.cn", StringComparison.OrdinalIgnoreCase)
            || System.Text.RegularExpressions.Regex.IsMatch(text, @"\.rds\.cn-[a-z]+-\d\.amazonaws\.com\.cn$", System.Text.RegularExpressions.RegexOptions.IgnoreCase);
    }

    /// <summary>
    /// #13192: true when <paramref name="host"/> is a Google Cloud SQL DNS name (<c>*.sql.goog</c>). Most Cloud SQL servers are added by
    /// IP address, which says nothing: the CLI's <c>--cloudsql</c> and the Viewer's check box cover those.
    /// </summary>
    public static bool IsCloudSqlHost(string? host) =>
        BareHost(host).TrimEnd('.').EndsWith(".sql.goog", StringComparison.OrdinalIgnoreCase);

    /// <summary>The platform the script is for. A flag or stored fact wins over the host name, and Cloud SQL over RDS.</summary>
    public static GrantPlatform PlatformFor(string? host, bool awsRds = false, bool cloudSql = false) =>
        cloudSql ? GrantPlatform.CloudSql
        : awsRds || IsAwsRdsHost(host) ? GrantPlatform.AwsRds
        : IsCloudSqlHost(host) ? GrantPlatform.CloudSql
        : GrantPlatform.SqlServer;

    /// <summary>The host name alone: no <c>tcp:</c> prefix, no <c>,port</c>, no surrounding space.</summary>
    internal static string BareHost(string? host)
    {
        var text = (host ?? "").Trim();
        if (text.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase))
        {
            text = text[4..];
        }

        var cut = text.IndexOf(',', StringComparison.Ordinal);
        if (cut >= 0)
        {
            text = text[..cut];
        }

        return text.Trim();
    }

    /// <summary>The account the Darling Windows service is configured to run as (<c>sc qc</c>'s SERVICE_START_NAME), read from the service's
    /// registry key, which any user can read. Null when this is not the service's machine, not Windows, or the key cannot be read. A read of
    /// one registry value; it never throws.</summary>
    public static string? ReadServiceAccountName()
    {
        if (!OperatingSystem.IsWindows())
        {
            return null;
        }

        try
        {
            using var key = Microsoft.Win32.Registry.LocalMachine.OpenSubKey(@"SYSTEM\CurrentControlSet\Services\" + ServiceName);
            return key?.GetValue("ObjectName") as string;
        }
        catch (Exception ex) when (ex is System.Security.SecurityException or UnauthorizedAccessException or System.IO.IOException)
        {
            return null;
        }
    }

    /// <summary>
    /// The principal for this install. SQL authentication names the login, Entra an identity placeholder. Windows authentication is the account the service runs as:
    /// the virtual account for a same-machine SQL Server, the machine account (<c>DOMAIN\MACHINE$</c>) for a remote one, or the service's own account when the
    /// caller read it and it is a domain account or gMSA. When the caller cannot tell, the notes list the choices and the likeliest is used.
    /// </summary>
    public static GrantPrincipal ChoosePrincipal(GrantPrincipalInputs input)
    {
        ArgumentNullException.ThrowIfNull(input);
        var auth = (input.Auth ?? "integrated").Trim().ToLowerInvariant();
        var username = string.IsNullOrWhiteSpace(input.Username) ? null : input.Username.Trim();

        if (auth == "sql")
        {
            return new GrantPrincipal(
                GrantPrincipalKind.SqlLogin,
                username ?? PlaceholderLogin,
                username is null
                    ? new[] { "The server entry names no SQL login: replace " + PlaceholderLogin + " with the login the entry uses." }
                    : new[] { "Principal: the SQL login this server entry connects with. Set its password below; the script never holds the real one." });
        }

        if (auth is "serviceprincipal" or "managedidentity")
        {
            var placeholder = auth == "managedidentity" ? "your-managed-identity-name" : "your-app-registration-name";
            return new GrantPrincipal(
                GrantPrincipalKind.ExternalProvider,
                placeholder,
                new[] { "Principal: the Entra identity this server entry connects with. Replace " + placeholder + " with its display name; an Entra admin must already be set on the logical server." });
        }

        var domain = string.IsNullOrWhiteSpace(input.DomainName) || input.DomainName.Equals(input.MachineName, StringComparison.OrdinalIgnoreCase)
            ? "DOMAIN"
            : input.DomainName.Trim();
        var machineAccount = $@"{domain}\{input.MachineName.ToUpperInvariant()}$";
        var local = IsSameMachine(input.Host, input.MachineName);
        var service = string.IsNullOrWhiteSpace(input.ServiceAccount) ? null : input.ServiceAccount.Trim();

        /* A domain account or a gMSA the service really runs as: that is the principal, whatever machine the server is on. */
        if (service is not null
            && !service.StartsWith(@"NT SERVICE\", StringComparison.OrdinalIgnoreCase)
            && !service.StartsWith(@"NT AUTHORITY\", StringComparison.OrdinalIgnoreCase)
            && !service.Equals("LocalSystem", StringComparison.OrdinalIgnoreCase))
        {
            var kind = service.EndsWith('$') ? "gMSA" : "account";
            return new GrantPrincipal(
                GrantPrincipalKind.WindowsLogin,
                service,
                new[] { $"Principal: the {kind} the Darling service runs as ({service})." });
        }

        /* The caller is not on the service's machine, so neither the virtual account nor this machine's account is known to be right. */
        if (service is null && input.ServiceNotOnThisMachine)
        {
            return new GrantPrincipal(
                GrantPrincipalKind.WindowsLogin,
                PlaceholderServiceAccount,
                new[]
                {
                    "Principal: a PLACEHOLDER. The account the Darling service runs as could not be read from this machine, so replace " + PlaceholderServiceAccount + " before you run this.",
                    @"On the service's machine, run PerformanceMonitor.Darling.Service.exe --grant-script --host <host> to print this script with the real account.",
                    @"  NT SERVICE\PerformanceMonitor Darling   the default; a SQL Server on the same machine as the service",
                    @"  DOMAIN\MACHINE$   the machine account of the service's machine; a SQL Server on another machine",
                    $@"  DOMAIN\account or DOMAIN\gmsa$   when the service's Log On account was changed (see {DocsSite.DarlingInstall})",
                },
                IsPlaceholder: true);
        }

        var choices = new[]
        {
            @"Other accounts, if the service is configured differently:",
            $@"  NT SERVICE\PerformanceMonitor Darling   the default; a SQL Server on the same machine as the service",
            $@"  {machineAccount}   the machine account; a SQL Server on another machine (check the domain name)",
            $@"  DOMAIN\account or DOMAIN\gmsa$   when the service's Log On account was changed (see {DocsSite.DarlingInstall})",
        };

        return local
            ? new GrantPrincipal(
                GrantPrincipalKind.WindowsLogin,
                ServiceVirtualAccount,
                new[] { "Principal: the service's virtual account. This SQL Server is on the same machine as the service." }.Concat(choices).ToList())
            : new GrantPrincipal(
                GrantPrincipalKind.WindowsLogin,
                machineAccount,
                new[] { "Principal: the machine account of the Darling service's machine. This SQL Server is on another machine, where the virtual account authenticates as the machine account." }.Concat(choices).ToList());
    }

    /// <summary>
    /// The script. An Azure SQL Database (<paramref name="azureSqlDatabase"/>) gets the contained user and database
    /// grants. Other servers get the login, base and msdb grants, plus FinOps per-database grants when
    /// <paramref name="finOps"/>. Running it twice is clean.
    /// <paramref name="platform"/>: Amazon RDS (#6889) and Google Cloud SQL (#13192) have no sysadmin and refuse some grants, so
    /// those are left out and the login gets a user in each current user database. No effect on an Azure SQL Database script.
    /// <paramref name="columnStatsDatabases"/> (#8798) adds the database-level SELECT that column_stats needs, in
    /// exactly those databases (none when null or empty). An Azure script adds it for the database it runs in and
    /// names the listed databases to run it in.
    /// </summary>
    public static string Build(
        GrantPrincipal principal, bool finOps, bool azureSqlDatabase, string? serverLabel = null, GrantPlatform platform = GrantPlatform.SqlServer,
        IReadOnlyList<string>? columnStatsDatabases = null)
    {
        ArgumentNullException.ThrowIfNull(principal);
        var awsRds = platform == GrantPlatform.AwsRds;
        var cloudSql = platform == GrantPlatform.CloudSql;
        var name = principal.Name;
        var q = QuoteName(name);
        var sb = new StringBuilder();
        void Line(string text = "") => sb.Append(text).Append('\n');

        /* Everything variable that sits inside the header comment is made inert: a comment closer in a server name or an account
           name must not end the comment and leave the rest as live T-SQL in a script the operator runs as a sysadmin. */
        static string InComment(string t) => t.Replace("*/", "* /", StringComparison.Ordinal).Replace("/*", "/ *", StringComparison.Ordinal).Replace('\r', ' ').Replace('\n', ' ');
        Line("/* Performance Monitor Darling: the login and grants for " + (serverLabel is { Length: > 0 } label ? InComment(label) : "a monitored server") + ".");
        foreach (var note in principal.Notes)
        {
            Line("   " + InComment(note));
        }

        var runAs = awsRds && !azureSqlDatabase
            ? "as the RDS master user (RDS has no sysadmin)"
            : cloudSql && !azureSqlDatabase
            ? "as the sqlserver login of the Cloud SQL instance"
            : "as a sysadmin" + (azureSqlDatabase ? " connected to the database you monitor, not master" : "");
        Line("   Review it, then run it " + runAs + ". It is safe to run twice. */");
        Line();

        if (azureSqlDatabase)
        {
            AppendAzure(sb, principal, q, finOps);
            var azureListed = (columnStatsDatabases ?? []).Where(d => !string.IsNullOrWhiteSpace(d)).Select(d => InComment(d.Trim())).ToList();
            if (azureListed.Count > 0)
            {
                /* An Azure SQL Database script runs in one database, so the column_stats grant is the database-level SELECT there. */
                sb.Append('\n').Append("/* ").Append(ColumnStatsGrantNote).Append(" */\n");
                sb.Append("/* Azure SQL Database: this SELECT is granted in the database the script runs in. Run the script in each database listed: ")
                    .Append(string.Join(", ", azureListed)).Append(". */\n");
                sb.Append("GRANT SELECT TO ").Append(q).Append(";\n");
            }

            return sb.ToString();
        }

        Line("USE [master];");
        Line();
        if (principal.Kind == GrantPrincipalKind.SqlLogin)
        {
            Line("/* Replace the password placeholder before running. */");
            Line("IF NOT EXISTS");
            Line("(");
            Line("    SELECT");
            Line("        1/0");
            Line("    FROM sys.server_principals AS sp");
            Line("    WHERE sp.name = " + Literal(name));
            Line(")");
            Line("BEGIN");
            Line("    CREATE LOGIN " + q + " WITH PASSWORD = N'<strong password>', CHECK_POLICY = ON;");
            Line("END;");
        }
        else
        {
            /* An Entra identity on a Managed Instance is a server login FROM EXTERNAL PROVIDER; a Windows account is FROM WINDOWS. */
            var source = principal.Kind == GrantPrincipalKind.ExternalProvider ? "EXTERNAL PROVIDER" : "WINDOWS";
            Line("IF NOT EXISTS");
            Line("(");
            Line("    SELECT");
            Line("        1/0");
            Line("    FROM sys.server_principals AS sp");
            Line("    WHERE sp.name = " + Literal(name));
            Line(")");
            Line("BEGIN");
            Line("    CREATE LOGIN " + q + " FROM " + source + ";");
            Line("END;");
        }

        Line();
        foreach (var entry in All.Where(e => e.Set == GrantSet.Base && e.Scope == GrantScope.Server))
        {
            if (awsRds && entry.RdsRefused)
            {
                Line("/* Left out: RDS refuses the " + entry.Permission + " grant to its master user (Grantor does not have GRANT permission). "
                    + (entry.Permission == "ALTER SETTINGS"
                        ? "Without it the service does not set 'blocked process threshold (s)' on this server."
                        : "Without it the login enters no database until it has a user there, which the per-database block below adds.")
                    + " */");
                Line();
                continue;
            }

            if (cloudSql && entry.CloudSqlRefused)
            {
                Line("/* Left out: Cloud SQL refuses the " + entry.Permission + " grant. "
                    + (entry.Permission == "ALTER SETTINGS"
                        ? "It has no way to set 'blocked process threshold (s)' either, so there are no blocked process reports."
                        : "The per-database block below adds a user in each database instead.")
                    + " */");
                Line();
                continue;
            }

            Line("/* " + entry.Why + " */");

            /* #11730: ALTER SETTINGS lets the login change any server option, and the service uses it only to set the blocked process
               threshold, which the block below sets as the administrator. The grant stays in the script as a comment. */
            Line(entry.Permission == "ALTER SETTINGS" ? "-- " + entry.Statement(name, platform) : entry.Statement(name, platform));
            Line();
        }

        if (platform == GrantPlatform.SqlServer)
        {
            AppendBlockedProcessThreshold(sb);
        }

        if (cloudSql)
        {
            Line("/* No msdb grants: Cloud SQL does not let you add a user in msdb. SQL Agent job, status and alert data is not collected. */");
        }
        else if (awsRds)
        {
            Line("/* Optional: SQL Agent job history. RDS refuses the grants on sysjobsteps, sysjobschedules, syscategories, sysalerts, sysnotifications, syssessions, agent_datetime and backupset, so they are left out: a Long-Running Query alert cannot name the Agent job and step, Running Jobs and Agent Status do not collect on RDS, and Agent alerts and their operators are not collected on RDS. Job History is complete without them apart from the job category, which shows as empty (the collector reads it as NULL when the login cannot read syscategories). The backup history grant is refused too, but a login with a user in msdb can read msdb.dbo.backupset without it, so the backups and CHECKDB view still fills. The cdc_jobs grant is left out as well, since RDS lets its master user grant only those three job tables: on an RDS instance with CDC configured, the query snapshots collector matches CDC capture jobs by name instead. */");
        }
        else
        {
            Line("/* Optional: SQL Agent job monitoring and failed-job alerts. Skip this block if the server has no msdb Agent surface. */");
        }

        if (!cloudSql)
        {
            Line("USE [msdb];");
            Line();
            AppendCreateUser(sb, name, q, "    CREATE USER " + q + " FOR LOGIN " + q + ";");
            foreach (var entry in All.Where(e => e.Set == GrantSet.Base && e.Scope == GrantScope.Msdb && !(awsRds && e.RdsRefused)))
            {
                Line(entry.Statement(name));
            }

            Line();
            Line("USE [master];");
        }

        if (finOps || platform != GrantPlatform.SqlServer)
        {
            Line();
            AppendEachDatabase(sb, name, finOps, platform);
        }

        if (columnStatsDatabases is not null)
        {
            AppendListedDatabases(sb, name, columnStatsDatabases);
        }

        return sb.ToString();
    }

    private static void AppendCreateUser(StringBuilder sb, string name, string q, string createStatement)
    {
        sb.Append("IF NOT EXISTS\n(\n    SELECT\n        1/0\n    FROM sys.database_principals AS dp\n    WHERE dp.name = ")
            .Append(Literal(name)).Append("\n)\nBEGIN\n").Append(createStatement).Append("\nEND;\n\n");
    }

    /// <summary>Text that sits inside a string literal of the script: each quote doubles once.</summary>
    private static string InString(string t) => t.Replace("'", "''", StringComparison.Ordinal);

    /// <summary>
    /// #11730: sets the blocked process threshold as the administrator running the script, so the monitoring login needs no ALTER SETTINGS.
    /// Like the service's statement (DarlingXeSessions): only when the threshold is 0, with 'show advanced options' on first.
    /// This block restores 'show advanced options' afterwards, the service leaves it on.
    /// </summary>
    private static void AppendBlockedProcessThreshold(StringBuilder sb)
    {
        sb.Append("/* Sets 'blocked process threshold (s)' to " + BlockedProcessThresholdSeconds + " when it is 0, so the blocked-process Extended Events session raises reports. A threshold you have already set is left alone.\n");
        sb.Append("   sp_configure is per instance, so run this block on every availability group replica and failover partner.\n");
        sb.Append("   RECONFIGURE also applies any other pending sp_configure change. */\n");
        sb.Append("DECLARE\n");
        sb.Append("    @threshold integer,\n");
        sb.Append("    @show_advanced integer;\n\n");
        sb.Append("SELECT\n");
        sb.Append("    @threshold = CONVERT(integer, c.value_in_use)\n");
        sb.Append("FROM sys.configurations AS c\n");
        sb.Append("WHERE c.name = N'blocked process threshold (s)';\n\n");
        sb.Append("SELECT\n");
        sb.Append("    @show_advanced = CONVERT(integer, c.value_in_use)\n");
        sb.Append("FROM sys.configurations AS c\n");
        sb.Append("WHERE c.name = N'show advanced options';\n\n");
        sb.Append("IF @threshold = 0\n");
        sb.Append("BEGIN\n");
        sb.Append("    IF @show_advanced = 0\n");
        sb.Append("    BEGIN\n");
        sb.Append("        EXECUTE sys.sp_configure\n");
        sb.Append("            N'show advanced options',\n");
        sb.Append("            1;\n\n");
        sb.Append("        RECONFIGURE;\n");
        sb.Append("    END;\n\n");
        sb.Append("    EXECUTE sys.sp_configure\n");
        sb.Append("        N'blocked process threshold (s)',\n");
        sb.Append("        " + BlockedProcessThresholdSeconds + ";\n\n");
        sb.Append("    RECONFIGURE;\n\n");
        sb.Append("    IF @show_advanced = 0\n");
        sb.Append("    BEGIN\n");
        sb.Append("        EXECUTE sys.sp_configure\n");
        sb.Append("            N'show advanced options',\n");
        sb.Append("            0;\n\n");
        sb.Append("        RECONFIGURE;\n");
        sb.Append("    END;\n");
        sb.Append("END;\n\n");
    }

    /// <summary>
    /// The text that runs inside one database: create the login's user when it is missing, then one statement per entry. The login arrives as the
    /// <c>@login</c> parameter of the database's sp_executesql and is quoted there with QUOTENAME.
    /// </summary>
    private static string BuildPerDatabaseInner(IEnumerable<GrantEntry> entries)
    {
        var inner = new StringBuilder();
        inner.Append("DECLARE\n");
        inner.Append("    @statement nvarchar(max) = N'';\n\n");
        inner.Append("IF NOT EXISTS\n(\n    SELECT\n        1/0\n    FROM sys.database_principals AS dp\n    WHERE dp.name = @login\n)\n");
        inner.Append("BEGIN\n");
        inner.Append("    SET @statement += N'CREATE USER ' + QUOTENAME(@login) + N' FOR LOGIN ' + QUOTENAME(@login) + N';';\n");
        inner.Append("END;\n\n");
        foreach (var entry in entries)
        {
            inner.Append("SET @statement += N'").Append(entry.GrantPrefix).Append("' + QUOTENAME(@login) + N';';\n");
        }

        inner.Append("\nEXECUTE sys.sp_executesql\n    @statement;");
        return inner.ToString();
    }

    /// <summary>
    /// The plain-language text of the optional column_stats grant (#8798), the same words in the script's block comment, in docs/permissions.md
    /// and in the collector's schedule comment. Keep the three the same when one changes.
    /// </summary>
    public const string ColumnStatsGrantNote =
        "Optional, for the column_stats collector (column selectivity). This grant lets the monitoring login read every row of the databases listed here. "
        + "Darling copies into its store only statistic and column names, densities, row and sample counts and update times; it never copies column values, and it never reads histograms or filter expressions.";

    /// <summary>
    /// The column_stats block: one guarded block per listed database, creating the login's user there if missing and granting database-level SELECT.
    /// No list (or only blank names) writes nothing. A missing database is skipped with a message and never reached through USE,
    /// which would leave the batch in the previous database.
    /// </summary>
    private static void AppendListedDatabases(StringBuilder sb, string name, IReadOnlyList<string> databases)
    {
        var listed = databases.Where(d => !string.IsNullOrWhiteSpace(d)).Select(d => d.Trim()).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        if (listed.Count == 0)
        {
            return;
        }

        var inner = BuildPerDatabaseInner(All.Where(e => e.Set == GrantSet.ColumnStats));
        sb.Append('\n').Append("/* ").Append(ColumnStatsGrantNote).Append(" */\n");
        sb.Append("DECLARE\n");
        sb.Append("    @column_stats_login sysname = ").Append(Literal(name)).Append(",\n");
        sb.Append("    @column_stats_sql nvarchar(max) = N'\n").Append(InString(inner)).Append("\n';\n\n");
        foreach (var database in listed)
        {
            sb.Append("IF DB_ID(").Append(Literal(database)).Append(") IS NULL\n");
            sb.Append("BEGIN\n    PRINT ").Append(Literal("Skipped " + QuoteName(database) + ": no such database.")).Append(";\nEND\n");
            sb.Append("ELSE\nBEGIN\n");
            sb.Append("    BEGIN TRY\n");
            sb.Append("        EXECUTE ").Append(QuoteName(database)).Append(".sys.sp_executesql\n");
            sb.Append("            @column_stats_sql,\n");
            sb.Append("            N'@login sysname',\n");
            sb.Append("            @login = @column_stats_login;\n");
            sb.Append("        PRINT ").Append(Literal("Granted SELECT in " + QuoteName(database))).Append(";\n");
            sb.Append("    END TRY\n");
            sb.Append("    BEGIN CATCH\n");
            sb.Append("        PRINT ").Append(Literal("Skipped " + QuoteName(database) + ": ")).Append(" + ERROR_MESSAGE();\n");
            sb.Append("    END CATCH;\nEND;\n\n");
        }
    }

    /// <summary>
    /// The warning the connection test adds when the login lacks SELECT in a database listed for column_stats (#8798), or null when
    /// none is missing. It names the database, the user step and the grant. The user step is prose because the statement filter names user DDL (#13371). The script's <c>--column-stats-databases</c> option prints the whole block.
    /// </summary>
    public static string? DescribeMissingColumnStatsSelect(IReadOnlyList<string> missingDatabases, string principal)
    {
        if (missingDatabases.Count == 0)
        {
            return null;
        }

        var lines = missingDatabases.Select(d =>
            $"SELECT is missing in {Quote(d)} (add a database user for the login {Quote(principal)} there if it has none, then run GRANT SELECT TO {Quote(principal)}; in that database)");
        return "The column_stats collector is on for databases this login cannot read: " + string.Join("; ", lines)
            + ". Those databases return no column selectivity until it is granted. The --grant-script command with --column-stats-databases prints the full block.";
    }

    /// <summary>
    /// The per-database block. <paramref name="grants"/> adds the FinOps grants. The RDS (#6889) and Cloud SQL (#13192) forms
    /// are there for the CREATE USER alone (neither gives CONNECT ANY DATABASE, so no user means no database) and skip the vendor's own database.
    /// </summary>
    private static void AppendEachDatabase(StringBuilder sb, string name, bool grants, GrantPlatform platform)
    {
        /* The block docs/permissions.md gives for "all databases", built from the list: a cursor over the online read-write user
           databases that are not single-user and that the caller can open, each one in a TRY/CATCH that prints the error and goes on (not
           sp_MSforeachdb, which can skip databases and replaces every question mark in the batch, one inside the login's name too). The login goes in as a parameter of each database's sp_executesql and is quoted there with QUOTENAME,
           so its name is never spliced into the per-database text. The per-database text sits inside a string, so each quote in it
           doubles once. */
        var inner = BuildPerDatabaseInner(All.Where(e => grants && e.Set == GrantSet.FinOps));

        if (platform != GrantPlatform.SqlServer)
        {
            var (product, vendorDatabase) = platform == GrantPlatform.CloudSql
                ? ("Cloud SQL", VendorControlledDatabase.CloudSqlAdmin)
                : ("RDS", "rdsadmin");
            sb.Append("/* " + product + " has no CONNECT ANY DATABASE, so the login needs its own user in each user database before it can read there. This adds it in every current online read-write user database (system databases and " + vendorDatabase + " are skipped)"
                + (grants ? ", with the FinOps Index Analysis grants" : "")
                + ". A database created later needs the same CREATE USER ... FOR LOGIN ...: run this script again after you create one. */\n");
        }
        else
        {
            sb.Append("/* FinOps Index Analysis: the per-database grants, in every online read-write user database. */\n");
        }

        sb.Append("DECLARE\n");
        sb.Append("    @login sysname = ").Append(Literal(name)).Append(",\n");
        sb.Append("    @database_name sysname,\n");
        sb.Append("    @procedure nvarchar(600),\n");
        sb.Append("    @sql nvarchar(max) = N'\n").Append(InString(inner)).Append("\n';\n\n");
        sb.Append("DECLARE\n    database_cursor CURSOR LOCAL FAST_FORWARD FOR\n");
        sb.Append("    SELECT\n        d.name\n    FROM sys.databases AS d\n");
        sb.Append("    WHERE d.database_id > 4\n");
        if (platform != GrantPlatform.SqlServer)
        {
            sb.Append("    AND   d.name <> N'" + (platform == GrantPlatform.CloudSql ? VendorControlledDatabase.CloudSqlAdmin : "rdsadmin") + "'\n");
        }

        sb.Append("    AND   d.state = 0\n");
        sb.Append("    AND   DATABASEPROPERTYEX(d.name, N'Updateability') = N'READ_WRITE'\n");
        sb.Append("    AND   d.user_access <> 1\n");
        sb.Append("    AND   HAS_DBACCESS(d.name) = 1\n");
        sb.Append("    ORDER BY\n        d.database_id;\n\n");
        sb.Append("OPEN database_cursor;\n\n");
        sb.Append("FETCH NEXT\nFROM database_cursor\nINTO @database_name;\n\n");
        sb.Append("WHILE @@FETCH_STATUS = 0\n");
        sb.Append("BEGIN\n");
        sb.Append("    PRINT N'Granting in ' + QUOTENAME(@database_name);\n");
        sb.Append("    SET @procedure = QUOTENAME(@database_name) + N'.sys.sp_executesql';\n");
        sb.Append("    BEGIN TRY\n");
        sb.Append("        EXECUTE @procedure\n");
        sb.Append("            @sql,\n");
        sb.Append("            N'@login sysname',\n");
        sb.Append("            @login = @login;\n");
        sb.Append("    END TRY\n");
        sb.Append("    BEGIN CATCH\n");
        sb.Append("        PRINT N'Skipped ' + QUOTENAME(@database_name) + N': ' + ERROR_MESSAGE();\n");
        sb.Append("    END CATCH;\n\n");
        sb.Append("    FETCH NEXT\n    FROM database_cursor\n    INTO @database_name;\n");
        sb.Append("END;\n\n");
        sb.Append("CLOSE database_cursor;\n");
        sb.Append("DEALLOCATE database_cursor;\n");
    }

    private static void AppendAzure(StringBuilder sb, GrantPrincipal principal, string q, bool finOps)
    {
        var name = principal.Name;
        var create = principal.Kind switch
        {
            GrantPrincipalKind.ExternalProvider => "    CREATE USER " + q + " FROM EXTERNAL PROVIDER;",
            GrantPrincipalKind.SqlLogin => "    CREATE USER " + q + " WITH PASSWORD = N'<strong password>';",
            _ => "    CREATE USER " + q + " FROM EXTERNAL PROVIDER;",
        };

        if (principal.Kind == GrantPrincipalKind.SqlLogin)
        {
            sb.Append("/* Replace the password placeholder before running. Azure SQL Database has no server logins: this is a contained database user. */\n");
        }
        else if (principal.Kind == GrantPrincipalKind.WindowsLogin)
        {
            sb.Append("/* Azure SQL Database does not take a Windows account. Use an Entra identity, and replace the name below. */\n");
        }

        AppendCreateUser(sb, name, q, create);
        foreach (var entry in All.Where(e => e.Set == GrantSet.AzureSqlDatabase))
        {
            sb.Append(entry.Statement(name)).Append('\n');
        }

        if (finOps)
        {
            sb.Append('\n').Append("/* FinOps Index Analysis: the one grant the base set does not give. */\n");
            foreach (var entry in All.Where(e => e.Set == GrantSet.FinOps && e.OnObject is not null))
            {
                sb.Append(entry.Statement(name)).Append('\n');
            }
        }
    }

    /// <summary>
    /// The connection test's query: one row, one column per entry of <paramref name="entries"/> in order, then the name of who connected,
    /// then the count of databases the login cannot enter (server entries) or the name of the database checked (database entries only).
    /// Each column is 1 (held), 0 (missing) or NULL (the name is not valid on this version, so no claim).
    /// Server entries use the server securable, database entries the current database.
    /// </summary>
    public static string BuildPermissionCheckSql(IReadOnlyList<GrantEntry> entries)
    {
        var columns = entries.Select((e, i) => e.Scope == GrantScope.Server
            ? $"HAS_PERMS_BY_NAME(NULL, NULL, N'{e.Permission}') AS g{i}"
            : $"HAS_PERMS_BY_NAME(DB_NAME(), N'DATABASE', N'{e.Permission}') AS g{i}")
            .ToList();

        /* The last column names who connected, so a missing grant's statement is for the login that lacks it. */
        var serverScope = entries.Any(e => e.Scope == GrantScope.Server);
        columns.Add(serverScope ? "SUSER_SNAME() AS who" : "USER_NAME() AS who");
        if (serverScope)
        {
            /* #6889: online user databases the login cannot enter. The grants above can all be held and these still be empty to it,
               because a database needs a user (or CONNECT ANY DATABASE); the per-database collectors drop such a database silently. */
            columns.Add("(SELECT COUNT_BIG(*) FROM sys.databases AS d WHERE d.database_id " + NoDatabaseAccessNote.UserDatabaseIds
                + " AND d.state = 0 AND d.name " + NoDatabaseAccessNote.NotVendorControlled + " AND HAS_DBACCESS(d.name) = 0) AS no_user_dbs");
        }
        else
        {
            /* #13060: database grants are per database, and a connection that names none lands in the login's default one. */
            columns.Add("DB_NAME() AS checked_db");
        }

        return "SELECT " + string.Join(", ", columns) + ";";
    }

    /// <summary>
    /// The grants a permission check found missing, each with the statement that adds it. The caller passes the principal the service uses,
    /// which is not necessarily the connecting login. <paramref name="held"/> aligns with <paramref name="entries"/>. Only exactly 0 counts as missing.
    /// </summary>
    public static IReadOnlyList<(GrantEntry Entry, string Statement)> MissingGrants(
        IReadOnlyList<GrantEntry> entries, IReadOnlyList<int?> held, string principal, GrantPlatform platform = GrantPlatform.SqlServer)
    {
        var missing = new List<(GrantEntry, string)>();
        for (var i = 0; i < entries.Count && i < held.Count; i++)
        {
            if (held[i] == 0)
            {
                missing.Add((entries[i], entries[i].Statement(principal, platform)));
            }
        }

        return missing;
    }

    /// <summary>
    /// The warning the connection test adds when online user databases cannot be entered by the login (#6889), or null for none.
    /// </summary>
    public static string? DescribeNoUserDatabases(long count, string principal, GrantPlatform platform)
    {
        if (count <= 0)
        {
            return null;
        }

        var text = $"{CountText.Plural(count, "online user database")} cannot be entered by this login, so the per-database collectors skip {(count == 1 ? "it" : "them")}";
        return platform != GrantPlatform.SqlServer
            ? text + $": {(platform == GrantPlatform.CloudSql ? "Cloud SQL" : "Amazon RDS")} has no CONNECT ANY DATABASE, so give {Quote(principal)} a user in {(count == 1 ? "it" : "each of them")}. The --grant-script {(platform == GrantPlatform.CloudSql ? "--cloudsql" : "--rds")} command prints the statement for every current database."
            : text + $": give {Quote(principal)} a user in {(count == 1 ? "it" : "each of them")}, or grant CONNECT ANY DATABASE.";
    }

    private static string Quote(string name) => "[" + name.Replace("]", "]]", StringComparison.Ordinal) + "]";

    /// <summary>
    /// The warning the connection test adds for missing grants, or null when none is missing. One sentence per grant, each with the
    /// statement that adds it, so the operator can paste it. <paramref name="checkedDatabase"/> is the database a database-level check ran in (#13060).
    /// </summary>
    public static string? DescribeMissingGrants(IReadOnlyList<(GrantEntry Entry, string Statement)> missing, string? checkedDatabase = null)
    {
        if (missing.Count == 0)
        {
            return null;
        }

        var lines = missing.Select(m => $"{m.Entry.Permission} is missing ({m.Statement})");
        var where = checkedDatabase is null ? "" : $" in database {Quote(checkedDatabase)}, the only one checked";
        return $"Grants missing for the connecting login{where}: " + string.Join("; ", lines)
            + ". Collection that needs them returns empty or skipped results until they are granted. The --grant-script command prints the full script.";
    }
}
