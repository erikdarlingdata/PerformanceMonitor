/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /// <summary>The verb <see cref="GrantScriptAsync"/> handles (#6472): print the login and grant script for a server.</summary>
    public static bool IsGrantScriptVerb(string arg) =>
        string.Equals(arg, "--grant-script", StringComparison.OrdinalIgnoreCase);

    /// <summary>What <c>--grant-script</c> was asked for. <see cref="ServerName"/> picks a registered server; <see cref="Host"/> describes
    /// one not yet added. Exactly one of the two is set.</summary>
    internal sealed record GrantScriptArgs(
        string? ServerName, string? Host, string? Auth, string? Username, string? ServiceAccount, bool FinOps, bool Azure, bool Rds, string? ConfigPath,
        IReadOnlyList<string>? ColumnStatsDatabases = null, bool CloudSql = false);

    /// <summary>The grammar <c>--grant-script</c> prints when its arguments are wrong. Pure ASCII.</summary>
    public static string GrantScriptUsageText() =>
        "Usage:" + Environment.NewLine +
        "  --grant-script <server-name> [--finops] [--azure] [--rds] [--cloudsql] [--column-stats-databases <db>]... [--service-account <account>] [--config <path>]" + Environment.NewLine +
        "      Print the T-SQL that creates the monitoring login and grants what Darling needs, for a server this install monitors." + Environment.NewLine +
        "      The principal follows the server entry: its SQL login, or for Windows authentication the account the service runs as." + Environment.NewLine +
        "  --grant-script --host <host> [--auth sql|integrated|windows|serviceprincipal|managedidentity] [--username <login>] [--finops] [--azure] [--rds] [--cloudsql] [--service-account <account>]" + Environment.NewLine +
        "      The same for a host not yet added. Connects to no monitored server. Without --auth the default is integrated on Windows or with --service-account, and sql otherwise on Linux and in a container." + Environment.NewLine +
        "  --column-stats-databases adds database-level SELECT, only in the databases you list, for the optional column_stats collector (column selectivity)." + Environment.NewLine +
        "      One database per option, repeated for each: the value is taken whole, so a name with a comma or a space works (quote it)." + Environment.NewLine +
        "  --finops adds the per-database grants the FinOps Index Analysis tab needs. --azure (implied by a *.database.windows.net host)" + Environment.NewLine +
        "  prints the Azure SQL Database form: a contained user and database-scoped grants." + Environment.NewLine +
        "  --rds (implied by a *.rds.amazonaws.com host) prints the Amazon RDS for SQL Server form: no CONNECT ANY DATABASE, ALTER SETTINGS or" + Environment.NewLine +
        "  refused msdb grants, and a CREATE USER in each current user database. Run it as the RDS master user." + Environment.NewLine +
        "  --cloudsql (implied by a *.sql.goog host) prints the Google Cloud SQL for SQL Server form: the grants Cloud SQL allows, and a CREATE USER" + Environment.NewLine +
        "  in each current user database. Give it when you connect by IP address. Run it as the sqlserver login." + Environment.NewLine +
        "  --service-account names the account the service runs as when it is a domain account or a gMSA and this machine cannot tell. Run any other output as a sysadmin; it is safe to run twice." + Environment.NewLine +
        "The script never holds a password: a SQL login gets a placeholder to replace.";

    /// <summary>The <c>--auth</c> word as the registry stores it: lower case, with "windows" (the word <c>--add-server</c> takes) read as "integrated".</summary>
    internal static string GrantScriptAuthWord(string value)
    {
        var word = value.Trim().ToLowerInvariant();
        return word == "windows" ? "integrated" : word;
    }

    /// <summary>Parses <c>--grant-script</c>'s arguments strictly: one bare server name or <c>--host</c>, the flags, and the options that take
    /// a value. Anything else that starts with '-' is refused.</summary>
    internal static bool TryParseGrantScriptArgs(string[] rest, out GrantScriptArgs? parsed, out string? errorMessage)
    {
        parsed = null;
        errorMessage = null;
        string? name = null, host = null, auth = null, username = null, serviceAccount = null, configPath = null;
        List<string>? columnStatsDatabases = null;
        bool finOps = false, azure = false, rds = false, cloudSql = false;
        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            switch (arg.ToLowerInvariant())
            {
                case "--finops":
                    finOps = true;
                    continue;
                case "--azure":
                    azure = true;
                    continue;
                case "--rds":
                    rds = true;
                    continue;
                case "--cloudsql":
                    cloudSql = true;
                    continue;
                case "--host" or "--auth" or "--username" or "--service-account" or "--config" or "--column-stats-databases":
                    if (i + 1 >= rest.Length || rest[i + 1].StartsWith("--", StringComparison.Ordinal))
                    {
                        errorMessage = $"{arg} needs a value.";
                        return false;
                    }

                    var value = rest[++i];
                    switch (arg.ToLowerInvariant())
                    {
                        case "--host":
                            host = value;
                            break;
                        case "--auth":
                            auth = GrantScriptAuthWord(value);
                            break;
                        case "--username":
                            username = value;
                            break;
                        case "--service-account":
                            serviceAccount = value;
                            break;
                        case "--column-stats-databases":
                            /* One name per occurrence, taken whole: a database name can hold a comma, so a list cannot be split on one. */
                            if (string.IsNullOrWhiteSpace(value))
                            {
                                errorMessage = "--column-stats-databases needs a database name.";
                                return false;
                            }

                            columnStatsDatabases ??= [];
                            if (!columnStatsDatabases.Contains(value, StringComparer.OrdinalIgnoreCase))
                            {
                                columnStatsDatabases.Add(value);
                            }

                            break;
                        default:
                            configPath = value;
                            break;
                    }

                    continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option {arg}.";
                return false;
            }

            if (name is not null)
            {
                errorMessage = $"--grant-script takes ONE server name; got '{name}' and '{arg}'.";
                return false;
            }

            name = arg;
        }

        if ((name is null) == (host is null))
        {
            errorMessage = "Name a monitored server, or give --host for one not yet added (not both).";
            return false;
        }

        if (cloudSql && (rds || azure))
        {
            errorMessage = "--cloudsql cannot be used with --rds or --azure.";
            return false;
        }

        if (auth is not null and not ("sql" or "integrated" or "serviceprincipal" or "managedidentity"))
        {
            errorMessage = $"--auth must be sql, integrated (or windows), serviceprincipal or managedidentity; got '{auth}'.";
            return false;
        }

        if (name is not null && (auth is not null || username is not null))
        {
            errorMessage = "--auth and --username describe a host not yet added; a registered server already has its own.";
            return false;
        }

        parsed = new GrantScriptArgs(name, host, auth, username, serviceAccount, finOps, azure, rds, configPath, columnStatsDatabases, cloudSql);
        return true;
    }

    /// <summary>The wording for the registry list <c>--grant-script</c> reads: it needs the entry's login and auth, nothing more.</summary>
    private static readonly RegistryListWording GrantScriptRegistryWording = new(
        "using darling.json's own server list instead.",
        "They are not part of this script; the store governs which servers actually run.");

    /// <summary>Where <c>--grant-script</c> writes. A redirected stdout is encoded with the console code page, and Windows maps some non-ASCII characters to ASCII
    /// look-alikes there (U+FF07 and U+02BC to a quote, U+FF3D to a bracket, U+FF0A U+FF0F to a comment end) after the script has doubled its quotes and brackets.
    /// A login or display name holding them would reach the file with an unescaped quote or bracket. UTF-8 never does that, and SSMS and sqlcmd read UTF-8.</summary>
    public static TextWriter OpenGrantScriptOutput() =>
        Console.IsOutputRedirected
            ? new StreamWriter(Console.OpenStandardOutput(), new UTF8Encoding(encoderShouldEmitUTF8Identifier: false)) { AutoFlush = true }
            : Console.Out;

    /// <summary><c>--grant-script</c> (#6472): prints the login and grant script for a monitored server or a host not yet added.
    /// It connects to no monitored server and prints no password. The server list is the store registry, falling back to darling.json's list as <c>--validate-config</c> does.
    /// <paramref name="isWindows"/> picks the <c>--host</c> form's default <c>--auth</c> (#9844): null reads the running OS.</summary>
    public static async Task<int> GrantScriptAsync(
        string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken,
        Func<string?>? readServiceAccount = null, string? machineName = null, string? domainName = null, bool? isWindows = null)
    {
        if (!TryParseGrantScriptArgs(rest, out var args, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(GrantScriptUsageText());
            return 1;
        }

        string host, label;
        string? auth, username;
        var storedCloudSql = false;
        if (args!.ServerName is { } typed)
        {
            DarlingConfig config;
            try
            {
                config = LoadConfigForGrantScript(args.ConfigPath);
            }
            catch (Exception ex)
            {
                error.WriteLine($"Could not load configuration: {ex.Message}");
                return 1;
            }

            var targets = await ResolveValidationTargetsAsync(config, error, error, cancellationToken, GrantScriptRegistryWording);
            if (targets is null)
            {
                return 1;
            }

            var matches = MatchDropXeSessionsTarget(targets, typed);
            if (matches.Count != 1)
            {
                error.WriteLine(matches.Count == 0
                    ? $"No monitored server named '{typed}' is in the store's registry or the configuration."
                    : $"'{typed}' names {matches.Count} monitored servers: {string.Join(", ", matches.Select(m => m.StorageName))}. Use the storage name.");
                error.WriteLine("For a host not yet added, use --grant-script --host <host>.");
                return 1;
            }

            var server = matches[0];
            if (server.IsPostgres)
            {
                error.WriteLine($"'{server.DisplayName}' is a PostgreSQL target. It needs pg_monitor, not this script; see the Darling operator guide.");
                return 1;
            }

            host = server.Host;
            label = server.DisplayName;
            auth = server.Auth;
            username = server.Username;
            storedCloudSql = !args.Rds && !args.Azure && !args.CloudSql
                && await ReadStoredCloudSqlAsync(config, server.ServerId, cancellationToken);
        }
        else
        {
            host = args.Host!;
            label = host;
            /* #9844: with no --auth, a host not yet added gets the form its platform can use. A Windows service connects with Windows
               authentication. A Linux or Compose service has no Windows account to connect as, so its entry is a SQL login, and the script
               names the --username login, or the placeholder login and its note when none is given. A --service-account names the Windows
               account to grant, so it keeps integrated on every platform and the typed account is never dropped. */
            auth = args.Auth ?? ((args.ServiceAccount is not null || (isWindows ?? OperatingSystem.IsWindows())) ? "integrated" : "sql");
            username = args.Username;
        }

        /* No --service-account and no registry key: the service is not installed on this machine, so its account is unknown here and the script
           names a placeholder (as the Viewer's Add Server dialog does) rather than this machine's own account. */
        var serviceAccount = args.ServiceAccount ?? (readServiceAccount ?? MonitoringGrantScript.ReadServiceAccountName)();
        var inputs = new GrantPrincipalInputs(
            auth, username, host,
            serviceAccount,
            machineName ?? Environment.MachineName,
            domainName ?? Environment.UserDomainName,
            ServiceNotOnThisMachine: serviceAccount is null);
        var azure = args.Azure || MonitoringGrantScript.IsAzureSqlDatabaseHost(host);
        var platform = MonitoringGrantScript.PlatformFor(host, args.Rds, args.CloudSql || storedCloudSql);
        output.Write(MonitoringGrantScript.Build(MonitoringGrantScript.ChoosePrincipal(inputs), args.FinOps, azure, label, platform: platform, columnStatsDatabases: args.ColumnStatsDatabases));
        return 0;
    }

    /// <summary>#13192: whether the service's last connect found this server to be Google Cloud SQL. False when the store cannot say
    /// (no store, a server never connected, a store not yet upgraded): <c>--cloudsql</c> asks for that form.</summary>
    private static async Task<bool> ReadStoredCloudSqlAsync(DarlingConfig config, int serverId, CancellationToken cancellationToken)
    {
        if (!TryBuildStoreConnectionString(config.Postgres, out var connectionString, out _) || string.IsNullOrWhiteSpace(connectionString))
        {
            return false;
        }

        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            await connection.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand("SELECT is_cloud_sql FROM servers WHERE server_id = $1", connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };
            command.Parameters.AddWithValue(serverId);
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (NpgsqlException)
        {
            return false;
        }
    }
}
