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
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Security.Principal;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/* #11725: the host command that approves an env:/file: reference a stored server row holds. */
public static partial class DarlingCliCommands
{
    /// <summary>The verb <see cref="AllowSecretRefAsync"/> handles: <c>--allow-secret-ref &lt;reference&gt; --server &lt;name&gt;</c>.</summary>
    public static bool IsAllowSecretRefVerb(string arg) =>
        string.Equals(arg, DarlingSecretReferenceAllowList.ApproveVerb, StringComparison.OrdinalIgnoreCase);

    public static string AllowSecretRefUsageText() =>
        "Usage:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --allow-secret-ref <reference> --server <server name or id:<id>> [--config <path to darling.json>]" + Environment.NewLine +
        Environment.NewLine +
        "Approves one env:NAME or file:path reference, written exactly as the named server's password slot in the store holds it, so the" + Environment.NewLine +
        "service may resolve it and send the value as that server's password. The approval is for that server's row, the slot that holds" + Environment.NewLine +
        "the reference and the host and port the row names now: a row moved to another host or port needs the approval again. The service" + Environment.NewLine +
        "resolves a reference held in the store only when darling.json declares it or it is approved here. --add-server approves a" + Environment.NewLine +
        "reference it stores on its own. The approvals are kept in a file beside the service's key files, owner-only; the file holds the" + Environment.NewLine +
        "reference text and the connection, and never a value. The verb reads the store to find the server's row." + Environment.NewLine +
        Environment.NewLine +
        "Approve a reference only when you wrote it, or someone you trust to read that variable or file did. It works while the service runs;" + Environment.NewLine +
        "no restart is needed." + Environment.NewLine +
        Environment.NewLine +
        "Example:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --allow-secret-ref env:SQL01_PASSWORD --server SQL01";

    /// <summary>Parses the arguments after <c>--allow-secret-ref</c>: the reference, <c>--server &lt;name&gt;</c>, and an optional <c>--config &lt;path&gt;</c>.</summary>
    internal static bool TryParseAllowSecretRefArgs(
        string[] rest, out string? reference, out string? serverName, out string? configPath, out string? errorMessage)
    {
        reference = null;
        serverName = null;
        configPath = null;
        errorMessage = null;
        for (var i = 0; i < rest.Length; i++)
        {
            if (string.Equals(rest[i], "--config", StringComparison.OrdinalIgnoreCase) && i + 1 < rest.Length && configPath is null)
            {
                configPath = rest[++i];
            }
            else if (string.Equals(rest[i], "--server", StringComparison.OrdinalIgnoreCase) && i + 1 < rest.Length && serverName is null)
            {
                serverName = rest[++i];
            }
            else if (reference is null && !ReadsAsAnOption(rest[i]))
            {
                reference = rest[i];
            }
            else
            {
                errorMessage = "--allow-secret-ref takes one reference, --server <name>, and an optional --config <path>." + Environment.NewLine + Environment.NewLine + AllowSecretRefUsageText();
                return false;
            }
        }

        if (reference is null || string.IsNullOrWhiteSpace(serverName))
        {
            errorMessage = "--allow-secret-ref needs the reference to approve and --server <the server whose row holds it>." + Environment.NewLine + Environment.NewLine + AllowSecretRefUsageText();
            return false;
        }

        if (!DarlingSecretReferenceAllowList.IsStorable(reference))
        {
            errorMessage = "That is not an env:NAME or file:path reference (one line, starting env: or file:)." + Environment.NewLine + Environment.NewLine + AllowSecretRefUsageText();
            return false;
        }

        return true;
    }

    /// <summary>
    /// Makes the list's file be written, and read, for the account the service is registered under (#2371), the way <c>--harden-files</c> does:
    /// in this process the account the file security resolves is the console user's, so a list the service seeded would read as untrusted and
    /// a list written here would leave the service out. Nothing changes when the service is not registered on this machine.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static void HardenForRegisteredServiceAccount(Func<string, SecurityIdentifier?> registeredServiceAccount)
    {
        if (registeredServiceAccount(ServiceName) is { } registered)
        {
            DarlingFileSecurity.HardenForAccount(registered);
        }
    }

    /// <summary>Runs <c>--allow-secret-ref</c>: finds the named server's row in the store and puts the reference it holds on the approved list beside the service's key files. Never prints a value.</summary>
    public static async Task<int> AllowSecretRefAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        if (!TryParseAllowSecretRefArgs(rest, out var reference, out var serverName, out var configPath, out var problem))
        {
            error.WriteLine(problem);
            return 1;
        }

        DarlingConfig config;
        string directory;
        try
        {
            config = DarlingConfig.Load(configPath);
            directory = DarlingLogHashKeyFile.DirectoryFor(config, DarlingConfig.ResolveConfigPath(configPath));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* The same platform rule as --add-server: only a managed store's credential (DPAPI) needs Windows. */
        if (postgres.Managed && !OperatingSystem.IsWindows())
        {
            error.WriteLine("A managed Postgres store keeps its credential in DPAPI, so --allow-secret-ref needs Windows. "
                + "A bring-your-own store (postgres.connectionString) works on any platform.");
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine("postgres.connectionString is empty, so there is no store to find the server in.");
            return 1;
        }

        List<RegistryReferenceRow> rows;
        try
        {
            await using var dataSource = PostgresTlsChainPolicy.CreateDataSource(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            rows = await DarlingSecretReferenceAllowList.ReadRegistryAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not reach the store: {ex.Message}");
            return 1;
        }

        if (OperatingSystem.IsWindows())
        {
            HardenForRegisteredServiceAccount(DarlingFileSecurity.RegisteredServiceAccount);
        }

        return ApproveForServer(rows, serverName!, reference!, directory, output, error);
    }

    /// <summary>
    /// Approves <paramref name="reference"/> for the one registry row <paramref name="serverName"/> names (its name, its host when it has no
    /// name, or <c>id:&lt;server id&gt;</c>, capitals aside): in each password slot of that row that holds exactly that text, at the host and
    /// port the row names now. A name that matches no row or more than one, and a row that holds no such reference, change nothing.
    /// </summary>
    internal static int ApproveForServer(
        IReadOnlyList<RegistryReferenceRow> rows, string serverName, string reference, string directory, TextWriter output, TextWriter error)
    {
        var matches = rows.Where(r =>
            string.Equals($"{DarlingMcpServerAdminTools.ServerIdNamePrefix}{r.ServerId.ToString(CultureInfo.InvariantCulture)}", serverName, StringComparison.OrdinalIgnoreCase)
            || string.Equals(string.IsNullOrWhiteSpace(r.Name) ? r.Host : r.Name, serverName, StringComparison.OrdinalIgnoreCase)).ToList();
        if (matches.Count != 1)
        {
            error.WriteLine(matches.Count == 0
                ? "The reference was not approved: no registered server is named that. Name it exactly as the registry does, or as id:<server id>."
                : $"The reference was not approved: {matches.Count.ToString(CultureInfo.InvariantCulture)} registered servers answer to that name. Name the one you mean as "
                    + $"{DarlingMcpServerAdminTools.ServerIdNamePrefix}<server id>, one of: {string.Join(", ", matches.Select(m => m.ServerId.ToString(CultureInfo.InvariantCulture)))}.");
            return 1;
        }

        var approvals = DarlingSecretReferenceAllowList.ApprovalsOf(matches[0])
            .Where(a => string.Equals(a.Reference, reference, StringComparison.Ordinal)).ToList();
        if (approvals.Count == 0)
        {
            error.WriteLine("The reference was not approved: that server's row holds no password slot with exactly that reference, so there is nothing to approve for it. Nothing was changed.");
            return 1;
        }

        return ApproveReferences(directory, approvals, output, error);
    }

    /// <summary>Puts <paramref name="approvals"/> on the approved list in <paramref name="directory"/> and says so; the exit code is 0 when they are on the list.</summary>
    internal static int ApproveReferences(string directory, IEnumerable<SecretReferenceApproval> approvals, TextWriter output, TextWriter error)
    {
        var (added, failure) = DarlingSecretReferenceAllowList.Add(directory, approvals, NullLogger.Instance);
        if (failure is not null)
        {
            error.WriteLine($"The reference was not approved: {failure}");
            return 1;
        }

        output.WriteLine(added > 0
            ? $"Approved {added.ToString(CultureInfo.InvariantCulture)} secret reference(s). The service uses them without a restart."
            : "That reference was already approved.");
        return 0;
    }

    /// <summary>
    /// The approval step of <c>--add-server</c> (#11725): the rows the add wrote (<paramref name="written"/>) that hold one of the references
    /// the request stored are approved, for the server id, slot, host and port each holds, and the list is written for the service account
    /// (<see cref="HardenForRegisteredServiceAccount"/> is called before). Returns null when they are on the list, otherwise the reason.
    /// </summary>
    internal static string? ApproveStoredReferencesOfNewRows(
        IReadOnlyList<RegistryReferenceRow> written, IReadOnlyList<string> storedReferences, DarlingConfig config, string? configPath)
    {
        string directory;
        try
        {
            directory = DarlingLogHashKeyFile.DirectoryFor(config, DarlingConfig.ResolveConfigPath(configPath));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return $"the directory for the approved list could not be resolved ({ex.Message})";
        }

        return ApproveStoredReferencesOfNewRows(written, storedReferences, directory);
    }

    internal static string? ApproveStoredReferencesOfNewRows(
        IReadOnlyList<RegistryReferenceRow> written, IReadOnlyList<string> storedReferences, string directory)
    {
        var approvals = written.SelectMany(DarlingSecretReferenceAllowList.ApprovalsOf)
            .Where(a => storedReferences.Contains(a.Reference, StringComparer.Ordinal)).ToList();
        return DarlingSecretReferenceAllowList.Add(directory, approvals, NullLogger.Instance).Error;
    }

    /// <summary>The <c>env:</c>/<c>file:</c> references the passwords of an add-server request hold (#11725), exactly as the store will keep them.</summary>
    internal static IReadOnlyList<string> SecretReferencesIn(string? serversJson)
    {
        try
        {
            return JsonNode.Parse(serversJson ?? string.Empty) is JsonArray array
                ? array.OfType<JsonObject>()
                    .Select(o => o["password"] is JsonValue v && v.TryGetValue<string>(out var s) ? s : null)
                    .Where(DarlingSecretReferenceAllowList.IsStorable)
                    .Select(s => s!)
                    .ToList()
                : [];
        }
        catch (System.Text.Json.JsonException)
        {
            return [];
        }
    }
}
