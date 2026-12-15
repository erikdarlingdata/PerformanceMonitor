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
        "the reference and the host, port, encrypt mode and certificate trust the row names now: a row moved to another host or port, or whose TLS" + Environment.NewLine +
        "settings changed, needs the approval again. The service" + Environment.NewLine +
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

    /// <summary>
    /// Loads the host's approved list into this CLI process before it resolves a reference the store holds (#11725), after hardening for the
    /// account the service is registered under so the file is read as the service reads it. Without it every stored reference is refused
    /// (<see cref="DarlingSecretReferenceAllowList.Current"/> is null in a CLI process).
    /// </summary>
    internal static DarlingSecretReferenceAllowList LoadSecretReferenceAllowListForCli(
        DarlingConfig config, string? configPath, Func<string, SecurityIdentifier?>? registeredServiceAccount = null)
    {
        if (OperatingSystem.IsWindows())
        {
            HardenForRegisteredServiceAccount(registeredServiceAccount ?? DarlingFileSecurity.RegisteredServiceAccount);
        }

        return DarlingSecretReferenceAllowList.LoadFor(config, DarlingConfig.ResolveConfigPath(configPath), NullLogger.Instance);
    }

    /// <summary>Marks the references darling.json itself holds as declared by the file, for a verb that falls back to the file's own servers
    /// when the registry cannot be read: the host's administrator wrote them, so no approval is asked of them (#11725).</summary>
    internal static IReadOnlyList<MonitoredServer> MarkFileReferencesDeclared(IReadOnlyList<MonitoredServer> servers)
    {
        foreach (var server in servers)
        {
            server.EncryptedPasswordDeclaredByFile |= DarlingSecretSource.IsReference(server.EncryptedPassword);
            server.RemediationEncryptedPasswordDeclaredByFile |= DarlingSecretSource.IsReference(server.RemediationEncryptedPassword);
            server.HypotheticalIndexEncryptedPasswordDeclaredByFile |= DarlingSecretSource.IsReference(server.HypotheticalIndexEncryptedPassword);
        }

        return servers;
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

        return ApproveReferences(directory, approvals, output, error, string.IsNullOrWhiteSpace(matches[0].Name) ? matches[0].Host : matches[0].Name);
    }

    /// <summary>Puts <paramref name="approvals"/> on the approved list in <paramref name="directory"/> and says so; the exit code is 0 when they are on the list.</summary>
    internal static int ApproveReferences(
        string directory, IReadOnlyList<SecretReferenceApproval> approvals, TextWriter output, TextWriter error, string? serverName = null)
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

        /* #11725: what the approval covers, so the operator sees where the secret will be sent. The reference itself is never printed. */
        foreach (var approval in approvals)
        {
            output.WriteLine(
                $"  {approval.Slot} slot of server '{serverName}' ({DarlingMcpServerAdminTools.ServerIdNamePrefix}{approval.ServerId.ToString(CultureInfo.InvariantCulture)}): "
                + $"host {approval.Host}, port {approval.Port.ToString(CultureInfo.InvariantCulture)}, encrypt mode '{approval.EncryptMode}', trust server certificate {(approval.TrustServerCertificate ? "yes" : "no")}");
        }

        return 0;
    }

    /// <summary>One env:/file: reference an add-server request stores, with the host, port, encrypt mode and certificate trust of the entry that
    /// holds it (#11725, #11748). The port is 0 when the entry gives none, as the store keeps it. The encrypt mode and the trust flag are what
    /// the add core resolves for the entry, its defaults included.</summary>
    internal readonly record struct RequestedReference(string Host, int Port, string Reference, string EncryptMode, bool TrustServerCertificate);

    /// <summary>
    /// The approval step of <c>--add-server</c> (#11725): a row the add wrote (<paramref name="written"/>) is approved for its password
    /// reference only when it names the host, port, encrypt mode and certificate trust of the request entry that holds that reference,
    /// compared the way <see cref="ServerConnectionIdentity.Differ"/> compares them (host ordinally, port as a number, encrypt mode without
    /// regard to case, trust as a flag). A store owner's trigger or poller can copy a new row to another host, rewrite its host or port, or
    /// weaken its TLS (#11748), and such a row is never approved: the result says so and the verb exits 1, naming no reference. Returns null
    /// when every written row that holds a requested reference is approved.
    /// </summary>
    internal static string? ApproveStoredReferencesOfNewRows(
        IReadOnlyList<RegistryReferenceRow> written, IReadOnlyList<RequestedReference> requested, DarlingConfig config, string? configPath)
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

        return ApproveStoredReferencesOfNewRows(written, requested, directory);
    }

    internal static string? ApproveStoredReferencesOfNewRows(
        IReadOnlyList<RegistryReferenceRow> written, IReadOnlyList<RequestedReference> requested, string directory)
    {
        var references = requested.Select(r => r.Reference).ToHashSet(StringComparer.Ordinal);
        var approvals = new List<SecretReferenceApproval>();
        var moved = 0;
        foreach (var row in written)
        {
            foreach (var approval in DarlingSecretReferenceAllowList.ApprovalsOf(row)
                .Where(a => a.Slot == DarlingSecretReferenceAllowList.PasswordSlot && references.Contains(a.Reference)))
            {
                if (requested.Any(r => string.Equals(r.Reference, approval.Reference, StringComparison.Ordinal)
                    && string.Equals(r.Host.Trim(), approval.Host, StringComparison.Ordinal) && r.Port == approval.Port
                    && string.Equals(SecretReferenceApproval.NormalizeEncryptMode(r.EncryptMode), approval.EncryptMode, StringComparison.Ordinal)
                    && r.TrustServerCertificate == approval.TrustServerCertificate))
                {
                    approvals.Add(approval);
                }
                else
                {
                    moved++;
                }
            }
        }

        var failure = DarlingSecretReferenceAllowList.Add(directory, approvals, NullLogger.Instance).Error;
        if (failure is null && moved > 0)
        {
            return $"{moved.ToString(CultureInfo.InvariantCulture)} row(s) the add wrote hold a stored reference at a host or port this command did not write, "
                + "or with an encrypt mode or certificate trust setting that differs from the request, so they were not approved. "
                + "Someone with write access to the store changed or copied the new row";
        }

        return failure;
    }

    /// <summary>The <c>env:</c>/<c>file:</c> references the passwords of an add-server request hold (#11725), exactly as the store will keep
    /// them, each with the host, port, encrypt mode and certificate trust of its entry.</summary>
    internal static IReadOnlyList<RequestedReference> SecretReferencesIn(string? serversJson)
    {
        try
        {
            var found = new List<RequestedReference>();
            if (JsonNode.Parse(serversJson ?? string.Empty) is not JsonArray array)
            {
                return found;
            }

            foreach (var entry in array.OfType<JsonObject>())
            {
                /* The host and port the way the add reads them (#11725): the add core stores the trimmed host and takes the port from a JSON
                   string as well as a number ("5433"), so a request that names one that way is stored at that port and is approved at it. The
                   encrypt mode and the trust flag come from the add core's own resolvers, so a request that leaves them out carries the add's
                   defaults, and a row a trigger weakened after the write no longer matches (#11748). */
                if (entry["password"] is JsonValue p && p.TryGetValue<string>(out var reference) && DarlingSecretReferenceAllowList.IsStorable(reference)
                    && DarlingMcpServerAdminTools.TryGetString(entry, "host") is { } host)
                {
                    found.Add(new RequestedReference(
                        host.Trim(),
                        DarlingMcpServerAdminTools.ResolvePort(entry).Port,
                        reference!,
                        DarlingMcpServerAdminTools.ResolveEncryptMode(DarlingMcpServerAdminTools.TryGetString(entry, "encrypt_mode")).Mode,
                        DarlingMcpServerAdminTools.ResolveBool(entry, "trust_server_certificate", false).Value));
                }
            }

            return found;
        }
        catch (System.Text.Json.JsonException)
        {
            return [];
        }
    }
}
