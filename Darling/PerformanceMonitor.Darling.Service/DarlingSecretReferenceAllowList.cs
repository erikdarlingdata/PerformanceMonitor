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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One approval on the list (#11725): this reference, in this password slot, of the registry row with this server id, while the row
/// names this host and port and the settings that decide how securely the secret travels, the encrypt mode and whether the server
/// certificate is trusted. The connection is part of the approval the way darling.json's declaration is bound to a connection
/// (<see cref="StoreConfigProvider.MarkSlotsTheFileDeclares"/>), so a row moved to another address, a row whose TLS was weakened, or a
/// second row carrying the same reference, is not approved by it. Host compares ordinally, the port as a number and the encrypt mode
/// ignoring case (kept lower-case here), the rule <see cref="ServerConnectionIdentity.Differ"/> uses. The login name is not bound.
/// </summary>
internal readonly record struct SecretReferenceApproval(
    string Slot, int ServerId, string Host, int Port, string EncryptMode, bool TrustServerCertificate, string Reference)
{
    /// <summary>The approval for <paramref name="reference"/> in <paramref name="slot"/> of the row whose connection is <paramref name="identity"/>.</summary>
    internal static SecretReferenceApproval For(string slot, int serverId, ServerConnectionIdentity identity, string reference) =>
        new(slot, serverId, identity.Host ?? string.Empty, identity.Port, NormalizeEncryptMode(identity.EncryptMode), identity.TrustServerCertificate, reference);

    internal static string NormalizeEncryptMode(string? encryptMode) => (encryptMode ?? string.Empty).ToLowerInvariant();
}

/// <summary>A registry row's identity and the text of its three password slots, read for the first-start seed and for the approve verb.</summary>
internal sealed record RegistryReferenceRow(
    int ServerId, string? Name, string Host, string? Database, bool ReadOnlyIntent, string? Engine, int Port,
    string? Password, string? RemediationPassword, string? HypotheticalIndexPassword,
    string EncryptMode = "", bool TrustServerCertificate = false);

/// <summary>
/// The env:/file: references the service host has approved for a monitored server's stored password slots (#11725).
///
/// <para><b>Why.</b> A password slot in <c>config.config_monitored_servers</c> may hold a reference instead of a sealed password, and the
/// service resolves it and sends the value to the host the row names. The store's own login (the table owner, a superuser) can write
/// any text there, so on a store the host's administrators do not control, a reference in a row is not evidence that a host
/// administrator wanted it. A reference is resolved from a stored row only when darling.json declares it
/// (<see cref="MonitoredServer.EncryptedPasswordDeclaredByFile"/>) or it is on this list for that slot, that row and the host and port the row names.</para>
///
/// <para><b>Where.</b> A file beside the service's key files (<see cref="DarlingLogHashKeyFile.DirectoryFor"/>), loaded and written through
/// the loader those files use (<see cref="DarlingServiceKeyFile"/>): owner-only, a directory only the service can change, DPAPI on Windows.
/// It holds reference strings and the connection each was approved for, and never a resolved value. A list with no approvals is a header
/// line, never an empty file.</para>
///
/// <para>The service holds the list in memory and reads the file again when an approval is not in it, so a reference approved with
/// <c>--allow-secret-ref</c> while the service runs is used without a restart.</para>
/// </summary>
internal sealed class DarlingSecretReferenceAllowList
{
    /// <summary>The verb that approves a reference, named in the refusal.</summary>
    internal const string ApproveVerb = "--allow-secret-ref";

    internal const string WindowsFileName = "secret-references.dpapi";

    internal const string UnixFileName = "secret-references";

    internal static string FileName => OperatingSystem.IsWindows() ? WindowsFileName : UnixFileName;

    /// <summary>The most the file may hold; a reference is a variable name or a path.</summary>
    internal const int MaxFileBytes = 262144;

    /// <summary>The first line of the list. A list with no approvals is this line alone, so the file is never empty: the loader refuses an
    /// empty file, and a first start on Linux with no reference in the registry once wrote one.</summary>
    internal const string Header = "secret-references-v1";

    /// <summary>The three password slots of a registry row, as an approval names them.</summary>
    internal const string PasswordSlot = "password";

    internal const string RemediationSlot = "remediation";

    internal const string HypotheticalIndexSlot = "hypothetical_index";

    private static readonly ServiceKeyFileSpec<HashSet<SecretReferenceApproval>> Spec = new(
        FileName, MaxFileBytes, ParseList, CheckOwner: true, CheckDirectoryAccess: true, UniqueTemporary: true);

    /// <summary>The seed-done marker, beside the list (#11725): the first start of a build with the list seeds it from the registry once, and
    /// this file records that it did, so a list deleted afterwards is not made again from whatever the registry holds by then.</summary>
    internal static string SeedMarkerFileName => OperatingSystem.IsWindows() ? "secret-references-seeded.dpapi" : "secret-references-seeded";

    internal const string SeedMarkerHeader = "secret-references-seeded-v1";

    private static readonly ServiceKeyFileSpec<string> MarkerSpec = new(
        SeedMarkerFileName, 1024, ParseMarker, CheckOwner: true, CheckDirectoryAccess: true, UniqueTemporary: true);

    private static ServiceKeyParse<string> ParseMarker(string encoded)
    {
        try
        {
            return Encoding.UTF8.GetString(Convert.FromBase64String(encoded)).Trim() == SeedMarkerHeader
                ? new ServiceKeyParse<string>(SeedMarkerHeader, null)
                : new ServiceKeyParse<string>(null, "it is not the seed marker");
        }
        catch (FormatException)
        {
            return new ServiceKeyParse<string>(null, "it is not the seed marker");
        }
    }

    /// <summary>The list a process enforces. A process loads it before it resolves a stored reference: the service in
    /// <see cref="LoadForService"/> at start and <see cref="StartForServiceAsync"/>, a CLI verb in <see cref="LoadFor"/>. While it is
    /// null a stored env:/file: reference is refused, never resolved (#11725), so a process that forgot to load it fails closed. A unit
    /// test that is not about the list installs <see cref="ApprovingEverythingForTests"/>.</summary>
    internal static DarlingSecretReferenceAllowList? Current { get; set; }

    /// <summary>The test seam: a list that approves every reference. Production code never calls it.</summary>
    internal static DarlingSecretReferenceAllowList ApprovingEverythingForTests() => new(approveAll: true);

    private readonly bool _approveAll;
    private readonly string? _directory;
    private readonly ILogger _logger;
    private HashSet<SecretReferenceApproval> _approvals = [];
    private string? _problem;

    private DarlingSecretReferenceAllowList(bool approveAll)
    {
        _approveAll = approveAll;
        _logger = Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;
    }

    internal DarlingSecretReferenceAllowList(string? directory, ILogger logger, string? unusableReason = null)
    {
        _directory = directory;
        _logger = logger;
        _problem = unusableReason;
        if (directory is not null)
        {
            Reload();
        }
    }

    /// <summary>Why the list cannot be used, written for the operator; null when it can (an absent file is an empty list).</summary>
    internal string? Problem => Volatile.Read(ref _problem);

    /// <summary>Whether <paramref name="approval"/> is on the list. A miss reads the file again first.</summary>
    internal bool IsApproved(SecretReferenceApproval approval)
    {
        if (_approveAll)
        {
            return true;
        }

        if (Volatile.Read(ref _approvals).Contains(approval))
        {
            return true;
        }

        if (_directory is not null)
        {
            Reload();
        }

        return Volatile.Read(ref _approvals).Contains(approval);
    }

    /// <summary>
    /// The sentence a refused store-row reference fails with: it names the command that approves it for this server, and no path, variable or
    /// value. The server is named by its id (<see cref="Mcp.DarlingMcpServerAdminTools.ServerIdNamePrefix"/>), which is one word in any shell.
    /// </summary>
    /// <summary>The refusal when a process never loaded the list (#11725): it names the problem, not a command, since the fix is a build or a verb that loads it.</summary>
    internal const string NotLoadedRefusalText =
        "a stored env: or file: reference is used only when darling.json declares it or the host has approved it, and this process has not loaded the host's approved list";

    internal string RefusalText(SecretReferenceApproval wanted) =>
        Problem is { } problem
            ? $"a stored env: or file: reference is used only when darling.json declares it or the host has approved it, and the approved list cannot be used: {problem}"
            : "a stored env: or file: reference is used only when darling.json declares it or the host has approved it for this server, in this password slot, at the host, port, encrypt mode and certificate trust the row names now, and this one is not. "
                + $"If the service host's administrator wrote it, approve it on the host with: {OperatorVerbForm.InstalledCommandHere(ApproveVerb)} <the reference exactly as the server's row holds it> "
                + $"--server {Mcp.DarlingMcpServerAdminTools.ServerIdNamePrefix}{wanted.ServerId.ToString(CultureInfo.InvariantCulture)}";

    private void Reload()
    {
        var result = DarlingServiceKeyFile.Load(_directory!, Spec, generate: null, createDirectory: false, _logger);
        switch (result.State)
        {
            case ServiceKeyFileState.Loaded:
                Volatile.Write(ref _approvals, result.Key!);
                Volatile.Write(ref _problem, null);
                break;
            case ServiceKeyFileState.Absent:
                Volatile.Write(ref _approvals, []);
                Volatile.Write(ref _problem, null);
                break;
            default:
                Volatile.Write(ref _approvals, []);
                Volatile.Write(ref _problem, $"{Path.GetFileName(result.Path)} cannot be used because {result.Reason ?? "it could not be checked"}");
                break;
        }
    }

    /* One approval per line after the header: slot, server id, port, trust (1 or 0), then the encrypt mode, the host and the reference as
       base64 (each with a leading '~', so an empty one is still a token), separated by single spaces. The format is unreleased, so the
       header stays the first one: the first released list holds the encrypt mode and the trust flag. */
    private static string Encode(string text) => "~" + Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static string? Decode(string token) =>
        token.Length > 0 && token[0] == '~' ? Encoding.UTF8.GetString(Convert.FromBase64String(token[1..])) : null;

    private static string Line(SecretReferenceApproval a) =>
        string.Join(' ', a.Slot, a.ServerId.ToString(CultureInfo.InvariantCulture), a.Port.ToString(CultureInfo.InvariantCulture),
            a.TrustServerCertificate ? "1" : "0", Encode(a.EncryptMode), Encode(a.Host), Encode(a.Reference));

    private static ServiceKeyParse<HashSet<SecretReferenceApproval>> ParseList(string encoded)
    {
        const string NotAList = "it does not hold a list of references";
        try
        {
            var lines = Encoding.UTF8.GetString(Convert.FromBase64String(encoded)).Split('\n', StringSplitOptions.RemoveEmptyEntries);
            if (lines.Length == 0 || lines[0] != Header)
            {
                return new ServiceKeyParse<HashSet<SecretReferenceApproval>>(null, NotAList);
            }

            var set = new HashSet<SecretReferenceApproval>();
            foreach (var line in lines.Skip(1))
            {
                var parts = line.Split(' ');
                if (parts.Length != 7
                    || parts[3] is not ("0" or "1")
                    || parts[0] is not (PasswordSlot or RemediationSlot or HypotheticalIndexSlot)
                    || !int.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out var serverId)
                    || !int.TryParse(parts[2], NumberStyles.Integer, CultureInfo.InvariantCulture, out var port)
                    || Decode(parts[4]) is not { } encryptMode
                    || Decode(parts[5]) is not { } host
                    || Decode(parts[6]) is not { } reference)
                {
                    return new ServiceKeyParse<HashSet<SecretReferenceApproval>>(null, NotAList);
                }

                set.Add(new SecretReferenceApproval(
                    parts[0], serverId, host, port, SecretReferenceApproval.NormalizeEncryptMode(encryptMode), parts[3] == "1", reference));
            }

            return new ServiceKeyParse<HashSet<SecretReferenceApproval>>(set, null);
        }
        catch (FormatException)
        {
            return new ServiceKeyParse<HashSet<SecretReferenceApproval>>(null, NotAList);
        }
    }

    /// <summary>Whether <paramref name="reference"/> can be kept in the list: a reference and nothing that breaks a line.</summary>
    internal static bool IsStorable(string? reference) =>
        DarlingSecretSource.IsReference(reference) && reference!.IndexOfAny(['\r', '\n', '\0']) < 0;

    /// <summary>The approvals for the references the three password slots of <paramref name="row"/> hold, for the slots whose text is storable.</summary>
    internal static IEnumerable<SecretReferenceApproval> ApprovalsOf(RegistryReferenceRow row)
    {
        foreach (var (slot, text) in new[]
        {
            (PasswordSlot, row.Password), (RemediationSlot, row.RemediationPassword), (HypotheticalIndexSlot, row.HypotheticalIndexPassword),
        })
        {
            if (IsStorable(text))
            {
                yield return new SecretReferenceApproval(
                    slot, row.ServerId, row.Host ?? string.Empty, row.Port, SecretReferenceApproval.NormalizeEncryptMode(row.EncryptMode), row.TrustServerCertificate, text!);
            }
        }
    }

    /// <summary>The registry rows with the text of their password slots (#11725).</summary>
    internal const string RegistrySql = @"
SELECT server_id, name, host, database, read_only_intent, engine, port,
       encrypted_password, remediation_encrypted_password, hypothetical_index_encrypted_password, encrypt_mode, trust_server_certificate
  FROM config.config_monitored_servers
 ORDER BY server_id";

    internal static async Task<List<RegistryReferenceRow>> ReadRegistryAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var rows = new List<RegistryReferenceRow>();
        await using var command = new NpgsqlCommand(RegistrySql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            rows.Add(new RegistryReferenceRow(
                reader.GetInt32(0), Text(1), Text(2) ?? string.Empty, Text(3), !reader.IsDBNull(4) && reader.GetBoolean(4), Text(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt32(6), Text(7), Text(8), Text(9),
                Text(10) ?? string.Empty, !reader.IsDBNull(11) && reader.GetBoolean(11)));
        }

        return rows;
    }

    /// <summary>
    /// Puts <paramref name="approvals"/> on the list in <paramref name="directory"/> (the file is made when there is none) and returns how many
    /// were new. An error is returned as text and nothing is written. A list that is not trusted is not read or replaced.
    /// </summary>
    internal static (int Added, string? Error) Add(string directory, IEnumerable<SecretReferenceApproval> approvals, ILogger logger)
    {
        var wanted = approvals.Where(a => IsStorable(a.Reference)).Distinct().ToList();
        if (wanted.Count == 0)
        {
            return (0, null);
        }

        var load = DarlingServiceKeyFile.Load(directory, Spec, generate: null, createDirectory: false, logger);
        HashSet<SecretReferenceApproval> current;
        switch (load.State)
        {
            case ServiceKeyFileState.Loaded:
                current = load.Key!;
                break;
            case ServiceKeyFileState.Absent:
                current = [];
                break;
            default:
                return (0, $"the approved list {load.Path} cannot be used because {load.Reason ?? "it could not be checked"}");
        }

        var fresh = wanted.Where(a => !current.Contains(a)).ToList();
        if (fresh.Count == 0)
        {
            return (0, null);
        }

        var all = new HashSet<SecretReferenceApproval>(current);
        all.UnionWith(fresh);
        return Write(directory, all, replaceExisting: load.State == ServiceKeyFileState.Loaded, logger) is { } error
            ? (0, error)
            : (fresh.Count, null);
    }

    /// <summary>Writes the whole list: the header and one line per approval. Null when it was written, otherwise the reason.</summary>
    internal static string? Write(string directory, HashSet<SecretReferenceApproval> all, bool replaceExisting, ILogger logger)
    {
        var text = string.Join('\n', new[] { Header }.Concat(all.Select(Line).OrderBy(l => l, StringComparer.Ordinal)));
        var result = DarlingServiceKeyFile.Establish(
            directory, Spec, () => new ServiceKeyGeneration<HashSet<SecretReferenceApproval>>(all, Encoding.UTF8.GetBytes(text)),
            logger, replaceExisting);
        return result.State == ServiceKeyFileState.Generated
            ? null
            : $"the approved list {result.Path} was not written: {result.Reason ?? "it could not be checked"}";
    }

    /// <summary>
    /// The first start of a build with the list, once per host: with neither the list nor the seed-done marker, makes the list from the
    /// references the registry holds, each approved for the row that holds it now, one log line each, so a server that connected yesterday
    /// connects today (#11725). It then writes the marker, so a list deleted later is never made again from a registry a store owner may
    /// have written to since: the operator approves with <see cref="ApproveVerb"/>. A list or a marker that is there is left as it is.
    /// A registry with no reference makes a list with a header and no approvals. Never throws.
    /// </summary>
    internal static async Task SeedIfAbsentAsync(string directory, NpgsqlDataSource postgres, ILogger logger, CancellationToken ct)
    {
        try
        {
            var load = DarlingServiceKeyFile.Load(directory, Spec, generate: null, createDirectory: false, logger);
            if (load.State != ServiceKeyFileState.Absent)
            {
                return;
            }

            var marker = DarlingServiceKeyFile.Load(directory, MarkerSpec, generate: null, createDirectory: false, logger);
            if (marker.State != ServiceKeyFileState.Absent)
            {
                return;
            }

            List<RegistryReferenceRow> rows;
            await using (var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Startup, ct))
            {
                rows = await ReadRegistryAsync(connection, ct);
            }

            var seeded = new HashSet<SecretReferenceApproval>(rows.SelectMany(ApprovalsOf));
            if (Write(directory, seeded, replaceExisting: false, logger) is { } error)
            {
                logger.LogWarning("The list of approved secret references could not be made, so a stored env: or file: reference is refused until it is approved ({Error}) (#11725)", error);
                return;
            }

            /* After the list: a start that stops between the two writes finds the list and does not seed again. */
            var written = DarlingServiceKeyFile.Establish(
                directory, MarkerSpec, () => new ServiceKeyGeneration<string>(SeedMarkerHeader, Encoding.UTF8.GetBytes(SeedMarkerHeader)), logger);
            if (written.State != ServiceKeyFileState.Generated)
            {
                logger.LogWarning("The seed-done marker for the approved secret references was not written ({Reason}), so a list deleted later could be seeded again (#11725)", written.Reason ?? "it could not be checked");
            }

            foreach (var approval in seeded.OrderBy(a => a.ServerId).ThenBy(a => a.Slot, StringComparer.Ordinal))
            {
                logger.LogInformation(
                    "Approved the stored secret reference {Reference} for server id {ServerId}, slot {Slot}, at the host and port the row names, on the first start with the approved list (#11725)",
                    approval.Reference, approval.ServerId, approval.Slot);
            }

            logger.LogInformation("Made the list of approved secret references with {Count} approval(s) for the references the registry already held (#11725)", seeded.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("The list of approved secret references was not seeded ({Message}), so a stored env: or file: reference is refused until it is approved (#11725)", ex.Message);
        }
    }

    /// <summary>
    /// Sets <see cref="Current"/> to the list the file holds now (an absent file is an empty list), without seeding, so a process that
    /// resolves a stored reference has the list before it does (#11725). The service calls it as soon as the configuration is read, ahead of
    /// every host that can resolve a reference, and a CLI verb calls it after it hardened for the registered service account. Never throws.
    /// </summary>
    internal static DarlingSecretReferenceAllowList LoadFor(DarlingConfig config, string configPath, ILogger logger)
    {
        /* The test seam stays: a unit test that drives a verb is not testing the list. */
        if (Current is { _approveAll: true } seam)
        {
            return seam;
        }

        DarlingSecretReferenceAllowList list;
        try
        {
            list = new DarlingSecretReferenceAllowList(DarlingLogHashKeyFile.DirectoryFor(config, configPath), logger);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            list = new DarlingSecretReferenceAllowList(null, logger, $"its directory could not be resolved ({ex.Message})");
        }

        Current = list;
        return list;
    }

    /// <summary>Sets <see cref="Current"/> for the service, after seeding on a first start. Never throws.</summary>
    internal static async Task StartForServiceAsync(
        DarlingConfig config, string configPath, NpgsqlDataSource postgres, ILogger logger, CancellationToken ct)
    {
        /* The test seam stays, as in LoadFor: a live worker test that starts the collection replaced it with a real list for the rest of the
           test process, and every later hypothetical-index resolve was refused (#11725). Production never holds it. */
        if (Current is { _approveAll: true })
        {
            return;
        }

        string directory;
        try
        {
            directory = DarlingLogHashKeyFile.DirectoryFor(config, configPath);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError("A stored env: or file: reference is refused: the directory for the approved list could not be resolved ({Message}) (#11725)", ex.Message);
            Current = new DarlingSecretReferenceAllowList(null, logger, $"its directory could not be resolved ({ex.Message})");
            return;
        }

        await SeedIfAbsentAsync(directory, postgres, logger, ct);
        var list = new DarlingSecretReferenceAllowList(directory, logger);
        if (list.Problem is { } problem)
        {
            logger.LogError("A stored env: or file: reference is refused until this is fixed: {Problem} (#11725)", problem);
        }

        Current = list;
    }
}
