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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The env:/file: references the service host has approved for a monitored server's stored password slots (#11725).
///
/// <para><b>Why.</b> A password slot in <c>config.config_monitored_servers</c> may hold a reference instead of a sealed password, and the
/// service resolves it and sends the value to the host the row names. The store's own login (the table owner, a superuser) can write
/// any text there, so on a store the host's administrators do not control, a reference in a row is not evidence that a host
/// administrator wanted it. A reference is resolved from a stored row only when darling.json declares it
/// (<see cref="MonitoredServer.EncryptedPasswordDeclaredByFile"/>) or it is on this list.</para>
///
/// <para><b>Where.</b> A file beside the service's key files (<see cref="DarlingLogHashKeyFile.DirectoryFor"/>), loaded and written through
/// the loader those files use (<see cref="DarlingServiceKeyFile"/>): owner-only, a directory only the service can change, DPAPI on Windows.
/// It holds reference strings, one per line (as base64 of the text), and never a resolved value.</para>
///
/// <para>The service holds the list in memory and reads the file again when a reference is not in it, so a reference approved with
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

    private static readonly ServiceKeyFileSpec<HashSet<string>> Spec = new(
        FileName, MaxFileBytes, ParseList, CheckOwner: true, CheckDirectoryAccess: true, UniqueTemporary: true);

    /// <summary>The list the service enforces. Null until <see cref="StartForServiceAsync"/> sets it, so a process that never starts the
    /// service (a CLI verb, a unit test) resolves as it always did.</summary>
    internal static DarlingSecretReferenceAllowList? Current { get; set; }

    private readonly string? _directory;
    private readonly ILogger _logger;
    private HashSet<string> _references = new(StringComparer.Ordinal);
    private string? _problem;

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

    /// <summary>Whether <paramref name="reference"/> is on the list. A miss reads the file again first.</summary>
    internal bool IsAllowed(string reference)
    {
        if (Volatile.Read(ref _references).Contains(reference))
        {
            return true;
        }

        if (_directory is not null)
        {
            Reload();
        }

        return Volatile.Read(ref _references).Contains(reference);
    }

    /// <summary>The sentence a refused store-row reference fails with: it names the command that approves it, and no path, variable or value.</summary>
    internal string RefusalText() =>
        Problem is { } problem
            ? $"a stored env: or file: reference is used only when darling.json declares it or the host has approved it, and the approved list cannot be used: {problem}"
            : "a stored env: or file: reference is used only when darling.json declares it or the host has approved it, and this one is not approved. "
                + $"If the service host's administrator wrote it, approve it on the host with: {OperatorVerbForm.InstalledCommandHere(ApproveVerb)} <the reference exactly as the server's row holds it>";

    private void Reload()
    {
        var result = DarlingServiceKeyFile.Load(_directory!, Spec, generate: null, createDirectory: false, _logger);
        switch (result.State)
        {
            case ServiceKeyFileState.Loaded:
                Volatile.Write(ref _references, result.Key!);
                Volatile.Write(ref _problem, null);
                break;
            case ServiceKeyFileState.Absent:
                Volatile.Write(ref _references, new HashSet<string>(StringComparer.Ordinal));
                Volatile.Write(ref _problem, null);
                break;
            default:
                Volatile.Write(ref _references, new HashSet<string>(StringComparer.Ordinal));
                Volatile.Write(ref _problem, $"{Path.GetFileName(result.Path)} cannot be used because {result.Reason ?? "it could not be checked"}");
                break;
        }
    }

    private static ServiceKeyParse<HashSet<string>> ParseList(string encoded)
    {
        try
        {
            var text = Encoding.UTF8.GetString(Convert.FromBase64String(encoded));
            var set = new HashSet<string>(
                text.Split('\n', StringSplitOptions.RemoveEmptyEntries), StringComparer.Ordinal);
            return new ServiceKeyParse<HashSet<string>>(set, null);
        }
        catch (FormatException)
        {
            return new ServiceKeyParse<HashSet<string>>(null, "it does not hold a list of references");
        }
    }

    /// <summary>Whether <paramref name="reference"/> can be kept on a line of the list: a reference and nothing that breaks the line.</summary>
    internal static bool IsStorable(string? reference) =>
        DarlingSecretSource.IsReference(reference) && reference!.IndexOfAny(['\r', '\n', '\0']) < 0;

    /// <summary>
    /// Puts <paramref name="references"/> on the list in <paramref name="directory"/> (the file is made when there is none) and returns how many
    /// were new. An error is returned as text and nothing is written. A list that is not trusted is not read or replaced.
    /// </summary>
    internal static (int Added, string? Error) Add(string directory, IEnumerable<string> references, ILogger logger)
    {
        var wanted = references.Where(IsStorable).Distinct(StringComparer.Ordinal).ToList();
        if (wanted.Count == 0)
        {
            return (0, null);
        }

        var load = DarlingServiceKeyFile.Load(directory, Spec, generate: null, createDirectory: false, logger);
        HashSet<string> current;
        switch (load.State)
        {
            case ServiceKeyFileState.Loaded:
                current = load.Key!;
                break;
            case ServiceKeyFileState.Absent:
                current = new HashSet<string>(StringComparer.Ordinal);
                break;
            default:
                return (0, $"the approved list {load.Path} cannot be used because {load.Reason ?? "it could not be checked"}");
        }

        var fresh = wanted.Where(r => !current.Contains(r)).ToList();
        if (fresh.Count == 0)
        {
            return (0, null);
        }

        var all = new HashSet<string>(current, StringComparer.Ordinal);
        all.UnionWith(fresh);
        return Write(directory, all, replaceExisting: load.State == ServiceKeyFileState.Loaded, logger) is { } error
            ? (0, error)
            : (fresh.Count, null);
    }

    private static string? Write(string directory, HashSet<string> all, bool replaceExisting, ILogger logger)
    {
        var result = DarlingServiceKeyFile.Establish(
            directory, Spec,
            () => new ServiceKeyGeneration<HashSet<string>>(all, Encoding.UTF8.GetBytes(string.Join('\n', all.OrderBy(r => r, StringComparer.Ordinal)))),
            logger, replaceExisting);
        return result.State == ServiceKeyFileState.Generated
            ? null
            : $"the approved list {result.Path} was not written: {result.Reason ?? "it could not be checked"}";
    }

    /// <summary>The references the three password slots of the registry hold now (#11725), for the first-start seed.</summary>
    private const string StoredReferencesSql = @"
SELECT DISTINCT r
  FROM (SELECT encrypted_password AS r FROM config.config_monitored_servers
        UNION ALL SELECT remediation_encrypted_password FROM config.config_monitored_servers
        UNION ALL SELECT hypothetical_index_encrypted_password FROM config.config_monitored_servers) AS slots
 WHERE r LIKE 'env:%' OR r LIKE 'file:%'
 ORDER BY r";

    /// <summary>
    /// The first start of a build with the list: with no file, makes one from the references the registry holds, one log line each, so a
    /// server that connected yesterday connects today (#11725). A file that is there is left as it is. Never throws.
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

            var stored = new List<string>();
            await using (var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Startup, ct))
            await using (var command = new NpgsqlCommand(StoredReferencesSql, connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    stored.Add(reader.GetString(0));
                }
            }

            var seeded = new HashSet<string>(stored.Where(IsStorable), StringComparer.Ordinal);
            if (Write(directory, seeded, replaceExisting: false, logger) is { } error)
            {
                logger.LogWarning("The list of approved secret references could not be made, so a stored env: or file: reference is refused until it is approved ({Error}) (#11725)", error);
                return;
            }

            foreach (var reference in seeded.OrderBy(r => r, StringComparer.Ordinal))
            {
                logger.LogInformation("Approved the stored secret reference {Reference} on the first start with the approved list (#11725)", reference);
            }

            logger.LogInformation("Made the list of approved secret references with {Count} reference(s) the registry already held (#11725)", seeded.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("The list of approved secret references was not seeded ({Message}), so a stored env: or file: reference is refused until it is approved (#11725)", ex.Message);
        }
    }

    /// <summary>Sets <see cref="Current"/> for the service, after seeding on a first start. Never throws.</summary>
    internal static async Task StartForServiceAsync(
        DarlingConfig config, string configPath, NpgsqlDataSource postgres, ILogger logger, CancellationToken ct)
    {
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
