/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingManagedRoles
{
    /// <summary>
    /// Where the compose store keeps the role passwords the service generates (#3914). A fixed path: the Dockerfile creates it owner-only and
    /// the compose file mounts the <c>darling-credentials</c> volume on it. Without the volume the files regenerate and are re-asserted. The
    /// Windows branch exists for the live tests.
    /// </summary>
    public static string ComposeStoreCredentialDirectory => OperatingSystem.IsWindows()
        ? Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
            "PerformanceMonitorDarling", "compose-credentials")
        : "/var/lib/darling/credentials";

    /// <summary>The mount point of the compose distribution's credential volume (#8141).</summary>
    internal const string ComposeCredentialVolumeRoot = "/var/lib/darling";

    /// <summary>
    /// The command that gives the credential file or directory at <paramref name="path"/> to <paramref name="userId"/> (#8141). Inside the
    /// compose volume only the container reaches the files, so it is a one-off root container that chowns the volume. Elsewhere it is a
    /// recursive chown.
    /// </summary>
    internal static string CredentialOwnershipFix(uint userId, string path)
    {
        var u = userId.ToString(CultureInfo.InvariantCulture);
        return path == ComposeCredentialVolumeRoot || path.StartsWith(ComposeCredentialVolumeRoot + "/", StringComparison.Ordinal)
            ? $"{ComposeVolumeOwnershipCommand(userId)} "
                + "(on Kubernetes, run the one-off root Job under Container user in docs/darling/security.md instead)"
            : $"chown -R {u}:{u} '{path}'";
    }

    /// <summary>The one-off root compose container that gives the whole credential volume to <paramref name="userId"/>
    /// (#8141), as docs/darling/security.md gives it.</summary>
    internal static string ComposeVolumeOwnershipCommand(uint userId)
    {
        var u = userId.ToString(CultureInfo.InvariantCulture);
        return $"docker compose run --rm --no-deps --user 0 --entrypoint chown darling -R {u}:{u} {ComposeCredentialVolumeRoot}";
    }

    /// <summary>The image's own user, <c>$APP_UID</c> of the .NET base image, which owns the image's /var/lib/darling (#8141).</summary>
    internal const uint ImageUserId = 1654;

    /// <summary>
    /// Advice for a service that is neither root nor the image's user and finds a compose credential path owned by the image's user (#8141:
    /// <c>user:</c> set to another uid, or OpenShift's random one). With nothing mounted at /var/lib/darling that is the image's own directory,
    /// and a one-off container's chown does not persist, so run as the image's user or mount a volume. Null when it is not this case.
    /// </summary>
    internal static string? ImageOwnedCredentialAdvice(uint userId, string path, uint ownerUserId)
    {
        if (ownerUserId != ImageUserId || userId == ImageUserId || userId == 0
            || (path != ComposeCredentialVolumeRoot && !path.StartsWith(ComposeCredentialVolumeRoot + "/", StringComparison.Ordinal)))
        {
            return null;
        }

        var image = ImageUserId.ToString(CultureInfo.InvariantCulture);
        return $"run the service as user {image}, or mount a volume at {ComposeCredentialVolumeRoot} "
            + $"(or {ComposeCredentialVolumeRoot}/credentials) and recreate the container (docker compose up -d); "
            + $"with nothing mounted at {ComposeCredentialVolumeRoot} this is the image's own directory, and a chown in a "
            + "one-off container changes only that container, so the next start refuses again; "
            + $"a new named volume starts owned by user {image}, so then, as for a volume already mounted there, "
            + $"run: {CredentialOwnershipFix(userId, path)}";
    }

    /// <summary>The compose store's credential file for <paramref name="role"/>: the managed file's name without
    /// the <c>.dpapi</c> extension, because it holds the password itself (#3914).</summary>
    public static string ComposeStoreCredentialFileName(string role) => $"pg-{role}-credential";

    /// <summary>
    /// The login, the three role names and the cluster's other databases, read in one statement before anything is written (#3914). oid 10 is
    /// <c>BOOTSTRAP_SUPERUSERID</c>. The other databases exclude the store's own, <c>postgres</c> and the templates (<c>template0</c> and
    /// <c>template1</c> by name in case either lost <c>datistemplate</c>), because roles are cluster-wide.
    /// </summary>
    internal const string ComposeStoreFactsSql = @"
SELECT
    u.rolname::text,
    pg_catalog.current_database()::text,
    (u.oid = 10 AND u.rolsuper),
    c.rolname::text,
    pg_catalog.shobj_description(c.oid, 'pg_authid'),
    (
        SELECT
            pg_catalog.array_agg(d.datname::text ORDER BY d.datname)
        FROM pg_catalog.pg_database AS d
        WHERE d.datname NOT IN (pg_catalog.current_database(), 'postgres', 'template0', 'template1')
        AND   NOT d.datistemplate
    )
FROM pg_catalog.pg_roles AS u
LEFT JOIN pg_catalog.pg_roles AS c
    ON c.rolname = ANY ($1)
WHERE u.rolname = current_user";

    private static async Task<ComposeStoreFacts> ReadComposeStoreFactsAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ComposeStoreFactsSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        command.Parameters.AddWithValue(new[] { DarlingManagedPostgres.AdminRoleName, DarlingManagedPostgres.ViewerRoleName, DarlingManagedPostgres.WebRoleName, DarlingManagedPostgres.McpRoleName });

        string? login = null;
        string? database = null;
        var bootstrapSuperuser = false;
        var markers = new Dictionary<string, string?>(StringComparer.Ordinal);
        IReadOnlyList<string> otherDatabases = Array.Empty<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            login = reader.GetString(0);
            database = reader.GetString(1);
            bootstrapSuperuser = reader.GetBoolean(2);
            if (!reader.IsDBNull(3))
            {
                markers[reader.GetString(3)] = reader.IsDBNull(4) ? null : reader.GetString(4);
            }

            /* array_agg over no rows is NULL, not an empty array. */
            otherDatabases = reader.IsDBNull(5) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(5);
        }

        if (login is null || database is null)
        {
            throw new InvalidOperationException("The store did not report the login this service connects as.");
        }

        return new ComposeStoreFacts(login, database, bootstrapSuperuser, markers, otherDatabases);
    }

    /// <summary>
    /// Why the service must NOT provision roles on this store, or null when it may (#3914). Pure. The reason reaches the web and MCP hosts'
    /// startup warning, so it is written for the operator.
    /// </summary>
    internal static string? RefuseComposeStore(ComposeStoreFacts facts)
    {
        ArgumentNullException.ThrowIfNull(facts);

        if (!facts.BootstrapSuperuser)
        {
            return $"The service logs in to this store as '{facts.Login}', which is not the store's bootstrap superuser (the role initdb created, POSTGRES_USER in the compose file), so the store is not treated as the service's own and no roles were created on it.";
        }

        /* The bootstrap superuser alone does not make a cluster the compose store: a container that logs in to an
           operator's own cluster as its bootstrap superuser (postgres, say) passes that test too. The compose store's
           image creates one database and the service owns the cluster, so any other database means someone else's
           cluster, and roles are cluster-wide: provisioning there would put admin/viewer/mcp on everything it
           serves. */
        if (facts.OtherDatabases.Count > 0)
        {
            return $"This cluster also holds {DescribeOtherDatabases(facts.OtherDatabases)} that the service does not own, so it is not treated as the service's own and no roles were created on it.";
        }

        /* The two names reach the batch as quoted identifiers; a control character is legal inside one but has
           no business in a store the service provisions, and refusing it keeps every name the batch carries
           printable. */
        if (facts.Login.Any(char.IsControl) || facts.Database.Any(char.IsControl))
        {
            return "The store's login or database name contains a control character, so the service did not provision roles on it.";
        }

        var foreign = facts.ExistingRoleMarkers
            .Where(role => !string.Equals(role.Value, ComposeStoreRoleMarker, StringComparison.Ordinal))
            .OrderBy(role => role.Key, StringComparer.Ordinal)
            .Select(role => $"'{role.Key}' ({DescribeForeignRoleMarker(role.Value)})")
            .ToList();
        if (foreign.Count > 0)
        {
            var one = foreign.Count == 1;
            return $"This store already has {(one ? "a role" : "roles")} {string.Join(" and ", foreign)} that the service did not create on it, so it leaves {(one ? "it" : "them")} alone rather than re-key {(one ? "its password" : "their passwords")}. Drop or rename {(one ? "it" : "them")} to have the service provision its own.";
        }

        return null;
    }

    /// <summary>True when a refusal from <see cref="RefuseComposeStore"/> names <paramref name="role"/> as a role it found that the service did not create.</summary>
    internal static bool RefusalNamesForeignRole(string? refusal, string role) =>
        refusal is not null && refusal.Contains($"'{role}' (", StringComparison.Ordinal);

    private static string DescribeForeignRoleMarker(string? marker) => marker switch
    {
        RoleMarker => "created by provision-roles.sql",
        null => "not created by Darling",
        _ => $"comment '{marker}'",
    };

    /// <summary>How many of the cluster's other databases a refusal names before it counts the rest.</summary>
    internal const int OtherDatabasesNamed = 3;

    /// <summary>"the database 'a'", "the databases 'a' and 'b'", "the databases 'a', 'b', 'c' and 2 more". A
    /// control character in a name is shown as '?', so a name cannot forge a line in the log it is written to.</summary>
    private static string DescribeOtherDatabases(IReadOnlyList<string> names)
    {
        var shown = names
            .Take(OtherDatabasesNamed)
            .Select(name => "'" + new string(name.Select(c => char.IsControl(c) ? '?' : c).ToArray()) + "'")
            .ToList();
        var more = names.Count - shown.Count;
        var list = more > 0
            ? $"{string.Join(", ", shown)} and {more.ToString(CultureInfo.InvariantCulture)} more"
            : shown.Count == 1
                ? shown[0]
                : $"{string.Join(", ", shown.Take(shown.Count - 1))} and {shown[^1]}";

        return (names.Count == 1 ? "the database " : "the databases ") + list;
    }

    /// <summary>
    /// The compose store's credential for <paramref name="role"/>: the trusted file's password, or a generated one that
    /// <see cref="PersistComposeCredential"/> writes after the batch commits (#3914). An untrusted file is discarded rather than read, because
    /// a password someone else could have written would be re-asserted. With <paramref name="readFile"/> false the file is not looked at.
    /// </summary>
    private static ComposeCredential ReadOrGenerateComposeCredential(string directory, string role, bool readFile, ILogger logger)
    {
        if (readFile)
        {
            var path = Path.Combine(directory, ComposeStoreCredentialFileName(role));
            if (ReadTrustedComposeCredentialFile(path, out var untrusted) is { } password)
            {
                return new ComposeCredential(role, password, generated: false);
            }

            if (untrusted is not null)
            {
                logger.LogWarning(
                    "The compose store's '{Role}' credential {File} is not trusted ({Reason}) — discarding it; a new password is generated and re-asserted on the role.",
                    role, path, untrusted);
                TryDelete(path, logger);
            }
        }

        return new ComposeCredential(role, DarlingManagedPostgres.GeneratePassword(), generated: true);
    }

    /// <summary>
    /// The password a web or MCP host connects with when this start did NOT provision the compose store's roles (#3914): refused, failed, or a
    /// collector that stood down first. A credential file is written only after its batch committed, so a trusted file is a login its role
    /// accepted. Trust comes from the worker's checks (<see cref="PrepareComposeCredentialDirectory"/>, then
    /// <see cref="UntrustedComposeCredentialReason"/>). It writes nothing, so a planted file can at worst give a login the store refuses. The
    /// one removal is the directory check's (#4004): a directory found open to other users' writes loses every file it holds.
    /// </summary>
    /// <returns>The password, or why there is none this surface can use.</returns>
    internal static EarlierComposeCredential ReadEarlierComposeCredential(string directory, string role, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(logger);

        var file = ComposeStoreCredentialFileName(role);
        try
        {
            if (!Directory.Exists(directory) && new DirectoryInfo(directory).LinkTarget is null)
            {
                return EarlierComposeCredential.None($"{directory} does not exist");
            }

            var trust = PrepareComposeCredentialDirectory(directory, create: false, logger);
            if (trust.Distrust is { } distrust)
            {
                return EarlierComposeCredential.None($"the credentials directory {directory} is not trusted ({distrust})");
            }

            var path = Path.Combine(directory, file);
            if (ReadTrustedComposeCredentialFile(path, out var untrusted) is { } password)
            {
                return EarlierComposeCredential.Trusted(password);
            }

            if (untrusted is not null)
            {
                return EarlierComposeCredential.None($"{path} is not trusted ({untrusted})");
            }

            /* #8141: a file in a directory the service cannot list reads as absent; say so, never "does not exist". */
            return EarlierComposeCredential.None(DarlingServiceKeyFile.UnreadableDirectoryReason(directory) is { } unreadable
                ? $"{path} could not be looked for: {unreadable}"
                : $"{path} does not exist");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return EarlierComposeCredential.None($"{file} could not be read ({ex.Message})");
        }
    }

    /// <summary>
    /// A trusted credential file's password (#3914), or null: <paramref name="untrusted"/> then says why, or is null when there is no file.
    /// Deletes nothing.
    /// </summary>
    private static string? ReadTrustedComposeCredentialFile(string path, out string? untrusted)
    {
        /* LinkTarget before Exists: File.Exists follows a link, so a dangling one reads as "no file"; and a
           directory at the path is not a FileInfo that exists. */
        var info = new FileInfo(path);
        if (info.LinkTarget is null && !info.Exists && !Directory.Exists(path))
        {
            untrusted = null;
            return null;
        }

        untrusted = UntrustedComposeCredentialReason(info);
        if (untrusted is not null)
        {
            return null;
        }

        var password = File.ReadAllText(path).Trim();
        if (password.Length > 0)
        {
            return password;
        }

        untrusted = "it holds no password";
        return null;
    }

    /// <summary>
    /// Why a compose-store credential file cannot be trusted, or null (#3914). It must be a regular file (not a link, directory, device, pipe
    /// or socket) that no one else can reach: no group or other bits on Unix, and on Windows owned by a trusted principal
    /// (<see cref="DarlingFileSecurity.IsTrustedOwner"/>) and not readable by ordinary users
    /// (<see cref="DarlingFileSecurity.IsReadableByOrdinaryUsers"/>). A plaintext password others could read may already be theirs, so the
    /// file is regenerated, not re-hardened.
    ///
    /// <para>On Unix this checks the mode, not the owner, so another user's 0600 file passes. The directory keeps others from creating one:
    /// <see cref="PrepareComposeCredentialDirectory"/> sets it owner-only and distrusts it when it cannot. A bind mount another host user can
    /// write to is outside what these checks see.</para>
    /// </summary>
    internal static string? UntrustedComposeCredentialReason(FileInfo info)
    {
        if (info.LinkTarget is not null)
        {
            return "it is a symbolic link";
        }

        if (Directory.Exists(info.FullName))
        {
            return "it is a directory";
        }

        /* A device, a pipe and a socket all stat at size 0, so the size turns them away before anything opens
           them: reading a pipe that has no writer would block the start forever. */
        if (info.Length == 0)
        {
            return "it is empty, or not a regular file";
        }

        if (OperatingSystem.IsWindows())
        {
            if (!DarlingFileSecurity.IsTrustedOwner(info.FullName))
            {
                return "it is not owned by SYSTEM, Administrators or the service account";
            }

            return DarlingFileSecurity.IsReadableByOrdinaryUsers(info.FullName)
                ? "ordinary local users can read it"
                : null;
        }

        var mode = File.GetUnixFileMode(info.FullName);
        return (mode & GroupOrOtherAccess) == 0 ? null : $"its mode {Octal(mode)} gives other users access";
    }

    /// <summary>
    /// Why the service must not start collecting with the credentials directory at <paramref name="directory"/> (#8141): another user owns
    /// it, or its owner cannot be read because a parent cannot be searched. One sentence with the path, both users and the fixing command, and
    /// no exception text because it reaches the ping body. Null when there is nothing to refuse.
    /// </summary>
    internal static ComposeCredentialDirectoryRefusal? ComposeCredentialDirectoryOwnershipRefusal(string directory)
    {
        if (ComposeCredentialDirectoryGuard.Current.UnixModes is not { } modes || modes.EffectiveUserId == 0)
        {
            return null;
        }

        var euid = modes.EffectiveUserId;
        UnixFileOwner? owner;
        try
        {
            owner = modes.OwnerOf(directory);
        }
        catch (UnauthorizedAccessException)
        {
            return new ComposeCredentialDirectoryRefusal(directory, euid, null);
        }
        catch (Exception ex) when (ex is IOException or PlatformNotSupportedException)
        {
            // Cannot tell who owns it: not a reason to stop the start.
            return null;
        }

        if (owner is not { } found)
        {
            return null;
        }

        /* The service's own directory is never refused, even one it cannot list (and CanList, which can throw, is never
           asked here): PrepareComposeCredentialDirectory sets it owner-only again, which a chown would not fix. */
        return found.UserId != euid
            ? new ComposeCredentialDirectoryRefusal(directory, euid, found.UserId)
            : null;
    }

    /// <summary>
    /// Sets the compose store's credentials directory owner-only again before any file in it is read, and says what the service may do with
    /// it this start (#3914). A symbolic link is never followed. Unix: 0700 is re-applied and read back
    /// (<see cref="JudgeComposeCredentialDirectory"/>), and a directory found open to other users' writes has every file the service reads
    /// removed first (<see cref="DiscardWhatOthersCouldHavePut"/>, #4004), under the lock all callers share
    /// (<see cref="ComposeCredentialDirectoryGuard"/>). Never throws: a directory that cannot be created or checked is one nothing is read
    /// from or written to. <paramref name="create"/> makes a missing directory, and only the worker passes it.
    /// </summary>
    internal static ComposeCredentialDirectoryTrust PrepareComposeCredentialDirectory(string directory, bool create, ILogger logger)
    {
        try
        {
            var info = new DirectoryInfo(directory);
            if (info.LinkTarget is not null)
            {
                return new ComposeCredentialDirectoryTrust("it is a symbolic link", MayWrite: false);
            }

            if (!info.Exists && !create)
            {
                return new ComposeCredentialDirectoryTrust(null, MayWrite: false);
            }

            var guard = ComposeCredentialDirectoryGuard.Current;
            if (guard.UnixModes is { } modes)
            {
                /* #4004 review, round 2: the look, the chmod and the discard below are one step for every caller in
                   this process (role provisioning, a host's earlier-credential read, the log-hash key's load), so no
                   caller can find the directory owner-only between the chmod and the discard and read a file that
                   was about to go. */
                lock (guard.Gate)
                {
                    if (!info.Exists)
                    {
                        modes.CreateOwnerOnly(directory);
                    }

                    var before = modes.Get(directory);
                    try
                    {
                        modes.Set(directory, OwnerOnlyDirectory);
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        /* Neither its owner nor root: a rootless container on someone else's bind mount. The mode
                           read back below decides. */
                        logger.LogDebug("Could not set {Directory} to owner-only: {Message}", directory, ex.Message);
                    }

                    var verdict = JudgeComposeCredentialDirectory(before, modes.Get(directory));
                    if (verdict.Distrust is not { } wasOpen || !verdict.MayWrite)
                    {
                        /* A directory this process found open and could not empty stays refused to every later caller
                           this start, though it now reads owner-only, so "nothing in it is used this start" holds for
                           all of them. The next start trusts it, so what was left must not pass for a credential then:
                           a password key that could not be moved aside leaves an empty file at its quarantine name (so
                           its load refuses on every start), and a directory at a credential's name is read by nothing. */
                        return verdict.Distrust is null && guard.LeftBehind(directory) is { } leftBehind
                            ? new ComposeCredentialDirectoryTrust(leftBehind, MayWrite: false)
                            : verdict;
                    }

                    return DiscardWhatOthersCouldHavePut(directory, wasOpen, guard, logger);
                }
            }

            if (OperatingSystem.IsWindows())
            {
                if (!info.Exists)
                {
                    Directory.CreateDirectory(directory);
                    try
                    {
                        DarlingFileSecurity.HardenDirectory(directory, allowInteractiveTraverse: false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        return new ComposeCredentialDirectoryTrust(
                            $"it could not be restricted to SYSTEM, Administrators and the service account ({ex.Message})", MayWrite: false);
                    }
                }

                return new ComposeCredentialDirectoryTrust(null, MayWrite: true);
            }

            /* Unreachable: every platform but Windows has Unix modes. */
            return new ComposeCredentialDirectoryTrust("this platform has no way to check it", MayWrite: false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new ComposeCredentialDirectoryTrust($"it could not be created or checked ({ex.Message})", MayWrite: false);
        }
    }

    /// <summary>
    /// The Unix credentials-directory verdict, pure so each arm is pinned without a Linux box (#3914).
    /// <paramref name="before"/> is the mode the directory was found with, <paramref name="after"/> its mode once the service set it to 0700.
    /// Still reachable by other users afterwards (a filesystem that ignores Unix modes): nothing is read or written there. Writable by other
    /// users BEFORE: a planted 0600 file passes <see cref="UntrustedComposeCredentialReason"/> (it cannot see the owner), so
    /// <see cref="PrepareComposeCredentialDirectory"/> removes every file (#4004).
    /// </summary>
    internal static ComposeCredentialDirectoryTrust JudgeComposeCredentialDirectory(UnixFileMode before, UnixFileMode after)
    {
        if ((after & GroupOrOtherAccess) != 0)
        {
            return new ComposeCredentialDirectoryTrust(
                $"its mode is still {Octal(after)} after the service set it to owner-only, which a filesystem that ignores Unix modes does",
                MayWrite: false);
        }

        if ((before & (UnixFileMode.GroupWrite | UnixFileMode.OtherWrite)) != 0)
        {
            return new ComposeCredentialDirectoryTrust(
                $"its mode was {Octal(before)}, which let other users put files in it until the service set it to owner-only this start",
                MayWrite: true);
        }

        return new ComposeCredentialDirectoryTrust(null, MayWrite: true);
    }

    private static string[] BuildCredentialDirectoryFileNames()
    {
        var names = new List<string>
        {
            ComposeStoreCredentialFileName(DarlingManagedPostgres.AdminRoleName),
            ComposeStoreCredentialFileName(DarlingManagedPostgres.ViewerRoleName),
            ComposeStoreCredentialFileName(DarlingManagedPostgres.McpRoleName),
            ComposeStoreCredentialFileName(DarlingManagedPostgres.WebRoleName),
            DarlingLogHashKeyFile.UnixFileName,
            DarlingLogHashKeyFile.WindowsFileName,
        };
        return names.SelectMany(name => new[] { name, name + ".tmp" })
            .Concat(PasswordKeyNames.Select(name => name + ".tmp"))
            .ToArray();
    }

    /// <summary>The password key's file name on each platform (#5366). The directory check does not remove these when it
    /// finds the directory open: it renames what is at them to the quarantine name
    /// (<see cref="DarlingPasswordKeyFile.QuarantineSuffix"/>), so the key's load can say so, on this start and every
    /// later one, and the caller can check the key against what it published.</summary>
    internal static IReadOnlyList<string> PasswordKeyNames =>
        [DarlingPasswordKeyFile.UnixFileName, DarlingPasswordKeyFile.WindowsFileName];

    /// <summary>
    /// The directory was open to other users until this call set it owner-only (#4004), so any file in it could have been planted. Every entry
    /// at a name the service reads is removed NOW, before anything reads it, because the chmod is permanent and the next start trusts what is
    /// left. The password key cannot be regenerated, so it is renamed (<see cref="SetPasswordKeyAside"/>) and later starts find it under its
    /// quarantine name until its owner accepts or retires it (<see cref="DarlingPasswordKeyFile.Accept"/>,
    /// <see cref="DarlingPasswordKeyFile.Retire"/>).
    ///
    /// <para>Every name is tried, and the directory stays owner-only whatever is left, because stopping at the first entry that cannot be
    /// removed would let a directory planted there shield 0600 files planted at later names. A directory with contents is never removed (it is
    /// someone else's), and every reader refuses a directory at a credential's name. When anything is left, nothing in the directory is read or
    /// written this start (<see cref="ComposeCredentialDirectoryGuard.LeftBehind"/>) and the reason names every path to remove.</para>
    ///
    /// <para>A removed key is recorded on <paramref name="guard"/> (<see cref="ComposeCredentialDirectoryGuard.TakeDiscardedKey"/>).</para>
    /// </summary>
    private static ComposeCredentialDirectoryTrust DiscardWhatOthersCouldHavePut(
        string directory, string wasOpen, ComposeCredentialDirectoryGuard guard, ILogger logger)
    {
        var removed = new List<string>();
        var left = new List<string>();

        /* #5366: the password key is kept, not removed: whatever is at its name is renamed (never overwritten) to a name
           that says it was found while the directory was open, so the record is on disk and survives a restart. The live
           name is empty before the lock is released, and the key's load reads the kept file under its usual checks. */
        foreach (var name in PasswordKeyNames)
        {
            SetPasswordKeyAside(directory, name, guard, left, logger);
        }

        /* The password key is written through a temporary file with a name of its own each time (#5366): the ones a
           crashed write left are removed with the rest. */
        var names = new List<string>(CredentialDirectoryFileNames);
        foreach (var keyName in PasswordKeyNames)
        {
            try
            {
                names.AddRange(Directory.EnumerateFileSystemEntries(directory, keyName + DarlingServiceKeyFile.UniqueTemporaryInfix + "*")
                    .Select(Path.GetFileName)!);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                left.Add($"{Path.Combine(directory, keyName + DarlingServiceKeyFile.UniqueTemporaryInfix)}* (they could not be listed: {ex.Message})");
            }
        }

        foreach (var name in names)
        {
            var path = Path.Combine(directory, name);
            var info = new FileInfo(path);
            var isDirectory = info.LinkTarget is null && Directory.Exists(path);
            if (info.LinkTarget is null && !info.Exists && !isDirectory)
            {
                continue;
            }

            try
            {
                /* A symbolic link is removed itself, never followed. A directory only when it is empty: the delete is
                   not recursive, so nothing in someone else's tree is touched. */
                if (isDirectory)
                {
                    Directory.Delete(path, recursive: false);
                }
                else
                {
                    File.Delete(path);
                }

                removed.Add(name);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                left.Add($"{path} ({ex.Message})");
            }
        }

        if (removed.Contains(DarlingLogHashKeyFile.FileName, StringComparer.Ordinal))
        {
            guard.RecordDiscardedKey(directory, wasOpen);
        }

        if (removed.Count > 0)
        {
            logger.LogError(
                "The credentials directory {Directory} was open to other users until now ({Reason}), so its files could have been planted: {Files} discarded. Every role password removed is generated again and re-asserted on its role, and a removed log-hash key is generated again, which gives every log event stored from now on a new identity. Keep the directory owner-only (on Kubernetes, an fsGroup re-applied on every mount opens it again) so this does not repeat, and run one service per credentials volume (on Kubernetes, one replica with strategy: Recreate): a second one starting beside this one could read the directory between this start's chmod and this removal.",
                directory, wasOpen, string.Join(", ", removed));
        }

        if (left.Count > 0)
        {
            var reason = $"{wasOpen}, and {(left.Count == 1 ? "this entry at a credential's name" : "these entries at credentials' names")} could not be removed, so nothing in it is used this start: "
                + $"{string.Join("; ", left)}. Every other credential file there is removed and the directory stays owner-only, so remove {(left.Count == 1 ? "it" : "each of them")} and restart";
            logger.LogError("The credentials directory {Directory} is not trusted ({Reason}).", directory, reason);
            guard.RecordLeftBehind(directory, reason);
            return new ComposeCredentialDirectoryTrust(reason, MayWrite: false);
        }

        guard.RecordLeftBehind(directory, null);
        return new ComposeCredentialDirectoryTrust(null, MayWrite: true);
    }

    /// <summary>
    /// Renames whatever is at <paramref name="name"/> in <paramref name="directory"/> to the password key's quarantine name
    /// (<see cref="DarlingPasswordKeyFile.QuarantineSuffix"/>) with no overwrite (#5366): a file already there goes to the next free
    /// <c>name.discarded-N</c>. Nothing is deleted. On Unix a kept regular file is set to 0600 afterwards (a mount's group setting can add group
    /// bits), and a failure makes the load report it untrusted. An entry that cannot be moved is added to <paramref name="left"/>.
    /// </summary>
    private static void SetPasswordKeyAside(string directory, string name, ComposeCredentialDirectoryGuard guard, List<string> left, ILogger logger)
    {
        var path = Path.Combine(directory, name);
        var quarantine = path + DarlingPasswordKeyFile.QuarantineSuffix;
        var target = quarantine;
        var moveStarted = false;
        try
        {
            if (!DarlingServiceKeyFile.AnythingAt(path))
            {
                return;
            }

            for (var attempt = 1; DarlingServiceKeyFile.AnythingAt(target) && attempt < 1000; attempt++)
            {
                target = path + ".discarded-" + attempt.ToString(CultureInfo.InvariantCulture);
            }

            var regularFile = new FileInfo(path).LinkTarget is null && File.Exists(path);
            moveStarted = true;
            if (!regularFile && Directory.Exists(path) && new FileInfo(path).LinkTarget is null)
            {
                Directory.Move(path, target);
            }
            else
            {
                File.Move(path, target, overwrite: false);
            }

            moveStarted = false;
            if (regularFile && guard.UnixModes is { } modes)
            {
                SetKeptKeyOwnerOnly(modes, target, logger);
            }

            logger.LogWarning(
                "The password key at {Path} was found while the credentials directory {Directory} was open to other users, and is kept as {Kept} (#5366). It is not deleted, and the key's load checks it against the store before it is used.",
                path, directory, target);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
        {
            left.Add($"{path} (it could not be set aside as {Path.GetFileName(target)}: {ex.Message})");

            /* A move that failed leaves the key at its live name in a directory that is owner-only from now on, which the
               next start would trust and load with nothing to say it was found open (#5366). An empty file at the
               quarantine name makes every later load refuse (two names, or an empty key), however many starts follow. When
               the quarantine name was taken already, that file is the record and nothing is added. */
            if (moveStarted && target == quarantine)
            {
                try
                {
                    var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
                    if (!OperatingSystem.IsWindows())
                    {
                        options.UnixCreateMode = OwnerOnlyFile;
                    }

                    using var marker = new FileStream(quarantine, options);
                }
                catch (Exception markerEx) when (markerEx is IOException or UnauthorizedAccessException)
                {
                    logger.LogError("Could not leave a marker at {Path} for the password key that could not be set aside: {Message}", quarantine, markerEx.Message);
                }
            }
        }
    }

    /// <summary>
    /// Sets a kept password key to 0600 (#5366), but only a file that is the service's own with one name: as root, a chmod would otherwise
    /// change the mode of whatever file someone linked in while the directory was open. A file whose owner cannot be told is left alone, and
    /// the load reports it untrusted by its mode.
    /// </summary>
    private static void SetKeptKeyOwnerOnly(IUnixDirectoryModes modes, string target, ILogger logger)
    {
        try
        {
            if (DarlingServiceKeyFile.UnexpectedOwnerReason(target) is { } notOurs)
            {
                logger.LogDebug("Left {File} as it is: {Reason}", target, notOurs);
                return;
            }

            modes.Set(target, OwnerOnlyFile);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogDebug("Could not set {File} to owner-only: {Message}", target, ex.Message);
        }
    }

    private const UnixFileMode GroupOrOtherAccess =
        UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute
        | UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute;

    internal const UnixFileMode OwnerOnlyDirectory = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;

    internal const UnixFileMode OwnerOnlyFile = UnixFileMode.UserRead | UnixFileMode.UserWrite;

    /// <summary>A mode the way an operator types it, <c>0700</c>, rather than the enum's flag names.</summary>
    internal static string Octal(UnixFileMode mode) => "0" + Convert.ToString((int)mode, 8);

    /// <summary>
    /// Writes a generated compose-store credential (#3914), owner-only from the moment it exists: created 0600 on Unix, and created with its
    /// ACL applied on Windows (<see cref="DarlingFileSecurity.CreateHardenedFile"/>), then renamed over the old file so a reader never sees
    /// half of one. Best-effort: the role already has this start's password, so a failure costs a re-assert on the next start. The directory
    /// is the caller's (<see cref="PrepareComposeCredentialDirectory"/>).
    /// </summary>
    private static void PersistComposeCredential(string directory, ComposeCredential credential, ILogger logger)
    {
        var path = Path.Combine(directory, ComposeStoreCredentialFileName(credential.Role));
        var temporary = path + ".tmp";
        try
        {
            File.Delete(temporary);
            if (OperatingSystem.IsWindows())
            {
                using (var stream = DarlingFileSecurity.CreateHardenedFile(temporary, allowInteractiveRead: false))
                using (var writer = new StreamWriter(stream))
                {
                    writer.Write(credential.Password);
                    FlushToDisk(writer, stream);
                }

                if (DarlingFileSecurity.IsReadableByOrdinaryUsers(temporary))
                {
                    DarlingFileSecurity.HardenFile(temporary, allowInteractiveRead: false);
                    if (DarlingFileSecurity.IsReadableByOrdinaryUsers(temporary))
                    {
                        throw new InvalidOperationException(
                            "ordinary local users can read it even after it was created owner-only and hardened again"
                            + DarlingFileSecurity.DescribeOwnerAndExposure(temporary));
                    }
                }
            }
            else
            {
                using var stream = new FileStream(temporary, new FileStreamOptions
                {
                    Mode = FileMode.CreateNew,
                    Access = FileAccess.Write,
                    UnixCreateMode = OwnerOnlyFile,
                });
                using var writer = new StreamWriter(stream);
                writer.Write(credential.Password);
                FlushToDisk(writer, stream);
            }

            File.Move(temporary, path, overwrite: true);
            logger.LogInformation(
                "Generated the compose store's '{Role}' role credential ({File})", credential.Role, path);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, 
                "Could not write the compose store's '{Role}' credential {File} ({Message}). The role has this start's password; the next start generates a new one and re-asserts it.",
                credential.Role, path, ex.Message);
            try
            {
                File.Delete(temporary);
            }
            catch (Exception cleanup) when (cleanup is IOException or UnauthorizedAccessException)
            {
                logger.LogDebug("Could not remove {File}: {Message}", temporary, cleanup.Message);
            }
        }
    }

    /// <summary>
    /// Puts what <paramref name="writer"/> wrote on the disk before its file is renamed into place (#4004). A rename can reach the disk before
    /// its data, so a power loss could leave a zero-length file where a good one was.
    /// </summary>
    internal static void FlushToDisk(StreamWriter writer, FileStream stream)
    {
        writer.Flush();
        stream.Flush(flushToDisk: true);
    }

    /// <summary>One role's compose-store password and whether it was generated this start (#3914). A class, not
    /// a record, so no generated <c>ToString</c> can put the password in a log line.</summary>
    private sealed class ComposeCredential
    {
        public ComposeCredential(string role, string password, bool generated)
        {
            Role = role;
            Password = password;
            Generated = generated;
        }

        public string Role { get; }

        public string Password { get; }

        public bool Generated { get; }
    }

}
