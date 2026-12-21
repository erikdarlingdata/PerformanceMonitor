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
    /// Reads a trusted existing role credential, or generates a password in memory (<see cref="PersistGeneratedRoleCredentials"/> writes it).
    /// A role password can always be re-asserted, so an untrusted-owned file is removed and replaced. A trusted file has its ACL restored.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static RoleCredential ReadOrGenerateRoleCredential(
        string credentialPath, string roleName, bool allowInteractiveRead, ILogger logger, Func<string, bool> isTrustedOwner)
    {
        if (File.Exists(credentialPath) && isTrustedOwner(credentialPath))
        {
            var existing = DarlingSecrets.Unprotect(File.ReadAllText(credentialPath).Trim());

            /* Re-harden every start (self-healing): admin/viewer are additionally readable by the operator group
               (whose members' Viewer reads them); mcp is NOT (SYSTEM + Administrators + service account only —
               the in-service MCP host reads it, never an interactive user). */
            TryHardenRoleCredential(credentialPath, allowInteractiveRead, logger);
            return new RoleCredential(credentialPath, roleName, existing, allowInteractiveRead, generated: false);
        }

        if (File.Exists(credentialPath))
        {
            /* A role credential owned by an arbitrary local user would feed the
               caller's ALTER ROLE … PASSWORD re-assert a password that account chose. Discard it, and do it
               now: if the batch then fails, the hosts must find no file, not this one. */
            logger.LogWarning(
                "The managed '{Role}' credential {File} is not owned by a trusted principal — discarding and regenerating it.",
                roleName, Path.GetFileName(credentialPath));
            TryDelete(credentialPath, logger);
        }

        return new RoleCredential(
            credentialPath, roleName, DarlingManagedPostgres.GeneratePassword(), allowInteractiveRead, generated: true);
    }

    /// <summary>
    /// Writes each credential <see cref="ReadOrGenerateRoleCredential"/> generated, after the batch that set its password commits. Every file
    /// is attempted, then one exception names the failures so the caller retries with a new password for the missing ones.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static void PersistGeneratedRoleCredentials(IReadOnlyList<RoleCredential> credentials, ILogger logger)
    {
        List<string>? failures = null;
        foreach (var credential in credentials)
        {
            if (!credential.Generated)
            {
                continue;
            }

            try
            {
                PersistRoleCredential(credential);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                (failures ??= new List<string>()).Add($"{credential.Role} ({Path.GetFileName(credential.FilePath)}: {ex.Message})");
                continue;
            }

            logger.LogInformation(
                "Generated the managed '{Role}' role credential ({File})", credential.Role, Path.GetFileName(credential.FilePath));

            /* Verified after the write, as for every role credential: attempting a harden is not evidence. */
            TryHardenRoleCredential(credential.FilePath, credential.AllowInteractiveRead, logger);
        }

        if (failures is not null)
        {
            throw new IOException(
                "The role passwords were set, but a credential file could not be written, so the web and MCP hosts "
                + "cannot use that role until a later attempt writes it: " + string.Join("; ", failures));
        }
    }

    /// <summary>
    /// Writes one role credential as <see cref="PersistComposeCredential"/> does: created with its ACL applied
    /// (<see cref="DarlingFileSecurity.CreateHardenedFile"/>), then renamed over the real name, so a poller sees no file or the whole one.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private static void PersistRoleCredential(RoleCredential credential)
    {
        var temporary = credential.FilePath + ".tmp";
        var moved = false;
        try
        {
            /* A leftover from an attempt that died mid-write: the create refuses an existing file. */
            File.Delete(temporary);
            using (var stream = DarlingFileSecurity.CreateHardenedFile(temporary, credential.AllowInteractiveRead))
            using (var writer = new StreamWriter(stream, new System.Text.UTF8Encoding(encoderShouldEmitUTF8Identifier: false)))
            {
                writer.Write(DarlingSecrets.Protect(credential.Password));
                FlushToDisk(writer, stream);
            }

            File.Move(temporary, credential.FilePath, overwrite: true);
            moved = true;
        }
        finally
        {
            if (!moved)
            {
                try
                {
                    File.Delete(temporary);
                }
                catch (Exception cleanup) when (cleanup is IOException or UnauthorizedAccessException)
                {
                    /* Best effort: the next attempt deletes it first. */
                }
            }
        }
    }

    /// <summary>One managed role's credential for this start: the password, where its file is (or will be), and
    /// whether the password was generated here and still has to be written. A class, not a record, so no generated
    /// <c>ToString</c> can put the password in a log line.</summary>
    internal sealed class RoleCredential
    {
        public RoleCredential(string filePath, string role, string password, bool allowInteractiveRead, bool generated)
        {
            FilePath = filePath;
            Role = role;
            Password = password;
            AllowInteractiveRead = allowInteractiveRead;
            Generated = generated;
        }

        public string FilePath { get; }

        public string Role { get; }

        public string Password { get; }

        public bool AllowInteractiveRead { get; }

        public bool Generated { get; }
    }

    /// <summary>Best-effort restrictive ACL on a role credential; a failure is logged loud, not fatal — and the
    /// RESULT is verified afterwards, because attempting a harden is not evidence the secret is protected.</summary>
    [SupportedOSPlatform("windows")]
    private static void TryHardenRoleCredential(string path, bool allowInteractiveRead, ILogger logger)
    {
        try
        {
            DarlingFileSecurity.HardenFile(path, allowInteractiveRead);
        }
        /* Filtered like every other catch in this file. HardenFile takes no CancellationToken so a
           cancellation cannot reach here today; the filter is what keeps the rule uniform, and a
           shutdown must never be reported to an operator as an ACL failure they should go fix. */
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, 
                "Could not restrict the ACL on {Path}{Detail} ({Message}). If the owner is not this service, the " +
                "re-ACL can never succeed — it needs ownership or FullControl — so restarting will not clear this; " +
                "grant the service account FullControl or make it the owner.",
                path, DarlingFileSecurity.DescribeOwnerAndExposure(path), ex.Message);
        }

        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(path))
        {
            logger.LogCritical(
                "{Path} is READABLE by ordinary local users{Detail}. It holds this role's password as a " +
                "machine-scoped DPAPI blob, which any local process can decrypt — so read access to this file IS " +
                "the login. Remove the inherited read access.",
                path, DarlingFileSecurity.DescribeOwnerAndExposure(path));
        }
    }

    private static void TryDelete(string path, ILogger logger)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogError(
                "Could not delete the untrusted credential file {Path} ({Message}) — remove it by hand so a fresh one can be generated.",
                path, ex.Message);
        }
    }

}
