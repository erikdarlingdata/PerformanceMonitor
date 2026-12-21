/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Whether a missing managed-store credential means "nobody has started the service yet" or "a bootstrap already ran and failed"
/// (#2197). Starting a service whose bootstrap failed just fails it again, so the two want opposite advice (#2185).
///
/// <para>The evidence is only the store's own files, under or beside <c>postgres.dataDirectory</c>. The service's log directory
/// is machine-global: a box that has monitored for a year has it, so a new second store would be told its bootstrap failed.
/// Absent evidence reads as "no evidence", never "the service has never run", so the first-run branch still carries one sentence
/// for the operator who has started it.</para>
/// </summary>
/* Windows-only for the same reason DarlingManagedPostgres is: every path it reads belongs to a store the
   product only builds on Windows (DPAPI credentials, the bundled runtime), and every caller is already
   platform-guarded. */
[SupportedOSPlatform("windows")]
internal static class DarlingStoreBootstrapEvidence
{
    /// <summary>
    /// The service log the reason is in, named as a shape rather than today's file: the failed run may have been days ago, and there
    /// is one file per day.
    /// </summary>
    internal static string ServiceLogPath =>
        Path.Combine(DarlingFileLoggerProvider.DefaultLogDirectory(), "darling-service_yyyyMMdd.log");

    /// <summary>
    /// What on disk proves a bootstrap was attempted against this store, as the phrase the message quotes, or null when nothing does.
    /// <para>Ordered by how much each settles. A cluster with <c>PG_VERSION</c> is past initdb. A <c>pg.log</c> means pg_ctl ran. The
    /// store's own credential is written immediately before initdb (<see cref="DarlingManagedPostgres"/>'s InitializeClusterAsync), so
    /// it survives an initdb that Windows killed in the loader, and makes this branch reachable for the role-credential verbs.</para>
    /// </summary>
    internal static string? FindBootstrapEvidence(string dataDirectory)
    {
        if (string.IsNullOrWhiteSpace(dataDirectory))
        {
            /* No store to look at — never let an empty path become a relative one probed against the
               working directory, which would answer about whatever the operator happened to cd into. */
            return null;
        }

        try
        {
            if (File.Exists(Path.Combine(dataDirectory, "PG_VERSION")))
            {
                return $"the cluster in {dataDirectory} is already initialized";
            }

            var storeFolder = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory)));
            if (!string.IsNullOrEmpty(storeFolder))
            {
                var serverLog = Path.Combine(storeFolder, DarlingManagedPostgres.ServerLogFileName);
                if (File.Exists(serverLog))
                {
                    return $"the store's server log {serverLog} is already there";
                }

                var storeCredential = Path.Combine(storeFolder, DarlingManagedPostgres.CredentialFileName);
                if (File.Exists(storeCredential))
                {
                    return $"{storeCredential} is already there, and the service writes that one immediately before it runs initdb";
                }

                foreach (var roleCredential in s_roleCredentialFileNames)
                {
                    var path = Path.Combine(storeFolder, roleCredential);
                    if (File.Exists(path))
                    {
                        return $"{path} is already there";
                    }
                }
            }

            if (Directory.Exists(dataDirectory) && Directory.EnumerateFileSystemEntries(dataDirectory).Any())
            {
                return $"{dataDirectory} already holds a partly-built cluster";
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            /* A diagnostic must never become a second exception: an unreadable or malformed data directory
               costs the operator the sharper branch, not the message. */
        }

        return null;
    }

    /// <summary>The role credentials, provisioned AFTER the cluster is up — weaker evidence than the store's
    /// own credential, but any of them proves the bootstrap got past initdb.</summary>
    private static readonly string[] s_roleCredentialFileNames =
    [
        DarlingManagedPostgres.AdminCredentialFileName,
        DarlingManagedPostgres.ViewerCredentialFileName,
        DarlingManagedPostgres.McpCredentialFileName,
        DarlingManagedPostgres.WebCredentialFileName,
    ];

    /// <summary>
    /// The shared missing-credential message, in whichever of the two voices the evidence earns. The lead clause
    /// ("&lt;subject&gt; does not exist") is the same in both so it stays searchable in field reports.
    /// </summary>
    /// <param name="subject">The missing thing, naming its exact path.</param>
    /// <param name="firstRunAction">What a genuine first run does, e.g. "initializes the store".</param>
    /// <param name="dataDirectory">The store this verb is asking about.</param>
    internal static string MissingCredentialMessage(string subject, string firstRunAction, string dataDirectory)
    {
        var evidence = FindBootstrapEvidence(dataDirectory);
        if (evidence is null)
        {
            return
                $"{subject} does not exist yet. Start the PerformanceMonitor Darling service once so its first run " +
                $"{firstRunAction}, then re-run this command. If you have ALREADY started it, its first run never got " +
                $"this far and starting it again will not either — the reason is in the service log ({ServiceLogPath}), " +
                "not in darling.json.";
        }

        return
            $"{subject} does not exist, and this is NOT a first run: {evidence}. The service has already run against " +
            "this store and its bootstrap stopped before it got this far, so starting it again is not the fix. Read " +
            $"the newest service log ({ServiceLogPath}) and work the FIRST error in it — a bundled Postgres tool that " +
            "Windows killed is decoded there in words rather than left as a bare exit code. Nothing in darling.json " +
            "produces this.";
    }

    /// <summary>
    /// The message for the store's own credential, which four managed-store verbs refuse on. Resolves the store's paths itself and
    /// degrades (to the first-run branch, a subject without a path) rather than throwing when <c>dataDirectory</c> is unresolvable.
    /// </summary>
    internal static string MissingStoreCredentialMessage(PostgresConfig postgres)
    {
        string dataDirectory;
        string subject;
        try
        {
            dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(postgres);
            subject = $"The managed store credential ({DarlingManagedPostgres.CredentialPathFor(dataDirectory)})";
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or InvalidOperationException or IOException or UnauthorizedAccessException)
        {
            dataDirectory = string.Empty;
            subject = "The managed store credential";
        }

        return MissingCredentialMessage(subject, "initializes the store", dataDirectory);
    }
}
