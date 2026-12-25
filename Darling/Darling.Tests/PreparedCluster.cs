/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// One managed cluster per class, initialized, migrated and stopped, whose files each test's own cluster starts from (#13088).
/// The files hold every role, grant, setting and database, so no test sees what another changed.
/// </summary>
public sealed class PreparedCluster : IAsyncDisposable
{
    private DirectoryInfo? _root;

    /// <summary>Starts <paramref name="cluster"/>, whose folder is still empty, on a copy of the prepared files. Returns the owner's connection string.</summary>
    internal async Task<string> BootMigratedAsync(DarlingManagedPostgres cluster, string runtimeRoot, CancellationToken ct)
    {
        _root ??= await PrepareAsync(runtimeRoot, ct);
        Copy(_root.FullName, Path.GetDirectoryName(cluster.DataDirectory)!);
        return await ComposeStoreRolesLiveTests.BootMigratedAsync(cluster, ct);
    }

    private static async Task<DirectoryInfo> PrepareAsync(string runtimeRoot, CancellationToken ct)
    {
        var root = Directory.CreateTempSubdirectory("darling-roles-prepared-");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = Path.Combine(root.FullName, "pg") },
            NullLogger.Instance, runtimeRoot);
        try
        {
            await ComposeStoreRolesLiveTests.BootMigratedAsync(cluster, ct);
            await cluster.StopIfStartedByThisProcessAsync();

            /* A failed stop only logs, and the files of a running server are not a cluster another server can start on. */
            Assert.False(File.Exists(Path.Combine(cluster.DataDirectory, "postmaster.pid")), "the prepared cluster did not stop.");
            return root;
        }
        catch
        {
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
            throw;
        }
    }

    private static void Copy(string from, string to)
    {
        foreach (var directory in Directory.EnumerateDirectories(from, "*", SearchOption.AllDirectories))
        {
            Directory.CreateDirectory(Path.Combine(to, Path.GetRelativePath(from, directory)));
        }

        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            File.Copy(file, Path.Combine(to, Path.GetRelativePath(from, file)));
        }
    }

    public ValueTask DisposeAsync()
    {
        if (_root is not null)
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(_root.FullName);
        }

        return ValueTask.CompletedTask;
    }
}
