// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11691, the store upgrade's side: the quiesced start (<c>pg_ctl -w -t N start</c> on a private port) threw when crash
/// recovery outlasted its wait, and the postmaster left behind ran on with no owner. It now waits for a postmaster that is
/// still alive and starting, as the managed start does. The stand-in program is the pg_ctl (it fails every command, as the
/// wait ending without a ready server) and the live postgres process, and <c>postmaster.pid</c> is written by the test the
/// way PostgreSQL writes it.
/// </summary>
public sealed class StoreUpgradeStartRecoveryTests : IDisposable
{
    private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("darling-11691-up-");
    private readonly string _binDirectory;
    private readonly string _dataDirectory;
    private readonly ManagedStartRecoveryTests.RecordingLogger _log = new();
    private readonly DarlingStoreUpgrade _upgrade;
    private Process? _postmaster;

    public StoreUpgradeStartRecoveryTests()
    {
        _binDirectory = Path.Combine(_root.FullName, "pgsql", "bin");
        StandinProcess.CopyTo(_binDirectory, "pg_ctl.exe");
        _dataDirectory = Path.Combine(_root.FullName, "pg");
        Directory.CreateDirectory(_dataDirectory);
        _upgrade = new DarlingStoreUpgrade(_log)
        {
            TestOnlyRecoveryPollInterval = TimeSpan.FromMilliseconds(20),
            TestOnlyRecoveryLogInterval = TimeSpan.FromMilliseconds(50),
        };
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task StartCluster_WhoseWaitEndsWhileThePostmasterIsStillRecovering_WaitsAndSucceedsWhenItIsReady()
    {
        StartPostmaster("starting");

        var start = Task.Run(() => _upgrade.StartClusterAsync(_binDirectory, _dataDirectory, 5997, CancellationToken.None, string.Empty, 1));
        await WaitForLogAsync("Waiting for it");

        Assert.False(start.IsCompleted, "the start gave up while the postmaster was still recovering");

        WritePostmasterPid("ready");
        await start.WaitAsync(TimeSpan.FromSeconds(30));
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task StartCluster_WhosePostmasterExitsWhileItIsWaited_FailsAsItAlwaysHas()
    {
        StartPostmaster("starting");

        var start = Task.Run(() => _upgrade.StartClusterAsync(_binDirectory, _dataDirectory, 5997, CancellationToken.None, string.Empty, 1));
        await WaitForLogAsync("Waiting for it");

        _postmaster!.Kill();
        _postmaster.WaitForExit(10_000);
        _postmaster.Dispose();
        _postmaster = null;

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => start.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.StartsWith("could not start the cluster", failure.Message, StringComparison.Ordinal);
    }

    private void StartPostmaster(string status)
    {
        var image = StandinProcess.CopyTo(Path.Combine(_root.FullName, "postmaster"), "postgres.exe");
        _postmaster = Process.Start(new ProcessStartInfo(image, StandinProcess.SleepArguments(120))
        {
            UseShellExecute = false,
            CreateNoWindow = true,
        }) ?? throw new InvalidOperationException("Could not start " + image);
        WritePostmasterPid(status);
    }

    /// <summary>A postmaster.pid in PostgreSQL's layout: PID, data directory, start time, port, socket directory, listen address, shared memory key, status.</summary>
    private void WritePostmasterPid(string status)
        => File.WriteAllText(
            Path.Combine(_dataDirectory, "postmaster.pid"),
            string.Join("\n",
                _postmaster!.Id.ToString(CultureInfo.InvariantCulture), _dataDirectory, "1758585600", "5997", "", "127.0.0.1", "0", status) + "\n");

    private async Task WaitForLogAsync(string fragment)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!_log.Messages().Any(message => message.Contains(fragment, StringComparison.Ordinal)))
        {
            Assert.True(DateTime.UtcNow < deadline, "the log never said '" + fragment + "'");
            await Task.Delay(10);
        }
    }

    public void Dispose()
    {
        try
        {
            if (_postmaster is { HasExited: false })
            {
                _postmaster.Kill();
                _postmaster.WaitForExit(10_000);
            }

            _postmaster?.Dispose();
        }
        catch (InvalidOperationException)
        {
            /* It exited on its own between the check and the kill. */
        }

        try
        {
            _root.Delete(recursive: true);
        }
        catch (IOException)
        {
            /* The temp folder is left for the machine's own cleanup. */
        }
        catch (UnauthorizedAccessException)
        {
        }
    }
}
