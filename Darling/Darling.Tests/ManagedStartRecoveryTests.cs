// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11691: crash recovery after an unclean shutdown outlasted <c>pg_ctl start -w -t 60</c>, the start was reported as a
/// terminal failure, collection never began, and the postmaster that finished recovering minutes later belonged to no
/// one. The start now waits for a postmaster that is still alive and starting, and owns it. The stand-in program is the
/// pg_ctl (it fails every command and records the arguments it was given, as the 60 s wait ending without a ready
/// server) and the live postgres process, and <c>postmaster.pid</c> is written by the test the way PostgreSQL writes it.
/// </summary>
public sealed class ManagedStartRecoveryTests
{
    /// <summary>A postmaster.pid in PostgreSQL's layout: PID, data directory, start time, port, socket directory, listen address, shared memory key, status.
    /// PostgreSQL pads the status to eight characters and overwrites the file in place. A file emptied first reads as a server that is gone (#14019).</summary>
    internal static void WritePidFile(string dataDirectory, int pid, int port, string status)
    {
        var text = string.Join("\n",
            pid.ToString(CultureInfo.InvariantCulture), dataDirectory, "1758585600", port.ToString(CultureInfo.InvariantCulture), "", "127.0.0.1", "0", status.PadRight(8)) + "\n";
        using var file = new FileStream(Path.Combine(dataDirectory, "postmaster.pid"), FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite);
        file.Write(System.Text.Encoding.UTF8.GetBytes(text));
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task Start_WhoseWaitEndsWhileThePostmasterIsStillRecovering_WaitsOwnsItAndSucceedsWhenItIsReady()
    {
        using var host = new Host();
        host.StartPostmaster("starting");
        host.WriteLog("LOG:  database system was interrupted; last known up at 2026-12-10 03:00:00");

        var start = host.StartAsync(CancellationToken.None);
        await host.WaitForLogAsync("still starting");

        Assert.False(start.IsCompleted, "the start gave up while the postmaster was still recovering");
        Assert.True(host.Pg.StartedByThisProcess, "the postmaster the start is waiting on is not owned");
        Assert.Contains(host.Log.Messages(), message => message.Contains("last known up at", StringComparison.Ordinal));

        host.WritePostmasterPid("ready");
        await start.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.True(host.Pg.StartedByThisProcess);
        await host.Pg.StopIfStartedByThisProcessAsync();
        Assert.False(host.Pg.StartedByThisProcess);
        Assert.Contains(host.PgCtlCalls(), call => call.StartsWith("stop ", StringComparison.Ordinal) && call.Contains("-m fast", StringComparison.Ordinal));
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task Start_WhosePostmasterExitsWhileItIsWaited_FailsAsItAlwaysHasAndOwnsNothing()
    {
        using var host = new Host();
        host.StartPostmaster("starting");

        var start = host.StartAsync(CancellationToken.None);
        await host.WaitForLogAsync("Waiting for it");
        Assert.True(host.Pg.StartedByThisProcess);

        host.KillPostmaster();

        var failure = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => start.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.StartsWith("pg_ctl start failed", failure.Message, StringComparison.Ordinal);
        Assert.False(host.Pg.StartedByThisProcess);

        await host.Pg.StopIfStartedByThisProcessAsync();
        Assert.DoesNotContain(host.PgCtlCalls(), call => call.StartsWith("stop ", StringComparison.Ordinal));
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task Start_StoppedWhileItWaits_EndsTheWaitAndTheServiceStopStopsThePostmaster()
    {
        using var host = new Host();
        host.StartPostmaster("starting");
        using var stopping = new CancellationTokenSource();

        var start = host.StartAsync(stopping.Token);
        await host.WaitForLogAsync("Waiting for it");

        stopping.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => start.WaitAsync(TimeSpan.FromSeconds(30)));

        Assert.True(host.Pg.StartedByThisProcess, "the postmaster was disowned, so the service stop would leave it running");
        await host.Pg.StopIfStartedByThisProcessAsync();
        Assert.Contains(host.PgCtlCalls(), call => call.StartsWith("stop ", StringComparison.Ordinal) && call.Contains("-m fast", StringComparison.Ordinal));
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task Start_ThatFailsWithNoPostmasterAlive_FailsAtOnceAndOwnsNothing()
    {
        using var host = new Host();

        var failure = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => host.StartAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30)));

        Assert.StartsWith("pg_ctl start failed", failure.Message, StringComparison.Ordinal);
        Assert.False(host.Pg.StartedByThisProcess);
        Assert.True(StartupFailureTriage.IsRetryable(failure), "#14080: one failed pg_ctl start must not end collection for the life of the service");
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Theory]
    [InlineData("--version")]
    [InlineData("status")]
    public async Task AProbe_WhoseFileIsHeldTwice_IsRetried_AndThenAnswers(string command)
    {
        const int held = unchecked((int)0xC0000043);
        using var host = new Host();
        host.ScriptPgCtl($"{command}|2|{held}|", command == "status" ? "status|99|3|no server running" : "--version|99|0|pg_ctl (PostgreSQL) 18.1");

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            var failure = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => host.ProbeAsync(command));
            Assert.Contains("STATUS_SHARING_VIOLATION", failure.Message, StringComparison.Ordinal);
            Assert.Equal(StartupRetryDecision.RetryFast, StartupFailureTriage.NextAction(attempt, TimeSpan.Zero, failure).Decision);
        }

        Assert.Equal(command == "status" ? "not running" : "18", await host.ProbeAsync(command));
    }

    /// <summary>#14277: a held pg_ctl.exe in the rescued runtime is not a missing one, so the bootstrap tries again and then finds it.</summary>
    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARescuedRuntime_WhosePgCtlIsHeld_IsRetried_AndThenFound(bool exeIsOpen)
    {
        var root = Directory.CreateTempSubdirectory("darling-14277-held-");
        try
        {
            var runtimeRoot = Path.Combine(root.FullName, "deploy", "pg-runtime");
            var dataDirectory = Path.Combine(root.FullName, "store", "pg");
            var rescuedBin = Path.Combine(DarlingStoreUpgrade.PreviousRuntimeRootFor(runtimeRoot), "pgsql", "bin");
            Directory.CreateDirectory(dataDirectory);
            File.WriteAllText(Path.Combine(dataDirectory, "PG_VERSION"), "17\n");
            var pgCtl = StandinProcess.CopyTo(rescuedBin, "pg_ctl.exe");
            string[] answers = ["--version|99|0|pg_ctl (PostgreSQL) 17.6"];
            File.WriteAllLines(pgCtl + ".replies", exeIsOpen ? answers : [$"--version|1|{unchecked((int)0xC0000043)}|", .. answers]);

            var upgrade = new DarlingStoreUpgrade(new RecordingLogger());
            Task<string?> FindAsync() => upgrade.FindRescuedRuntimeBinAsync(runtimeRoot, dataDirectory, CancellationToken.None);

            using (exeIsOpen ? new FileStream(pgCtl, FileMode.Open, FileAccess.Read, FileShare.None) : null)
            {
                var failure = await Assert.ThrowsAnyAsync<Exception>(FindAsync);
                Assert.True(StartupFailureTriage.IsRetryable(failure), failure.ToString());
            }

            Assert.Equal(rescuedBin, await FindAsync());
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task Status_ThatCannotLoadADll_StaysFinal()
    {
        using var host = new Host();
        host.ScriptPgCtl($"status|99|{unchecked((int)0xC0000135)}|");

        var failure = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => host.ProbeAsync("status"));

        Assert.False(StartupFailureTriage.IsRetryable(failure), "a missing DLL does not come back by waiting");
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Theory]
    [InlineData(unchecked((int)0xC0000135), false)]
    [InlineData(1, true)]
    public async Task Start_ThatNoLaterStartRepairs_StaysFinal(int exitCode, bool runtimeUpdateUnfinished)
    {
        using var host = new Host();
        host.ScriptPgCtl($"-D |99|{exitCode}|");
        if (runtimeUpdateUnfinished)
        {
            host.LeaveRuntimeUpdateUnfinished();
        }

        var failure = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => host.StartAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30)));

        Assert.False(StartupFailureTriage.IsRetryable(failure), failure.Message);
    }

    /// <summary>#14233: initdb exits 1 for whatever stops the postgres.exe it starts, and for its own failures.</summary>
    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Theory]
    [InlineData(0, false, true)]
    [InlineData(unchecked((int)0xC0000043), false, true)]
    [InlineData(unchecked((int)0xC0000135), false, false)]
    [InlineData(0, true, false)]
    public async Task AFailedInitdb_IsRetried_OnlyWhenPostgresLoadsAndNoFolderIsLeft(int postgresExitCode, bool leavesFiles, bool retried)
    {
        using var host = new Host();
        host.ScriptInitdb(postgresExitCode);
        if (leavesFiles)
        {
            File.WriteAllText(Path.Combine(host.DataDirectory, "PG_VERSION"), "18");
        }

        var failure = await Assert.ThrowsAnyAsync<InvalidOperationException>(() => host.InitializeAsync());

        Assert.StartsWith("initdb failed", failure.Message, StringComparison.Ordinal);
        Assert.Equal(retried, StartupFailureTriage.IsRetryable(failure));
    }

    // #9686: Exercises the managed PostgreSQL store, which the product runs on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public async Task Start_WhosePostmasterFinishedRecoveringAfterTheLastPoll_OwnsItAndSucceeds()
    {
        /* Recovery ended after pg_ctl's last poll at the wait's end and before the first look at the pid file: the
           postmaster is ready, and nothing else could have started it. */
        using var host = new Host();
        host.StartPostmaster("ready");

        await host.StartAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30));

        Assert.True(host.Pg.StartedByThisProcess, "a ready postmaster nobody owns is the stall #11691 reported");
        await host.Pg.StopIfStartedByThisProcessAsync();
        Assert.Contains(host.PgCtlCalls(), call => call.StartsWith("stop ", StringComparison.Ordinal) && call.Contains("-m fast", StringComparison.Ordinal));
    }

    /// <summary>One store folder with a stand-in pg_ctl, an optional live stand-in postmaster, and a log that can be read while it is written.</summary>
    private sealed class Host : IDisposable
    {
        private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("darling-11691-");
        private readonly string _binDirectory;
        private Process? _postmaster;

        public Host()
        {
            _binDirectory = Path.Combine(_root.FullName, "pgsql", "bin");
            StandinProcess.CopyTo(_binDirectory, "pg_ctl.exe");
            DataDirectory = Path.Combine(_root.FullName, "pg");
            Directory.CreateDirectory(DataDirectory);

            Pg = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 5996, DataDirectory = DataDirectory }, Log, _root.FullName)
            {
                TestOnlyRecoveryPollInterval = TimeSpan.FromMilliseconds(20),
                TestOnlyRecoveryLogInterval = TimeSpan.FromMilliseconds(50),
            };
        }

        public string DataDirectory { get; }

        public DarlingManagedPostgres Pg { get; }

        public RecordingLogger Log { get; } = new();

        public Task StartAsync(CancellationToken cancellationToken)
            => Task.Run(() => Pg.StartServerAsync(_binDirectory, DarlingManagedPostgres.NetworkPlan.Loopback(), cancellationToken));

        public void ScriptPgCtl(params string[] replies)
            => File.WriteAllLines(Path.Combine(_binDirectory, "pg_ctl.exe.replies"), replies);

        /// <summary>Stand-ins for an initdb that exits 1 and a postgres.exe that answers its version probe with this exit code.</summary>
        public void ScriptInitdb(int postgresExitCode)
        {
            StandinProcess.CopyTo(_binDirectory, "initdb.exe");
            StandinProcess.CopyTo(_binDirectory, "postgres.exe");
            File.WriteAllLines(Path.Combine(_binDirectory, "initdb.exe.replies"), ["--version|99|0|initdb (PostgreSQL) 18.1"]);
            File.WriteAllLines(Path.Combine(_binDirectory, "postgres.exe.replies"), [$"--version|99|{postgresExitCode}|"]);
        }

        public Task InitializeAsync() => Pg.InitializeClusterAsync(_binDirectory, CancellationToken.None);

        public void LeaveRuntimeUpdateUnfinished()
        {
            var marker = DarlingStoreUpgrade.RescueMarkerPath(_root.FullName);
            Directory.CreateDirectory(Path.GetDirectoryName(marker)!);
            File.WriteAllText(marker, "x");
        }

        /// <summary>The bootstrap's own version check or status read, as text.</summary>
        public async Task<string> ProbeAsync(string command)
            => command == "status"
                ? await Pg.IsRunningAsync(_binDirectory, CancellationToken.None) ? "running" : "not running"
                : (await DarlingManagedPostgres.ReadRuntimeMajorAsync(_binDirectory, CancellationToken.None)).Major?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "unknown";

        public void StartPostmaster(string status)
        {
            var image = StandinProcess.CopyTo(Path.Combine(_root.FullName, "postmaster"), "postgres.exe");
            _postmaster = Process.Start(new ProcessStartInfo(image, StandinProcess.SleepArguments(120))
            {
                UseShellExecute = false,
                CreateNoWindow = true,
            }) ?? throw new InvalidOperationException("Could not start " + image);
            WritePostmasterPid(status);
        }

        public void WritePostmasterPid(string status) => WritePidFile(DataDirectory, _postmaster!.Id, port: 5996, status);

        public void KillPostmaster()
        {
            _postmaster!.Kill();
            _postmaster.WaitForExit(10_000);

            /* Released, so the process table no longer lists the exited process under its PID. */
            _postmaster.Dispose();
            _postmaster = null;
        }

        public void WriteLog(string line)
            => File.WriteAllText(Path.Combine(_root.FullName, DarlingManagedPostgres.ServerLogFileName), line + "\n");

        public IEnumerable<string> PgCtlCalls()
        {
            var record = Path.Combine(_binDirectory, "pg_ctl.exe.args");
            return File.Exists(record) ? File.ReadAllLines(record) : Array.Empty<string>();
        }

        public async Task WaitForLogAsync(string fragment)
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (!Log.Messages().Any(message => message.Contains(fragment, StringComparison.Ordinal)))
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

    /// <summary>A logger that can be read while another thread writes to it.</summary>
    internal sealed class RecordingLogger : ILogger
    {
        private readonly List<string> _messages = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_messages)
            {
                _messages.Add(formatter(state, exception));
            }
        }

        public string[] Messages()
        {
            lock (_messages)
            {
                return _messages.ToArray();
            }
        }
    }
}
