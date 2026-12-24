/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using static Darling.Tests.DarlingInstallerConfigStepTests;
using static Darling.Tests.RepoFile;
using Ownership = PerformanceMonitor.Darling.Service.DarlingPostmasterOwnership;

namespace Darling.Tests;

/// <summary>
/// #12009: a service process that dies without a stop leaves its PostgreSQL running. The next service start owns that server's
/// stop when it is provably the one the service recorded starting and the process that started it is gone, and leaves it alone
/// in every other case. The decision is a pure function of the facts. The live tests run it against a real server, and the
/// script tests run the recovery and leftover-store functions of the install, upgrade and uninstall scripts.
/// </summary>
public sealed class DarlingPostmasterOwnershipTests
{
    private static readonly Ownership.ProcessIdentity Postmaster = new(4100, 1_000_000);
    private static readonly Ownership.ProcessIdentity Starter = new(2200, 5_000_000);

    private static Ownership.RecordRead Recorded => new(Ownership.RecordKind.Present, Postmaster, Starter);

    private static Ownership.ProcessProbe Is(long startTicks) => new(Ownership.ProbeKind.Present, startTicks);

    [Fact]
    public void Decide_TheRecordedPostmasterWhoseStarterIsGone_IsOwned_EvenWhenTheStartersIdWasReused()
    {
        Assert.Equal(
            Ownership.Verdict.Owned,
            Ownership.Decide(Recorded, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks), Ownership.ProcessProbe.Absent));

        /* The starter's id now names an unrelated process (a different creation time): the starter is still gone. */
        Assert.Equal(
            Ownership.Verdict.Owned,
            Ownership.Decide(Recorded, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks), Is(Starter.StartUtcTicks + 10)));
    }

    [Fact]
    public void Decide_APostmasterThatIsNotTheRecordedOne_IsNeverOwned()
    {
        /* The recorded id reused by another postgres: same id, other creation time. */
        Assert.Equal(
            Ownership.Verdict.NotTheRecordedPostmaster,
            Ownership.Decide(Recorded, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks + 1), Ownership.ProcessProbe.Absent));

        /* A postmaster started by hand since: another id. */
        Assert.Equal(
            Ownership.Verdict.NotTheRecordedPostmaster,
            Ownership.Decide(Recorded, Postmaster.ProcessId + 1, Is(Postmaster.StartUtcTicks), Ownership.ProcessProbe.Absent));

        /* postmaster.pid names no live postgres, or the process cannot be read: nothing proves it is the recorded one. */
        Assert.Equal(
            Ownership.Verdict.NotTheRecordedPostmaster,
            Ownership.Decide(Recorded, null, Ownership.ProcessProbe.Absent, Ownership.ProcessProbe.Absent));
        Assert.Equal(
            Ownership.Verdict.NotTheRecordedPostmaster,
            Ownership.Decide(
                Recorded, Postmaster.ProcessId, new Ownership.ProcessProbe(Ownership.ProbeKind.Unreadable, 0), Ownership.ProcessProbe.Absent));
    }

    [Fact]
    public void Decide_AStarterThatIsStillRunningOrCannotBeRead_IsNeverGivenTheServer()
    {
        Assert.Equal(
            Ownership.Verdict.StarterStillRunning,
            Ownership.Decide(Recorded, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks), Is(Starter.StartUtcTicks)));
        Assert.Equal(
            Ownership.Verdict.StarterStillRunning,
            Ownership.Decide(
                Recorded, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks), new Ownership.ProcessProbe(Ownership.ProbeKind.Unreadable, 0)));
    }

    [Fact]
    public void Decide_NoRecordOrAnUnreadableOne_IsTheEarlierBehaviour()
    {
        Assert.Equal(
            Ownership.Verdict.NoRecord,
            Ownership.Decide(Ownership.RecordRead.Missing, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks), Ownership.ProcessProbe.Absent));
        Assert.Equal(
            Ownership.Verdict.UnreadableRecord,
            Ownership.Decide(Ownership.RecordRead.Unreadable, Postmaster.ProcessId, Is(Postmaster.StartUtcTicks), Ownership.ProcessProbe.Absent));

        foreach (var verdict in Enum.GetValues<Ownership.Verdict>().Where(v => v != Ownership.Verdict.Owned))
        {
            Assert.Contains("will not be stopped at shutdown", Ownership.Describe(verdict, "C:\\store\\pg"), StringComparison.Ordinal);
        }

        Assert.Contains("will stop it at shutdown", Ownership.Describe(Ownership.Verdict.Owned, "C:\\store\\pg"), StringComparison.Ordinal);
    }

    [Fact]
    public void Record_RoundTripsThroughItsFile_AndAnyDamageReadsAsUnreadable()
    {
        var folder = Directory.CreateTempSubdirectory("darling-12009-record-").FullName;
        try
        {
            var path = Path.Combine(folder, Ownership.RecordFileName);
            Assert.Equal(Ownership.RecordKind.Missing, Ownership.ReadRecord(path).Kind);

            Ownership.WriteRecord(path, Postmaster, Starter);
            var read = Ownership.ReadRecord(path);
            Assert.Equal(Ownership.RecordKind.Present, read.Kind);
            Assert.Equal(Postmaster, read.Postmaster);
            Assert.Equal(Starter, read.Owner);

            /* Beside the data directory, never inside it. */
            Assert.Equal(path, Ownership.RecordPathFor(Path.Combine(folder, "pg")));

            foreach (var damaged in new[] { "", "not json", "{}", "{\"version\":2,\"postmasterPid\":1}", "{\"version\":1,\"postmasterPid\":\"x\"}", "[1]" })
            {
                File.WriteAllText(path, damaged);
                Assert.Equal(Ownership.RecordKind.Unreadable, Ownership.ReadRecord(path).Kind);
            }
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public void StoreProcessOwnership_AnOwnedAdoptedServer_SaysTheServiceStopsIt()
    {
        var state = new StoreProcessOwnership();
        state.Publish(false, true);
        Assert.Equal(StoreProcessOwnership.Owner.AdoptedAndOwned, state.Current);
        Assert.Contains("stops PostgreSQL with it", StoreProcessOwnership.Describe(true, state.Current), StringComparison.Ordinal);
        state.Publish(false);
        Assert.Equal(StoreProcessOwnership.Owner.AdoptedRunning, state.Current);
    }

    private static Ownership.ProcessIdentity ExitedProcess()
    {
        using var process = Process.Start(new ProcessStartInfo("cmd.exe", "/c exit 0") { CreateNoWindow = true, UseShellExecute = false })!;
        var identity = new Ownership.ProcessIdentity(process.Id, process.StartTime.ToUniversalTime().Ticks);
        process.WaitForExit();
        return identity;
    }

    private static async Task<bool> AcceptsConnectionsAsync(string connectionString, CancellationToken cancellationToken)
    {
        var unpooled = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false, Timeout = 5 }.ConnectionString;
        try
        {
            await using var connection = new NpgsqlConnection(unpooled);
            await connection.OpenAsync(cancellationToken);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    private static (string RuntimeRoot, string Root, string DataDirectory, PostgresConfig Config) LiveSetup(string tag)
    {
        var runtimeRoot = Environment.GetEnvironmentVariable("DARLING_TEST_PGRUNTIME");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(runtimeRoot),
            "Set DARLING_TEST_PGRUNTIME to an assembled pg-runtime directory (the folder containing pgsql\\bin\\pg_ctl.exe).");
        Assert.SkipUnless(OperatingSystem.IsWindows(), "The bundled runtime is Windows-only.");
        Assert.SkipUnless(File.Exists(Path.Combine(runtimeRoot!, "pgsql", "bin", "pg_ctl.exe")),
            $"DARLING_TEST_PGRUNTIME={runtimeRoot} does not contain pgsql\\bin\\pg_ctl.exe.");

        var root = Directory.CreateTempSubdirectory(tag).FullName;
        var dataDirectory = Path.Combine(root, "pg");
        var config = new PostgresConfig
        {
            Managed = true,
            Port = DarlingManagedPostgresTests.FindFreeTcpPort(),
            DataDirectory = dataDirectory,
        };
        return (runtimeRoot!, root, dataDirectory, config);
    }

    /// <summary>
    /// The crash case from #12009 against a real server. One instance starts the server with a recorded starter that is gone (the
    /// state a killed service process leaves) and is dropped without a stop. A second instance finds the server, owns its stop, and
    /// stops it at shutdown, which removes the record. Before the change the second instance adopted it for good and the stop did nothing.
    /// </summary>
    [Fact]
    public async Task AServerLeftByAServiceThatDied_IsTakenOverAndStoppedByTheNextStart_Gated()
    {
        var (runtimeRoot, root, dataDirectory, config) = LiveSetup("darling-12009-takeover-");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        var first = new DarlingManagedPostgres(config, NullLogger.Instance, runtimeRoot) { TestOnlyStarterIdentity = ExitedProcess() };
        try
        {
            var connectionString = await first.EnsureRunningAsync(timeout.Token);
            Assert.True(first.StartedByThisProcess);
            var recordPath = Ownership.RecordPathFor(dataDirectory);
            Assert.Equal(Ownership.RecordKind.Present, Ownership.ReadRecord(recordPath).Kind);

            /* first is dropped here: no stop, as when its process dies. */
            var second = new DarlingManagedPostgres(config, NullLogger.Instance, runtimeRoot);
            await second.EnsureRunningAsync(timeout.Token);
            Assert.False(second.StartedByThisProcess);
            Assert.True(second.OwnsAdoptedServer);

            /* This process is now the recorded starter, so a second service process beside it would not take the server. */
            Assert.Equal(Ownership.CurrentProcess(), Ownership.ReadRecord(recordPath).Owner);
            Assert.True(await AcceptsConnectionsAsync(connectionString, timeout.Token));

            await second.StopIfStartedByThisProcessAsync();
            Assert.False(await AcceptsConnectionsAsync(connectionString, timeout.Token));
            Assert.False(File.Exists(recordPath));
            Assert.False(second.OwnsAdoptedServer);
        }
        finally
        {
            await first.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root);
        }
    }

    /// <summary>
    /// The server stays another party's whenever it is not provably the recorded one: no record, a damaged one, a record naming
    /// another postmaster creation time (a reused process id), or a recorded starter that is still running. Each is used and never
    /// stopped, exactly as before the change.
    /// </summary>
    [Fact]
    public async Task AServerThatIsNotProvablyTheRecordedOne_IsUsedAndNeverStopped_Gated()
    {
        var (runtimeRoot, root, dataDirectory, config) = LiveSetup("darling-12009-leftalone-");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        var dead = ExitedProcess();
        var first = new DarlingManagedPostgres(config, NullLogger.Instance, runtimeRoot) { TestOnlyStarterIdentity = dead };
        try
        {
            var connectionString = await first.EnsureRunningAsync(timeout.Token);
            var recordPath = Ownership.RecordPathFor(dataDirectory);
            var postmasterId = DarlingStoreUpgrade.FindLivePostmaster(dataDirectory);
            Assert.NotNull(postmasterId);
            var postmaster = Ownership.Probe(postmasterId!.Value);

            var shapes = new (string Name, Action Arrange)[]
            {
                ("no record", () => File.Delete(recordPath)),
                ("a damaged record", () => File.WriteAllText(recordPath, "{ not a record")),
                ("a reused postmaster id", () => Ownership.WriteRecord(
                    recordPath, new Ownership.ProcessIdentity(postmasterId.Value, postmaster.StartUtcTicks + 1), dead)),
                ("a starter that is still running", () => Ownership.WriteRecord(
                    recordPath, new Ownership.ProcessIdentity(postmasterId.Value, postmaster.StartUtcTicks), Ownership.CurrentProcess())),
            };

            foreach (var (name, arrange) in shapes)
            {
                arrange();
                var next = new DarlingManagedPostgres(config, NullLogger.Instance, runtimeRoot);
                await next.EnsureRunningAsync(timeout.Token);
                Assert.False(next.OwnsAdoptedServer, name);
                Assert.False(next.StartedByThisProcess, name);

                await next.StopIfStartedByThisProcessAsync();
                Assert.True(await AcceptsConnectionsAsync(connectionString, timeout.Token), $"{name}: the server was stopped");
            }
        }
        finally
        {
            await first.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root);
        }
    }

    private static string Tools(string script) => ReadRepoFile("Darling", "tools", script);

    /// <summary>
    /// The recovery actions the scripts give the service: restart after 60 seconds on every failure, reset after a day, set only when
    /// the service has none, a failure only a warning. The actions are read from the bytes SCM keeps, built here, and sc.exe is a
    /// stand-in that records its arguments. Both the install and the upgrade script carry the functions.
    /// </summary>
    // #9686: Starts powershell.exe or cmd.exe to run the Windows install and deploy scripts, and only Windows has them.
    [Trait("Platform", "Windows")]
    [Fact]
    public void ServiceRecovery_IsSetOnlyWhenTheServiceHasNone_AndAFailureIsOnlyAWarning()
    {
        foreach (var script in new[] { "install-darling.ps1", "upgrade-darling.ps1" })
        {
            var source = Tools(script);
            var lines = RunWindowsPowerShell(
                ExtractFunction(source, "Test-DarlingServiceHasRecoveryActions") + "\n"
                + ExtractFunction(source, "Set-DarlingServiceRecovery") + "\n"
                + """
                  function Bytes([int[]]$types) {
                      $b = New-Object System.Collections.Generic.List[byte]
                      foreach ($v in @(86400, 0, 0, $types.Count, 20)) { $b.AddRange([BitConverter]::GetBytes([int]$v)) }
                      foreach ($t in $types) { $b.AddRange([BitConverter]::GetBytes([int]$t)); $b.AddRange([BitConverter]::GetBytes([int]60000)) }
                      $b.ToArray()
                  }
                  'none=' + (Test-DarlingServiceHasRecoveryActions 'x' { param($n) $null })
                  'allNoAction=' + (Test-DarlingServiceHasRecoveryActions 'x' { param($n) Bytes @(0,0,0) })
                  'restart=' + (Test-DarlingServiceHasRecoveryActions 'x' { param($n) Bytes @(1,1,1) })
                  'rebootOnly=' + (Test-DarlingServiceHasRecoveryActions 'x' { param($n) Bytes @(0,0,2) })

                  $script:calls = @()
                  $ok = { param($a) $script:calls += ,$a; 0 }
                  $set = Set-DarlingServiceRecovery 'PerformanceMonitor Darling' { param($n) $false } $ok 6>&1
                  'setCalls=' + $script:calls.Count
                  'setArgs=' + ($script:calls[0] -join ' ')
                  'setOk=' + ($set | Where-Object { $_ -is [bool] })

                  $script:calls = @()
                  $kept = Set-DarlingServiceRecovery 'PerformanceMonitor Darling' { param($n) $true } $ok 6>&1
                  'keptCalls=' + $script:calls.Count
                  'keptOk=' + ($kept | Where-Object { $_ -is [bool] })

                  $failed = Set-DarlingServiceRecovery 'PerformanceMonitor Darling' { param($n) $false } { param($a) 5 } 6>&1
                  'failedOk=' + ($failed | Where-Object { $_ -is [bool] })
                  'failedWarns=' + (($failed | Out-String) -match 'could not set the recovery actions')
                  $threw = Set-DarlingServiceRecovery 'PerformanceMonitor Darling' { param($n) throw 'boom' } $ok 6>&1
                  'threwOk=' + ($threw | Where-Object { $_ -is [bool] })
                  """);

            Assert.Equal(
                [
                    "none=False", "allNoAction=False", "restart=True", "rebootOnly=True",
                    "setCalls=1",
                    "setArgs=failure PerformanceMonitor Darling reset= 86400 actions= restart/60000/restart/60000/restart/60000",
                    "setOk=True", "keptCalls=0", "keptOk=True", "failedOk=False", "failedWarns=True", "threwOk=False",
                ],
                lines);
        }
    }

    /// <summary>
    /// The leftover-store step of the upgrade and uninstall scripts: it stops only the PostgreSQL running from this install's own
    /// runtime folder, with that runtime's pg_ctl for the one store, and reports what it did. A postgres.exe from another folder is
    /// not counted and no pg_ctl runs for it. A store that does not stop in the bounded wait is reported as remaining, never killed.
    /// </summary>
    // #9686: Starts powershell.exe or cmd.exe to run the Windows install and deploy scripts, and only Windows has them.
    [Trait("Platform", "Windows")]
    [Fact]
    public void LeftoverStore_IsStoppedWithThisRuntimesPgCtl_OnlyWhenItIsThisInstallsOwn()
    {
        foreach (var script in new[] { "upgrade-darling.ps1", "uninstall-darling.ps1" })
        {
            var folder = Directory.CreateTempSubdirectory("darling-12009-leftover-").FullName;
            try
            {
                var runtime = Path.Combine(folder, "pg-runtime");
                Directory.CreateDirectory(Path.Combine(runtime, "pgsql", "bin"));
                File.WriteAllText(Path.Combine(runtime, "pgsql", "bin", "pg_ctl.exe"), "");
                var other = Path.Combine(folder, "pg-runtime-other", "pgsql", "bin", "postgres.exe");
                var own = Path.Combine(runtime, "pgsql", "bin", "postgres.exe");
                var lines = RunWindowsPowerShell(
                    ExtractFunction(Tools(script), "Stop-DarlingLeftoverStore") + "\n"
                    + $"$runtime = '{runtime}'\n$data = '{Path.Combine(folder, "store", "pg")}'\n"
                    + $"$script:alive = @([pscustomobject]@{{ ProcessId = 1; Path = '{own}' }}, [pscustomobject]@{{ ProcessId = 2; Path = '{other}' }})\n"
                    + """
                      $get = { $script:alive }
                      $script:pgCtl = @()
                      $stops = { param($exe, $a) $script:pgCtl += ,@($exe, $a); $script:alive = @($script:alive | Where-Object { $_.ProcessId -ne 1 }); 0 }

                      $script:alive = @($script:alive | Where-Object { $_.ProcessId -eq 2 })
                      'otherFolderOnly=' + (Stop-DarlingLeftoverStore $runtime $data 2 $get $stops 6>$null)
                      'otherFolderPgCtlCalls=' + $script:pgCtl.Count

                      $script:alive = @([pscustomobject]@{ ProcessId = 1; Path = (Join-Path $runtime 'pgsql\bin\postgres.exe') }, [pscustomobject]@{ ProcessId = 2; Path = 'D:\elsewhere\postgres.exe' })
                      'ownStopped=' + (Stop-DarlingLeftoverStore $runtime $data 2 $get $stops 6>$null)
                      'ownPgCtlCalls=' + $script:pgCtl.Count
                      'ownPgCtlArgs=' + ($script:pgCtl[0][1] -join ' ')
                      'otherSurvived=' + ($script:alive | ForEach-Object { $_.ProcessId })

                      $script:alive = @([pscustomobject]@{ ProcessId = 1; Path = (Join-Path $runtime 'pgsql\bin\postgres.exe') })
                      $stubborn = { param($exe, $a) 0 }
                      $said = Stop-DarlingLeftoverStore $runtime $data 1 $get $stubborn 6>&1
                      'stubborn=' + ($said | Where-Object { $_ -is [string] -and $_ -in @('none', 'stopped', 'remaining') })
                      'stubbornSaysHowToStop=' + (($said | Out-String) -match 'Stop it by hand')

                      # The real call, to a program that writes to stderr and exits nonzero, as pg_ctl does when the server is already on its way out.
                      $ErrorActionPreference = 'Stop'
                      Copy-Item "$env:SystemRoot\System32\curl.exe" (Join-Path $runtime 'pgsql\bin\pg_ctl.exe') -Force
                      $script:looks = 0
                      $leaving = { $script:looks++; if ($script:looks -lt 3) { [pscustomobject]@{ ProcessId = 1; Path = (Join-Path $runtime 'pgsql\bin\postgres.exe') } } }
                      'stderrThenGone=' + (Stop-DarlingLeftoverStore $runtime $data 5 $leaving 6>$null)
                      """);

                Assert.Equal(
                    [
                        "otherFolderOnly=none", "otherFolderPgCtlCalls=0",
                        "ownStopped=stopped", "ownPgCtlCalls=1",
                        "ownPgCtlArgs=stop -D " + Path.Combine(folder, "store", "pg") + " -m fast -w -t 2",
                        "otherSurvived=2",
                        "stubborn=remaining", "stubbornSaysHowToStop=True", "stderrThenGone=stopped",
                    ],
                    lines);
            }
            finally
            {
                Directory.Delete(folder, recursive: true);
            }
        }
    }
}
