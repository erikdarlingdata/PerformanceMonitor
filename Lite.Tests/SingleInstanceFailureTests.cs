using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9197: a start whose token is denied the single-instance mutex, with no other instance running, used to end in a quiet
/// surface-and-exit with exit code 0. These drive the coordinator through a mutex that is denied, and the start plan and log
/// that report it.
/// </summary>
public sealed class SingleInstanceFailureTests
{
    private sealed class NoPromptsOrPeers : IHandoffPrompts, IProcessInspector
    {
        public bool ConfirmCloseAndContinue(string oldVersion, string newVersion) => false;
        public bool ConfirmRestartAsAdmin(string oldVersion) => false;
        public void ShowMustCloseElevatedManually(string oldVersion) { }
        public void ShowStillStarting(string oldVersion) { }
        public Version? GetReleaseVersion(int pid) => null;
        public int? GetIntegrityLevel(int pid) => null;
        public int CurrentIntegrityLevel() => Win32ProcessInspector.IntegrityMedium;
        public bool CanElevateSameUser() => false;
    }

    private static Mutex DeniedMutex(string name, out bool createdNew) =>
        throw new UnauthorizedAccessException($"Access to the path '{name}' is denied.");

    private static Mutex IoFailureMutex(string name, out bool createdNew) =>
        throw new IOException("The handle is invalid.");

    private static SingleInstanceCoordinator Build(
        string processName, MutexFactory? factory, Action? surface = null, int? currentSession = null, Func<Process, int?>? sessionOf = null)
    {
        var unique = Guid.NewGuid().ToString("N");
        var fake = new NoPromptsOrPeers();
        return new SingleInstanceCoordinator(new SingleInstanceOptions
        {
            MutexName = $"SingleInstanceFailureTests_Mutex_{unique}",
            ProcessName = processName,
            ExitEventName = $"SingleInstanceFailureTests_Exit_{unique}",
            SurfaceRunningInstance = surface ?? (() => { }),
            Prompts = fake,
            Inspector = fake,
            CreateMutex = factory,
            CurrentSessionId = currentSession,
            SessionIdOf = sessionOf,
        });
    }

    [Fact]
    public void ADeniedMutex_WithNoPeerRunning_IsAFailedStart_ThatNamesTheCause()
    {
        var surfaced = 0;
        using var coordinator = Build("NoSuchProcess_" + Guid.NewGuid().ToString("N"), DeniedMutex, () => surfaced++);

        Assert.False(coordinator.TryBecomeOwner());

        Assert.NotNull(coordinator.FailureReason);
        Assert.Contains("mutex", coordinator.FailureReason, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("access denied", coordinator.FailureReason, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(0, surfaced);
    }

    [Fact]
    public void AnIoFailureOnTheMutex_WithNoPeerRunning_IsAFailedStart_ThatCarriesTheMessage()
    {
        using var coordinator = Build("NoSuchProcess_" + Guid.NewGuid().ToString("N"), IoFailureMutex);

        Assert.False(coordinator.TryBecomeOwner());

        Assert.Contains("mutex", coordinator.FailureReason, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("The handle is invalid.", coordinator.FailureReason);
    }

    [Fact]
    public void ADeniedMutex_WithAPeerRunning_SurfacesIt_AndIsNotAFailure()
    {
        /* A real second process stands in for the running instance. The coordinator finds it by process name. */
        var peerInfo = new ProcessStartInfo("ping", "-n 30 127.0.0.1")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
        };
        using var peer = Process.Start(peerInfo)!;
        try
        {
            var surfaced = 0;
            using var coordinator = Build(peer.ProcessName, DeniedMutex, () => surfaced++);

            Assert.False(coordinator.TryBecomeOwner());

            Assert.Null(coordinator.FailureReason);
            Assert.Equal(1, surfaced);
        }
        finally
        {
            try { peer.Kill(); } catch (InvalidOperationException) { /* already exited */ }
        }
    }

    [Fact]
    public void ADeniedMutex_WithAPeerOnlyInAnotherSession_IsAFailedStart_AndNeverSurfacesIt()
    {
        /* The mutex and the events are session-local, so a process of the same name in another session (a headless start under a
           dedicated account beside a user's desktop Lite) cannot be reached and is not a peer. A real process stands in for it,
           and the seam says which session it is in. */
        using var peer = Process.Start(new ProcessStartInfo("ping", "-n 30 127.0.0.1")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
        })!;
        try
        {
            var surfaced = 0;
            using var coordinator = Build(peer.ProcessName, DeniedMutex, () => surfaced++, currentSession: 2, sessionOf: _ => 1);

            Assert.False(coordinator.TryBecomeOwner());

            Assert.NotNull(coordinator.FailureReason);
            Assert.Equal(0, surfaced);
        }
        finally
        {
            try { peer.Kill(); } catch (InvalidOperationException) { /* already exited */ }
        }
    }

    [Fact]
    public void ADeniedMutex_WithAPeerWhoseSessionCannotBeRead_IsAFailedStart()
    {
        using var peer = Process.Start(new ProcessStartInfo("ping", "-n 30 127.0.0.1")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
        })!;
        try
        {
            using var coordinator = Build(peer.ProcessName, DeniedMutex, currentSession: 2, sessionOf: _ => null);

            Assert.False(coordinator.TryBecomeOwner());

            Assert.NotNull(coordinator.FailureReason);
        }
        finally
        {
            try { peer.Kill(); } catch (InvalidOperationException) { /* already exited */ }
        }
    }

    [Fact]
    public void ADeniedMutex_WithAPeerInThisSession_StillSurfacesIt_AndIsNotAFailure()
    {
        using var peer = Process.Start(new ProcessStartInfo("ping", "-n 30 127.0.0.1")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
        })!;
        try
        {
            var surfaced = 0;
            using var coordinator = Build(peer.ProcessName, DeniedMutex, () => surfaced++, currentSession: 2, sessionOf: _ => 2);

            Assert.False(coordinator.TryBecomeOwner());

            Assert.Null(coordinator.FailureReason);
            Assert.Equal(1, surfaced);
        }
        finally
        {
            try { peer.Kill(); } catch (InvalidOperationException) { /* already exited */ }
        }
    }

    [Fact]
    public void ANormalStart_OwnsTheSlot_WithNoFailure()
    {
        using var coordinator = Build("NoSuchProcess_" + Guid.NewGuid().ToString("N"), factory: null);

        Assert.True(coordinator.TryBecomeOwner());

        Assert.Null(coordinator.FailureReason);
    }

    [Theory]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    public void TheStartPlan_MapsAFailedOwnership_ToTheInitFailedCode(bool headless, int dialogs)
    {
        var plan = new LiteStartupPlan(Headless: headless, Stop: false);
        var shown = new System.Collections.Generic.List<string>();

        var code = plan.ExitCodeAfterOwnershipFailure("the reason", shown.Add);

        Assert.Equal(3, code);
        Assert.Equal(LiteStartupPlan.ExitInitFailed, code);
        Assert.Equal(dialogs, shown.Count);
        Assert.All(shown, text => Assert.Equal("the reason", text));
    }

    /// <summary>#12590: a headless start that leaves the other instance running is not a success to a scheduled task.</summary>
    [Theory]
    [InlineData(true, 4)]
    [InlineData(false, 0)]
    public void TheStartPlan_MapsAHandoffExit_ToItsOwnCodeOnlyWhenHeadless(bool headless, int expected) =>
        Assert.Equal(expected, new LiteStartupPlan(Headless: headless, Stop: false).ExitCodeAfterHandoff());
}

/// <summary>
/// #12563: a Yes on the close prompt while the running older instance has not opened its upgrade listener yet. The new start
/// does not kill it, says it is still starting, then surfaces it. A listener that exists takes the normal handoff.
/// </summary>
public sealed class SingleInstanceStillStartingTests
{
    private const int Session = 2;

    internal sealed class RecordingPrompts : IHandoffPrompts, IProcessInspector
    {
        public System.Collections.Generic.List<string> Events { get; } = new();

        public bool ConfirmCloseAndContinue(string oldVersion, string newVersion)
        {
            Events.Add("confirm");
            return true;
        }

        public bool ConfirmRestartAsAdmin(string oldVersion) => false;
        public void ShowMustCloseElevatedManually(string oldVersion) { }
        public void ShowStillStarting(string oldVersion) => Events.Add("still-starting");
        public Version? GetReleaseVersion(int pid) => new Version(0, 0, 1);
        public int? GetIntegrityLevel(int pid) => Win32ProcessInspector.IntegrityMedium;
        public int CurrentIntegrityLevel() => Win32ProcessInspector.IntegrityMedium;
        public bool CanElevateSameUser() => false;
    }

    /* Reports the mutex as opened, not created, as when an older instance holds it. Nothing owns it, so the takeover acquires
       it at once. */
    internal static Mutex HeldByOlderInstance(string name, out bool createdNew)
    {
        createdNew = false;
        return new Mutex(false, name);
    }

    internal static Process StartPeer() =>
        Process.Start(new ProcessStartInfo("ping", "-n 30 127.0.0.1")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
        })!;

    private static SingleInstanceCoordinator Build(Process peer, RecordingPrompts prompts, string exitEventName, bool autoConfirm)
    {
        var unique = Guid.NewGuid().ToString("N");
        return new SingleInstanceCoordinator(new SingleInstanceOptions
        {
            MutexName = $"SingleInstanceStillStartingTests_Mutex_{unique}",
            ProcessName = peer.ProcessName,
            ExitEventName = exitEventName,
            SurfaceRunningInstance = () => prompts.Events.Add("surface"),
            Prompts = prompts,
            Inspector = prompts,
            CreateMutex = HeldByOlderInstance,
            AutoConfirm = autoConfirm,
            CurrentSessionId = Session,
            SessionIdOf = p => p.Id == peer.Id ? Session : null,
        });
    }

    internal static void KillQuietly(Process peer)
    {
        try { peer.Kill(); } catch (InvalidOperationException) { /* already exited */ }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnOlderInstanceWithNoListener_IsNotKilled_TheUserIsToldItIsStillStarting_ThenItIsSurfaced(bool autoConfirm)
    {
        using var peer = StartPeer();
        try
        {
            var prompts = new RecordingPrompts();
            using var coordinator = Build(peer, prompts, "SingleInstanceStillStartingTests_Exit_" + Guid.NewGuid().ToString("N"), autoConfirm);

            var owns = coordinator.TryBecomeOwner();

            Assert.False(owns);
            Assert.False(peer.HasExited);
            Assert.Equal(
                autoConfirm ? new[] { "still-starting", "surface" } : new[] { "confirm", "still-starting", "surface" },
                prompts.Events);
        }
        finally
        {
            KillQuietly(peer);
        }
    }

    [Fact]
    public void AnOlderInstanceWithAListener_ExitsOnTheSignal_AndTheStillStartingMessageIsNeverRaised()
    {
        using var peer = StartPeer();
        try
        {
            var prompts = new RecordingPrompts();
            var eventName = "SingleInstanceStillStartingTests_Exit_" + Guid.NewGuid().ToString("N");
            using var listener = new SingleInstanceSignal(eventName, () => KillQuietly(peer));
            using var coordinator = Build(peer, prompts, eventName, autoConfirm: false);

            var owns = coordinator.TryBecomeOwner();

            Assert.True(owns);
            Assert.Equal(new[] { "confirm" }, prompts.Events);
        }
        finally
        {
            KillQuietly(peer);
        }
    }
}

/// <summary>
/// #12563: a headless start that ends because the old instance is still starting runs before the logger is initialized, so the
/// skipped-notice line it buffered reaches disk only when the start writes the start log folder. Collection
/// <c>app-logger-statics</c>: the test drains the process-wide log buffer and sets the headless statics.
/// </summary>
[Collection("app-logger-statics")]
public sealed class HeadlessStillStartingLogTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "HeadlessStillStartingLog_" + Guid.NewGuid().ToString("N"));
    private readonly bool _wasHeadless = HeadlessUi.IsHeadless;
    private readonly Action<string> _wasInfo = HeadlessUi.Info;

    public void Dispose()
    {
        HeadlessUi.IsHeadless = _wasHeadless;
        HeadlessUi.Info = _wasInfo;
        try
        {
            if (Directory.Exists(_root))
                Directory.Delete(_root, recursive: true);
        }
        catch
        {
            /* Best-effort test cleanup. */
        }
    }

    [Fact]
    public void AHeadlessStart_EndedByAStillStartingOldInstance_LeavesItsSkipLineInTheStartLogFolder()
    {
        var logs = Path.Combine(_root, "logs");
        HeadlessUi.IsHeadless = true;
        HeadlessUi.Info = message => AppLogger.Info("Headless", message);
        AppLogger.DrainBufferedLines();
        using var peer = SingleInstanceStillStartingTests.StartPeer();
        try
        {
            var inspector = new SingleInstanceStillStartingTests.RecordingPrompts();
            var unique = Guid.NewGuid().ToString("N");
            using var coordinator = new SingleInstanceCoordinator(new SingleInstanceOptions
            {
                MutexName = $"HeadlessStillStartingLogTests_Mutex_{unique}",
                ProcessName = peer.ProcessName,
                ExitEventName = $"HeadlessStillStartingLogTests_Exit_{unique}",
                Prompts = new HeadlessHandoffPrompts(),
                Inspector = inspector,
                CreateMutex = SingleInstanceStillStartingTests.HeldByOlderInstance,
                AutoConfirm = true,
                CurrentSessionId = 2,
                SessionIdOf = p => p.Id == peer.Id ? 2 : null,
            });

            Assert.False(coordinator.TryBecomeOwner());
            Assert.Null(coordinator.FailureReason);
            Assert.True(new LiteStartupPlan(Headless: true, Stop: false).WritesStartLogAfterHandoffExit(logs));
        }
        finally
        {
            SingleInstanceStillStartingTests.KillQuietly(peer);
        }

        var text = string.Concat(Directory.GetFiles(logs, "lite_*.log").Select(File.ReadAllText));
        Assert.Contains("[Headless]", text);
    }

    [Fact]
    public void AStartWithAWindow_WritesNoStartLog()
    {
        var logs = Path.Combine(_root, "logs");

        Assert.False(new LiteStartupPlan(Headless: false, Stop: false).WritesStartLogAfterHandoffExit(logs));
        Assert.False(Directory.Exists(logs));
    }
}

/// <summary>#9197: the failed start's reason reaches a log file before the logger is initialized. It shares the log buffer with every other test.</summary>
[Collection("app-logger-statics")]
public sealed class StartFailureLogTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "StartFailureLog_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_root))
                Directory.Delete(_root, recursive: true);
        }
        catch
        {
            /* Best-effort test cleanup. */
        }
    }

    [Fact]
    public void TheReason_ReachesAFile_WithoutTheLoggerEverBeingInitialized_AndTheFolderIsCreated()
    {
        var logs = Path.Combine(_root, "logs");
        var reason = "could not create or open the single-instance mutex: access denied " + Guid.NewGuid().ToString("N");
        AppLogger.DrainBufferedLines();

        Assert.False(Directory.Exists(logs));
        Assert.True(StartFailureLog.Write(reason, logs));

        var text = string.Concat(Directory.GetFiles(logs, "lite_*.log").Select(File.ReadAllText));
        Assert.Contains(reason, text);
    }
}

/// <summary>
/// #9197: the failed start's log goes in the folder the next start's data-root migration keeps. A log folder created under
/// the new root while a legacy root still holds data would send the legacy logs to the rescue folder on the next good start.
/// </summary>
[Collection("app-logger-statics")]
public sealed class StartFailureLogRootTests : IDisposable
{
    private readonly string _parent = Path.Combine(Path.GetTempPath(), "StartFailureLogRoot_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_parent))
                Directory.Delete(_parent, recursive: true);
        }
        catch
        {
            /* Best-effort test cleanup. */
        }
    }

    private string Legacy => Path.Combine(_parent, DataRootMigration.LegacyRootName);
    private string NewRoot => Path.Combine(_parent, DataRootMigration.DataRootName);

    private static void Put(string root, string relative, string content)
    {
        var full = Path.Combine(root, relative);
        Directory.CreateDirectory(Path.GetDirectoryName(full)!);
        File.WriteAllText(full, content);
    }

    private static string LogText(string root) =>
        Directory.Exists(Path.Combine(root, "logs"))
            ? string.Concat(Directory.GetFiles(Path.Combine(root, "logs")).Select(File.ReadAllText))
            : "";

    [Fact]
    public void ALegacyRootWithData_KeepsItsLogsOutOfTheRescueFolder_AndTheFailureLandsInTheRootInUse()
    {
        Put(Legacy, Path.Combine("config", "settings.json"), "{}");
        Put(Legacy, "monitor.duckdb", "store");
        Put(Legacy, Path.Combine("logs", "lite_old.log"), "old-log-line");
        Put(Legacy, "Update.exe", "velopack");
        var reason = "single-instance mutex denied " + Guid.NewGuid().ToString("N");
        AppLogger.DrainBufferedLines();

        Assert.True(StartFailureLog.Write(reason, DataRootMigration.LogDirectoryForStart(Legacy, NewRoot)));
        var result = DataRootMigration.Migrate(Legacy, NewRoot, _ => { });

        Assert.Equal(DataRootMigrationStatus.Migrated, result.Status);
        Assert.Empty(result.Rescued);
        Assert.False(Directory.Exists(Path.Combine(NewRoot, DataRootMigration.RescuedDirName)));
        var text = LogText(NewRoot);
        Assert.Contains(reason, text);
        Assert.Contains("old-log-line", text);
        Assert.True(File.Exists(Path.Combine(NewRoot, "monitor.duckdb")));
    }

    [Fact]
    public void AMigratedNewRoot_WithNothingLeftToMoveInTheLegacyRoot_GetsTheFailureInItsOwnLogs()
    {
        Put(NewRoot, Path.Combine("config", "settings.json"), "{}");
        Put(NewRoot, "monitor.duckdb", "store");
        Put(NewRoot, Path.Combine("logs", "lite_new.log"), "new-log-line");
        Put(Legacy, "Update.exe", "velopack");
        var reason = "single-instance mutex denied " + Guid.NewGuid().ToString("N");
        AppLogger.DrainBufferedLines();

        Assert.True(StartFailureLog.Write(reason, DataRootMigration.LogDirectoryForStart(Legacy, NewRoot)));
        var result = DataRootMigration.Migrate(Legacy, NewRoot, _ => { });

        Assert.Empty(result.Rescued);
        Assert.False(Directory.Exists(Path.Combine(NewRoot, DataRootMigration.RescuedDirName)));
        Assert.False(Directory.Exists(Path.Combine(Legacy, "logs")));
        var text = LogText(NewRoot);
        Assert.Contains(reason, text);
        Assert.Contains("new-log-line", text);
    }

    [Fact]
    public void AFreshInstall_WithNoLegacyRoot_GetsTheFailureInTheNewRoot()
    {
        var reason = "single-instance mutex denied " + Guid.NewGuid().ToString("N");
        AppLogger.DrainBufferedLines();

        Assert.True(StartFailureLog.Write(reason, DataRootMigration.LogDirectoryForStart(Legacy, NewRoot)));

        Assert.Contains(reason, LogText(NewRoot));
        Assert.False(Directory.Exists(Legacy));
    }
}
