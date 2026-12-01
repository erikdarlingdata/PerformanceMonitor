using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10166: Lite's half of the re-read after an instance restart. A run that saw the instance's identity move calls
/// <see cref="ScheduleManager.ScheduleInstanceSnapshotsAfterRestartForServer"/>, which makes <c>server_properties</c>,
/// <c>server_config</c> and <c>trace_flags</c> (on-load collectors, recaptured daily) due on the next sweep instead of up to a day later.
/// </summary>
public sealed class RestartSnapshotRearmLiteTests : IDisposable
{
    private const string Server = "srv-restart";
    private static readonly string[] Snapshots = ["server_properties", "server_config", "trace_flags"];
    private static readonly DateTime Now = DateTime.UtcNow;

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-restart-rearm-tests-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static bool IsDue(ScheduleManager manager, string collector, DateTime atUtc) =>
        manager.GetDueCollectorsForServer(Server, atUtc).Any(s => s.Name == collector);

    /// <summary>A server whose snapshots all ran just now, so none is due for a day.</summary>
    private ScheduleManager SettledManager()
    {
        var manager = new ScheduleManager(_dir);
        foreach (var name in Snapshots)
        {
            manager.MarkCollectorRunForServer(Server, name, Now);
        }

        return manager;
    }

    [Fact]
    public void ARestart_MakesTheThreeSnapshotsDueOnTheNextSweep()
    {
        var manager = SettledManager();
        foreach (var name in Snapshots)
        {
            Assert.False(IsDue(manager, name, Now.AddMinutes(30)), name);
        }

        Assert.Equal(3, manager.ScheduleInstanceSnapshotsAfterRestartForServer(Server, Now));

        foreach (var name in Snapshots)
        {
            Assert.True(IsDue(manager, name, Now.AddMinutes(1)), name);
        }
    }

    [Fact]
    public void AFrequencyAboveZero_KeepsItsFixedSchedule()
    {
        var manager = SettledManager();
        manager.SetScheduleForServer(Server, new List<CollectorSchedule>
        {
            new() { Name = "server_properties", Enabled = true, FrequencyMinutes = 600 },
            new() { Name = "server_config", Enabled = true, FrequencyMinutes = 0 },
            new() { Name = "trace_flags", Enabled = false, FrequencyMinutes = 0 },
        });

        Assert.Equal(1, manager.ScheduleInstanceSnapshotsAfterRestartForServer(Server, Now));

        Assert.False(IsDue(manager, "server_properties", Now.AddMinutes(30)));
        Assert.True(IsDue(manager, "server_config", Now.AddMinutes(1)));
        Assert.False(IsDue(manager, "trace_flags", Now.AddMinutes(30)));
    }

    [Fact]
    public void ACollectorWithARunTime_KeepsItsTimeOfDay()
    {
        var manager = SettledManager();
        manager.SetScheduleForServer(Server, new List<CollectorSchedule>
        {
            new() { Name = "server_properties", Enabled = true, FrequencyMinutes = 0, RunAt = "03:00" },
        });

        Assert.Equal(0, manager.ScheduleInstanceSnapshotsAfterRestartForServer(Server, Now));
    }
}
