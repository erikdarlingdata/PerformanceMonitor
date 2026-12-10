using System;
using System.IO;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10999: <c>server_config</c> runs hourly as well as at connect. Before, the shipped schedule was on-load only (frequency 0), so
/// the collector came due again only on the daily recapture and a setting changed by someone else took up to a day to show.
/// </summary>
public sealed class ServerConfigHourlyLiteTests : IDisposable
{
    private const string Server = "srv-hourly-config";
    private static readonly DateTime Now = DateTime.UtcNow;

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-server-config-hourly-tests-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static bool IsDue(ScheduleManager manager, string collector, DateTime atUtc) =>
        manager.GetDueCollectorsForServer(Server, atUtc).Any(s => s.Name == collector);

    [Fact]
    public void WithTheShippedSchedule_ServerConfigIsDueAgainWithinAnHourOfItsLastRun()
    {
        var manager = new ScheduleManager(_dir);
        manager.MarkCollectorRunForServer(Server, "server_config", Now);

        Assert.False(IsDue(manager, "server_config", Now.AddMinutes(30)));
        Assert.True(IsDue(manager, "server_config", Now.AddMinutes(61)));
    }

    [Fact]
    public void WithTheShippedSchedule_DatabaseConfigStaysOnItsDailyRecapture()
    {
        var manager = new ScheduleManager(_dir);
        manager.MarkCollectorRunForServer(Server, "database_config", Now);

        Assert.False(IsDue(manager, "database_config", Now.AddMinutes(61)));
        Assert.True(IsDue(manager, "database_config", Now.AddMinutes(CollectorScheduleDefaults.OnLoadRecaptureMinutes + 1)));
    }

    [Fact]
    public void TheManualRefresh_RecapturesServerConfigAtTheHourlyDefault_AndAlsoTheOnLoadOnlyCollectors()
    {
        var manager = new ScheduleManager(_dir);

        var names = manager.GetOnLoadCollectorsForServer(Server).Select(s => s.Name).ToList();

        Assert.Contains("server_config", names);
        Assert.Contains("database_config", names);
        Assert.Single(names, n => n == "server_config");
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(60, true)]
    [InlineData(15, false)]
    [InlineData(1440, false)]
    public void ARestart_ReArmsServerConfigOnlyWhenItsScheduleIsUnsetOrTheShippedHourly(int frequencyMinutes, bool reArmed)
    {
        var manager = new ScheduleManager(_dir);
        manager.UpdateSchedule("server_config", frequencyMinutes: frequencyMinutes);
        manager.MarkCollectorRunForServer(Server, "server_config", Now);

        manager.ScheduleInstanceSnapshotsAfterRestartForServer(Server, Now);

        Assert.Equal(reArmed, IsDue(manager, "server_config", Now.AddMinutes(1)));
    }

    [Fact]
    public void TheManualRefresh_LeavesServerConfigOut_WhenItIsDisabled()
    {
        var manager = new ScheduleManager(_dir);
        manager.UpdateSchedule("server_config", enabled: false);

        var names = manager.GetOnLoadCollectorsForServer(Server).Select(s => s.Name).ToList();

        Assert.DoesNotContain("server_config", names);
        Assert.Contains("database_config", names);
    }

    [Fact]
    public void TheTabOpenSweep_RunsServerConfigOnce()
    {
        var manager = new ScheduleManager(_dir);

        var names = manager.GetCollectorsForTabOpen(Server, Now).Select(s => s.Name).ToList();

        Assert.Single(names, n => n == "server_config");
    }

    [Fact]
    public void ARestart_MakesTheHourlyServerConfigDueOnTheNextSweep()
    {
        var manager = new ScheduleManager(_dir);
        manager.MarkCollectorRunForServer(Server, "server_config", Now);
        Assert.False(IsDue(manager, "server_config", Now.AddMinutes(1)));

        manager.ScheduleInstanceSnapshotsAfterRestartForServer(Server, Now);

        Assert.True(IsDue(manager, "server_config", Now.AddMinutes(1)));
    }
}
