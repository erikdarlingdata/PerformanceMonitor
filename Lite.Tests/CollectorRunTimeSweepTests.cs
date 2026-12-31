using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4938, through the scheduler's two real entry points: the scheduled sweep
/// (<see cref="RemoteCollectorService.RunDueCollectorsAsync(DateTime, CancellationToken)"/>) and the run a newly opened
/// server tab starts (<see cref="RemoteCollectorService.RunAllCollectorsForServerAsync"/>). A collector name the
/// dispatch does not know fails before any SQL Server is reached and still writes its collection_log row, so a row
/// per name says whether the run happened. Everything else is the file and the local database, the two things a
/// restart keeps: a daily collector that ran today is not run again, a collector with a run time waits for its time,
/// and opening a tab does not run either.
/// </summary>
public sealed class CollectorRunTimeSweepTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];

    private static long s_nextLogId = -1_000_000;

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-run-time-sweep-tests-").FullName;

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private async Task<(DuckDbInitializer DuckDb, ServerManager Servers, ServerConnection Server)> OpenAsync()
    {
        var duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        _initializers.Add(duckDb);
        await duckDb.InitializeFromTemplateAsync();
        var servers = new ServerManager(_dir);
        var server = new ServerConnection { ServerName = "sweep-test", DisplayName = "sweep-test" };
        servers.AddServer(server);
        return (duckDb, servers, server);
    }

    /* The server's own schedule, set on a new scheduler (a restart: nothing about runs is in memory). The scheduler is
       built from the folder first: a load drops collectors the dispatch does not know, and these names are made up. */
    private ScheduleManager NewScheduler(ServerConnection server, params (string Name, int Frequency, string? RunAt)[] collectors)
    {
        var manager = new ScheduleManager(_dir);
        manager.SetScheduleForServer(server.Id, collectors.Select(c => new CollectorSchedule
        {
            Name = c.Name,
            Enabled = true,
            FrequencyMinutes = c.Frequency,
            RetentionDays = 30,
            RunAt = c.RunAt,
        }).ToList());
        return manager;
    }

    private static async Task LogAsync(DuckDbInitializer duckDb, ServerConnection server, string collector, DateTime utc)
    {
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
            VALUES ($1, $2, 'sweep-test', $3, $4, 10, 'SUCCESS')";
        command.Parameters.Add(new DuckDBParameter { Value = Interlocked.Decrement(ref s_nextLogId) });
        command.Parameters.Add(new DuckDBParameter { Value = RemoteCollectorService.GetServerId(server) });
        command.Parameters.Add(new DuckDBParameter { Value = collector });
        command.Parameters.Add(new DuckDBParameter { Value = utc });
        await command.ExecuteNonQueryAsync();
    }

    /* How many times the collector ran or was logged for the server. */
    private static async Task<long> RowsAsync(DuckDbInitializer duckDb, ServerConnection server, string collector)
    {
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT count(*) FROM collection_log WHERE server_id = $1 AND collector_name = $2";
        command.Parameters.Add(new DuckDBParameter { Value = RemoteCollectorService.GetServerId(server) });
        command.Parameters.Add(new DuckDBParameter { Value = collector });
        return Convert.ToInt64(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    [Fact]
    public void AFileWithRunAt_LoadsInTheSameWayWhereTheTypeHasNoRunAtField_SoAnOlderLiteStillStartsAndReadsIt()
    {
        /* This test uses nothing that is new in #4938, so it passes on a build that has no run_at field: that build
           reads the file with System.Text.Json defaults, which skip a field the type does not have. What it then does
           with the file: it keeps every schedule and ignores run_at, and the next time it saves the schedule it writes
           the file without run_at (the run time is lost on a downgrade). A load that threw would reset the schedule. */
        File.WriteAllText(Path.Combine(_dir, "collection_schedule.json"), """
            {
              "version": 2,
              "default_schedule": [
                { "name": "wait_stats", "enabled": true, "frequency_minutes": 7, "retention_days": 30 },
                { "name": "index_object_stats", "enabled": true, "frequency_minutes": 1440, "retention_days": 30, "run_at": "02:00" }
              ],
              "server_overrides": {
                "srv": { "collectors": [ { "name": "wait_stats", "enabled": true, "frequency_minutes": 9, "retention_days": 30, "run_at": "03:00" } ] }
              }
            }
            """);

        var manager = new ScheduleManager(_dir);

        Assert.Equal(7, manager.GetDefaultSchedule().First(s => s.Name == "wait_stats").FrequencyMinutes);
        Assert.Equal(1440, manager.GetDefaultSchedule().First(s => s.Name == "index_object_stats").FrequencyMinutes);
        Assert.Equal(9, manager.GetScheduleForServer("srv", "wait_stats")!.FrequencyMinutes);
    }

    [Fact]
    public async Task ARestart_DoesNotRunADailyCollectorAgain_ThatRanEarlierToday_InTheScheduledSweep()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var now = DateTime.UtcNow;
            var scheduler = NewScheduler(server,
                ("no_such_ran_today", 1440, null),
                ("no_such_ran_30h_ago", 1440, null),
                ("no_such_never_ran", 1440, null));
            await LogAsync(duckDb, server, "no_such_ran_today", now.AddHours(-3));
            await LogAsync(duckDb, server, "no_such_ran_30h_ago", now.AddHours(-30));

            /* The restart: a new scheduler and a new service over the same local database, with nothing in memory. */
            var service = new RemoteCollectorService(duckDb, servers, scheduler);
            await service.RunDueCollectorsAsync(now, CancellationToken.None);

            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_ran_today"));
            Assert.Equal(2, await RowsAsync(duckDb, server, "no_such_ran_30h_ago"));
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_never_ran"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    /* #7215: the scheduled sweep, the run a newly opened tab starts and the tab's on-load re-collection share one
       telemetry slot per server, so a server's runs take turns. The test holds the server's turn and starts both
       entry points; nothing may run until the turn is released. Another server is not held back. */
    [Fact]
    public async Task TheSweep_AndTheTabOpenRun_WaitForTheServersTurn_AndOtherServersDoNot()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var other = new ServerConnection { ServerName = "sweep-test-other", DisplayName = "sweep-test-other" };
            /* Not added to the server list, so the sweep does not run it and take its turn. */
            var scheduler = NewScheduler(server, ("no_such_daily", 1440, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);

            var turn = await service.AcquireServerRunAsync(server);
            Task sweep;
            Task tabOpen;
            try
            {
                sweep = Task.Run(() => service.RunDueCollectorsAsync(DateTime.UtcNow, CancellationToken.None));
                tabOpen = Task.Run(() => service.RunAllCollectorsForServerAsync(server));

                await Task.Delay(500);
                Assert.False(sweep.IsCompleted);
                Assert.False(tabOpen.IsCompleted);
                Assert.Equal(0, await RowsAsync(duckDb, server, "no_such_daily"));

                using var otherTurn = await service.AcquireServerRunAsync(other).WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                turn.Dispose();
            }

            await Task.WhenAll(sweep, tabOpen).WaitAsync(TimeSpan.FromSeconds(30));

            /* Both runs finish once the turn is released, and the collector ran once. Which of the two gets the turn first is up to the
               runner, so this does not pin #7269 on its own: the two orders test below does. */
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_daily"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    /* #7269: the sweep reads its due list at a cycle time taken before it gets the server's turn. Each order is driven on purpose by
       running the first entry point to the end before the second starts. Tab-open first is the order that ran the daily collector
       twice before the fix (the tab's stamp is after the cycle time, and a stamp ahead of the clock reads as a clock step, so the
       collector was due again); sweep first holds the other side, the tab not running what the sweep just ran. */
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADailyCollector_RunsOnce_WhicheverOfTheTabOpenAndTheSweepTakesTheTurnFirst(bool tabOpenFirst)
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var scheduler = NewScheduler(server, ("no_such_daily", 1440, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);
            var cycleStart = DateTime.UtcNow.AddSeconds(-5);

            if (tabOpenFirst)
            {
                await service.RunAllCollectorsForServerAsync(server);
                await service.RunDueCollectorsAsync(cycleStart, CancellationToken.None);
            }
            else
            {
                await service.RunDueCollectorsAsync(cycleStart, CancellationToken.None);
                await service.RunAllCollectorsForServerAsync(server);
            }

            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_daily"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    /* #7269: the sweep's window for "ran since the cycle time" ends when it got the server's turn, not when it reads the list. A stamp
       written after the turn, here during the XE reconcile that follows it, is ahead of the clock the window ends at: it is a clock
       step (#4732), so the collector is due at once. With the window ending at the list read, that stamp fell inside it and the
       collector was held back for a run that never happened. The reconcile's clock hook stands in for the time those steps take. */
    [Fact]
    public async Task AStampWrittenAfterTheSweepGotTheTurn_IsAClockStep_NotARunSinceTheCycleTime()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var scheduler = NewScheduler(server, ("no_such_hourly", 60, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);
            var cycleStart = DateTime.UtcNow;
            var stamped = false;
            service.LongQueryTraceUtcNowForTests = () =>
            {
                if (!stamped)
                {
                    stamped = true;
                    /* Let the clock move past the time the sweep took its turn, take the stamp, then move past the stamp. */
                    var before = DateTime.UtcNow;
                    SpinWait.SpinUntil(() => DateTime.UtcNow > before);
                    var stamp = DateTime.UtcNow;
                    SpinWait.SpinUntil(() => DateTime.UtcNow > stamp);
                    scheduler.SeedLastRunsForServer(server.Id, new Dictionary<string, DateTime> { ["no_such_hourly"] = stamp });
                }

                return DateTime.UtcNow;
            };

            await service.RunDueCollectorsAsync(cycleStart, CancellationToken.None);

            Assert.True(stamped);
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_hourly"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task OpeningATab_DoesNotRunADailyCollectorThatRanToday_OrOneWithARunTime_ButRunsTheOnLoadAndTheHourlyOnes()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var now = DateTime.UtcNow;
            var scheduler = NewScheduler(server,
                ("no_such_on_load", 0, null),
                ("no_such_on_load_run_time", 0, "03:00"),
                ("no_such_daily_ran_today", 1440, null),
                ("no_such_daily_ran_30h_ago", 1440, null),
                ("no_such_daily_run_time", 1440, "03:00"),
                ("no_such_hourly", 60, null));
            await LogAsync(duckDb, server, "no_such_daily_ran_today", now.AddHours(-3));
            await LogAsync(duckDb, server, "no_such_daily_ran_30h_ago", now.AddHours(-30));
            await LogAsync(duckDb, server, "no_such_daily_run_time", now.AddHours(-30));

            var service = new RemoteCollectorService(duckDb, servers, scheduler);
            await service.RunAllCollectorsForServerAsync(server);

            /* The connect capture of an on-load collector still runs, and so does an hourly collector. */
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_on_load"));
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_on_load_run_time"));
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_hourly"));

            /* A daily collector that ran today is left alone; one that is due runs; one with a run time waits for it. */
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_daily_ran_today"));
            Assert.Equal(2, await RowsAsync(duckDb, server, "no_such_daily_ran_30h_ago"));
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_daily_run_time"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task ACollectorWithARunTime_RunsInTheScheduledSweepOnlyInsideItsHour_AndAMissedDayIsNotReplayed()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            /* No server_properties row: the clock is unknown, so the run time reads as UTC. The slot is today's date at
               the run time plus the server's fixed spread; the sweeps below are timed from it. */
            var today = DateOnly.FromDateTime(DateTime.UtcNow);
            var slot = CollectorRunTime.SlotUtc(today, 120, RemoteCollectorService.GetServerId(server), CollectorRunTime.LocalIsUtc);
            var scheduler = NewScheduler(server, ("no_such_run_time", 1440, "02:00"));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);

            /* Before the hour, and after it with no run on record (Lite was closed through the whole hour): no run. */
            await service.RunDueCollectorsAsync(slot - TimeSpan.FromMinutes(1), CancellationToken.None);
            Assert.Equal(0, await RowsAsync(duckDb, server, "no_such_run_time"));
            await service.RunDueCollectorsAsync(slot + CollectorRunTime.Grace + TimeSpan.FromMinutes(1), CancellationToken.None);
            Assert.Equal(0, await RowsAsync(duckDb, server, "no_such_run_time"));

            /* Inside the hour: one run. A made-up collector fails, and a failed attempt still ends that day's run (#4938),
               so the same hour does not run it twice. */
            await service.RunDueCollectorsAsync(slot + TimeSpan.FromMinutes(10), CancellationToken.None);
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_run_time"));
            await service.RunDueCollectorsAsync(slot + TimeSpan.FromMinutes(20), CancellationToken.None);
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_run_time"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task ACollectorWithARunTime_ThatKeepsFailing_RunsOnceInsideItsHour_NotOnEverySweep_AndTheNextDaysSlotRunsItAgain()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var today = DateOnly.FromDateTime(DateTime.UtcNow);
            var id = RemoteCollectorService.GetServerId(server);
            var slot = CollectorRunTime.SlotUtc(today, 120, id, CollectorRunTime.LocalIsUtc);
            var nextSlot = CollectorRunTime.SlotUtc(today.AddDays(1), 120, id, CollectorRunTime.LocalIsUtc);

            /* A made-up collector fails on every attempt and writes one ERROR row per attempt. The scheduler used to
               treat the failure as "not run", so every sweep of the hour ran the collector again, while the startup
               read of the log had always counted that row as the run. */
            var scheduler = NewScheduler(server, ("no_such_failing_run_time", 1440, "02:00"));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);

            foreach (var minutes in new[] { 1, 2, 3, 10, 30, 59 })
            {
                await service.RunDueCollectorsAsync(slot + TimeSpan.FromMinutes(minutes), CancellationToken.None);
            }

            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_failing_run_time"));

            /* The rest of the day: no run. The next due time is the next day's slot, not another try on a later sweep. */
            await service.RunDueCollectorsAsync(slot + TimeSpan.FromHours(5), CancellationToken.None);
            await service.RunDueCollectorsAsync(nextSlot - TimeSpan.FromMinutes(1), CancellationToken.None);
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_failing_run_time"));

            /* The next day's slot runs it once more, and fails once more, and ends that day too. */
            foreach (var minutes in new[] { 5, 15, 45 })
            {
                await service.RunDueCollectorsAsync(nextSlot + TimeSpan.FromMinutes(minutes), CancellationToken.None);
            }

            Assert.Equal(2, await RowsAsync(duckDb, server, "no_such_failing_run_time"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task ADailyCollectorWithNoRunTime_ThatKeepsFailing_RunsOncePerDay_NotOnEverySweep()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var t0 = new DateTime(2026, 7, 15, 9, 0, 0, DateTimeKind.Utc);

            /* A made-up collector fails on every attempt and writes one ERROR row per attempt. The scheduler counted only a
               success for a daily collector with no run time, so a failing one (a missing permission, say) ran on every
               sweep of the day, while the startup read of the log had always counted that row as the run. */
            var scheduler = NewScheduler(server, ("no_such_failing_daily", 1440, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);

            foreach (var minutes in new[] { 0, 1, 2, 3, 10, 30, 59, 120, 600 })
            {
                await service.RunDueCollectorsAsync(t0 + TimeSpan.FromMinutes(minutes), CancellationToken.None);
            }

            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_failing_daily"));

            /* A day after the attempt it is due again, runs once more, fails once more, and ends that day too. */
            await service.RunDueCollectorsAsync(t0 + TimeSpan.FromDays(1) - TimeSpan.FromMinutes(1), CancellationToken.None);
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_failing_daily"));

            foreach (var minutes in new[] { 0, 5, 45 })
            {
                await service.RunDueCollectorsAsync(t0 + TimeSpan.FromDays(1) + TimeSpan.FromMinutes(minutes), CancellationToken.None);
            }

            Assert.Equal(2, await RowsAsync(duckDb, server, "no_such_failing_daily"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    /* #14274: the removal begins inside the first collector's session ensure, which then fails as it does once the
       credential is gone. */
    [Fact]
    public async Task AServerRemovedDuringTheSweep_StartsNoFurtherCollector_AndLeavesNoHealthEntry()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            servers.GetConnectionStatus(server.Id).SqlEngineEdition = 5;
            var serverId = RemoteCollectorService.GetServerId(server);
            var scheduler = NewScheduler(server, ("blocked_process_report", 15, null), ("no_such_second", 15, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);
            var ensures = 0;
            service.XeSessionDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "alpha" });
            service.XeSessionDatabaseEnsureOverrideForTests = async (_, _, _, _) =>
            {
                ensures++;
                await service.DropLongQueryTraceOfRemovedServerAsync(server, CancellationToken.None);
                service.ClearHealthForServer(serverId);
                throw new InvalidOperationException("no credential");
            };

            await service.RunDueCollectorsAsync(DateTime.UtcNow, CancellationToken.None);

            Assert.Equal(1, ensures);
            Assert.Equal(0, await RowsAsync(duckDb, server, "no_such_second"));
            Assert.Equal(0, service.GetHealthSummary(serverId).TotalCollectors);
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    /* Import Settings keeps the id the server had in the old file, so the server comes back under the removed one's id (#14274). */
    private async Task<ServerConnection> RemoveAndImportAgainAsync(RemoteCollectorService service, ServerManager servers, ServerConnection server)
    {
        var exported = Path.Combine(_dir, "exported-servers.json");
        File.Copy(Path.Combine(_dir, "servers.json"), exported);
        await service.DropLongQueryTraceOfRemovedServerAsync(server, CancellationToken.None);
        service.DeleteRemovedServer(server);
        Assert.Empty(servers.GetAllServers());

        Assert.Equal(1, servers.ImportServersFromFile(exported).Imported);
        var imported = Assert.Single(servers.GetAllServers());
        Assert.Equal(server.Id, imported.Id);
        Assert.NotSame(server, imported);
        return imported;
    }

    [Fact]
    public async Task ARemovedServerThatIsImportedAgain_IsCollectedAgain()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var service = new RemoteCollectorService(duckDb, servers, NewScheduler(server, ("no_such_imported", 15, null)));
            var imported = await RemoveAndImportAgainAsync(service, servers, server);

            await service.RunDueCollectorsAsync(DateTime.UtcNow, CancellationToken.None);

            Assert.Equal(1, await RowsAsync(duckDb, imported, "no_such_imported"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task AQueuedRunOfTheRemovedServer_StaysStopped_AfterTheServerIsImportedAgain()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var service = new RemoteCollectorService(duckDb, servers, NewScheduler(server, ("no_such_queued", 15, null)));
            var imported = await RemoveAndImportAgainAsync(service, servers, server);

            await service.RunCollectorAsync(server, "no_such_queued", null, CancellationToken.None);
            Assert.Equal(0, await RowsAsync(duckDb, server, "no_such_queued"));

            await service.RunCollectorAsync(imported, "no_such_queued", null, CancellationToken.None);
            await service.RunCollectorAsync(server, "no_such_queued", null, CancellationToken.None);
            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_queued"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task AServerWhoseRemovalFailed_StaysRegistered_AndIsCollectedAgain()
    {
        var (duckDb, servers, server) = await OpenAsync();
        var serversFile = Path.Combine(_dir, "servers.json");
        try
        {
            var scheduler = NewScheduler(server, ("no_such_kept", 15, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);
            await service.DropLongQueryTraceOfRemovedServerAsync(server, CancellationToken.None);

            File.SetAttributes(serversFile, FileAttributes.ReadOnly);
            Assert.ThrowsAny<Exception>(() => service.DeleteRemovedServer(server));
            Assert.Same(server, Assert.Single(servers.GetAllServers()));

            await service.RunDueCollectorsAsync(DateTime.UtcNow, CancellationToken.None);

            Assert.Equal(1, await RowsAsync(duckDb, server, "no_such_kept"));
        }
        finally
        {
            File.SetAttributes(serversFile, FileAttributes.Normal);
            duckDb.Dispose();
        }
    }

    [Fact]
    public async Task AFailingCollectorThatRunsEveryFifteenMinutes_StillTriesAgainOnTheNextSweep()
    {
        var (duckDb, servers, server) = await OpenAsync();
        try
        {
            var t0 = new DateTime(2026, 7, 15, 9, 0, 0, DateTimeKind.Utc);

            /* A shorter interval keeps the old rule: only a success counts, so a failing collector runs on every sweep. */
            var scheduler = NewScheduler(server, ("no_such_failing_frequent", 15, null));
            var service = new RemoteCollectorService(duckDb, servers, scheduler);

            foreach (var minutes in new[] { 0, 1, 2, 3 })
            {
                await service.RunDueCollectorsAsync(t0 + TimeSpan.FromMinutes(minutes), CancellationToken.None);
            }

            Assert.Equal(4, await RowsAsync(duckDb, server, "no_such_failing_frequent"));
        }
        finally
        {
            duckDb.Dispose();
        }
    }
}
