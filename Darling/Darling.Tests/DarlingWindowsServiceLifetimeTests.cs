/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using System.ServiceProcess;
using System.Threading;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Chat;
using PerformanceMonitor.Darling.Service.Hosting;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11703: the Windows service accepts SERVICE_CONTROL_PRESHUTDOWN and stops the host (and with it the managed store)
/// on it, so the store is stopped before Windows sends its hidden console the shutdown event, which PostgreSQL 18 turns
/// into a shutdown checkpoint under live writers (the PANIC and the crash recovery on the next start). A real
/// shutdown needs a restart, so these drive the lifetime's own control handling with control code 15 the way SCM
/// does: no process is started and no service is registered.
/// </summary>
[Trait("Platform", "Windows")]
public sealed class DarlingWindowsServiceLifetimeTests
{
    private const int ServiceStopped = 1;

    [Fact]
    public void Lifetime_AcceptsPreshutdown_SoScmSendsTheControl()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        using var lifetime = NewLifetime(new RecordingApplicationLifetime());

        /* ServiceMainCallback reports this field's value to SCM as the controls the service accepts. */
        var accepted = (int)typeof(ServiceBase).GetField("_acceptedCommands", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(lifetime)!;
        Assert.Equal(DarlingWindowsServiceLifetime.ServiceAcceptPreshutdown, accepted & DarlingWindowsServiceLifetime.ServiceAcceptPreshutdown);
    }

    [Fact]
    public void PreshutdownControl_StopsTheHostThenReportsStopped()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        var application = new RecordingApplicationLifetime();
        using var lifetime = NewLifetime(application);

        /* What SCM's control 15 reaches: ServiceCommandCallback queues DeferredCustomCommand, which calls this. */
        typeof(ServiceBase).GetMethod("OnCustomCommand", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(lifetime, [DarlingWindowsServiceLifetime.ServiceControlPreshutdown]);

        Assert.True(application.StopRequested, "control 15 must start the host stop that runs pg_ctl stop");
        Assert.Equal(ServiceStopped, CurrentState(lifetime));
    }

    [Fact]
    public void OtherCustomControl_DoesNotStopTheHost()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        var application = new RecordingApplicationLifetime();
        using var lifetime = NewLifetime(application);

        typeof(ServiceBase).GetMethod("OnCustomCommand", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(lifetime, [200]);

        Assert.False(application.StopRequested);
    }

    [Fact]
    public void Registration_AsAService_ResolvesThePreshutdownLifetime_AndAConsoleRunDoesNot()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        Assert.IsType<DarlingWindowsServiceLifetime>(ResolveHostLifetime(isWindowsService: true));
        Assert.IsNotType<DarlingWindowsServiceLifetime>(ResolveHostLifetime(isWindowsService: false));
    }

    /// <summary>
    /// The lifetime reports STOPPED once the host's stop ends or its ShutdownTimeout runs out, and the host stops waiting for the
    /// worker at the same moment. With the 30 second default a stop that runs the worker's drains and then pg_ctl stop (up to 210
    /// seconds) reports STOPPED with the store still stopping, which is the console event again. A service gets a timeout that
    /// covers the worker's own stop budgets and the store stop. A console run keeps the default.
    /// </summary>
    [Fact]
    public void Registration_AsAService_GivesTheHostATimeoutThatCoversTheStoreStop_AndAConsoleRunKeepsTheDefault()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        var serviceTimeout = ResolveHostOptions(isWindowsService: true).ShutdownTimeout;
        var consoleTimeout = ResolveHostOptions(isWindowsService: false).ShutdownTimeout;

        /* The hosts that stop before the worker, then the drains of the sweeps and of the daily purge, the sample flush and pg_ctl stop. */
        var worstStop = SlackSocketModeHostService.StopTimeout + (DarlingHostBinding.RequestDrainTimeout * 3)
            + (DarlingWorker.ShutdownDrainBudget * 2) + DarlingWorker.ShutdownSampleFlushBudget + DarlingManagedPostgres.StopTimeout;
        Assert.True(serviceTimeout >= worstStop, $"the host's {serviceTimeout} must cover the worst stop of {worstStop}");
        Assert.Equal(new HostOptions().ShutdownTimeout, consoleTimeout);

        /* SCM's preshutdown wait (set by the install scripts) has to outlast the host's. */
        Assert.True(DarlingWindowsServiceLifetime.PreshutdownTimeout > serviceTimeout);
    }

    private static HostOptions ResolveHostOptions(bool isWindowsService)
    {
        using var provider = BuildProvider(isWindowsService);
        return provider.GetRequiredService<IOptions<HostOptions>>().Value;
    }

    private static IHostLifetime ResolveHostLifetime(bool isWindowsService)
    {
        using var provider = BuildProvider(isWindowsService);
        return provider.GetRequiredService<IHostLifetime>();
    }

    private static ServiceProvider BuildProvider(bool isWindowsService)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IHostEnvironment>(new FakeEnvironment());
        services.AddSingleton<IHostApplicationLifetime>(new RecordingApplicationLifetime());
        services.AddSingleton<Microsoft.Extensions.Logging.ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddOptions();
        /* AddWindowsService registers this only for a process SCM started, which this one is not. */
        services.Configure<WindowsServiceLifetimeOptions>(options => options.ServiceName = "PerformanceMonitor Darling Test");
        /* The console lifetime the host registers on its own, which a service replaces. */
        services.AddSingleton<IHostLifetime, FakeConsoleLifetime>();

        if (OperatingSystem.IsWindows())
        {
            DarlingWindowsServiceLifetime.AddDarlingWindowsService(services, options => options.ServiceName = "t", isWindowsService);
        }

        return services.BuildServiceProvider();
    }

    [System.Runtime.Versioning.SupportedOSPlatform("windows")]
    private static DarlingWindowsServiceLifetime NewLifetime(IHostApplicationLifetime application)
    {
        /* A short ShutdownTimeout: nothing here ever signals ApplicationStopped, so OnStop waits it out. */
        var lifetime = new DarlingWindowsServiceLifetime(
            new FakeEnvironment(),
            application,
            NullLoggerFactory.Instance,
            Options.Create(new HostOptions { ShutdownTimeout = TimeSpan.FromMilliseconds(50) }),
            Options.Create(new WindowsServiceLifetimeOptions { ServiceName = "PerformanceMonitor Darling Test" }))
        {
            /* AutoLog writes the stop to the Application event log, which the test account may not own. */
            AutoLog = false,
        };
        return lifetime;
    }

    /// <summary>ServiceBase keeps the state it reports to SCM in its private SERVICE_STATUS.</summary>
    private static int CurrentState(ServiceBase service)
    {
        var status = typeof(ServiceBase).GetField("_status", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(service)!;
        return (int)status.GetType().GetField("currentState", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!.GetValue(status)!;
    }

    private sealed class RecordingApplicationLifetime : IHostApplicationLifetime
    {
        private int _stopRequested;

        public bool StopRequested => Volatile.Read(ref _stopRequested) == 1;

        public CancellationToken ApplicationStarted => CancellationToken.None;

        public CancellationToken ApplicationStopping => CancellationToken.None;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication() => Interlocked.Exchange(ref _stopRequested, 1);
    }

    private sealed class FakeEnvironment : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = "Test";

        public string ApplicationName { get; set; } = "Darling.Tests";

        public string ContentRootPath { get; set; } = AppContext.BaseDirectory;

        public Microsoft.Extensions.FileProviders.IFileProvider ContentRootFileProvider { get; set; } = new Microsoft.Extensions.FileProviders.NullFileProvider();
    }

    private sealed class FakeConsoleLifetime : IHostLifetime
    {
        public System.Threading.Tasks.Task WaitForStartAsync(CancellationToken cancellationToken) => System.Threading.Tasks.Task.CompletedTask;

        public System.Threading.Tasks.Task StopAsync(CancellationToken cancellationToken) => System.Threading.Tasks.Task.CompletedTask;
    }
}
