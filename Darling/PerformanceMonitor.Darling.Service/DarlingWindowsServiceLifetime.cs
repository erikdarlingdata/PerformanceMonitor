/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using System.Runtime.Versioning;
using System.ServiceProcess;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11703: the Windows-service lifetime that stops the host, and the managed PostgreSQL 18 store with it, on SERVICE_CONTROL_PRESHUTDOWN,
/// before Windows sends the console shutdown event to the store's processes.
/// <para>
/// The store starts through pg_ctl with no window, so every store process shares one hidden console. At system shutdown Windows sends
/// CTRL_SHUTDOWN_EVENT to it and PostgreSQL turns it into SIGINT in each process. In PostgreSQL 18 the checkpointer's SIGINT handler starts
/// the shutdown checkpoint while backends can still write, which is the PANIC "concurrent write-ahead log activity while database system
/// is shutting down" and a crash recovery on the next start. The SERVICE_CONTROL_SHUTDOWN stop <see cref="WindowsServiceLifetime"/> handles
/// arrives after that event (218 to 344 ms in 12 restarts measured on #11703). PRESHUTDOWN arrives first, and the service reports STOPPED
/// only after <c>DarlingManagedPostgres.StopIfStartedByThisProcessAsync</c> has run <c>pg_ctl stop -m fast</c>. The order is the worker's
/// drains and flush, then the store stop, then STOPPED.
/// </para>
/// <para>
/// <see cref="WindowsServiceLifetime"/> waits for <c>ApplicationStopped</c> for at most <see cref="HostOptions.ShutdownTimeout"/> (30 seconds
/// by default), and the host stops waiting for the worker then too, so a longer stop would report STOPPED with <c>pg_ctl stop</c> still
/// running. A service therefore gets <see cref="ServiceShutdownTimeout"/>, and SCM gets <see cref="PreshutdownTimeout"/> from
/// install-darling.ps1 and upgrade-darling.ps1. A console run and Linux keep the default.
/// </para>
/// <para>
/// Neither <see cref="ServiceBase"/> nor <see cref="WindowsServiceLifetime"/> can accept the control, so the accepted-controls mask is set
/// through <see cref="ServiceBase"/>'s private field, which <c>ServiceMainCallback</c> copies into the status sent to SCM. Control 15 then
/// reaches <see cref="OnCustomCommand"/>, where the stop is the same <see cref="ServiceBase.Stop"/> a STOP control takes. A service SCM has
/// already seen STOPPED never receives SERVICE_CONTROL_SHUTDOWN.
/// </para>
/// </summary>
[SupportedOSPlatform("windows")]
internal sealed class DarlingWindowsServiceLifetime : WindowsServiceLifetime
{
    /// <summary>SERVICE_CONTROL_PRESHUTDOWN (winsvc.h).</summary>
    internal const int ServiceControlPreshutdown = 15;

    /// <summary>SERVICE_ACCEPT_PRESHUTDOWN (winsvc.h).</summary>
    internal const int ServiceAcceptPreshutdown = 0x100;

    /// <summary>
    /// The longest the worker's stop takes when every bounded wait runs to its limit (#11703): the sweeps' and daily purge's drains
    /// (<see cref="DarlingWorker.ShutdownDrainBudget"/> each), the query-tag sightings' wait and last flush
    /// (<see cref="QueryTagSightingBuffer.ShutdownFlushLimit"/> each), the start history's flush, the sample flush, then <c>pg_ctl stop</c>.
    /// The other waits observe the stopping token. The MCP and web hosts stop before the worker under the same timeout.
    /// </summary>
    internal static TimeSpan ServiceShutdownTimeout =>
        (DarlingWorker.ShutdownDrainBudget * 2)
        + (QueryTagSightingBuffer.ShutdownFlushLimit * 2)
        + ServiceStartRecorder.FinalFlushBudget
        + DarlingWorker.ShutdownSampleFlushBudget
        + DarlingManagedPostgres.StopTimeout;

    /// <summary>
    /// How long SCM waits after SERVICE_CONTROL_PRESHUTDOWN for STOPPED: <see cref="ServiceShutdownTimeout"/> plus a margin. The install and
    /// upgrade scripts set the same milliseconds (155000), and docs/darling/install.md gives it for a hand install.
    /// </summary>
    internal static TimeSpan PreshutdownTimeout => ServiceShutdownTimeout + TimeSpan.FromSeconds(15);

    public DarlingWindowsServiceLifetime(
        IHostEnvironment environment,
        IHostApplicationLifetime applicationLifetime,
        ILoggerFactory loggerFactory,
        IOptions<HostOptions> optionsAccessor,
        IOptions<WindowsServiceLifetimeOptions> windowsServiceOptionsAccessor)
        : base(environment, applicationLifetime, loggerFactory, optionsAccessor, windowsServiceOptionsAccessor)
    {
        if (!TryAcceptPreshutdown(this))
        {
            /* The service still runs and still stops on SHUTDOWN, which is the behaviour before #11703. */
            loggerFactory.CreateLogger("Microsoft.Hosting.Lifetime").LogWarning(
                "#11703: the service could not be set to accept the preshutdown control, so the store stops on the shutdown control, after Windows signals its console.");
        }
    }

    /// <summary>
    /// <c>AddWindowsService</c> and then this lifetime in its place, only when the process runs as a Windows service. A console run and Linux
    /// keep the host's lifetime and its 30 second <see cref="HostOptions.ShutdownTimeout"/>. The last <see cref="IHostLifetime"/>
    /// registration is the one the host resolves.
    /// </summary>
    internal static IServiceCollection AddDarlingWindowsService(
        IServiceCollection services, Action<WindowsServiceLifetimeOptions> configure, bool isWindowsService)
    {
        services.AddWindowsService(configure);
        if (isWindowsService)
        {
            services.AddSingleton<IHostLifetime, DarlingWindowsServiceLifetime>();
            services.Configure<HostOptions>(options => options.ShutdownTimeout = ServiceShutdownTimeout);
        }

        return services;
    }

    /// <summary>
    /// Adds SERVICE_ACCEPT_PRESHUTDOWN to the controls <paramref name="service"/> reports to SCM. False when <see cref="ServiceBase"/> no
    /// longer has the field, so a runtime change shows as a logged warning and a failing lifetime test, never a service that cannot start.
    /// </summary>
    internal static bool TryAcceptPreshutdown(ServiceBase service)
    {
        var field = typeof(ServiceBase).GetField("_acceptedCommands", BindingFlags.Instance | BindingFlags.NonPublic);
        if (field is null || field.FieldType != typeof(int))
        {
            return false;
        }

        field.SetValue(service, (int)field.GetValue(service)! | ServiceAcceptPreshutdown);
        return true;
    }

    protected override void OnCustomCommand(int command)
    {
        if (command == ServiceControlPreshutdown)
        {
            Stop();
            return;
        }

        base.OnCustomCommand(command);
    }
}
