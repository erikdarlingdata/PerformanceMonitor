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

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11703: the Windows-service lifetime that stops the host, and the managed PostgreSQL 18 store with it, on
/// SERVICE_CONTROL_PRESHUTDOWN, before Windows sends the console shutdown event to the store's processes.
/// <para>
/// The store is started through pg_ctl with no window, so every store process shares one hidden console. At system
/// shutdown Windows sends CTRL_SHUTDOWN_EVENT to the processes on that console, and PostgreSQL turns it into SIGINT in
/// each one. In PostgreSQL 18 the checkpointer's SIGINT handler starts the shutdown checkpoint while backends can still
/// write, which is the PANIC "concurrent write-ahead log activity while database system is shutting down" and a crash
/// recovery on the next start. The SERVICE_CONTROL_SHUTDOWN stop that <see cref="WindowsServiceLifetime"/> already
/// handles arrives after that console event (218 to 344 ms after it in the 12 restarts measured on #11703). The
/// PRESHUTDOWN control arrives first, and the service reports STOPPED (so SCM moves on) only after
/// <c>DarlingManagedPostgres.StopIfStartedByThisProcessAsync</c> has run <c>pg_ctl stop -m fast</c>. The worker's
/// stop-time flush writes to the store, so the order stays host stop, then store stop, then STOPPED.
/// </para>
/// <para>
/// Neither <see cref="ServiceBase"/> nor <see cref="WindowsServiceLifetime"/> has a way to accept the control, so the
/// accepted-controls mask is set through <see cref="ServiceBase"/>'s private field, which <c>ServiceMainCallback</c>
/// copies into the status it reports to SCM. SCM then sends control 15 to <see cref="OnCustomCommand"/>, where the stop
/// is the same <see cref="ServiceBase.Stop"/> a STOP control takes (STOP_PENDING, <c>OnStop</c> waits for the host, then
/// STOPPED). A service SCM has already seen STOPPED never receives SERVICE_CONTROL_SHUTDOWN.
/// </para>
/// </summary>
[SupportedOSPlatform("windows")]
internal sealed class DarlingWindowsServiceLifetime : WindowsServiceLifetime
{
    /// <summary>SERVICE_CONTROL_PRESHUTDOWN (winsvc.h).</summary>
    internal const int ServiceControlPreshutdown = 15;

    /// <summary>SERVICE_ACCEPT_PRESHUTDOWN (winsvc.h).</summary>
    internal const int ServiceAcceptPreshutdown = 0x100;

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
    /// <c>AddWindowsService</c> (the event log provider, the service name option, the stock lifetime) and then this
    /// lifetime in its place, only when the process runs as a Windows service. A console run and Linux keep the host's
    /// own lifetime. The last <see cref="IHostLifetime"/> registration is the one the host resolves.
    /// </summary>
    internal static IServiceCollection AddDarlingWindowsService(
        IServiceCollection services, Action<WindowsServiceLifetimeOptions> configure, bool isWindowsService)
    {
        services.AddWindowsService(configure);
        if (isWindowsService)
        {
            services.AddSingleton<IHostLifetime, DarlingWindowsServiceLifetime>();
        }

        return services;
    }

    /// <summary>
    /// Adds SERVICE_ACCEPT_PRESHUTDOWN to the controls <paramref name="service"/> reports to SCM when it starts.
    /// False when <see cref="ServiceBase"/> no longer has the field, so a runtime change shows as a logged warning and
    /// the lifetime test fails, never as a service that cannot start.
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
