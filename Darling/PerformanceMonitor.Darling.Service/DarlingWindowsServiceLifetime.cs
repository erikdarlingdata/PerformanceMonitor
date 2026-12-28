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
using PerformanceMonitor.Darling.Service.Chat;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11703: a Windows-service lifetime that stops the host and the managed PostgreSQL 18 store on
/// SERVICE_CONTROL_PRESHUTDOWN, before Windows sends the console shutdown event to the store's processes.
/// <para>Every store process shares pg_ctl's hidden console, and PostgreSQL turns CTRL_SHUTDOWN_EVENT into SIGINT in each.
/// PostgreSQL 18's checkpointer then starts the shutdown checkpoint while backends still write, a PANIC and crash recovery.
/// SERVICE_CONTROL_SHUTDOWN arrives after that event, PRESHUTDOWN before. The order is the worker's drains and flush, then
/// <c>pg_ctl stop -m fast</c>, then STOPPED.</para>
/// <para><see cref="WindowsServiceLifetime"/> waits at most <see cref="HostOptions.ShutdownTimeout"/>, which would report
/// STOPPED with <c>pg_ctl stop</c> still running. So a service gets <see cref="ServiceShutdownTimeout"/>, and SCM gets
/// <see cref="PreshutdownTimeout"/> from install-darling.ps1 and upgrade-darling.ps1. Console and Linux keep the default.</para>
/// <para>No public API accepts the control, so the accepted-controls mask is set through <see cref="ServiceBase"/>'s private
/// field, which <c>ServiceMainCallback</c> copies into the status sent to SCM. Control 15 reaches
/// <see cref="OnCustomCommand"/>, which calls <see cref="ServiceBase.Stop"/>. A service SCM has seen STOPPED never receives
/// SERVICE_CONTROL_SHUTDOWN.</para>
/// </summary>
[SupportedOSPlatform("windows")]
internal sealed class DarlingWindowsServiceLifetime : WindowsServiceLifetime
{
    /// <summary>SERVICE_CONTROL_PRESHUTDOWN (winsvc.h).</summary>
    internal const int ServiceControlPreshutdown = 15;

    /// <summary>SERVICE_ACCEPT_PRESHUTDOWN (winsvc.h).</summary>
    internal const int ServiceAcceptPreshutdown = 0x100;

    /// <summary>
    /// The longest the stop takes when every bounded wait runs to its limit (#11703). The hosts registered after the worker stop first
    /// (#13894): the Slack listener, then the web, MCP and metrics applications. Then the worker: the sweeps' and daily purge's drains
    /// (<see cref="DarlingWorker.ShutdownDrainBudget"/> each), the query-tag sightings' wait and last flush
    /// (<see cref="QueryTagSightingBuffer.ShutdownFlushLimit"/> each), the start history's flush, the sample flush, then <c>pg_ctl stop</c>.
    /// The other waits observe the stopping token.
    /// </summary>
    internal static TimeSpan ServiceShutdownTimeout =>
        SlackSocketModeHostService.StopTimeout
        + (DarlingHostBinding.RequestDrainTimeout * 3)
        + (DarlingWorker.ShutdownDrainBudget * 2)
        + (QueryTagSightingBuffer.ShutdownFlushLimit * 2)
        + ServiceStartRecorder.FinalFlushBudget
        + DarlingWorker.ShutdownSampleFlushBudget
        + DarlingManagedPostgres.StopTimeout;

    /// <summary>
    /// How long SCM waits after SERVICE_CONTROL_PRESHUTDOWN for STOPPED: <see cref="ServiceShutdownTimeout"/> plus a margin. The install and
    /// upgrade scripts set the same milliseconds (315000), and docs/darling/install.md gives it for a hand install.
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
