/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// What the store holds about an instance restart and a rise in memory dumps, for the Instance Restarted and Memory
/// Dumps alerts (#8884). Each member is null when the store holds no such event. The read adapters build it from the
/// <c>collector_state</c> rows the collectors persisted, through the shared judges in
/// <c>PerformanceMonitor.Collectors.InstanceEvents</c>. The engine decides whether an event is recent and not yet fired.
/// </summary>
public sealed record InstanceEventInfo(InstanceRestartInfo? Restart, MemoryDumpInfo? MemoryDumps);

/// <summary>
/// A restart: the instance start time moved later while the server name did not. The two start times are the server's
/// local clock (<c>sqlserver_start_time</c>), compared only with each other. <see cref="ObservedAtUtc"/> is when a
/// collector persisted the change (UTC).
/// </summary>
public sealed record InstanceRestartInfo(DateTime? PreviousStartTime, DateTime NewStartTime, DateTime ObservedAtUtc);

/// <summary>
/// A rise in the newest memory dump: <see cref="NewestDumpUtc"/> is later than the previous stamp's.
/// <see cref="TotalCount"/> is the dump count, <see cref="RecentCount"/> the dumps created in the last ten minutes as
/// the collector read them, <see cref="NewCount"/> the dumps since the previous stamp (at least one).
/// <see cref="ObservedAtUtc"/> is when a collector persisted the stamp (UTC).
/// </summary>
public sealed record MemoryDumpInfo(DateTime NewestDumpUtc, long TotalCount, long RecentCount, long NewCount, DateTime ObservedAtUtc);
