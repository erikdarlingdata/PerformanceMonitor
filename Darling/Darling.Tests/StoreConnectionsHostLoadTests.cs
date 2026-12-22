/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>#11927: <c>get_store_connections</c> says host load is available only when every host figure is there, and names each missing one.</summary>
public sealed class StoreConnectionsHostLoadTests
{
    private static readonly DateTime Newest = new(2026, 11, 17, 15, 0, 0, DateTimeKind.Unspecified);

    private static DarlingStoreConnectionsReader.Minute Minute(int minutesAgo, double? cpu, long? memory, double? queue) =>
        new(Newest.AddMinutes(-minutesAgo), 100, 3, 0, 10, 87, cpu, memory, queue);

    private static List<DarlingStoreConnectionsReader.Minute> Minutes(Func<int, DarlingStoreConnectionsReader.Minute> make) =>
        Enumerable.Range(0, 3).Select(make).ToList();

    [Fact]
    public void EveryFigureOnEveryMinute_IsAvailable_WithNoNote()
    {
        var (status, note) = DarlingMcpStoreConnectionsTools.HostLoad(Minutes(i => Minute(i, 12.5, 1_000_000, 0.4)));

        Assert.Equal("available", status);
        Assert.Null(note);
    }

    /// <summary>The managed store on the service's own host today: memory only, so CPU and disk queue are null on every minute.</summary>
    [Fact]
    public void MemoryOnly_IsPartial_AndTheNoteNamesCpuAndDiskQueueWithTheirReason()
    {
        var (status, note) = DarlingMcpStoreConnectionsTools.HostLoad(Minutes(i => Minute(i, null, 1_000_000, null)));

        Assert.Equal("partial", status);
        Assert.Contains("cpu_percent is null on every returned minute", note);
        Assert.Contains("reads no CPU percent for any store", note);
        Assert.Contains("disk_queue is null on every returned minute", note);
        Assert.Contains("reads no disk queue for any store", note);
        Assert.DoesNotContain("available_memory_bytes", note);
    }

    [Fact]
    public void NoFigureAnywhere_IsNotAvailable_AndTheNoteNamesAllThree()
    {
        var (status, note) = DarlingMcpStoreConnectionsTools.HostLoad(Minutes(i => Minute(i, null, null, null)));

        Assert.Equal("not_available", status);
        Assert.Contains("CPU percent", note);
        Assert.Contains("disk queue", note);
        Assert.Contains("available memory", note);
    }

    /// <summary>A figure present on some minutes and null on others is partial too, and the note counts the minutes it is missing on.</summary>
    [Fact]
    public void AFigureMissingOnSomeMinutes_IsPartial_AndTheNoteCountsThem()
    {
        var (status, note) = DarlingMcpStoreConnectionsTools.HostLoad(
            Minutes(i => Minute(i, 10.0, i == 1 ? null : 1_000_000, 0.2)));

        Assert.Equal("partial", status);
        Assert.Contains("available_memory_bytes is null on 1 of 3 returned minutes", note);
        Assert.DoesNotContain("cpu_percent", note);
        Assert.DoesNotContain("disk_queue", note);
    }
}
