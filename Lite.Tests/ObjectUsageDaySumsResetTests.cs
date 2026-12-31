/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12496: the day sums of <c>get_object_usage</c> outlive the 512 MB archive-and-reset. The reset moves every hot row into an archive file,
/// which the read views still hold, so a day built before it still equals its rows.
/// </summary>
/* ArchiveAllAndResetAsync touches CollectionResetGate and ArchiveService's static archive lock, both process-wide. */
[Collection("CollectionResetGate")]
public sealed class ObjectUsageDaySumsResetTests : IDisposable
{
    private const int ServerId = ObjectUsageDaySumsTests.ServerId;

    private readonly ObjectUsageDaySumsTests _seed = new();

    public ObjectUsageDaySumsResetTests() => CollectionResetGate.ResetForTests();

    public void Dispose()
    {
        _seed.Dispose();
        CollectionResetGate.ResetForTests();
    }

    private long HotRows()
    {
        using (_seed.Store.AcquireReadLock())
        using (var connection = _seed.Store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT count(*) FROM query_store_stats";
            return (long)command.ExecuteScalar()!;
        }
    }

    [Fact]
    public async Task DaysBuiltBeforeTheHotStoreReset_AreReadFromTheirSumsAfterIt_WithoutAnotherPass()
    {
        await _seed.InitStoreAsync();
        var store = _seed.Store;
        using (store.AcquireReadLock())
        using (var connection = store.CreateConnection())
        {
            connection.Open();
            _seed.SeedDays(connection);
        }

        Assert.Equal(9, (await ObjectUsageDayBuilderTests.BuildAllAsync(store, _seed.Today.AddHours(12))).Built);
        var start = _seed.Today.AddDays(-10);
        var service = new LocalDataService(store);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(9, before.SummedDays.Count);

        await new ArchiveService(store, store.ArchivePath, NullLogger<ArchiveService>.Instance).ArchiveAllAndResetAsync();
        Assert.Equal(0L, HotRows());

        var after = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(before.SummedDays.Order(), after.SummedDays.Order());
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var summed = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, after);
        Assert.NotEmpty(summed.Modules);
        Assert.Equal(ObjectUsageDaySumsTests.Canon(scanned.Modules), ObjectUsageDaySumsTests.Canon(summed.Modules));

        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scanned, null, null, ObjectUsageDayPlan.None);
        var summedReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, summed, null, null, after);
        Assert.NotEmpty(summedReferences.References);
        Assert.Equal(ObjectUsageDaySumsTests.Canon(scannedReferences.References), ObjectUsageDaySumsTests.Canon(summedReferences.References));
    }
}
