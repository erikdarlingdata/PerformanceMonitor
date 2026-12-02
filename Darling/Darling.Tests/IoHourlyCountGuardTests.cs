/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #10226: the hourly count guard proves the relation the hourly-raw-edges route reads, the interval hourly or its io hourly sibling and no other.
/// The statement over the interval hourly is the one the guard has always run, byte for byte, and the io hourly is proven from its own rows in the
/// plain form, because the sample-count child is a hierarchy over the interval hourly. Pure, no database.
/// </summary>
public sealed class IoHourlyCountGuardTests
{
    public static TheoryData<string, string, string> Sources => new()
    {
        { "query_stats", TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView },
        { "procedure_stats", TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView },
    };

    [Theory]
    [MemberData(nameof(Sources))]
    public void TheViewsOfASourceAreItsIntervalHourlyAndItsIoHourly(string source, string interval, string io)
    {
        Assert.Equal(interval, IntervalRollupCountGuard.IntervalViewFor(source));
        Assert.Equal(io, IntervalRollupCountGuard.IoViewFor(source));
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void NamingTheIntervalHourly_IsTheStatementTheGuardHasAlwaysRun(string source, string interval, string io)
    {
        _ = io;
        foreach (var unregistered in new[] { false, true })
        {
            foreach (var withSampleCounts in new[] { false, true })
            {
                Assert.Equal(
                    IntervalRollupCountGuard.SqlFor(source, unregistered, withSampleCounts),
                    IntervalRollupCountGuard.SqlFor(source, unregistered, withSampleCounts, interval));
            }
        }
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void NamingTheIoHourly_ComparesTheLedgerWithTheIoHourlysOwnRows(string source, string interval, string io)
    {
        foreach (var unregistered in new[] { false, true })
        {
            var sql = IntervalRollupCountGuard.SqlFor(source, unregistered, withSampleCounts: false, io);

            Assert.Contains($"collect.{io}", sql, StringComparison.Ordinal);
            Assert.DoesNotContain(interval, sql, StringComparison.Ordinal);
            Assert.DoesNotContain("hour_counts", sql, StringComparison.Ordinal);
            Assert.Equal(
                IntervalRollupCountGuard.SqlFor(source, unregistered, withSampleCounts: false).Replace($"collect.{interval}", $"collect.{io}", StringComparison.Ordinal),
                sql);
        }
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void TheSampleCountChild_NeverStandsInForTheIoHourly(string source, string interval, string io)
    {
        _ = interval;

        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlFor(source, withUnregisteredServers: false, withSampleCounts: true, io));
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void ARelationThatIsNeitherOfTheSourcesViews_IsNotProven(string source, string interval, string io)
    {
        _ = interval;
        _ = io;

        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlFor(source, withUnregisteredServers: false, withSampleCounts: false, TimescaleSupport.QueryStatsHourlyView));
        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlFor(source, withUnregisteredServers: false, withSampleCounts: false, "query_store_stats_hourly"));
    }

    [Fact]
    public void TheIoHourlyOfOneSource_IsNotProvenForTheOther()
    {
        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlFor("query_stats", withUnregisteredServers: false, withSampleCounts: false, TimescaleSupport.ProcedureStatsIoHourlyView));
        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlFor("procedure_stats", withUnregisteredServers: false, withSampleCounts: false, TimescaleSupport.QueryStatsIoHourlyView));
    }
}
