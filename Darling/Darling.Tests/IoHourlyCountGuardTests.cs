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
/// The statement over the interval hourly is the one the guard has always run, byte for byte, and the io hourly is proven from its own rows: the plain
/// form sums them, and the child form reads the io hourly's own sample-count child (V330), never the interval hourly's. Pure, no database.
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
    public void TheIoHourly_ReadsItsOwnSampleCountChild_AndNeverTheIntervalHourlys(string source, string interval, string io)
    {
        var ioChild = IoHourlySampleCounts.ChildOf(io)!;
        var intervalChild = IntervalHourlySampleCounts.ChildOf(interval)!;
        Assert.NotEqual(intervalChild, ioChild);
        Assert.Equal(ioChild, IntervalRollupCountGuard.SampleCountViewFor(source, io));
        Assert.Equal(intervalChild, IntervalRollupCountGuard.SampleCountViewFor(source, interval));

        foreach (var unregistered in new[] { false, true })
        {
            var sql = IntervalRollupCountGuard.SqlFor(source, unregistered, withSampleCounts: true, io);

            /* The child supplies the hours it holds current: it is read as a relation, its watermark and its invalidation log are looked up under its own
               name, and the parent whose threshold and log bound the mark is the io hourly. The interval hourly and its child appear nowhere. */
            Assert.Contains($"FROM collect.{ioChild}", sql, StringComparison.Ordinal);
            Assert.Contains($"user_view_name = '{ioChild}'", sql, StringComparison.Ordinal);
            Assert.Contains($"p.user_view_name = '{io}'", sql, StringComparison.Ordinal);
            Assert.Contains($"FROM collect.{io}", sql, StringComparison.Ordinal);
            Assert.DoesNotContain(interval, sql, StringComparison.Ordinal);
            Assert.DoesNotContain(intervalChild, sql, StringComparison.Ordinal);

            /* The interval hourly's child form is the V323 statement over the interval names, and it names no io relation. */
            var intervalSql = IntervalRollupCountGuard.SqlFor(source, unregistered, withSampleCounts: true, interval);
            Assert.DoesNotContain("io_hour", intervalSql, StringComparison.Ordinal);
            Assert.Equal(
                intervalSql.Replace(intervalChild, ioChild, StringComparison.Ordinal).Replace(interval, io, StringComparison.Ordinal),
                sql);
        }
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void EachRelationsSampleCountChildHasItsOwnRung(string source, string interval, string io)
    {
        Assert.Equal(IntervalHourlySampleCounts.Version, IntervalRollupCountGuard.SampleCountRungVersionFor(source, interval));
        Assert.Equal(IoHourlySampleCounts.Version, IntervalRollupCountGuard.SampleCountRungVersionFor(source, io));
        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SampleCountViewFor(source, TimescaleSupport.QueryStatsHourlyView));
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
