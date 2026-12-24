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
using Microsoft.Data.SqlClient;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Regression tests for #1086: a missing/uncreatable XE session must surface in
/// collector health (so the UI stops showing OK while blocking/deadlock capture
/// is dead), and must clear again once a collection cycle succeeds (self-heal).
///
/// RecordCollectorResult and GetHealthSummary only touch the in-memory health
/// dictionary, so the service is constructed with null dependencies.
/// </summary>
public class XeSessionHealthTests
{
    private const int ServerId = 42;
    private const string Collector = "blocked_process_report";

    private static RemoteCollectorService CreateService() =>
        new(duckDb: null!, serverManager: null!, scheduleManager: null!);

    [Fact]
    public void XeFailure_Classified_As_Error_Surfaces_In_Both_Lists()
    {
        var service = CreateService();

        service.RecordCollectorResult(ServerId, Collector, "ERROR",
            "Failed to ensure blocked process XE session: boom", xeSessionUnavailable: true);

        var summary = service.GetHealthSummary(ServerId);

        var failure = Assert.Single(summary.XeSessionFailures);
        Assert.True(failure.XeSessionUnavailable);
        Assert.Equal(Collector, failure.CollectorName);
        Assert.Contains("boom", failure.XeSessionMessage);

        /* ERROR increments ConsecutiveErrors, so it also shows as an erroring collector */
        Assert.Equal(1, summary.ErroringCollectors);
    }

    [Fact]
    public void XeFailure_Classified_As_Permissions_Still_Surfaces()
    {
        var service = CreateService();

        /* PERMISSIONS deliberately does not increment ConsecutiveErrors, which is
           exactly why XeSessionFailures must be tracked separately — without it
           this failure would be invisible and the status bar would show OK */
        service.RecordCollectorResult(ServerId, Collector, "PERMISSIONS",
            "ALTER ANY EVENT SESSION permission denied", xeSessionUnavailable: true);

        var summary = service.GetHealthSummary(ServerId);

        Assert.Equal(0, summary.ErroringCollectors);
        var failure = Assert.Single(summary.XeSessionFailures);
        Assert.True(failure.XeSessionUnavailable);
        Assert.True(failure.IsPermissionRestricted);
    }

    [Fact]
    public void Subsequent_Success_Clears_The_Flag()
    {
        var service = CreateService();

        service.RecordCollectorResult(ServerId, Collector, "ERROR",
            "Failed to ensure deadlock XE session: boom", xeSessionUnavailable: true);
        service.RecordCollectorResult(ServerId, Collector, "SUCCESS");

        var summary = service.GetHealthSummary(ServerId);

        Assert.Empty(summary.XeSessionFailures);
        Assert.Equal(0, summary.ErroringCollectors);

        var entry = summary.Errors.SingleOrDefault(e => e.CollectorName == Collector);
        Assert.Null(entry);
    }

    [Fact]
    public void Success_Clears_Message_Too()
    {
        var service = CreateService();

        service.RecordCollectorResult(ServerId, Collector, "ERROR", "boom", xeSessionUnavailable: true);
        service.RecordCollectorResult(ServerId, Collector, "SUCCESS");
        service.RecordCollectorResult(ServerId, Collector, "ERROR", "unrelated query failure");

        var summary = service.GetHealthSummary(ServerId);

        /* A later non-XE failure must not resurrect the stale XE message */
        Assert.Empty(summary.XeSessionFailures);
        var erroring = Assert.Single(summary.Errors);
        Assert.False(erroring.XeSessionUnavailable);
        Assert.Null(erroring.XeSessionMessage);
    }

    [Fact]
    public void Failures_Are_Scoped_Per_Server()
    {
        var service = CreateService();

        service.RecordCollectorResult(ServerId, Collector, "ERROR", "boom", xeSessionUnavailable: true);
        service.RecordCollectorResult(ServerId + 1, Collector, "SUCCESS");

        Assert.Single(service.GetHealthSummary(ServerId).XeSessionFailures);
        Assert.Empty(service.GetHealthSummary(ServerId + 1).XeSessionFailures);
    }

    /* ── #4731: the blocked process, deadlock and long-query ring-buffer READS classify like the ensure does ── */

    /// <summary>
    /// A read the server refuses (297, 15151) or that names the XE session used to be caught, logged at Info and
    /// returned as zero rows, so the run recorded SUCCESS for a source it could not read. It now raises the
    /// exception the ensure raises, which <c>RunCollectorAsync</c> classifies on its inner error (PERMISSIONS or
    /// ERROR, with the XE session flagged unavailable). The message says the READ failed, not the ensure.
    /// </summary>
    [Theory]
    [InlineData("blocked process", 15151, "Cannot find the object 'sys.dm_xe_session_targets', because it does not exist or you do not have permission.")]
    [InlineData("deadlock", 297, "The user does not have permission to perform this action.")]
    [InlineData("deadlock", 50000, "The XE session is not running.")]
    [InlineData("long query completions", 15151, "Cannot find the object 'sys.dm_xe_database_session_targets', because it does not exist or you do not have permission.")]
    [InlineData("long query completions", 297, "The user does not have permission to perform this action.")]
    public async Task ARefusedRingBufferRead_RaisesTheEnsureException_InsteadOfReturningZeroRows(string kind, int number, string message)
    {
        var refusal = SqlExceptionFactory.Create(number, message: message);

        var raised = await Assert.ThrowsAsync<XeSessionEnsureException>(
            () => RemoteCollectorService.ReadXeSessionAsync(kind, () => Task.FromException<int>(refusal)));

        Assert.Same(refusal, raised.InnerException);
        Assert.Equal(kind, raised.SessionKind);
        Assert.Equal($"Failed to read {kind} XE session: {refusal.Message}", raised.Message);
    }

    [Fact]
    public async Task AnUnrelatedSqlErrorOnTheRead_IsNotTurnedIntoAnXeSessionFailure()
    {
        var unrelated = SqlExceptionFactory.Create(1205, message: "Transaction was deadlocked and chosen as the victim.");

        var raised = await Assert.ThrowsAsync<SqlException>(
            () => RemoteCollectorService.ReadXeSessionAsync("deadlock", () => Task.FromException<int>(unrelated)));

        Assert.Same(unrelated, raised);
    }

    [Fact]
    public async Task ASuccessfulRead_ReturnsItsRows()
    {
        Assert.Equal(7, await RemoteCollectorService.ReadXeSessionAsync("deadlock", () => Task.FromResult(7)));
    }

    /* ── #4731: the Capture Not Running notice names each capture by its collector ── */

    /// <summary>
    /// The notice named every collector that was not <c>blocked_process_report</c> a "deadlock" capture, so a
    /// long-query capture whose XE session could not be created (the Azure SQL Database ensure refuses it per
    /// database) was announced as a deadlock capture that cannot start. Each capture is now named by its own
    /// collector, and a collector this map has not learned about by its collector name.
    /// </summary>
    [Theory]
    [InlineData("blocked_process_report", "blocking")]
    [InlineData("deadlocks", "deadlock")]
    [InlineData("long_query_completions", "long-query")]
    [InlineData("wait_stats", "wait_stats")]
    public void TheCaptureNotRunningNotice_NamesEachCaptureByItsCollector(string collector, string named)
    {
        Assert.Equal(named, MainWindow.NameXeCaptures(new[] { collector }));
    }

    [Fact]
    public void TheCaptureNotRunningNotice_JoinsTwoDownCapturesWithAnd()
    {
        Assert.Equal(
            "blocking and long-query",
            MainWindow.NameXeCaptures(new[] { "blocked_process_report", "long_query_completions" }));
    }
}
