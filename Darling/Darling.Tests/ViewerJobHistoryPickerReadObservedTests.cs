/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10112: the Job History load starts the picker's "Data starts" read beside the page read and awaits it after the bind. A load that ends
/// before that await (the page read threw) left the read's fault with nobody to observe it, and <c>App.OnUnobservedTaskException</c> logs such
/// a task as an Error: a second Error line for one failure. The store here is unreachable, so both reads fail.
/// </summary>
public sealed class ViewerJobHistoryPickerReadObservedTests
{
    private const string DeadStore = "Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=2;Pooling=false";

    [Fact]
    public async Task ALoadWhosePageReadThrows_LeavesTheDataStartsFault_Observed()
    {
        var ct = TestContext.Current.CancellationToken;
        var unobserved = new List<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var inner in args.Exception.Flatten().InnerExceptions)
            {
                if (inner.StackTrace?.Contains(nameof(ViewerDataService.GetJobHistoryOldestRetainedAsync), StringComparison.Ordinal) == true)
                {
                    lock (unobserved)
                    {
                        unobserved.Add(inner);
                    }
                }
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            StaTestThread.Run(async () =>
            {
                await using var viewer = new ViewerDataService(DeadStore);
                var tab = new JobHistoryTab();
                tab.Initialize(viewer);
                await tab.RefreshJobsAsync();
            });

            /* Both reads fail at once (a refused connection). The pause lets the unawaited one settle before the collection that would report it. */
            await Task.Delay(500, ct);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            await Task.Delay(50, ct);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        Assert.Empty(unobserved);
    }
}
