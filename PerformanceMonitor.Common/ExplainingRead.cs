/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Common;

/// <summary>
/// A second read that only explains the rows (a setting, a time, a count for a note): its failure never costs the rows (#13660).
/// </summary>
public static class ExplainingRead
{
    /// <summary>
    /// The read's answer, or <paramref name="notKnown"/> when it failed or ran into its own time limit. <paramref name="onFailure"/> logs that.
    /// A caller's cancellation goes through, also when the driver reports it as another exception.
    /// <paramref name="notKnown"/> must say "not known", never "none" or 0.
    /// </summary>
    public static async Task<T> OrElseAsync<T>(
        Func<CancellationToken, Task<T>> read, T notKnown, Action<Exception> onFailure, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentNullException.ThrowIfNull(onFailure);
        try
        {
            return await read(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            cancellationToken.ThrowIfCancellationRequested();
            onFailure(ex);
            if (ex is not null) throw;
            return notKnown;
        }
    }
}
