/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using PerformanceMonitor.Darling.Service.Targets;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #5003: the first failure of each kind from each collector since service start gets its full text logged once more.
/// <para>A kind includes the underlying exception's type, since an RDS log read wraps every fault in
/// <see cref="Targets.RdsLogUnavailableException"/>. An <see cref="OutOfMemoryException"/> at either level gets no stack,
/// because building the text allocates and the line already written has to survive.</para>
/// <para>The kind is claimed even when building the text throws.</para>
/// </summary>
internal sealed class CollectorFaultStackLog
{
    private readonly ConcurrentDictionary<(string Collector, Type Type, Type Root), bool> _seen = new();

    /// <summary>
    /// The full text of <paramref name="exception"/> when this is the first failure of its kind from
    /// <paramref name="collectorName"/>, otherwise null. Never throws: it runs in the failure arm.
    /// </summary>
    public string? TakeFirst(string collectorName, Exception exception)
    {
        try
        {
            if (exception is OutOfMemoryException || exception.GetBaseException() is OutOfMemoryException)
            {
                return null;
            }

            var kind = (collectorName, exception.GetType(), exception.GetBaseException().GetType());

            /* A kind that has been written is not built again, so a collector that fails every cycle costs this arm
               nothing beyond the lookup. */
            if (_seen.ContainsKey(kind))
            {
                return null;
            }

            /* The text first, the claim second: a claim made before a build that throws would leave the kind with no
               detail line at all. Runs failing together in one way all build, and exactly one of them wins the claim. */
            var text = TextOf(exception);

            return _seen.TryAdd(kind, true) ? text : null;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>The full text of <paramref name="exception"/>, or when building it throws, one short line that names the
    /// exception and the type that threw. Never throws.</summary>
    private static string TextOf(Exception exception)
    {
        try
        {
            /* AWS's text for a rejected credential can repeat the signed request, and ToString prints every inner message (#14314). */
            return RdsControlPlaneUnavailableException.RejectedCredentialCode(exception) is null
                ? exception.ToString()
                : $"{exception.GetType().FullName}: {RdsControlPlaneUnavailableException.TextOf(exception)}{Environment.NewLine}{exception.StackTrace}";
        }
        catch (Exception failure)
        {
            try
            {
                return "The full text of this " + exception.GetType().FullName + " could not be built: its ToString threw "
                    + failure.GetType().FullName + ".";
            }
            catch (Exception)
            {
                return "The full text of this exception could not be built: its ToString threw.";
            }
        }
    }
}
