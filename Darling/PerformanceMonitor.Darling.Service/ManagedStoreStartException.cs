/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// A bundled PostgreSQL program failed on the way to a running store (#14080). <see cref="MayPass"/> is false when the bundled
/// programs cannot load or a runtime update is unfinished, which no later start repairs.
/// </summary>
internal sealed class ManagedStoreStartException(string message, bool mayPass) : InvalidOperationException(message)
{
    public bool MayPass { get; } = mayPass;
}
