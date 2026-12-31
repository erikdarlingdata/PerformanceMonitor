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
/// A bundled PostgreSQL program failed on the way to a running store (#14080). <see cref="MayPass"/> is false when no later start
/// repairs it: the bundled programs cannot load, a runtime update is unfinished, or initdb left files behind. In a major upgrade
/// it also decides whether the package is blocked (#14277).
/// </summary>
internal sealed class ManagedStoreStartException(string message, bool mayPass) : InvalidOperationException(message)
{
    public bool MayPass { get; } = mayPass;
}
