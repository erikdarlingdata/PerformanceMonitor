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
/// #8982: <c>pg_plan_capture</c> stood down because the target's newest plan-capture readiness row says
/// <c>auto_explain</c> is not in <c>shared_preload_libraries</c>, so no plan can be in its log. The message is the
/// stored sentence. The worker records it under
/// <see cref="PerformanceMonitor.Collectors.CollectorRuntimePrecondition.ExtensionMissingStatus"/>, so health surfaces
/// band it as a setup step, never a failure or a quiet success.
/// </summary>
public sealed class PgPlanCapturePreconditionException : Exception
{
    public PgPlanCapturePreconditionException(string message)
        : base(message)
    {
    }
}
