/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Runtime.CompilerServices;
using PerformanceMonitor.Darling.Service;

namespace Darling.Tests;

/// <summary>
/// The explicit test seam for the secret-reference allow list (#11725). A process that never loaded the list refuses a stored env:/file:
/// reference, so the test process installs a list that approves every reference once, and a test about the list sets its own and puts
/// this one back. A test that needs the refusal sets <see cref="DarlingSecretReferenceAllowList.Current"/> to null itself.
/// </summary>
internal static class AllowListTestSeam
{
    [ModuleInitializer]
    internal static void ApproveEverything() => DarlingSecretReferenceAllowList.Current = DarlingSecretReferenceAllowList.ApprovingEverythingForTests();
}
