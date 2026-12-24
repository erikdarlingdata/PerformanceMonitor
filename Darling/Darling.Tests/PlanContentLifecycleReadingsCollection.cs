/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Xunit;

namespace Darling.Tests;

/// <summary>
/// The definition of the <c>plan-content-lifecycle-readings</c> collection (#11554). <c>PlanContentLifecycleReadings</c> holds process-wide
/// statics (the expiry's held count, the sweep's deleted count) that every retention pass writes: any class that calls
/// <c>DarlingRetention.PurgeAsync</c> reaches <c>RunPlanContentLifecycleAsync</c>, which is forty-odd classes, most of them own-store and so
/// in no collection. <c>PlanContentPartitionLifecycleLiveTests</c> asserts those statics, so a pass from any of them running at the same time
/// changed the value under the assert. <see cref="CollectionDefinitionAttribute.DisableParallelization"/> runs the collection alone, after the
/// parallel classes, which keeps every writer off the statics while a member reads them. Listing the writers instead would leave all but the
/// ones listed free to race.
/// </summary>
[CollectionDefinition("plan-content-lifecycle-readings", DisableParallelization = true)]
public sealed class PlanContentLifecycleReadingsCollection
{
    public const string Name = "plan-content-lifecycle-readings";
}
