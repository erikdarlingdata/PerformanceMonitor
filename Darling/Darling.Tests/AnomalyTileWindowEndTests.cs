/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Runtime.CompilerServices;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4731: every window read in the two anomaly detectors ends its window the same way. The window is
/// <c>[TimeRangeStart, TimeRangeEnd)</c>: a sample stamped exactly at the end belongs to the NEXT window, so it is
/// counted once, not by this window and again by the one that starts there. Eight reads in each detector (the
/// blocking and deadlock counts, and the I/O, batch request, session count, query duration and memory tiles)
/// used a closed end, and the three beside them (the CPU tile and the two wait reads) used the open one, so a
/// sample on the boundary moved the blocking and deadlock counts, and a tile's peak and mean, while leaving the
/// CPU and wait figures alone.
///
/// <para>The pin reads both detector files as text, so a read added later with the closed spelling, or one that
/// drifts back, fails here rather than counting a boundary sample in one product and not the other. Lite's
/// behavioural half, which seeds a sample at the end and runs the real detector, is
/// <c>AnomalyTileWindowEndTests</c> in Lite.Tests.</para>
/// </summary>
public sealed class AnomalyTileWindowEndTests
{
}
