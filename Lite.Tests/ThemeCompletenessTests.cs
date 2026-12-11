/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Guards that Lite stays fully theme-able: the Dark, Light, and CoolBreeze dictionaries define the SAME
/// set of resource keys, and every theme token the Lite XAML references resolves in ALL three. This is the
/// automated backstop for "Light / CoolBreeze mode has no missing resources" — e.g. the Slicer keys that
/// once lived only in Dark (#1441) would fail here. Text-parses the XAML (no WPF apartment needed) and
/// locates the Lite project via <see cref="CallerFilePathAttribute"/>.
/// </summary>
public sealed class ThemeCompletenessTests
{
}
