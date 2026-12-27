/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>#13738: one chosen database as the newest <c>database_config</c> capture has it. <paramref name="IsAdrOn"/> is null when the capture does not say.</summary>
public sealed record PvsListedDatabase(string DatabaseName, bool? IsAdrOn, DateTime CaptureTime);
