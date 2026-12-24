/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Per-app branding the shared notification renderers need: the edition label in email and webhook output, and an optional
/// snooze hint. A null <see cref="SnoozeHint"/> omits the snooze section (Dashboard).
/// </summary>
public sealed record AlertBranding(string EditionName, string? SnoozeHint);
