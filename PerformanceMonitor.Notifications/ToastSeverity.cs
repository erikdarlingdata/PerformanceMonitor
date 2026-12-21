/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Visual severity for a styled tray balloon (<c>StyledBalloon</c>), mapped to an accent glyph and color. Shared by both
/// apps. <c>Success</c> uses the green (#16A34A) of the email/webhook "RESOLVED" badge (see <see cref="AlertSeverity"/>).
/// </summary>
public enum ToastSeverity
{
    Info,
    Success,
    Warning,
    Error
}
