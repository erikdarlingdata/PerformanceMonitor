/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// Filter operators for column filtering in DataGrids.
/// </summary>
public enum FilterOperator
{
    Contains,
    Equals,
    NotEquals,
    GreaterThan,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,
    StartsWith,
    EndsWith,
    IsEmpty,
    IsNotEmpty,

    /// <summary>
    /// Does not contain (#11288). A stored filter names its operator, so the enum's numbers are not stored. A comma
    /// separates alternatives, and a row passes only when its cell holds none of them.
    /// </summary>
    DoesNotContain
}
