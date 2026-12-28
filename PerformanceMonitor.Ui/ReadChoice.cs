/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #13885: the choice (range, databases, tag) the calling flow reads for, so an answer that lands after another pick does not
/// pass for the new choice's rows. It flows with the awaits of the method that enters it and ends with that method.
/// </summary>
internal static class ReadChoice
{
    private static readonly AsyncLocal<Func<bool>?> Ambient = new();

    /// <summary>
    /// Marks the calling flow as a read. <paramref name="stillPicked"/> says whether its choice is the one <paramref name="owner"/> holds now,
    /// and must not capture the owner: a timer that starts in the flow keeps the mark for its own life, so the owner is held weakly.
    /// </summary>
    internal static void Enter<T>(T owner, Func<T, bool> stillPicked) where T : class
    {
        var held = new WeakReference<T>(owner);
        Ambient.Value = () => held.TryGetTarget(out var alive) && stillPicked(alive);
    }

    /// <summary>True inside a flow that <see cref="Enter"/> marked.</summary>
    internal static bool IsEntered => Ambient.Value is not null;

    /// <summary>True inside a marked flow whose choice is the one picked now.</summary>
    internal static bool IsCurrent => Ambient.Value is { } stillPicked && stillPicked();

    /// <summary>True when the flow reads for a choice that another pick replaced. False outside a marked flow.</summary>
    internal static bool IsOutdated => Ambient.Value is { } stillPicked && !stillPicked();
}
