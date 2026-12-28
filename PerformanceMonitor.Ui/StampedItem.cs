/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;

namespace PerformanceMonitor.Ui;

/// <summary>#13958: a card's item whose facts are set in place after it was shown. Whoever sets them calls <see cref="NotifyStamped"/> once at the end.</summary>
public abstract class StampedItem : INotifyPropertyChanged
{
    public event PropertyChangedEventHandler? PropertyChanged;

    /// <summary>Makes every binding on this item read again. The empty name stands for all properties, as most of a card's are computed.</summary>
    public void NotifyStamped() => PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(string.Empty));
}
