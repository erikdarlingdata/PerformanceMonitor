/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #11889: the tray's "Pause notifications". It holds only tray toasts, in memory, so a restart ends it. The end is one read
/// of the injected clock when the pause starts, and every later question compares against that same instant.
/// </summary>
public sealed class TrayNotificationPause
{
    private readonly TimeProvider _time;
    private readonly object _lock = new();
    private bool _paused;
    private DateTimeOffset? _until;

    public TrayNotificationPause(TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
    }

    /// <summary>Raised on the calling thread when a pause starts or is ended by <see cref="Resume"/>. A pause that runs out raises nothing.</summary>
    public event EventHandler? Changed;

    /// <summary>True from <see cref="Pause"/> until its end passes or <see cref="Resume"/> is called.</summary>
    public bool IsPaused
    {
        get
        {
            lock (_lock)
            {
                return _paused && (_until is null || _time.GetUtcNow() < _until.Value);
            }
        }
    }

    /// <summary>The end of the pause in local time, or null while not paused or when it lasts until Lite restarts.</summary>
    public DateTimeOffset? LocalUntil
    {
        get
        {
            lock (_lock)
            {
                if (!_paused || _until is null || _time.GetUtcNow() >= _until.Value)
                    return null;

                return TimeZoneInfo.ConvertTime(_until.Value, _time.LocalTimeZone);
            }
        }
    }

    /// <summary>How long is left, or null while not paused or when the pause has no end.</summary>
    public TimeSpan? Remaining
    {
        get
        {
            lock (_lock)
            {
                if (!_paused || _until is null)
                    return null;

                var left = _until.Value - _time.GetUtcNow();
                return left > TimeSpan.Zero ? left : null;
            }
        }
    }

    /// <summary>Starts a pause for <paramref name="duration"/>, or until Lite restarts when it is null.</summary>
    public void Pause(TimeSpan? duration)
    {
        lock (_lock)
        {
            _paused = true;
            _until = duration is null ? null : _time.GetUtcNow() + duration.Value;
        }

        Changed?.Invoke(this, EventArgs.Empty);
    }

    /// <summary>Ends the pause now.</summary>
    public void Resume()
    {
        lock (_lock)
        {
            _paused = false;
            _until = null;
        }

        Changed?.Invoke(this, EventArgs.Empty);
    }
}
