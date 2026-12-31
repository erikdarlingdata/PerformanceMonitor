/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// The clock a grid that lists several servers reads its times on (#6137). Each row's server wall clock is a different
    /// zone and the cells carry no zone, so a mixed list reads every row on one clock: the viewer's own (Local) when Server
    /// time is chosen, else UTC or Local as chosen. A list of one server keeps its server's clock.
    /// </summary>
    public static class MultiServerTime
    {
        /// <summary>The server whose clock a list reads on (#13646): the one picked, else the only one its rows hold. Null for a list of
        /// several servers and for one with no rows.</summary>
        public static int? ServerOf(int? pickedServerId, IReadOnlyCollection<int> rowServerIds)
        {
            if (pickedServerId is not null || rowServerIds.Count == 0 || IsMixed(rowServerIds))
            {
                return pickedServerId;
            }

            foreach (var id in rowServerIds)
            {
                return id;
            }

            return null;
        }

        /// <summary>True when <paramref name="serverIds"/> holds more than one distinct server.</summary>
        public static bool IsMixed(IEnumerable<int> serverIds)
        {
            int? first = null;
            foreach (var id in serverIds)
            {
                if (first is null)
                {
                    first = id;
                }
                else if (first.Value != id)
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>The mode the times of a list are drawn in: Server time becomes Local for a list of several servers;
        /// every other case is the mode chosen.</summary>
        public static TimeDisplayMode EffectiveMode(TimeDisplayMode chosen, bool mixedServers)
            => mixedServers && chosen == TimeDisplayMode.ServerTime ? TimeDisplayMode.LocalTime : chosen;

        /// <summary>
        /// The zone a view of several servers reads on and reads typed text in: UTC in UTC mode, else
        /// <paramref name="machine"/> (Local mode, and Server mode, which has no one server clock: <see cref="EffectiveMode"/>).
        /// </summary>
        public static System.TimeZoneInfo MixedZone(TimeDisplayMode chosen, System.TimeZoneInfo machine)
            => EffectiveMode(chosen, mixedServers: true) == TimeDisplayMode.UTC ? System.TimeZoneInfo.Utc : machine;

        /// <summary><see cref="MixedZone(TimeDisplayMode, System.TimeZoneInfo)"/> on this machine's zone.</summary>
        public static System.TimeZoneInfo MixedZone(TimeDisplayMode chosen) => MixedZone(chosen, System.TimeZoneInfo.Local);

        /// <summary>The word that names the clock of <paramref name="mode"/> in a header or a note: "UTC", "local" or "server".</summary>
        public static string ZoneWord(TimeDisplayMode mode) => mode switch
        {
            TimeDisplayMode.UTC => "UTC",
            TimeDisplayMode.LocalTime => "local",
            _ => "server",
        };

        /// <summary>The word for the one clock a view of several servers reads on (<see cref="MixedZone(TimeDisplayMode)"/>): "UTC" or
        /// "local", never "server".</summary>
        public static string MixedZoneWord(TimeDisplayMode chosen) => ZoneWord(EffectiveMode(chosen, mixedServers: true));

        /// <summary>The UTC offset as one label, "UTC-04:00" or "UTC+00:00": the spelling the time range picker uses, so
        /// every label that names a server's offset reads the same (#6137).</summary>
        public static string OffsetLabel(int utcOffsetMinutes)
        {
            var magnitude = System.Math.Abs(utcOffsetMinutes);
            return string.Create(
                System.Globalization.CultureInfo.InvariantCulture,
                $"UTC{(utcOffsetMinutes < 0 ? '-' : '+')}{magnitude / 60:00}:{magnitude % 60:00}");
        }
    }
}
