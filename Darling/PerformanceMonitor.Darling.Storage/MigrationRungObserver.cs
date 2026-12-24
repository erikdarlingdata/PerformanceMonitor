/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Hears what the migration ladder does (#9415), so the service can keep a row per applied rung in the start history. The runner calls it in-process,
/// so an implementation only keeps what it is told in memory and never throws. The runner cannot write the rows itself: a rung creates their table.
/// </summary>
public interface IMigrationRungObserver
{
    /// <summary>The ladder is about to apply the rungs above <paramref name="storeVersion"/>, the highest version the store has stamped (0 for a store with none).</summary>
    void LadderStarted(int storeVersion);

    /// <summary>One rung finished or failed. <paramref name="outcome"/> is <see cref="MigrationRungOutcome.Applied"/> or <see cref="MigrationRungOutcome.Failed"/>.</summary>
    void RungFinished(int version, string name, DateTime startedUtc, long elapsedMilliseconds, string outcome, string? errorText);

    /// <summary>
    /// What an applied rung created, changed or dropped (#9438), called right after <see cref="RungFinished"/>. Not called for a ladder that began on an
    /// empty store (every object would read as created) or when the diff could not be taken. Empty when no covered object changed.
    /// </summary>
    void RungObjects(int version, IReadOnlyList<MigrationObjectChange> changes);
}

/// <summary>The outcome words a rung row carries.</summary>
public static class MigrationRungOutcome
{
    /// <summary>The rung ran and its stamp committed.</summary>
    public const string Applied = "applied";

    /// <summary>The rung threw, or the start was cancelled inside it, and nothing of it was stamped.</summary>
    public const string Failed = "failed";
}
