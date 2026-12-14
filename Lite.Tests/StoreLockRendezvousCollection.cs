/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Xunit;

namespace Lite.Tests;

/// <summary>
/// The collection for a Lite test class that keeps two holds of the store's read lock open at the same time and waits inside each for
/// the other (#9994), counts how many read holds are open at once, or holds the store's write lock until the test lets it go. The lock
/// is one static <see cref="System.Threading.ReaderWriterLockSlim"/> shared by every <c>DuckDbInitializer</c> in the process, and it
/// admits no new reader while a writer waits: a writer another class queues between two acquisitions keeps the second hold from
/// opening, so the first waits out its guard and the writer's own budget can lapse as well, and a hold another class keeps open is
/// counted with the test's own. xunit runs a <see cref="CollectionDefinitionAttribute.DisableParallelization"/> collection on its
/// own, after the parallel classes have finished, so no foreign writer is queued and no foreign hold is open while these run, and a
/// class that holds the write lock here delays no reader of another class. A class that only opens read holds is a member too when
/// its holds should never be open while another class runs: a member runs with no class of another collection beside it. The members
/// judge no time, so they are not in the
/// <c>timing</c> collection, whose members are classes that time their own work.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class StoreLockRendezvousCollection
{
    public const string Name = "store-lock-rendezvous";
}
