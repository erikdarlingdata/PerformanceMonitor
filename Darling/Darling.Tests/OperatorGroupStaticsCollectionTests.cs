/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The tests that set the operator-group stand-in (<c>DarlingFileSecurity.UseOperatorGroupForTests</c>), the store
/// owner stand-ins (<c>DarlingFileSecurity.UseStoreTrustForTests</c>), the service account
/// (<c>DarlingFileSecurity.HardenForAccount</c>, the same static as the running-account stand-in, #8042) or the
/// file-access sink (<c>DarlingSecretSource.ReportFileAccessTo</c>) change statics the whole test process shares.
/// Run beside the classes that harden real files, one test's stand-in lands inside another's ACL assertion. Every
/// class that sets either joins the <c>darling-config-env</c> collection, which is defined with parallelization off
/// so it runs alone.
/// </summary>
public sealed class OperatorGroupStaticsCollectionTests
{
    private const string CollectionName = "darling-config-env";

    private static readonly Type[] s_classesThatSetTheStatics =
    {
        typeof(DarlingFileSecurityTests),
        typeof(DarlingSecretFileAccessTests),
        typeof(DarlingHardenFilesJunctionTests),
        typeof(DarlingStoreContentsGateTests),
        typeof(DarlingFileLoggerProviderTests),
        typeof(DarlingTlsKeyFileHardenTests),
        typeof(DarlingPasswordKeyFileOwnerTests),
        typeof(PasswordKeyValidateConfigAccountTests),
    };

    [Fact]
    public void TheClassesThatSetTheStatics_ShareTheCollectionThatRunsAlone()
    {
        foreach (var type in s_classesThatSetTheStatics)
        {
            var collection = type.GetCustomAttribute<CollectionAttribute>();
            Assert.True(
                collection is not null && collection.Name == CollectionName,
                $"{type.Name} sets a static shared by the whole test process, so it must carry "
                + $"[Collection(\"{CollectionName}\")]; found "
                + $"{(collection is null ? "no [Collection] attribute" : $"[Collection(\"{collection.Name}\")]")}.");
        }

        var definition = typeof(DarlingConfigEnvironmentCollection).GetCustomAttribute<CollectionDefinitionAttribute>();
        Assert.NotNull(definition);
        Assert.Equal(CollectionName, definition.Name);
        Assert.True(
            definition.DisableParallelization,
            $"The \"{CollectionName}\" collection must disable parallelization: without it its members are serialized "
            + "against each other only, and the classes that harden real files still run beside them.");
    }

}
