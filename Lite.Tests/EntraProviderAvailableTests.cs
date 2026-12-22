/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Microsoft.Data.SqlClient;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public sealed class EntraProviderAvailableTests
{
    /// <summary>
    /// Microsoft.Data.SqlClient 7.x finds the Entra providers only when Microsoft.Data.SqlClient.Extensions.Azure is in
    /// the output. Without it every Entra connection Lite opens fails with "Cannot find an authentication provider"
    /// (#3838). This test project's output carries what Lite references.
    /// </summary>
    [Theory]
    [InlineData(SqlAuthenticationMethod.ActiveDirectoryServicePrincipal)]
    [InlineData(SqlAuthenticationMethod.ActiveDirectoryManagedIdentity)]
    public void The_Driver_Finds_A_Provider_For_The_Entra_Modes(SqlAuthenticationMethod method) =>
        Assert.NotNull(SqlAuthenticationProvider.GetProvider(method));
}
