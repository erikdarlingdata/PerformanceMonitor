/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What each marked agent identity holds on a SQL Server (#14039): its server roles and permissions, and in each online database
/// its users, their roles and permissions. The Darling service checks hourly and writes an identity's capture only when its grant
/// set changed or its newest capture is a day old. With no identity marked, the statement reads nothing.
/// </summary>
public sealed class AgentPermissionSnapshotsCollector : CollectorDefinitionBase<AgentPermissionSnapshotsCollector.Row>
{
    public static AgentPermissionSnapshotsCollector Instance { get; } = new();

    private AgentPermissionSnapshotsCollector()
    {
    }

    /// <summary>One grant of one identity. The service sets <see cref="GrantSetHash"/> before the write.</summary>
    public sealed record Row(AgentIdentity Identity, AgentGrant Grant, string GrantSetHash = "");

    /* Runs inside each database, where the users are matched to the identity by sid. The catalog views are joined for the names,
       because OBJECT_NAME and its siblings wait on schema locks. */
    private const string DatabaseText = @"
TRUNCATE TABLE
    #agent_principals;

/* The user, every role it reaches through other roles, and public. */
WITH
    chain AS
(
    SELECT
        ai.identity_id,
        dp.principal_id
    FROM #agent_identities AS ai
    JOIN sys.database_principals AS dp
      ON dp.sid = ai.principal_sid

    UNION ALL

    SELECT
        ch.identity_id,
        rm.role_principal_id
    FROM chain AS ch
    JOIN sys.database_role_members AS rm
      ON rm.member_principal_id = ch.principal_id
)
INSERT
    #agent_principals
(
    identity_id,
    principal_id
)
SELECT /* PerformanceMonitorLite */
    ch.identity_id,
    ch.principal_id
FROM chain AS ch

UNION

SELECT
    ch.identity_id,
    0
FROM chain AS ch;

INSERT
    #agent_grants
(
    identity_id,
    row_type,
    database_name,
    class_desc,
    object_name,
    major_id
)
SELECT /* PerformanceMonitorLite */
    ai.identity_id,
    N'database_user',
    DB_NAME(),
    dp.type_desc,
    dp.name,
    dp.principal_id
FROM #agent_identities AS ai
JOIN sys.database_principals AS dp
  ON dp.sid = ai.principal_sid;

IF  ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), N'DATABASE', N'VIEW DEFINITION'), 0) = 0
AND ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), N'DATABASE', N'VIEW SECURITY DEFINITION'), 0) = 0
BEGIN
    INSERT
        #agent_grants
    (
        identity_id,
        row_type,
        database_name
    )
    SELECT /* PerformanceMonitorLite */
        ai.identity_id,
        N'unread',
        DB_NAME()
    FROM #agent_identities AS ai;
END
ELSE
BEGIN
    INSERT
        #agent_grants
    (
        identity_id,
        row_type,
        database_name
    )
    SELECT /* PerformanceMonitorLite */
        ai.identity_id,
        N'no_database_user',
        DB_NAME()
    FROM #agent_identities AS ai
    WHERE NOT EXISTS
          (
              SELECT
                  1/0
              FROM #agent_principals AS ap
              WHERE ap.identity_id = ai.identity_id
          );
END;

INSERT
    #agent_grants
(
    identity_id,
    row_type,
    database_name,
    object_name,
    major_id
)
SELECT /* PerformanceMonitorLite */
    ai.identity_id,
    N'database_role',
    DB_NAME(),
    r.name,
    r.principal_id
FROM #agent_principals AS ai
JOIN sys.database_principals AS r
  ON r.principal_id = ai.principal_id
WHERE r.type = 'R'
AND   r.principal_id <> 0;

INSERT
    #agent_grants
(
    identity_id,
    row_type,
    database_name,
    permission_name,
    permission_state,
    class_desc,
    schema_name,
    object_name,
    column_name,
    major_id,
    minor_id
)
SELECT DISTINCT /* PerformanceMonitorLite */
    ai.identity_id,
    N'database_permission',
    DB_NAME(),
    pe.permission_name,
    pe.state_desc,
    pe.class_desc,
    ISNULL(COALESCE(os.name, s.name, ts.name, xs.name), N''),
    CASE
        WHEN pe.class IN (0, 3)
        THEN N''
        ELSE COALESCE(o.name, t.name, x.name, gp.name, a.name, sk.name, c.name, ak.name, N'id ' + CONVERT(nvarchar(11), pe.major_id))
    END,
    CASE
        WHEN pe.class = 1
        AND  pe.minor_id > 0
        THEN ISNULL(co.name, N'id ' + CONVERT(nvarchar(11), pe.minor_id))
        ELSE N''
    END,
    pe.major_id,
    pe.minor_id
FROM #agent_principals AS ai
JOIN sys.database_permissions AS pe
  ON  pe.grantee_principal_id = ai.principal_id
  AND NOT
  (
      /* What public holds on the system objects is the same everywhere. */
      ai.principal_id = 0
      AND pe.class = 1
      AND pe.major_id < 0
  )
LEFT JOIN sys.all_objects AS o
  ON  pe.class = 1
  AND o.object_id = pe.major_id
LEFT JOIN sys.schemas AS os
  ON os.schema_id = o.schema_id
LEFT JOIN sys.all_columns AS co
  ON  pe.class = 1
  AND co.object_id = pe.major_id
  AND co.column_id = pe.minor_id
LEFT JOIN sys.schemas AS s
  ON  pe.class = 3
  AND s.schema_id = pe.major_id
LEFT JOIN sys.types AS t
  ON  pe.class = 6
  AND t.user_type_id = pe.major_id
LEFT JOIN sys.schemas AS ts
  ON ts.schema_id = t.schema_id
LEFT JOIN sys.xml_schema_collections AS x
  ON  pe.class = 10
  AND x.xml_collection_id = pe.major_id
LEFT JOIN sys.schemas AS xs
  ON xs.schema_id = x.schema_id
LEFT JOIN sys.database_principals AS gp
  ON  pe.class = 4
  AND gp.principal_id = pe.major_id
LEFT JOIN sys.assemblies AS a
  ON  pe.class = 5
  AND a.assembly_id = pe.major_id
LEFT JOIN sys.symmetric_keys AS sk
  ON  pe.class = 24
  AND sk.symmetric_key_id = pe.major_id
LEFT JOIN sys.certificates AS c
  ON  pe.class = 25
  AND c.certificate_id = pe.major_id
LEFT JOIN sys.asymmetric_keys AS ak
  ON  pe.class = 26
  AND ak.asymmetric_key_id = pe.major_id
OPTION(RECOMPILE);";

    private const string QueryHead = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

CREATE TABLE
    #agent_principals
(
    identity_id bigint NOT NULL,
    principal_id integer NOT NULL,
    PRIMARY KEY (identity_id, principal_id)
);

CREATE TABLE
    #agent_identities
(
    identity_id bigint NOT NULL PRIMARY KEY,
    principal_name nvarchar(128) COLLATE DATABASE_DEFAULT NOT NULL,
    is_login bit NOT NULL,
    principal_sid varbinary(85) NULL,
    principal_id integer NULL
);

CREATE TABLE
    #agent_grants
(
    identity_id bigint NOT NULL,
    row_type nvarchar(30) COLLATE DATABASE_DEFAULT NOT NULL,
    database_name nvarchar(128) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    permission_name nvarchar(128) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    permission_state nvarchar(60) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    class_desc nvarchar(60) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    schema_name nvarchar(128) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    object_name nvarchar(200) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    column_name nvarchar(128) COLLATE DATABASE_DEFAULT NOT NULL DEFAULT N'',
    major_id integer NOT NULL DEFAULT 0,
    minor_id integer NOT NULL DEFAULT 0
);
";

    private const string QueryBody = @"
UPDATE
    ai
SET
    ai.principal_sid = sp.sid,
    ai.principal_id = sp.principal_id
FROM #agent_identities AS ai
JOIN sys.server_principals AS sp
  ON  sp.type IN ('S', 'U', 'G', 'C', 'K', 'E', 'X')
  AND
  (
      sp.sid = ai.principal_sid
      OR
      (
          ai.principal_sid IS NULL
          AND sp.name = ai.principal_name COLLATE DATABASE_DEFAULT
      )
  )
WHERE ai.is_login = 1
OPTION(RECOMPILE);

WITH
    chain AS
(
    SELECT
        ai.identity_id,
        ai.principal_id
    FROM #agent_identities AS ai
    WHERE ai.principal_id IS NOT NULL

    UNION ALL

    SELECT
        ch.identity_id,
        rm.role_principal_id
    FROM chain AS ch
    JOIN sys.server_role_members AS rm
      ON rm.member_principal_id = ch.principal_id
)
INSERT
    #agent_principals
(
    identity_id,
    principal_id
)
SELECT
    ch.identity_id,
    ch.principal_id
FROM chain AS ch

UNION

SELECT
    ch.identity_id,
    SUSER_ID(N'public')
FROM chain AS ch
OPTION(RECOMPILE);

INSERT
    #agent_grants
(
    identity_id,
    row_type,
    class_desc,
    object_name,
    major_id
)
SELECT
    ai.identity_id,
    N'principal',
    sp.type_desc,
    CONVERT(nvarchar(200), sp.sid, 1),
    sp.principal_id
FROM #agent_identities AS ai
JOIN sys.server_principals AS sp
  ON sp.principal_id = ai.principal_id

UNION ALL

SELECT
    ai.identity_id,
    N'login_enabled',
    N'',
    N'',
    0
FROM #agent_identities AS ai
JOIN sys.server_principals AS sp
  ON sp.principal_id = ai.principal_id
WHERE sp.is_disabled = 0

UNION ALL

SELECT
    ai.identity_id,
    N'login_name',
    N'',
    sp.name,
    0
FROM #agent_identities AS ai
JOIN sys.server_principals AS sp
  ON sp.principal_id = ai.principal_id

UNION ALL

SELECT
    ai.identity_id,
    N'server_role',
    N'',
    r.name,
    r.principal_id
FROM #agent_principals AS ai
JOIN sys.server_principals AS r
  ON r.principal_id = ai.principal_id
WHERE r.type = 'R'
AND   r.name <> N'public'
OPTION(RECOMPILE);

INSERT
    #agent_grants
(
    identity_id,
    row_type,
    permission_name,
    permission_state,
    class_desc,
    object_name,
    major_id,
    minor_id
)
SELECT DISTINCT
    ai.identity_id,
    N'server_permission',
    pe.permission_name,
    pe.state_desc,
    pe.class_desc,
    CASE
        WHEN pe.class = 100
        THEN N''
        ELSE COALESCE(gp.name, e.name, N'id ' + CONVERT(nvarchar(11), pe.major_id))
    END,
    pe.major_id,
    pe.minor_id
FROM #agent_principals AS ai
JOIN sys.server_permissions AS pe
  ON pe.grantee_principal_id = ai.principal_id
LEFT JOIN sys.server_principals AS gp
  ON  pe.class = 101
  AND gp.principal_id = pe.major_id
LEFT JOIN sys.endpoints AS e
  ON  pe.class = 105
  AND e.endpoint_id = pe.major_id
OPTION(RECOMPILE);

/* Without one of these the catalog hides rows instead of failing. */
IF  ISNULL(HAS_PERMS_BY_NAME(NULL, NULL, N'VIEW ANY DEFINITION'), 0) = 0
AND ISNULL(HAS_PERMS_BY_NAME(NULL, NULL, N'VIEW ANY SECURITY DEFINITION'), 0) = 0
BEGIN
    INSERT
        #agent_grants
    (
        identity_id,
        row_type
    )
    SELECT
        ai.identity_id,
        N'unread'
    FROM #agent_identities AS ai
    WHERE ai.is_login = 1;
END;

DECLARE
    @database_name sysname,
    @is_readable bit,
    @execute nvarchar(400),
    @database_sql nvarchar(max) = N'{DATABASE_TEXT}';

DECLARE
    @databases CURSOR;

SET @databases =
    CURSOR
    LOCAL
    FAST_FORWARD
FOR
SELECT
    d.name,
    is_readable =
        CASE
            WHEN d.state = 0
            AND  HAS_DBACCESS(d.name) = 1
            {EXCLUDED}
            THEN 1
            ELSE 0
        END
FROM sys.databases AS d
WHERE d.database_id <> 2
AND   d.source_database_id IS NULL
AND   EXISTS
      (
          SELECT
              1/0
          FROM #agent_identities AS ai
      )
ORDER BY
    d.database_id
OPTION(RECOMPILE);

OPEN @databases;

FETCH NEXT
FROM @databases
INTO
    @database_name,
    @is_readable;

WHILE @@FETCH_STATUS = 0
BEGIN
    BEGIN TRY
        IF @is_readable = 1
        BEGIN
            SET @execute = QUOTENAME(@database_name) + N'.sys.sp_executesql';

            EXECUTE @execute
                @database_sql;
        END;
    END TRY
    BEGIN CATCH
        SET @is_readable = 0;

        DELETE
            ag
        FROM #agent_grants AS ag
        WHERE ag.database_name = @database_name COLLATE DATABASE_DEFAULT;
    END CATCH;

    IF @is_readable = 0
    BEGIN
        INSERT
            #agent_grants
        (
            identity_id,
            row_type,
            database_name
        )
        SELECT
            ai.identity_id,
            N'unread',
            @database_name
        FROM #agent_identities AS ai;
    END;

    FETCH NEXT
    FROM @databases
    INTO
        @database_name,
        @is_readable;
END;

SELECT /* PerformanceMonitorLite */
    identity_id = ag.identity_id,
    row_type = ag.row_type,
    database_name = ag.database_name,
    permission_name = ag.permission_name,
    permission_state = ag.permission_state,
    class_desc = ag.class_desc,
    schema_name = ag.schema_name,
    object_name = ag.object_name,
    column_name = ag.column_name,
    major_id = ag.major_id,
    minor_id = ag.minor_id
FROM #agent_grants AS ag
OPTION(RECOMPILE);";

    private static readonly string s_queryBody = QueryBody.Replace("{DATABASE_TEXT}", DatabaseText.Replace("'", "''", StringComparison.Ordinal), StringComparison.Ordinal);

    public override string Name => "agent_permission_snapshots";

    public override string TargetTable => "agent_permission_snapshots";

    /// <summary>A plain table: an identity's grants once a day, and again when they change.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling stores the identities and the captures. Lite has no twin.</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Not Azure SQL Database, where one connection cannot read the other databases or the server's catalog.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAzureSqlDb;

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        /* Names and sids travel as hexadecimal, so no text an operator typed is part of the statement. */
        var text = new StringBuilder(QueryHead);
        foreach (var identity in context.AgentIdentities)
        {
            text.Append(CultureInfo.InvariantCulture, $@"
INSERT
    #agent_identities
(
    identity_id,
    principal_name,
    is_login,
    principal_sid
)
VALUES
(
    {identity.IdentityId},
    CONVERT(nvarchar(128), {Hex(Encoding.Unicode.GetBytes(identity.PrincipalName))}),
    {(identity.Kind == AgentIdentity.Login ? 1 : 0)},
    {(identity.Sid is { } sid ? Hex(sid) : "NULL")}
);
");
        }

        var (excluded, parameters) = DatabaseExclusionFilter.Build(context.ExcludedDatabases, "d.name");
        return new CollectorQuery(text.Append(s_queryBody.Replace("{EXCLUDED}", excluded, StringComparison.Ordinal)).ToString(), parameters);
    }

    private static string Hex(byte[] bytes) => "0x" + Convert.ToHexString(bytes);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("identity_id", CollectorColumnType.BigInt),
        new CollectorColumn("principal_name", CollectorColumnType.Varchar),
        new CollectorColumn("identity_kind", CollectorColumnType.Varchar),
        new CollectorColumn("grant_set_hash", CollectorColumnType.Varchar),
        new CollectorColumn("row_type", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("permission_name", CollectorColumnType.Varchar),
        new CollectorColumn("permission_state", CollectorColumnType.Varchar),
        new CollectorColumn("class_desc", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("object_name", CollectorColumnType.Varchar),
        new CollectorColumn("column_name", CollectorColumnType.Varchar),
        new CollectorColumn("major_id", CollectorColumnType.Integer),
        new CollectorColumn("minor_id", CollectorColumnType.Integer),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(context);

        var identities = context.AgentIdentities.ToDictionary(static i => i.IdentityId);
        var rows = new List<Row>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                identities[reader.GetInt64(0)],
                new AgentGrant(
                    reader.GetString(1), reader.GetString(2), reader.GetString(3), reader.GetString(4), reader.GetString(5),
                    reader.GetString(6), reader.GetString(7), reader.GetString(8), reader.GetInt32(9), reader.GetInt32(10))));
        }

        /* An identity is absent only when every scope that could hold it was read. */
        foreach (var identity in context.AgentIdentities)
        {
            var isLogin = identity.Kind == AgentIdentity.Login;
            var found = rows.Any(r => r.Identity.IdentityId == identity.IdentityId
                && (r.Grant.RowType == (isLogin ? AgentGrant.Principal : AgentGrant.DatabaseUser)
                    || (r.Grant.RowType == AgentGrant.Unread && (!isLogin || r.Grant.DatabaseName.Length == 0))));
            if (!found)
            {
                rows.Add(new Row(identity, new AgentGrant(AgentGrant.Absent)));
            }
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(row);
        ArgumentNullException.ThrowIfNull(writer);

        writer
            .Value(row.Identity.IdentityId)
            .Value(row.Identity.PrincipalName)
            .Value(row.Identity.Kind)
            .Value(row.GrantSetHash)
            .Value(row.Grant.RowType)
            .Value(row.Grant.DatabaseName)
            .Value(row.Grant.PermissionName)
            .Value(row.Grant.PermissionState)
            .Value(row.Grant.ClassDesc)
            .Value(row.Grant.SchemaName)
            .Value(row.Grant.ObjectName)
            .Value(row.Grant.ColumnName)
            .Value(row.Grant.MajorId)
            .Value(row.Grant.MinorId);
    }
}
