/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Names the objects the blocking collectors report on without waiting behind the DDL that holds them (#12635).
/// The batch creates <c>#locked_objects (database_id, object_id, schema_name, object_name)</c>, fills the two ids, splices
/// <see cref="ResolveBatch"/> and joins the table. A pair that cannot be named keeps NULL names, and after three lock
/// timeouts no more names are read, so many locked objects cannot use up the command timeout.
/// </summary>
internal static class LockSafeObjectNames
{
    /* OBJECT_NAME takes Sch-S whatever the isolation level. A catalog view read under READ UNCOMMITTED does not, so it
       goes first. OBJECT_NAME covers a login with no user in that database, behind the lock timeout. */
    public const string ResolveBatch = @"
SET LOCK_TIMEOUT 1000;

DECLARE
    @name_database_id integer,
    @name_object_id integer,
    @name_schema sysname,
    @name_object sysname,
    @name_executesql nvarchar(300),
    @name_lock_timeouts integer = 0;

DECLARE
    locked_objects CURSOR LOCAL STATIC
FOR
SELECT
    lo.database_id,
    lo.object_id
FROM #locked_objects AS lo;

OPEN locked_objects;

FETCH NEXT
FROM locked_objects
INTO
    @name_database_id,
    @name_object_id;

WHILE @@FETCH_STATUS = 0
AND   @name_lock_timeouts < 3
BEGIN
    SELECT
        @name_schema = NULL,
        @name_object = NULL,
        @name_executesql = QUOTENAME(DB_NAME(@name_database_id)) + N'.sys.sp_executesql';

    BEGIN TRY
        EXECUTE @name_executesql
            N'SELECT @s = s.name, @o = o.name FROM sys.objects AS o JOIN sys.schemas AS s ON s.schema_id = o.schema_id WHERE o.object_id = @id;',
            N'@id integer, @s sysname OUTPUT, @o sysname OUTPUT',
            @name_object_id,
            @name_schema OUTPUT,
            @name_object OUTPUT;
    END TRY
    BEGIN CATCH
        SELECT
            @name_object = NULL,
            @name_lock_timeouts += CASE WHEN ERROR_NUMBER() = 1222 THEN 1 ELSE 0 END;
    END CATCH;

    IF  @name_object IS NULL
    AND @name_lock_timeouts < 3
    BEGIN
        BEGIN TRY
            SELECT
                @name_schema = OBJECT_SCHEMA_NAME(@name_object_id, @name_database_id),
                @name_object = OBJECT_NAME(@name_object_id, @name_database_id);
        END TRY
        BEGIN CATCH
            SELECT
                @name_object = NULL,
                @name_lock_timeouts += CASE WHEN ERROR_NUMBER() = 1222 THEN 1 ELSE 0 END;
        END CATCH;
    END;

    UPDATE
        lo
    SET
        lo.schema_name = @name_schema,
        lo.object_name = @name_object
    FROM #locked_objects AS lo
    WHERE lo.database_id = @name_database_id
    AND   lo.object_id = @name_object_id;

    FETCH NEXT
    FROM locked_objects
    INTO
        @name_database_id,
        @name_object_id;
END;

/* The cursor is released here so the caller can drop #locked_objects after its last read (#12725). */
CLOSE locked_objects;
DEALLOCATE locked_objects;
";
}
