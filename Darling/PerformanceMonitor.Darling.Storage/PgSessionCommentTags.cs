/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V394 (#12363, pg-session-comment-tags): tags from a PostgreSQL statement comment (sqlcommenter or marginalia), stored as
/// <c>comment_tags</c> jsonb on <c>collect.pg_session_states</c> (NULL: none parsed). Statement text is never stored (V86), only
/// the pairs. <c>comment_maybe_cut</c> is true when the text reached <c>track_activity_query_size</c>, so a trailing comment may be
/// lost and the rollup counts the row instead of guessing. Catalog-only change.
/// <para>Also widens <c>ck_query_tag_rules_field</c> to accept <c>comment</c> (<c>key=value</c> or <c>key</c>). An older build never
/// writes it and skips it as unknown, so a rollback needs only the delete in the admin note.</para>
/// </summary>
public static class PgSessionCommentTags
{
    /// <summary>The store schema version that has the columns.</summary>
    public const int Version = 394;

    /// <summary>
    /// The rung's script. The columns use ADD COLUMN IF NOT EXISTS, and the CHECK is replaced in place under its own name only when the stored definition does not
    /// yet name the field (V393's guard shape), so a second run replaces nothing.
    /// </summary>
    public const string MigrationSql = """
/* V394 (#12363): the parsed statement-comment tags of a session sample, and whether the statement text reached the server's cut. */
ALTER TABLE collect.pg_session_states
    ADD COLUMN IF NOT EXISTS comment_tags jsonb NULL,
    ADD COLUMN IF NOT EXISTS comment_maybe_cut boolean NULL;
/* The rule field comment: the CHECK is replaced under its own name only when the stored definition does not yet name it. */
DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_query_tag_rules_field'
                 AND conrelid = 'config.query_tag_rules'::regclass
                 AND pg_get_constraintdef(oid) !~ 'comment') THEN
        ALTER TABLE config.query_tag_rules DROP CONSTRAINT ck_query_tag_rules_field;
        ALTER TABLE config.query_tag_rules
            ADD CONSTRAINT ck_query_tag_rules_field CHECK (match_field IN ('application', 'login', 'host', 'database', 'object', 'text', 'text_tag', 'comment'));
    END IF;
END $do$;
""";
}
