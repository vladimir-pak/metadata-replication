SELECT
    v.owner AS SCHEMA_NAME,
    v.view_name AS TABLE_NAME,
    REPLACE(tc.comments, CHR(0)) AS DESCRIPTION,
    v.text AS VIEW_DEFINITION
FROM dba_views v
JOIN dba_users u
  ON u.username = v.owner
LEFT JOIN dba_tab_comments tc
  ON tc.owner = v.owner
 AND tc.table_name = v.view_name
 AND tc.table_type = 'VIEW'
WHERE u.oracle_maintained = 'N'