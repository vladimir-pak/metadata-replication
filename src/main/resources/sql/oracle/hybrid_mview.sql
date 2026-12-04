SELECT
    mv.owner AS SCHEMA_NAME,
    mv.mview_name AS TABLE_NAME,
    REPLACE(mc.comments, CHR(0)) AS DESCRIPTION,
    mv.query AS VIEW_DEFINITION
FROM dba_mviews mv
JOIN dba_users u
  ON u.username = mv.owner
LEFT JOIN dba_mview_comments mc
  ON mc.owner = mv.owner
 AND mc.mview_name = mv.mview_name
WHERE u.oracle_maintained = 'N'
