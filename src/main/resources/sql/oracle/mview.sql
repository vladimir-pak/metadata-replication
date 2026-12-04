WITH allowed_schemas AS (
    SELECT u.username
    FROM dba_users u
    WHERE u.oracle_maintained = 'N'
)

SELECT
    o.object_id AS ID,
    mv.owner AS SCHEMA_NAME,
    mv.mview_name AS TABLE_NAME,

    'MATERIALIZED_VIEW'
        AS TABLE_TYPE,

    REPLACE(mc.comments, CHR(0)) AS DESCRIPTION,

    col_data.COLUMNS_JSON,
    col_data.COLUMN_COMMENTS_JSON,

    CAST(NULL AS VARCHAR2(1))
        AS TABLE_CONSTRAINTS_JSON,

    /*
     * LONG.
     *
     * Обязательно последняя колонка ResultSet.
     */
    mv.query AS VIEW_DEFINITION

FROM dba_mviews mv

JOIN allowed_schemas s
  ON s.username = mv.owner

JOIN dba_objects o
  ON o.owner = mv.owner
 AND o.object_name = mv.mview_name
 AND o.object_type = 'MATERIALIZED VIEW'
 AND o.subobject_name IS NULL

LEFT JOIN dba_mview_comments mc
  ON mc.owner = mv.owner
 AND mc.mview_name = mv.mview_name

OUTER APPLY (
    SELECT
        JSON_ARRAYAGG(
            JSON_OBJECT(
                'name' VALUE c.column_name,

                'dataType' VALUE c.data_type,

                'dataTypeDisplay' VALUE
                    CASE
                        WHEN c.data_type IN (
                            'VARCHAR2',
                            'CHAR',
                            'NVARCHAR2',
                            'NCHAR'
                        )
                        THEN
                            c.data_type
                            || '('
                            || c.data_length
                            || ')'

                        WHEN c.data_type = 'NUMBER'
                        THEN
                            c.data_type
                            ||
                            CASE
                                WHEN c.data_precision IS NOT NULL
                                THEN
                                    '('
                                    || c.data_precision
                                    ||
                                    CASE
                                        WHEN c.data_scale IS NOT NULL
                                        THEN ',' || c.data_scale
                                        ELSE ''
                                    END
                                    || ')'
                                ELSE ''
                            END

                        ELSE c.data_type
                    END,

                'dataLength' VALUE
                    c.data_length,

                'constraint' VALUE
                    CASE c.nullable
                        WHEN 'N' THEN 'NOT_NULL'
                        ELSE 'NULLABLE'
                    END,

                'ordinalPosition' VALUE
                    c.column_id
            )
            ORDER BY c.column_id
            RETURNING CLOB
        ) AS COLUMNS_JSON,
        JSON_OBJECTAGG(
            KEY c.column_name VALUE REPLACE(cc.comments, CHR(0))
            ABSENT ON NULL RETURNING CLOB
        ) AS COLUMN_COMMENTS_JSON

    FROM dba_tab_columns c
    LEFT JOIN dba_col_comments cc
      ON cc.owner = c.owner
     AND cc.table_name = c.table_name
     AND cc.column_name = c.column_name

    WHERE c.owner = mv.owner
      AND c.table_name = mv.mview_name
) col_data