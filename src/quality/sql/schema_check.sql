-- Ожидаемые типы и допустимость NULL передаются в версионируемом параметре JSON.
WITH expected AS (
 SELECT * FROM jsonb_to_recordset(%(expected_schema)s::jsonb) AS e(
  schema_name text,table_name text,column_name text,data_type text,is_nullable text
 )
)
SELECT count(*) AS violations
FROM expected e LEFT JOIN information_schema.columns c
 ON c.table_schema=e.schema_name AND c.table_name=e.table_name AND c.column_name=e.column_name
WHERE c.column_name IS NULL OR c.data_type IS DISTINCT FROM e.data_type
   OR c.is_nullable IS DISTINCT FROM e.is_nullable
