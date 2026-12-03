GRANT CONNECT ON DATABASE datasentinel_source
TO airbyte_reader;

GRANT USAGE ON SCHEMA raw
TO airbyte_reader;

GRANT SELECT ON ALL TABLES IN SCHEMA raw
TO airbyte_reader;