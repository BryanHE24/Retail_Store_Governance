-- Bronze layer: ingest online_retail.csv with Auto Loader.
-- Keep source values as strings for profiling and parsing in Silver.
CREATE OR REFRESH STREAMING TABLE retail_raw
AS SELECT
    *,
    _metadata.file_name AS source_file
FROM STREAM(read_files(
    '/Volumes/retail_governance/bronze/source_files/',
    format => 'csv',
    pathGlobFilter => 'online_retail.csv',
    header => true,
    escape => '"',
    multiLine => true,
    inferColumnTypes => false
))