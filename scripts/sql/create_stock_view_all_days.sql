DROP TABLE IF EXISTS hive.procurement.stock;

CREATE TABLE hive.procurement.stock_2026_01_06 (
    warehouse_code VARCHAR,
    sku VARCHAR,
    product_name VARCHAR,
    available_quantity VARCHAR,
    reserved_quantity VARCHAR,
    snapshot_date VARCHAR,
    snapshot_time VARCHAR
) WITH (
    external_location = 'hdfs://namenode:9000/procurement/raw/stock/2026-01-06',
    format = 'TEXTFILE',
    textfile_field_separator = ',',
    skip_header_line_count = 1
);

CREATE TABLE hive.procurement.stock_2026_01_07 (
    warehouse_code VARCHAR,
    sku VARCHAR,
    product_name VARCHAR,
    available_quantity VARCHAR,
    reserved_quantity VARCHAR,
    snapshot_date VARCHAR,
    snapshot_time VARCHAR
) WITH (
    external_location = 'hdfs://namenode:9000/procurement/raw/stock/2026-01-07',
    format = 'TEXTFILE',
    textfile_field_separator = ',',
    skip_header_line_count = 1
);

-- Continuez pour 2026-01-08 à 2026-01-12 (même structure)

CREATE VIEW hive.procurement.stock AS
SELECT * FROM hive.procurement.stock_2026_01_06
UNION ALL
SELECT * FROM hive.procurement.stock_2026_01_07;
-- Ajoutez UNION ALL pour les autres jours