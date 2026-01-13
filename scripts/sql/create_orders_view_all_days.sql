DROP TABLE IF EXISTS hive.procurement.orders;

CREATE TABLE hive.procurement.orders_2026_01_06 (
    order_id VARCHAR,
    store_id VARCHAR,
    order_date VARCHAR,
    order_time VARCHAR,
    sku VARCHAR,
    product_name VARCHAR,
    quantity VARCHAR
) WITH (
    external_location = 'hdfs://namenode:9000/procurement/raw/orders/2026-01-06',
    format = 'TEXTFILE',
    textfile_field_separator = ',',
    skip_header_line_count = 1
);

CREATE TABLE hive.procurement.orders_2026_01_07 (
    order_id VARCHAR,
    store_id VARCHAR,
    order_date VARCHAR,
    order_time VARCHAR,
    sku VARCHAR,
    product_name VARCHAR,
    quantity VARCHAR
) WITH (
    external_location = 'hdfs://namenode:9000/procurement/raw/orders/2026-01-07',
    format = 'TEXTFILE',
    textfile_field_separator = ',',
    skip_header_line_count = 1
);

-- Continuez pour tous les jours jusqu'à 2026-01-12

CREATE VIEW hive.procurement.orders AS
SELECT * FROM hive.procurement.orders_2026_01_06
UNION ALL
SELECT * FROM hive.procurement.orders_2026_01_07;
-- Ajoutez UNION ALL pour chaque jour