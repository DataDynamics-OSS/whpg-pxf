/* fdw/pxf_fdw--2.1--2.0.sql */

-- remove the foreign data wrapper from the extension
ALTER EXTENSION pxf_fdw DROP FOREIGN DATA WRAPPER iceberg_pxf_fdw;

-- remove the foreign data wrapper itself from the catalog
DROP FOREIGN DATA WRAPPER iceberg_pxf_fdw;
