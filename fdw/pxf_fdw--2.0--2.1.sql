/* fdw/pxf_fdw--2.0--2.1.sql */

CREATE FOREIGN DATA WRAPPER iceberg_pxf_fdw
    HANDLER pxf_fdw_handler
    VALIDATOR pxf_fdw_validator
    OPTIONS ( protocol 'iceberg', mpp_execute 'all segments' );
