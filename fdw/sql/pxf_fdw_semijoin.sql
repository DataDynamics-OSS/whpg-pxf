-- Joins of foreign tables with IN (SELECT ...). The WarehousePG 6 planner can
-- run such a query as a plain join and then remove duplicate rows by their
-- ctid. Rows of a foreign table used to share one ctid, so all rows of a
-- segment but one were lost, without an error.
-- pxf_stub.py answers the reads, with 40 rows.
\! $(command -v python3 || command -v python2 || command -v python) pxf_stub.py start 5887
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pxf_fdw;
CREATE SERVER pxf_fdw_sj_server FOREIGN DATA WRAPPER file_pxf_fdw
    OPTIONS ( pxf_host '127.0.0.1', pxf_port '5887' );
CREATE USER MAPPING FOR CURRENT_USER SERVER pxf_fdw_sj_server;
RESET client_min_messages;
CREATE FOREIGN TABLE pxf_fdw_sj (id bigint, ver bigint)
    SERVER pxf_fdw_sj_server OPTIONS ( resource 'data.txt', format 'csv' );
SELECT count(*), sum(id) FROM pxf_fdw_sj;

SET optimizer = off;
SELECT count(*), sum(a.id) FROM pxf_fdw_sj a JOIN pxf_fdw_sj b USING (id)
    WHERE a.ver = b.ver AND a.id IN (SELECT id FROM pxf_fdw_sj WHERE id <= 20);
-- each value of the subquery is there twice and must count once
SELECT count(*), sum(a.id) FROM pxf_fdw_sj a JOIN pxf_fdw_sj b USING (id)
    WHERE a.ver = b.ver AND a.id IN (SELECT (id + 1) / 2 FROM pxf_fdw_sj);

SET optimizer = on;
SELECT count(*), sum(a.id) FROM pxf_fdw_sj a JOIN pxf_fdw_sj b USING (id)
    WHERE a.ver = b.ver AND a.id IN (SELECT id FROM pxf_fdw_sj WHERE id <= 20);
SELECT count(*), sum(a.id) FROM pxf_fdw_sj a JOIN pxf_fdw_sj b USING (id)
    WHERE a.ver = b.ver AND a.id IN (SELECT (id + 1) / 2 FROM pxf_fdw_sj);
RESET optimizer;

SET client_min_messages = warning;
DROP SERVER pxf_fdw_sj_server CASCADE;
RESET client_min_messages;
\! $(command -v python3 || command -v python2 || command -v python) pxf_stub.py stop 5887
