WHENEVER SQLERROR EXIT FAILURE
CONNECT rivet/rivet@//localhost/FREEPDB1
@/container-entrypoint-initdb.d/seeds/00-seed.sql
@/container-entrypoint-initdb.d/seeds/01-typed_seed.sql
