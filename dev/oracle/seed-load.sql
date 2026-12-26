WHENEVER SQLERROR EXIT FAILURE
CONNECT rivet/rivet@//localhost/FREEPDB1
@/container-entrypoint-initdb.d/seeds/00-seed.seed
@/container-entrypoint-initdb.d/seeds/01-typed_seed.seed
COMMENT ON TABLE users IS 'rivet_seeded';
