-- Reproduce the historical installation shape: the runtime role owns the
-- database, but a PostgreSQL superuser owns the legacy hstore extension.
CREATE ROLE miniflux LOGIN PASSWORD 'miniflux';
CREATE DATABASE miniflux OWNER miniflux;
\connect miniflux
CREATE EXTENSION hstore;
