#!/bin/sh
# Patroni bootstrap.post_init hook: runs ONCE on the freshly-bootstrapped primary,
# with a libpq connection string to it (as the superuser) passed as $1. Create the
# `kube` database pgstore opens — the `kube` superuser ROLE already exists (Patroni
# created it from authentication.superuser), only the DATABASE is missing.
#
# CREATE DATABASE can't run inside a transaction/DO block, so use psql's \gexec to
# conditionally run it (idempotent: a no-op if `kube` somehow already exists).
set -eu

CONN="$1"

# TEMPLATE template0 + LC_COLLATE/LC_CTYPE 'C': pgstore keys sort by byte order (its
# key columns are COLLATE "C" in schema.go, the SQLite BINARY equivalent), so make the
# database itself C-collated too rather than inherit the image's en_US.utf8 default —
# belt-and-suspenders with the column-level collation.
psql "$CONN" -v ON_ERROR_STOP=1 <<'SQL'
SELECT 'CREATE DATABASE kube OWNER kube TEMPLATE template0 LC_COLLATE ''C'' LC_CTYPE ''C'' ENCODING ''UTF8'''
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'kube')\gexec
SQL

echo "patroni-post-init: ensured database 'kube' exists"
