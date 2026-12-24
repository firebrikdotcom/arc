APP_NAME={{project-name}}
APP_ENV=development
APP_URL=127.0.0.1
APP_PORT=8080
DATABASE_DRIVER=sqlite
DATABASE_URL=database/database.sqlite
EVENT_BUS=inprocess
# When event handlers run: before_response (default; inline, before the command returns)
# or after_response (in the background once the event commits). Projections always run
# before the response, so pages read their own writes either way.
# ARC_EVENT_DELIVERY=before_response
# A command that failed because the database was busy (SQLite "database is
# locked", PostgreSQL 40001/40P01/55P03) runs again with jittered backoff.
# Retries (0..=20, 0 = off), longest pause (10..=10000 ms), and the budget (ms)
# after which no retry starts; the last attempt can add up to the database's busy
# or lock timeout.
# ARC_BUSY_RETRY_ATTEMPTS=5
# ARC_BUSY_RETRY_MAX_MS=500
# ARC_BUSY_RETRY_BUDGET_MS=15000
# true makes the database refuse UPDATE and DELETE on the events table (off by default). To
# turn it off again, set false: deleting the line leaves it on. Use the same value for every
# process. See Arc append-only-events.md.
# ARC_EVENTS_APPEND_ONLY=true
# Keep the payload fields that an aggregate chooses in a separate table, so that a person's
# data can be erased (off by default). Use the same value for every process. See Arc
# forgettable-payloads.md.
# ARC_FORGETTABLE_PAYLOADS=false
SECRET_KEY=generate-me
JWT_SECRET=generate-me
JWT_EXPIRY_HOURS=24
# With arc-auth-db: true refuses an administrator's change to their own roles.
# AUTH_BLOCK_OWN_ROLE_CHANGE=false
# A name also covers longer ones: arc_es is arc_es_sqlite and arc_es_postgres, arc_auth is every
# arc-auth-* crate. Errors of a crate that is not listed are not shown.
RUST_LOG={{crate-name}}=info,arc_web=info,arc_core=info,arc_es=info,arc_auth=info,actix_web=info

# Optional log of who read sensitive data, for handlers that call the access logger:
# off (noop) by default. See Arc access-logging.md for the drivers and their limits.
# ACCESS_LOG_DRIVER=noop

# Shared arc-web security headers apply automatically. See Arc security-headers.md.
# Optional complete policy overrides (unset by default; do not use empty values):
# SECURITY_CSP="base-uri 'self'; object-src 'none'; frame-ancestors 'none'; form-action 'self'"
# SECURITY_CSP_REPORT_ONLY="default-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'; form-action 'self'"
# HTTPS deployments only; prefer configuring HSTS at the TLS proxy.
# SECURITY_HSTS="max-age=300"
