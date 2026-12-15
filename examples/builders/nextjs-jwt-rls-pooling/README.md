# Next.js / Clerk / Auth0 / Supabase Auth JWT -> 0-RTT RLS Pooling Starter

> Terminate OIDC/JWKS JSON Web Tokens directly at HeliosProxy, bind verified `tenant_id` claims (`tenant_binding = "from_claim"`), enforce per-tenant pool caps and row filters (`[multi_tenancy]`), and multiplex PostgreSQL `SET ROLE` / `SET app.tenant_id` in transaction mode with **0 extra RTTs** on digest hits.

## Quick Start

1. Set your IdP issuer, audience, and JWKS URL in `proxy.toml` (or via environment variables `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_JWKS_URL`).
2. Start PostgreSQL + HeliosProxy:

```bash
cd examples/builders/nextjs-jwt-rls-pooling
docker compose up -d
```

3. Connect with Prisma, Drizzle, `node-postgres`, or `POST /sql` (`use_proxy_auth = true`) presenting the caller's signed JWT as password / Bearer token (`allow_loopback_plaintext = true` passes strict checks on loopback by default, while `docker-compose.yml` sets `HELIOS_REQUIRE_TLS=false` for local Docker bridge networking; always enable `[tls]` in production).
