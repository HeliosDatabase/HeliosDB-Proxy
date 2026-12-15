# HeliosProxy AI-Builder & Serverless Starters (`v3.3.2`)

Ready-to-run starters designed for **Lovable**, **Bolt.new**, **v0**, **Replit**, **Next.js**, **Cloudflare Workers / Vercel Edge**, **Prisma / Drizzle**, **Claude Code**, and **Cursor**.

Every starter pairs a standard Docker Compose stack (`PostgreSQL 18` + `ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.3.2`) with a strictly validated `proxy.toml` (`heliosdb-proxy check --strict`).

| Starter | Best For | What Problem It Solves |
|---|---|---|
| [Serverless HTTP `/sql` + Causal RYW](serverless-http-sql/README.md) | **Cloudflare Workers, Vercel Edge, Lovable, Bolt, v0** | Replaces serverless TCP connection exhaustion and stale replica reads using `@neondatabase/serverless`-compatible `POST /sql` + HMAC `X-Helios-Commit-LSN` / `X-Helios-Min-LSN` headers |
| [Next.js / Clerk / Supabase JWT → 0-RTT RLS Pooling](nextjs-jwt-rls-pooling/README.md) | **Multi-tenant SaaS apps (Prisma, Drizzle, `pg`)** | Verifies OIDC/JWKS JWTs at the proxy, pins `tenant_binding = "from_claim"`, isolates row/schema tenants (`[multi_tenancy]`), and multiplexes `SET ROLE` / `SET app.tenant_id` in `0` extra RTTs |
| [Governed AI Agent MCP + Branch Sandboxes](ai-agent-mcp-sandbox/README.md) | **Claude Code, Cursor, Lovable, Vercel AI SDK agents** | Gives AI agents a read-only/contract-enforced SQL endpoint (`[[agent_contracts]]`), ephemeral PG/Nano branch sandboxes (`branch_create` / `branch_drop`), persistent memory, and `~395 ns` cached tool hits |
