# Serverless HTTP `/sql` + Causal Read-Your-Writes Starter

> Run `@neondatabase/serverless`-compatible `POST /sql` queries over plain `fetch()` from **Cloudflare Workers**, **Vercel Edge**, **Next.js App Router**, **Lovable**, or **Bolt** — fronting standard PostgreSQL or HeliosDB-Nano with pooled connections and HMAC-signed WAL LSN Read-Your-Writes (`X-Helios-Commit-LSN` → `X-Helios-Min-LSN`).

## Quick Start

```bash
cd examples/builders/serverless-http-sql
docker compose up -d
curl -i -X POST http://127.0.0.1:9093/sql \
  -H "Authorization: Bearer dev-http-token" \
  -H "Content-Type: application/json" \
  -d '{"query":"SELECT $1::int AS n, current_database() AS db","params":[42]}'
```

Use [`client.ts`](client.ts) in Edge/TypeScript apps to automatically track `X-Helios-Commit-LSN` after mutations and attach `X-Helios-Min-LSN` to subsequent reads.
