/**
 * Zero-dependency TypeScript client for HeliosProxy's `@neondatabase/serverless`-compatible
 * `POST /sql` gateway, propagating HMAC-signed causal WAL LSN tokens (`X-Helios-Commit-LSN` ->
 * `X-Helios-Min-LSN`) so serverless Edge requests never read stale replica state.
 */
export interface HeliosSqlResponse<T = Record<string, unknown>> {
  command: string;
  rowCount: number;
  rows: T[];
  fields: Array<{ name: string; dataTypeID: number }>;
  commitLsn?: string | null;
}

export class HeliosHttpSqlClient {
  private lastCommitLsn: string | null = null;

  constructor(
    private readonly endpointUrl: string,
    private readonly bearerToken: string,
  ) {}

  async query<T = Record<string, unknown>>(
    sql: string,
    params: unknown[] = [],
    options?: { minLsn?: string; tenant?: string },
  ): Promise<HeliosSqlResponse<T>> {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Authorization: `Bearer ${this.bearerToken}`,
    };

    const minLsn = options?.minLsn ?? this.lastCommitLsn;
    if (minLsn) {
      headers["X-Helios-Min-LSN"] = minLsn;
    }
    if (options?.tenant) {
      headers["X-Helios-Tenant"] = options.tenant;
    }

    const res = await fetch(`${this.endpointUrl.replace(/\/$/, "")}/sql`, {
      method: "POST",
      headers,
      body: JSON.stringify({ query: sql, params }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`HeliosProxy /sql failed (${res.status}): ${body}`);
    }

    const commitLsn = res.headers.get("X-Helios-Commit-LSN");
    if (commitLsn) {
      this.lastCommitLsn = commitLsn;
    }

    const data = (await res.json()) as Omit<HeliosSqlResponse<T>, "commitLsn">;
    return { ...data, commitLsn };
  }
}

// Example usage in Next.js Route Handler / Edge Worker:
// const db = new HeliosHttpSqlClient("http://127.0.0.1:9093", process.env.HTTP_GW_TOKEN!);
// await db.query("INSERT INTO todos (title) VALUES ($1)", ["Ship HeliosProxy"]);
// const { rows } = await db.query("SELECT id, title FROM todos ORDER BY id DESC LIMIT 10");
