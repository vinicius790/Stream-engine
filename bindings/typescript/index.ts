import type { Health, Job } from "./types.js";
export type { ApiError, Health, Job, JobCreate, StateValue } from "./types.js";

/** Resultado de janela emitido pelo motor. */
export interface WindowResult {
  key: string;
  window_start: number;
  window_end: number;
  aggregate: number;
}

/**
 * Cliente do plano de controle REST (`stream-engine serve` / `platform`).
 * `/health` é público; as demais rotas enviam `Authorization: Bearer <token>` quando há token.
 * Toda requisição tem timeout (padrão 10 s). Status fora de 2xx lança erro com o status HTTP.
 */
// Respostas devolvidas antes do processamento (limite de tentativas e servidor ocupado): seguras para repetir.
const RETRYABLE_STATUS = new Set([429, 503]);
const MAX_RETRIES = 2;

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Retry-After (segundos) quando válido; senão, backoff exponencial de 100 ms. */
function backoffMs(r: Response, attempt: number): number {
  const header = r.headers.get("Retry-After");
  const seconds = header === null ? NaN : Number(header);
  return Number.isFinite(seconds) && seconds >= 0 ? seconds * 1000 : 100 * 2 ** attempt;
}

export class StreamEngineClient {
  private readonly baseUrl: string;

  constructor(baseUrl: string, private readonly token?: string, private readonly timeoutMs: number = 10_000) {
    if (!/^https?:\/\//.test(baseUrl)) throw new Error("baseUrl deve começar com http:// ou https://");
    this.baseUrl = baseUrl.replace(/\/+$/, "");
  }

  private raw(method: string, path: string, body?: unknown, auth = true): Promise<Response> {
    const headers: Record<string, string> = {};
    if (auth && this.token) headers.Authorization = `Bearer ${this.token}`;
    const init: RequestInit = { method, signal: AbortSignal.timeout(this.timeoutMs) };
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(body);
    }
    if (Object.keys(headers).length > 0) init.headers = headers;
    return fetch(`${this.baseUrl}${path}`, init);
  }

  private async request(method: string, path: string, body?: unknown, auth = true): Promise<Response> {
    for (let attempt = 0; ; attempt++) {
      const r = await this.raw(method, path, body, auth);
      if (RETRYABLE_STATUS.has(r.status) && attempt < MAX_RETRIES) {
        await sleep(backoffMs(r, attempt));
        continue;
      }
      if (!r.ok) throw new Error(`HTTP ${r.status} em ${method} ${path}`);
      return r;
    }
  }

  /** Espera /health responder. Lança erro se a API não ficar pronta dentro de `timeoutMs`. */
  async waitReady(timeoutMs = 30_000, intervalMs = 200): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    let last: unknown;
    while (Date.now() < deadline) {
      try {
        await this.health();
        return;
      } catch (err) {
        last = err;
      }
      await new Promise((resolve) => setTimeout(resolve, intervalMs));
    }
    throw new Error(`API não ficou pronta em ${timeoutMs} ms: ${String(last)}`);
  }

  async health(): Promise<Health> {
    return (await this.request("GET", "/health", undefined, false)).json();
  }

  async metrics(): Promise<string> {
    return (await this.request("GET", "/metrics")).text();
  }

  async listJobs(): Promise<Job[]> {
    return (await this.request("GET", "/jobs")).json();
  }

  async createJob(name: string, kind: string, labels?: Record<string, string>): Promise<Job> {
    const body: { name: string; kind: string; labels?: Record<string, string> } = { name, kind };
    if (labels && Object.keys(labels).length > 0) body.labels = labels;
    return (await this.request("POST", "/jobs", body)).json();
  }

  async getJob(id: string): Promise<Job> {
    return (await this.request("GET", `/jobs/${encodeURIComponent(id)}`)).json();
  }

  async cancelJob(id: string): Promise<Job> {
    return (await this.request("POST", `/jobs/${encodeURIComponent(id)}/cancel`)).json();
  }

  /** Espera o job chegar a um estado final; lança erro se não terminar dentro de `timeoutMs`. */
  async waitForJob(id: string, timeoutMs = 60_000, intervalMs = 200): Promise<Job> {
    const terminal = new Set(["succeeded", "failed", "cancelled"]);
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const job = await this.getJob(id);
      if (terminal.has(job.state)) return job;
      if (Date.now() >= deadline) {
        throw new Error(`job ${id} não terminou em ${timeoutMs} ms (estado: ${String(job.state)})`);
      }
      await new Promise((resolve) => setTimeout(resolve, intervalMs));
    }
  }

  /** Valor da chave no estado consultável, ou `null` se não existir (404). */
  async getState(key: string): Promise<string | null> {
    const r = await this.raw("GET", `/state/${encodeURIComponent(key)}`);
    if (r.status === 404) return null;
    if (!r.ok) throw new Error(`HTTP ${r.status} em GET /state`);
    return ((await r.json()) as { value?: string }).value ?? null;
  }
}
