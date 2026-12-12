import { test } from "node:test";
import assert from "node:assert/strict";
import { StreamEngineClient } from "../dist/index.js";

// Substitui fetch durante a execução de fn e registra cada chamada.
async function withFetch(handler, fn) {
  const original = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async (url, init = {}) => {
    calls.push({ url, method: init.method ?? "GET", body: init.body, headers: init.headers ?? {} });
    return handler(url, init);
  };
  try {
    await fn(calls);
  } finally {
    globalThis.fetch = original;
  }
}
const jsonResponse = (status, obj) =>
  new Response(JSON.stringify(obj), { status, headers: { "Content-Type": "application/json" } });

test("health faz GET /health e devolve o JSON", async () => {
  await withFetch(() => jsonResponse(200, { status: "ok" }), async (calls) => {
    const c = new StreamEngineClient("http://h:8080");
    assert.deepEqual(await c.health(), { status: "ok" });
    assert.equal(calls[0].url, "http://h:8080/health");
    assert.equal(calls[0].method, "GET");
  });
});

test("resposta não-2xx lança erro com o status", async () => {
  await withFetch(() => new Response("", { status: 503 }), async () => {
    await assert.rejects(new StreamEngineClient("http://h").health(), /HTTP 503 em GET \/health/);
  });
});

test("createJob faz POST /jobs com JSON e Content-Type", async () => {
  await withFetch(() => jsonResponse(201, { id: "1" }), async (calls) => {
    assert.deepEqual(await new StreamEngineClient("http://h").createJob("j1", "etl"), { id: "1" });
    assert.equal(calls[0].method, "POST");
    assert.equal(calls[0].url, "http://h/jobs");
    assert.deepEqual(JSON.parse(calls[0].body), { name: "j1", kind: "etl" });
    assert.equal(calls[0].headers["Content-Type"], "application/json");
  });
});

test("getJob codifica o id na URL", async () => {
  await withFetch(() => jsonResponse(200, {}), async (calls) => {
    await new StreamEngineClient("http://h").getJob("a/b c");
    assert.equal(calls[0].url, "http://h/jobs/a%2Fb%20c");
  });
});

test("listJobs faz GET /jobs", async () => {
  await withFetch(() => jsonResponse(200, []), async (calls) => {
    assert.deepEqual(await new StreamEngineClient("http://h").listJobs(), []);
    assert.equal(calls[0].url, "http://h/jobs");
  });
});

test("metrics devolve texto", async () => {
  await withFetch(() => new Response("stream_engine_rest_jobs 0\n", { status: 200 }), async () => {
    assert.equal(await new StreamEngineClient("http://h").metrics(), "stream_engine_rest_jobs 0\n");
  });
});

test("com token, rotas protegidas enviam Bearer e /health não", async () => {
  await withFetch(() => jsonResponse(200, { status: "ok", value: "7" }), async (calls) => {
    const c = new StreamEngineClient("http://h", "segredo-1234567890");
    await c.health();
    await c.listJobs();
    assert.equal(calls[0].headers.Authorization, undefined);
    assert.equal(calls[1].headers.Authorization, "Bearer segredo-1234567890");
  });
});

test("sem token nenhuma requisição envia Authorization", async () => {
  await withFetch(() => jsonResponse(200, []), async (calls) => {
    await new StreamEngineClient("http://h").listJobs();
    assert.equal(calls[0].headers.Authorization, undefined);
  });
});

test("getState devolve o valor, codifica a chave e trata 404 como null", async () => {
  await withFetch((url) => (String(url).endsWith("missing") ? new Response("", { status: 404 }) : jsonResponse(200, { value: "120" })), async (calls) => {
    const c = new StreamEngineClient("http://h", "segredo-1234567890");
    assert.equal(await c.getState("sku:A b"), "120");
    assert.equal(calls[0].url, "http://h/state/sku%3AA%20b");
    assert.equal(await c.getState("missing"), null);
  });
});

test("getState lança erro em status inesperado", async () => {
  await withFetch(() => new Response("", { status: 500 }), async () => {
    await assert.rejects(new StreamEngineClient("http://h").getState("k"), /HTTP 500 em GET \/state/);
  });
});

test("timeout aborta a requisição pendente", async () => {
  await withFetch(
    (_url, init) =>
      new Promise((_, reject) => {
        // AbortSignal.timeout usa timer unref: mantemos um timer referenciado para o event loop não sair.
        const guard = setTimeout(() => reject(new Error("timeout não disparou")), 2000);
        init.signal.addEventListener("abort", () => {
          clearTimeout(guard);
          reject(init.signal.reason);
        });
      }),
    async () => {
      await assert.rejects(new StreamEngineClient("http://h", undefined, 20).health());
    },
  );
});

test("baseUrl inválida é rejeitada e barra final é removida", async () => {
  assert.throws(() => new StreamEngineClient("ftp://x"), /http/);
  await withFetch(() => jsonResponse(200, { status: "ok" }), async (calls) => {
    await new StreamEngineClient("http://h:8080//").health();
    assert.equal(calls[0].url, "http://h:8080/health");
  });
});

test("waitReady retorna quando /health responde", async () => {
  await withFetch(() => jsonResponse(200, { status: "ok" }), async () => {
    await new StreamEngineClient("http://h").waitReady(1000, 10);
  });
});

test("waitReady lança erro quando a API não fica pronta", async () => {
  await withFetch(() => Promise.reject(new Error("conexão recusada")), async () => {
    await assert.rejects(new StreamEngineClient("http://h").waitReady(200, 20), /não ficou pronta/);
  });
});

test("cancelJob faz POST /jobs/{id}/cancel", async () => {
  await withFetch(() => jsonResponse(200, { id: 7, state: "cancelled" }), async (calls) => {
    assert.deepEqual(await new StreamEngineClient("http://h").cancelJob("7"), { id: 7, state: "cancelled" });
    assert.equal(calls[0].method, "POST");
    assert.equal(calls[0].url, "http://h/jobs/7/cancel");
  });
});

test("waitForJob espera até um estado final", async () => {
  const states = ["queued", "running", "succeeded"];
  await withFetch(() => jsonResponse(200, { id: 1, state: states.shift() }), async () => {
    const job = await new StreamEngineClient("http://h").waitForJob("1", 1000, 5);
    assert.equal(job.state, "succeeded");
  });
});

test("waitForJob lança erro quando o job não termina a tempo", async () => {
  await withFetch(() => jsonResponse(200, { id: 2, state: "running" }), async () => {
    await assert.rejects(new StreamEngineClient("http://h").waitForJob("2", 50, 5), /não terminou/);
  });
});

test("createJob envia labels quando informados", async () => {
  await withFetch(() => jsonResponse(201, { id: 3 }), async (calls) => {
    await new StreamEngineClient("http://h").createJob("j", "ndjson", { input: "a.jsonl" });
    assert.deepEqual(JSON.parse(calls[0].body), { name: "j", kind: "ndjson", labels: { input: "a.jsonl" } });
  });
});

test("retenta em 503 e tem sucesso na segunda tentativa", async () => {
  const replies = [new Response("", { status: 503, headers: { "Retry-After": "0" } }), jsonResponse(200, { status: "ok" })];
  await withFetch(() => replies.shift(), async (calls) => {
    assert.deepEqual(await new StreamEngineClient("http://h").health(), { status: "ok" });
    assert.equal(calls.length, 2);
  });
});

test("desiste depois das tentativas de 429 e informa o status", async () => {
  await withFetch(() => new Response("", { status: 429, headers: { "Retry-After": "0" } }), async (calls) => {
    await assert.rejects(new StreamEngineClient("http://h").health(), /HTTP 429/);
    assert.equal(calls.length, 3);
  });
});
