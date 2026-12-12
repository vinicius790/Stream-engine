// Gerado por tools/gen_types.py a partir de docs/openapi.yaml. NÃO EDITE à mão.

export interface ApiError {
  error?: string;
}

export interface Health {
  status: string;
}

export interface StateValue {
  key: string;
  /** Agregado da chave na última janela emitida. */
  value: string;
}

/** Job do registro (campos de `Job::to_json`). */
export interface Job {
  id: number;
  name: string;
  kind: string;
  labels: Record<string, string>;
  state: "queued" | "running" | "succeeded" | "failed" | "cancelled";
}

export interface JobCreate {
  name: string;
  kind: string;
  labels?: Record<string, string>;
}
