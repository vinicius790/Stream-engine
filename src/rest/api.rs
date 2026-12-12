//! Endpoints do plano de controle: `/health`, `/jobs`, `/jobs/{id}`,
//! `/jobs/{id}/cancel` e `/metrics`.

use super::error::Result;
use super::http::{Method, Request, Response};
use super::jobs::{JobRegistry, JobSpec, JobState, RegistryError};
use super::metrics::{render, HttpMetrics, MetricFamily, MetricKind, Sample};
use super::router::{Params, Router};
use serde_json::{json, Value};
use std::sync::Arc;

/// Limite padrão e máximo de itens em `GET /jobs`.
const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;

fn registry_error(e: &RegistryError) -> Response {
    Response::error(e.status(), &e.to_string())
}

fn parse_id(params: &Params) -> std::result::Result<u64, Response> {
    params
        .get("id")
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| Response::error(400, "id inválido"))
}

/// Constrói o roteador com todos os endpoints do plano de controle.
pub fn build_router(registry: Arc<dyn JobRegistry>, metrics: Arc<HttpMetrics>) -> Result<Router> {
    let mut router = Router::new();

    router.add(Method::Get, "/health", |_, _| {
        Response::json(200, &json!({ "status": "ok" }))
    })?;

    let reg = registry.clone();
    router.add(Method::Get, "/jobs", move |req: &Request, _| {
        let state = match req.query_param("state") {
            None => None,
            Some(s) => match JobState::parse(s) {
                Some(st) => Some(st),
                None => return Response::error(400, "state inválido"),
            },
        };
        let limit = match req.query_param("limit") {
            None => DEFAULT_LIMIT,
            Some(l) => match l.parse::<usize>() {
                Ok(n) if n >= 1 => n.min(MAX_LIMIT),
                _ => return Response::error(400, "limit inválido"),
            },
        };
        let jobs: Vec<_> = reg
            .list()
            .into_iter()
            .filter(|j| state.is_none_or(|s| j.state == s))
            .take(limit)
            .map(|j| j.to_json())
            .collect();
        let mut map = serde_json::Map::new();
        map.insert("count".to_string(), Value::from(jobs.len() as u64));
        map.insert("jobs".to_string(), Value::Array(jobs));
        Response::json(200, &Value::Object(map))
    })?;

    let reg = registry.clone();
    router.add(Method::Post, "/jobs", move |req: &Request, _| {
        if req.body.is_empty() {
            return Response::error(400, "corpo JSON obrigatório");
        }
        let value = match req.json() {
            Ok(v) => v,
            Err(e) => return Response::error(400, &e.to_string()),
        };
        let spec = match JobSpec::from_json(&value) {
            Ok(s) => s,
            Err(e) => return registry_error(&e),
        };
        match reg.submit(spec) {
            Ok(job) => {
                let resp = Response::json(201, &job.to_json());
                match resp
                    .clone()
                    .with_header("Location", &format!("/jobs/{}", job.id))
                {
                    Ok(r) => r,
                    Err(_) => resp,
                }
            }
            Err(e) => registry_error(&e),
        }
    })?;

    let reg = registry.clone();
    router.add(Method::Get, "/jobs/{id}", move |_, params: &Params| {
        let id = match parse_id(params) {
            Ok(id) => id,
            Err(r) => return r,
        };
        match reg.get(id) {
            Some(j) => Response::json(200, &j.to_json()),
            None => registry_error(&RegistryError::NotFound(id)),
        }
    })?;

    let reg = registry.clone();
    router.add(
        Method::Post,
        "/jobs/{id}/cancel",
        move |_, params: &Params| {
            let id = match parse_id(params) {
                Ok(id) => id,
                Err(r) => return r,
            };
            match reg.cancel(id) {
                Ok(j) => Response::json(200, &j.to_json()),
                Err(e) => registry_error(&e),
            }
        },
    )?;

    let reg = registry;
    router.add(Method::Get, "/metrics", move |_, _| {
        let mut families: Vec<MetricFamily> = metrics.families();
        let counts = reg.counts();
        families.push(MetricFamily {
            name: "stream_engine_rest_jobs".into(),
            help: "Jobs registrados por estado.".into(),
            kind: MetricKind::Gauge,
            samples: JobState::ALL
                .iter()
                .map(|s| Sample {
                    labels: vec![("state".into(), s.as_str().into())],
                    value: counts.get(s).copied().unwrap_or(0) as f64,
                })
                .collect(),
        });
        Response::text(
            200,
            "text/plain; version=0.0.4; charset=utf-8",
            render(&families),
        )
    })?;

    Ok(router)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rest::jobs::InMemoryJobRegistry;

    fn setup() -> (Router, Arc<InMemoryJobRegistry>) {
        let reg = Arc::new(InMemoryJobRegistry::new(3));
        let r = build_router(reg.clone(), Arc::new(HttpMetrics::default())).unwrap();
        (r, reg)
    }

    fn call(r: &Router, method: Method, target: &str, body: &str) -> Response {
        let (path, q) = target.split_once('?').unwrap_or((target, ""));
        let query = q
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                (k.to_string(), v.to_string())
            })
            .collect();
        r.dispatch(&Request {
            method,
            path: path.into(),
            query,
            minor_version: 1,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        })
    }

    fn text(r: &Response) -> String {
        String::from_utf8_lossy(&r.body).to_string()
    }

    #[test]
    fn health() {
        let (r, _) = setup();
        let resp = call(&r, Method::Get, "/health", "");
        assert_eq!(resp.status, 200);
        assert!(text(&resp).contains("ok"));
    }

    #[test]
    fn create_get_list_cancel() {
        let (r, reg) = setup();
        let resp = call(&r, Method::Post, "/jobs", r#"{"name":"j1","kind":"etl"}"#);
        assert_eq!(resp.status, 201);
        assert!(resp
            .headers
            .iter()
            .any(|(k, v)| k == "Location" && v == "/jobs/1"));
        assert_eq!(call(&r, Method::Get, "/jobs/1", "").status, 200);
        assert_eq!(call(&r, Method::Get, "/jobs/9", "").status, 404);
        assert_eq!(call(&r, Method::Get, "/jobs/abc", "").status, 400);
        assert_eq!(call(&r, Method::Get, "/jobs", "").status, 200);
        assert_eq!(
            call(&r, Method::Get, "/jobs?state=queued&limit=1", "").status,
            200
        );
        assert_eq!(call(&r, Method::Post, "/jobs/1/cancel", "").status, 200);
        assert_eq!(call(&r, Method::Post, "/jobs/9/cancel", "").status, 404);
        assert_eq!(reg.get(1).map(|j| j.state), Some(JobState::Cancelled));
    }

    #[test]
    fn cancel_finished_is_conflict() {
        let (r, reg) = setup();
        call(&r, Method::Post, "/jobs", r#"{"name":"j1"}"#);
        reg.transition(1, JobState::Running).unwrap();
        reg.transition(1, JobState::Succeeded).unwrap();
        assert_eq!(call(&r, Method::Post, "/jobs/1/cancel", "").status, 409);
    }

    #[test]
    fn bad_requests() {
        let (r, _) = setup();
        for body in [
            "",
            "not json",
            "[]",
            "{}",
            r#"{"name":5}"#,
            r#"{"name":""}"#,
            r#"{"name":"a","labels":{"k":1}}"#,
        ] {
            assert_eq!(call(&r, Method::Post, "/jobs", body).status, 400, "{body}");
        }
        assert_eq!(call(&r, Method::Get, "/jobs?state=zzz", "").status, 400);
        assert_eq!(call(&r, Method::Get, "/jobs?limit=0", "").status, 400);
        assert_eq!(call(&r, Method::Get, "/jobs?limit=x", "").status, 400);
        assert_eq!(call(&r, Method::Delete, "/jobs/1", "").status, 405);
        assert_eq!(call(&r, Method::Get, "/nada", "").status, 404);
    }

    #[test]
    fn registry_full_is_503() {
        let (r, _) = setup();
        for _ in 0..3 {
            assert_eq!(
                call(&r, Method::Post, "/jobs", r#"{"name":"a"}"#).status,
                201
            );
        }
        assert_eq!(
            call(&r, Method::Post, "/jobs", r#"{"name":"a"}"#).status,
            503
        );
    }

    #[test]
    fn metrics_endpoint() {
        let (r, _) = setup();
        call(&r, Method::Post, "/jobs", r#"{"name":"a"}"#);
        let resp = call(&r, Method::Get, "/metrics", "");
        assert_eq!(resp.status, 200);
        let body = text(&resp);
        assert!(body.contains("stream_engine_rest_jobs{state=\"queued\"} 1"));
        assert!(body.contains("stream_engine_rest_jobs{state=\"cancelled\"} 0"));
        assert!(resp
            .headers
            .iter()
            .any(|(k, v)| k == "Content-Type" && v.starts_with("text/plain; version=0.0.4")));
    }
}
