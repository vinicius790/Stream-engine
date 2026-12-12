//! Roteador com parâmetros de caminho (`/jobs/{id}/cancel`).

use super::error::{RestError, Result};
use super::http::{percent_decode, Method, Request, Response};
use std::fmt;
use std::sync::Arc;

/// Função tratadora de requisições.
pub type Handler = Arc<dyn Fn(&Request, &Params) -> Response + Send + Sync>;

/// Parâmetros de caminho capturados (valores já decodificados).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Params(Vec<(String, String)>);

impl Params {
    /// Valor do parâmetro `name`.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Quantidade de parâmetros.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// `true` se não há parâmetros.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Param(String),
}

#[derive(Clone)]
struct Route {
    method: Method,
    pattern: String,
    segments: Vec<Segment>,
    handler: Handler,
}

/// Resultado da busca de rota.
pub enum RouteMatch {
    /// Rota encontrada, com tratador e parâmetros.
    Found(Handler, Params),
    /// Caminho existe, mas não para o método; lista os métodos permitidos.
    MethodNotAllowed(Vec<Method>),
    /// Nenhuma rota para o caminho.
    NotFound,
}

/// Tabela de rotas.
#[derive(Clone, Default)]
pub struct Router {
    routes: Vec<Route>,
}

impl fmt::Debug for Router {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list: Vec<String> = self
            .routes
            .iter()
            .map(|r| format!("{} {}", r.method.as_str(), r.pattern))
            .collect();
        f.debug_struct("Router").field("routes", &list).finish()
    }
}

fn split_path(path: &str) -> Option<Vec<&str>> {
    let rest = path.strip_prefix('/')?;
    if rest.is_empty() {
        Some(Vec::new())
    } else {
        Some(rest.split('/').collect())
    }
}

fn compile(pattern: &str) -> Result<Vec<Segment>> {
    let bad = |m: &str| RestError::InvalidRoute(format!("{pattern}: {m}"));
    let parts = split_path(pattern).ok_or_else(|| bad("deve começar com '/'"))?;
    let mut segs: Vec<Segment> = Vec::new();
    for p in parts {
        if p.is_empty() {
            return Err(bad("segmento vazio"));
        }
        if let Some(inner) = p.strip_prefix('{').and_then(|x| x.strip_suffix('}')) {
            let valid =
                !inner.is_empty() && inner.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !valid {
                return Err(bad("nome de parâmetro inválido"));
            }
            if segs
                .iter()
                .any(|s| matches!(s, Segment::Param(n) if n == inner))
            {
                return Err(bad("parâmetro duplicado"));
            }
            segs.push(Segment::Param(inner.to_string()));
        } else if p.contains('{') || p.contains('}') {
            return Err(bad("chaves só são permitidas em segmentos {nome}"));
        } else {
            segs.push(Segment::Literal(p.to_string()));
        }
    }
    Ok(segs)
}

fn match_segments(segs: &[Segment], path: &str) -> Option<Params> {
    let parts = split_path(path)?;
    if parts.len() != segs.len() {
        return None;
    }
    let mut out = Vec::new();
    for (seg, part) in segs.iter().zip(parts) {
        match seg {
            Segment::Literal(l) => {
                if l != part {
                    return None;
                }
            }
            Segment::Param(name) => {
                if part.is_empty() {
                    return None;
                }
                out.push((name.clone(), percent_decode(part, false)?));
            }
        }
    }
    Some(Params(out))
}

impl Router {
    /// Cria um roteador vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Quantidade de rotas registradas.
    pub fn len(&self) -> usize {
        self.routes.len()
    }

    /// `true` se não há rotas.
    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    /// Registra uma rota. Erro se o padrão for inválido ou duplicado.
    pub fn add<F>(&mut self, method: Method, pattern: &str, handler: F) -> Result<&mut Self>
    where
        F: Fn(&Request, &Params) -> Response + Send + Sync + 'static,
    {
        let segments = compile(pattern)?;
        if self
            .routes
            .iter()
            .any(|r| r.method == method && r.pattern == pattern)
        {
            return Err(RestError::InvalidRoute(format!(
                "{} {pattern}: duplicada",
                method.as_str()
            )));
        }
        self.routes.push(Route {
            method,
            pattern: pattern.to_string(),
            segments,
            handler: Arc::new(handler),
        });
        Ok(self)
    }

    /// Procura a rota para método e caminho (bruto, sem query).
    pub fn route(&self, method: Method, path: &str) -> RouteMatch {
        let mut allowed: Vec<Method> = Vec::new();
        for r in &self.routes {
            if let Some(params) = match_segments(&r.segments, path) {
                if r.method == method {
                    return RouteMatch::Found(r.handler.clone(), params);
                }
                if !allowed.contains(&r.method) {
                    allowed.push(r.method);
                }
            }
        }
        if allowed.is_empty() {
            RouteMatch::NotFound
        } else {
            allowed.sort();
            RouteMatch::MethodNotAllowed(allowed)
        }
    }

    /// Despacha a requisição, produzindo 404/405 quando não há tratador.
    pub fn dispatch(&self, req: &Request) -> Response {
        match self.route(req.method, &req.path) {
            RouteMatch::Found(h, params) => h(req, &params),
            RouteMatch::NotFound => Response::error(404, "rota não encontrada"),
            RouteMatch::MethodNotAllowed(ms) => {
                let allow: Vec<&str> = ms.iter().map(|m| m.as_str()).collect();
                let resp = Response::error(405, "método não permitido");
                match resp.clone().with_header("Allow", &allow.join(", ")) {
                    Ok(r) => r,
                    Err(_) => resp,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(method: Method, path: &str) -> Request {
        Request {
            method,
            path: path.into(),
            query: vec![],
            minor_version: 1,
            headers: vec![],
            body: vec![],
        }
    }

    fn router() -> Router {
        let mut r = Router::new();
        r.add(Method::Get, "/", |_, _| Response::new(200)).unwrap();
        r.add(Method::Get, "/jobs", |_, _| Response::new(200))
            .unwrap();
        r.add(Method::Post, "/jobs", |_, _| Response::new(201))
            .unwrap();
        r.add(Method::Get, "/jobs/{id}", |_, p| {
            Response::text(200, "text/plain", p.get("id").unwrap_or("").to_string())
        })
        .unwrap();
        r.add(Method::Post, "/jobs/{id}/cancel", |_, _| Response::new(200))
            .unwrap();
        r
    }

    #[test]
    fn routes_and_params() {
        let r = router();
        assert_eq!(r.len(), 5);
        assert!(!r.is_empty());
        assert_eq!(r.dispatch(&req(Method::Get, "/")).status, 200);
        assert_eq!(r.dispatch(&req(Method::Post, "/jobs")).status, 201);
        let resp = r.dispatch(&req(Method::Get, "/jobs/42"));
        assert_eq!(resp.body, b"42");
        let resp = r.dispatch(&req(Method::Get, "/jobs/a%20b"));
        assert_eq!(resp.body, b"a b");
        assert_eq!(r.dispatch(&req(Method::Post, "/jobs/7/cancel")).status, 200);
    }

    #[test]
    fn not_found_cases() {
        let r = router();
        for p in [
            "/nope",
            "/jobs/",
            "/jobs/1/",
            "/jobs/1/x",
            "//",
            "jobs",
            "/jobs/%zz",
        ] {
            assert_eq!(r.dispatch(&req(Method::Get, p)).status, 404, "{p}");
        }
    }

    #[test]
    fn method_not_allowed_lists_methods() {
        let r = router();
        match r.route(Method::Delete, "/jobs") {
            RouteMatch::MethodNotAllowed(ms) => assert_eq!(ms, vec![Method::Get, Method::Post]),
            _ => panic!("esperava 405"),
        }
        let resp = r.dispatch(&req(Method::Put, "/jobs"));
        assert_eq!(resp.status, 405);
        assert!(resp
            .headers
            .iter()
            .any(|(k, v)| k == "Allow" && v == "GET, POST"));
    }

    #[test]
    fn invalid_patterns() {
        let mut r = Router::new();
        let h = |_: &Request, _: &Params| Response::new(200);
        for p in [
            "jobs", "/a//b", "/a/", "/{}", "/{a b}", "/x{a}", "/{a}/{a}", "/{a",
        ] {
            assert!(r.add(Method::Get, p, h).is_err(), "{p}");
        }
        r.add(Method::Get, "/a", h).unwrap();
        assert!(r.add(Method::Get, "/a", h).is_err());
        assert!(r.add(Method::Post, "/a", h).is_ok());
    }

    #[test]
    fn first_registered_wins() {
        let mut r = Router::new();
        r.add(Method::Get, "/x/me", |_, _| Response::new(201))
            .unwrap();
        r.add(Method::Get, "/x/{id}", |_, _| Response::new(200))
            .unwrap();
        assert_eq!(r.dispatch(&req(Method::Get, "/x/me")).status, 201);
        assert_eq!(r.dispatch(&req(Method::Get, "/x/you")).status, 200);
    }

    #[test]
    fn params_helpers() {
        let p = Params::default();
        assert!(p.is_empty());
        assert_eq!(p.len(), 0);
        assert_eq!(p.get("a"), None);
        assert!(format!("{:?}", router()).contains("/jobs/{id}"));
    }
}
