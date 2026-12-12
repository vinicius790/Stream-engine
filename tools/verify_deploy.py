#!/usr/bin/env python3
"""Verifica coerência entre código e artefatos de implantação (Docker, K8s, Helm, observabilidade).

Saída != 0 em qualquer falha. Usa PyYAML quando disponível; sem ele, pula só a checagem de sintaxe YAML.
"""
import pathlib
import tomllib
import sys as _sys
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
_sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
errors = []


def check(cond, msg):
    if not cond:
        errors.append(msg)


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


try:
    import yaml
except ImportError:
    yaml = None
    print("aviso: PyYAML ausente; checagem de sintaxe YAML pulada")

if yaml:
    for f in ROOT.rglob("*.y*ml"):
        # templates do Helm têm diretivas Go ({{ }}): não são YAML puro antes do `helm template`
        if "target" in f.parts or "templates" in f.parts:
            continue
        try:
            list(yaml.safe_load_all(f.read_text(encoding="utf-8")))
        except yaml.YAMLError as e:
            errors.append(f"YAML inválido {f.relative_to(ROOT)}: {str(e).splitlines()[0]}")

# CLI: o binário precisa expor o servidor REST
main_rs = read("src/main.rs")
check("Cmd::Serve" in main_rs and "fn serve_cmd" in main_rs, "src/main.rs: subcomando serve ausente")

# Contêiner: ENTRYPOINT + CMD que escuta em todas as interfaces
docker = read("Dockerfile")
check('ENTRYPOINT ["/usr/local/bin/stream-engine"]' in docker, "Dockerfile: ENTRYPOINT ausente")
check('CMD ["serve", "--bind", "0.0.0.0:8080", "--token-env", "STREAM_ENGINE_TOKEN"]' in docker, "Dockerfile: CMD serve com token ausente")

# Probes e args nos dois manifestos (K8s puro e Helm)
for rel in ("deploy/k8s/deployment.yaml", "deploy/helm/stream-engine/templates/deployment.yaml"):
    t = read(rel)
    check("0.0.0.0:8080" in t, f"{rel}: bind 0.0.0.0 ausente")
    check("readinessProbe" in t and "livenessProbe" in t, f"{rel}: probes ausentes")
    check("path: /health" in t, f"{rel}: probe não aponta para /health")
    check("--token-env" in t and "STREAM_ENGINE_TOKEN" in t, f"{rel}: token via Secret ausente")

# Helm: chart completo
for rel in ("Chart.yaml", "values.yaml", "templates/deployment.yaml", "templates/service.yaml", "templates/hpa.yaml"):
    check((ROOT / "deploy/helm/stream-engine" / rel).exists(), f"helm: {rel} ausente")

# Prometheus: regras e alvo existentes
prom = read("deploy/observability/prometheus.yml")
check("rule_files" in prom and "scrape_configs" in prom, "prometheus.yml: rule_files/scrape_configs ausentes")
check((ROOT / "deploy/observability/alerts.yml").exists(), "alerts.yml ausente")

# Métricas usadas em alertas e no Grafana devem ser emitidas pelo código
src = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in (ROOT / "src").rglob("*.rs"))
emitted = set(re.findall(r"stream_engine_[a-z0-9_]+", src))
alerts_names = set(re.findall(r"stream_engine_[a-z0-9_]+", read("deploy/observability/alerts.yml")))
dash_names = set(re.findall(r"stream_engine_[a-z0-9_]+", read("deploy/observability/grafana-dashboard.json")))
check(alerts_names, "alerts.yml sem nenhuma regra com métricas stream_engine_*")
for name in sorted((alerts_names | dash_names) - emitted):
    errors.append(f"métrica referenciada mas não emitida pelo código: {name}")

# Compose de produção: nada exposto fora do loopback; senha do Grafana obrigatória
compose = read("docker-compose.prod.yml")
ports = re.findall(r'ports: \["([^"]+)"\]', compose)
check(ports and all(p.startswith("127.0.0.1:") for p in ports), f"compose prod: portas fora do loopback: {ports}")
check("GRAFANA_ADMIN_PASSWORD:?" in compose, "compose prod: senha do Grafana não é obrigatória")
check("STREAM_ENGINE_TOKEN:?" in compose, "compose prod: token da API não é obrigatório")

# Dashboard com painéis
import json
dash = json.loads(read("deploy/observability/grafana-dashboard.json"))
check(len(dash.get("panels", [])) > 0, "grafana-dashboard.json sem painéis")


# Renderização aproximada do chart Helm (sem `helm`): substitui valores, aplica if/end e toYaml|nindent,
# depois confere se o YAML resultante é válido e tem os recursos esperados.
def _lookup(values, path):
    node = values
    for part in path.split(".")[1:]:
        node = node[part]
    return node

def render_helm(tpl, values, release="rel", chart="stream-engine"):
    out, stack = [], []
    for line in tpl.splitlines():
        m = re.match(r"^\s*\{\{-?\s*if\s+(not\s+)?(\.Values(?:\.\w+)+)\s*-?\}\}\s*$", line)
        if m:
            cond = bool(_lookup(values, m.group(2)))
            stack.append(not cond if m.group(1) else cond)
            continue
        if re.match(r"^\s*\{\{-?\s*end\s*-?\}\}\s*$", line):
            stack.pop()
            continue
        if not all(stack):
            continue
        t = re.search(r"\{\{-?\s*toYaml\s+(\.Values(?:\.\w+)+)\s*\|\s*nindent\s+(\d+)\s*-?\}\}", line)
        if t:
            block = yaml.safe_dump(_lookup(values, t.group(1)), default_flow_style=False).rstrip()
            ind = " " * int(t.group(2))
            out.append(line[:t.start()])
            out.extend(ind + b for b in block.splitlines())
            continue
        line = re.sub(r"\{\{-?\s*\.Release\.Name\s*-?\}\}", release, line)
        line = re.sub(r"\{\{-?\s*\.Chart\.Name\s*-?\}\}", chart, line)
        line = re.sub(r"\{\{-?\s*(\.Values(?:\.\w+)+)\s*-?\}\}", lambda m: str(_lookup(values, m.group(1))), line)
        out.append(line)
    return "\n".join(out)

if yaml:
    values = yaml.safe_load(read("deploy/helm/stream-engine/values.yaml"))
    for enabled in (True, False):
        vals = dict(values); vals["autoscaling"] = dict(values["autoscaling"], enabled=enabled)
        kinds = {}
        for tpl in ("deployment.yaml", "service.yaml", "hpa.yaml"):
            text = read(f"deploy/helm/stream-engine/templates/{tpl}")
            rendered = render_helm(text, {"Values": vals})
            try:
                for doc in yaml.safe_load_all(rendered):
                    if doc:
                        kinds[doc["kind"]] = doc
            except yaml.YAMLError as e:
                errors.append(f"helm render ({tpl}, autoscaling={enabled}) inválido: {str(e).splitlines()[0]}")
        check("Deployment" in kinds and "Service" in kinds, f"helm render: Deployment/Service ausentes (autoscaling={enabled})")
        check(("HorizontalPodAutoscaler" in kinds) == enabled, f"helm render: HPA incorreto (autoscaling={enabled})")
        if "Deployment" in kinds:
            spec = kinds["Deployment"]["spec"]
            check(("replicas" in spec) != enabled, f"helm render: replicas incorreto (autoscaling={enabled})")
            c = spec["template"]["spec"]["containers"][0]
            check("0.0.0.0:8080" in c["args"] and "--token-env" in c["args"], "helm render: args sem bind/token")
            check(c["env"][0]["valueFrom"]["secretKeyRef"]["name"] == values["auth"]["existingSecret"], "helm render: Secret do token ausente")
            check(c["resources"]["limits"]["memory"] == values["resources"]["limits"]["memory"], "helm render: resources não aplicados")

# Biblioteca nativa: Python (cdylib) e Go/C++ (staticlib) dependem disso
cargo = read("Cargo.toml")
check("cdylib" in cargo and "staticlib" in cargo, "Cargo.toml: crate-type sem cdylib/staticlib (bindings não linkam)")

# Binding Go: nunca devolver sucesso silencioso em erro nativo
go = read("bindings/go/streamengine.go")
check("return nil, nil" not in go, "bindings/go: retorno nil, nil escondendo erro")
check("AdvanceWatermark" in go and "CloseAll" in go, "bindings/go: API incompleta (sem AdvanceWatermark/CloseAll)")

check("Cmd::Platform" in main_rs and "fn platform_cmd" in main_rs, "src/main.rs: comando platform ausente")
check("stream-engine-pipeline" in prom and "stream-engine-pipeline" in compose, "prometheus/compose: alvo do pipeline ausente")

# Métricas do motor usadas em alertas/painéis precisam ser incrementadas por algum módulo (fora de metrics.rs)
INC = {"records_in": "inc_records_in", "records_filtered": "inc_records_filtered", "windows_closed": "inc_windows_closed",
       "checkpoints_completed": "inc_checkpoints_completed", "offset_commits": "inc_offset_commits",
       "sink_writes": "inc_sink_writes", "late_dropped": "inc_late_records_dropped", "late_accepted": "inc_late_records_accepted"}
others = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in (ROOT / "src").rglob("*.rs") if p.name != "metrics.rs")
for metric in sorted((alerts_names | dash_names)):
    short = metric.removeprefix("stream_engine_").removesuffix("_total")
    if short.startswith("rest_") or short not in INC:
        continue
    check(INC[short] in others, f"métrica sem instrumentação (alerta/painel nunca reage): {metric}")

if yaml:
    for enabled in (True, False):
        vals = dict(values); vals["autoscaling"] = dict(values["autoscaling"], enabled=enabled)
        found = {}
        for tpl in sorted((ROOT / "deploy/helm/stream-engine/templates").glob("*.yaml")):
            for doc in yaml.safe_load_all(render_helm(tpl.read_text(encoding="utf-8"), {"Values": vals})):
                if doc:
                    found[doc["kind"]] = doc
        check({"NetworkPolicy", "PodDisruptionBudget", "ServiceAccount"} <= found.keys(), "helm: NetworkPolicy/PDB/ServiceAccount ausentes")
        if {"NetworkPolicy", "ServiceAccount", "Deployment"} <= found.keys():
            check(found["NetworkPolicy"]["spec"]["ingress"][0]["ports"][0]["port"] == 8080, "helm: NetworkPolicy não libera 8080")
            check(found["ServiceAccount"]["automountServiceAccountToken"] is False, "helm: token da ServiceAccount montado")
            check(found["Deployment"]["spec"]["template"]["spec"]["serviceAccountName"] == found["ServiceAccount"]["metadata"]["name"], "helm: Deployment sem ServiceAccount")

tf = read("deploy/terraform/main.tf")
check(tf.count("{") == tf.count("}") and tf.count("[") == tf.count("]"), "terraform: delimitadores desbalanceados")
check("helm_release" in tf and "sensitive   = true" in tf, "terraform: helm_release ou variável sensível ausente")

# Contrato OpenAPI: toda rota documentada precisa existir no código (método + caminho)
src_routes = set()
for f in (ROOT / "src").rglob("*.rs"):
    for m, path in re.findall(r'Method::(\w+),\s*"(/[^"]*)"', f.read_text(encoding="utf-8", errors="ignore")):
        src_routes.add((m.lower(), path))
if yaml:
    api = yaml.safe_load(read("docs/openapi.yaml"))
    for path, ops in api["paths"].items():
        for method in ops:
            if method in ("get", "post", "put", "delete"):
                check((method, path) in src_routes, f"openapi: {method.upper()} {path} não existe no código")

# Runbook: todo alerta precisa de procedimento; docs essenciais existem e são linkados
alert_names = re.findall(r"- alert: (\w+)", read("deploy/observability/alerts.yml"))
ops_doc = read("docs/OPERATIONS.md")
for a in alert_names:
    check(a in ops_doc, f"runbook: alerta {a} sem procedimento em docs/OPERATIONS.md")
for doc in ("docs/ARCHITECTURE.md", "docs/OPERATIONS.md", "docs/openapi.yaml"):
    check((ROOT / doc).exists(), f"{doc} ausente")
check("docs/OPERATIONS.md" in read("README.md") and "docs/ARCHITECTURE.md" in read("README.md"), "README não linka a documentação")

# values.schema.json: validado pelo validador compartilhado (tools/jsonschema_lite.py)
from jsonschema_lite import validate as validate_schema  # noqa: E402

values_schema = json.loads(read("deploy/helm/stream-engine/values.schema.json"))
if yaml:
    values_now = yaml.safe_load(read("deploy/helm/stream-engine/values.yaml"))
    check(not validate_schema(values_schema, values_now), f"values.yaml inválido: {validate_schema(values_schema, values_now)}")
    bad = dict(values_now, replicaCount=0)
    check(bool(validate_schema(values_schema, bad)), "schema não rejeitou replicaCount=0 (validador quebrado)")
    missing = {k: v for k, v in values_now.items() if k != "auth"}
    check(bool(validate_schema(values_schema, missing)), "schema não rejeitou ausência de auth (validador quebrado)")
    check(values_now["autoscaling"]["maxReplicas"] >= values_now["autoscaling"]["minReplicas"], "autoscaling: maxReplicas < minReplicas")

# Pipeline no Helm: desligado não renderiza nada; ligado renderiza Deployment, Service, PVC e NetworkPolicy
if yaml:
    def render_all(vals):
        out = []
        for tpl in sorted((ROOT / "deploy/helm/stream-engine/templates").glob("*.yaml")):
            out += [d for d in yaml.safe_load_all(render_helm(tpl.read_text(encoding="utf-8"), {"Values": vals})) if d]
        return out
    off = dict(values); off["pipeline"] = dict(values["pipeline"], enabled=False)
    on = dict(values); on["pipeline"] = dict(values["pipeline"], enabled=True)
    check(not [d for d in render_all(off) if "-pipeline" in d["metadata"]["name"]], "helm: pipeline renderizado com enabled=false")
    pipe = {(d["kind"], d["metadata"]["name"]): d for d in render_all(on) if "-pipeline" in d["metadata"]["name"] or d["kind"] == "PersistentVolumeClaim"}
    needed = [("Deployment", "rel-stream-engine-pipeline"), ("Service", "rel-stream-engine-pipeline"),
              ("PersistentVolumeClaim", "rel-stream-engine-data"), ("NetworkPolicy", "rel-stream-engine-pipeline")]
    check(all(k in pipe for k in needed), f"helm: recursos do pipeline incompletos: {[k for k in needed if k not in pipe]}")
    dep = pipe.get(("Deployment", "rel-stream-engine-pipeline"))
    if dep:
        c = dep["spec"]["template"]["spec"]["containers"][0]
        args = c["args"]
        check(args[0] == "platform" and "--token-env" in args, "helm: pipeline sem subcomando platform/token")
        check("--follow" in args and on["pipeline"]["follow"], "helm: pipeline sem --follow (ingestão contínua)")
        check(args[args.index("--control-addr") + 1] == "0.0.0.0:9090", "helm: pipeline não escuta em 0.0.0.0:9090")
        check(args[args.index("--linger-secs") + 1] == str(on["pipeline"]["lingerSecs"]), "helm: linger-secs não aplicado")
        check(c["readinessProbe"]["httpGet"]["port"] == 9090, "helm: probe do pipeline não usa 9090")
        check(dep["spec"]["strategy"]["type"] == "Recreate", "helm: pipeline sem Recreate")
        check(c["env"][0]["valueFrom"]["secretKeyRef"]["name"] == values["auth"]["existingSecret"], "helm: token do pipeline fora do Secret")

# Versões: Cargo, npm, chart Helm (version e appVersion), tag padrão e manifestos devem coincidir
cargo_ver = re.search(r'^version\s*=\s*"([^"]+)"', read("Cargo.toml"), re.M).group(1)
npm_ver = json.loads(read("bindings/typescript/package.json"))["version"]
chart_text = read("deploy/helm/stream-engine/Chart.yaml")
chart_ver = re.search(r"^version:\s*(\S+)", chart_text, re.M).group(1)
chart_app = re.search(r'^appVersion:\s*"?([^"\n]+)"?', chart_text, re.M)
check(cargo_ver == npm_ver == chart_ver, f"versões divergentes: Cargo={cargo_ver} npm={npm_ver} chart={chart_ver}")
check(chart_app is not None and chart_app.group(1).strip() == cargo_ver, "Chart.yaml: appVersion ausente ou diferente da versão do Cargo")
check(re.search(r"tag:\s*'([^']+)'", read("deploy/helm/stream-engine/values.yaml")).group(1) == cargo_ver, "values.yaml: tag da imagem diferente da versão")
check(f"stream-engine:{cargo_ver}" in read("deploy/k8s/deployment.yaml"), "deploy/k8s: tag da imagem diferente da versão")
check(tomllib.loads(read("bindings/python/pyproject.toml"))["project"]["version"] == cargo_ver, "pyproject do SDK Python: versão diferente do Cargo")

# TLS: proxy nginx com TLS 1.2+ à frente da API; API não publicada no host
nginx = read("deploy/tls/nginx.conf")
check("ssl_protocols TLSv1.2 TLSv1.3" in nginx and "proxy_pass http://stream-engine:8080" in nginx, "tls: nginx.conf sem TLS 1.2+ ou sem proxy para a API")
check('expose: ["8080"]' in compose and "tls:" in compose and '"127.0.0.1:8443:8443"' in compose, "compose: TLS ausente ou API exposta no host")

if yaml:
    ing_on = dict(values); ing_on["ingress"] = dict(values["ingress"], enabled=True)
    ing_off = dict(values); ing_off["ingress"] = dict(values["ingress"], enabled=False)
    ings = [d for d in render_all(ing_on) if d["kind"] == "Ingress"]
    check(len(ings) == 1, "helm: Ingress não renderizado com ingress.enabled=true")
    check(not [d for d in render_all(ing_off) if d["kind"] == "Ingress"], "helm: Ingress renderizado com enabled=false")
    if ings:
        spec = ings[0]["spec"]
        check(spec["tls"][0]["secretName"] == values["ingress"]["tlsSecretName"], "helm: Ingress sem secret TLS")
        check(spec["rules"][0]["http"]["paths"][0]["backend"]["service"]["port"]["number"] == values["service"]["port"], "helm: Ingress aponta porta errada")

if errors:
    print("FALHAS:")
    for e in errors:
        print("  -", e)
    sys.exit(1)
print("verify_deploy: OK")
