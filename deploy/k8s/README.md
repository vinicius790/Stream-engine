# Manifestos Kubernetes simples

Estes arquivos são um exemplo mínimo (Deployment, Service, HPA e ServiceAccount) sem Ingress, PDB, NetworkPolicy
e sem o pipeline. **O caminho suportado é o chart Helm** em `deploy/helm/stream-engine/`, que é validado pelo
`tools/verify_deploy.py`. Para produção, use o Helm.
