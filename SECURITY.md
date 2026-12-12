# Política de segurança

## Versões suportadas
Apenas a linha 15.x recebe correções de segurança.

## Como reportar
Não abra issue pública. Use **Security > Report a vulnerability** no GitHub (aviso privado).
Inclua versão, passos de reprodução e impacto. Respondemos em até 5 dias úteis.

## Modelo de segurança (o que a API garante e o que não garante)
- `/health` é público (probes). Todas as demais rotas do plano de controle exigem `Authorization: Bearer <token>`.
- Tokens têm no mínimo 16 caracteres e são comparados em tempo constante. O valor nunca aparece em `Debug`, logs ou argumentos de linha de comando (use `--token-env`).
- `serve` e `platform` recusam escutar fora do loopback sem token, a menos que `--allow-no-auth` seja passado explicitamente.
- **O processo não tem TLS.** O TLS é feito por proxy: o serviço `tls` (nginx, TLS 1.2+) no `docker-compose.prod.yml` e o Ingress com TLS no chart Helm (`ingress.enabled`). A API do compose não é publicada no host.
- Não há limite de tentativas de autenticação; use rate limiting no gateway.
- O chart Helm libera a porta 8080 apenas para pods com o rótulo `stream-engine.io/access: "true"` (NetworkPolicy), e o pod não monta o token da ServiceAccount.
