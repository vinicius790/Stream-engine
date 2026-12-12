# Formato de dados

Os comandos `run` e `platform` leem **NDJSON** (uma JSON por linha) e emitem **NDJSON** com um resultado por janela.
Os schemas estão em `schemas/` e os exemplos abaixo são validados automaticamente por `tools/verify_data.py`.

## Entrada

| Campo | Tipo | Obrigatório | Regra |
|---|---|---|---|
| `key` | string | sim | Não vazia. Agregação é feita por chave. |
| `value` | string, número ou booleano | sim | Para `sum`, `min`, `max` e `avg`, use número. `count` aceita qualquer valor. |
| `event_time` | inteiro (ms) | não | Se ausente, o timestamp é derivado da posição da linha: 1 s por linha, a partir de `base_time`. |

Regras gerais:
- Linhas vazias e linhas que começam com `#` são ignoradas.
- Linha que não é JSON válido é tratada pela política de dados malformados (erro ou descarte), sem interromper o restante do arquivo.
- Campos fora do contrato são reprovados por `schemas/ndjson-input.schema.json`.

```ndjson-input
{"key":"sku:A","value":10,"event_time":100}
{"key":"sku:A","value":5,"event_time":400}
{"key":"sku:B","value":7,"event_time":1200}
```

## Saída

Cada janela fechada emite uma linha:

| Campo | Tipo | Descrição |
|---|---|---|
| `key` | string | Chave agregada. |
| `window_start` | inteiro (ms) | Início da janela, inclusivo. |
| `window_end` | inteiro (ms) | Fim da janela, exclusivo. |
| `aggregate` | número | Resultado da agregação (`count`, `sum`, `min`, `max` ou `avg`). |
| `max_offset` | objeto | `partition` e `offset` do último registro incluído na janela. |

```ndjson-output
{"key":"sku:A","window_start":0,"window_end":1000,"aggregate":15,"max_offset":{"partition":0,"offset":1}}
{"key":"sku:B","window_start":1000,"window_end":2000,"aggregate":7,"max_offset":{"partition":0,"offset":2}}
```

## Validação

```bash
python3 tools/verify_data.py
```

Valida `data/*.jsonl` e os blocos `ndjson-input` e `ndjson-output` acima contra os schemas.
