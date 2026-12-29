# api-gateway-db

API HTTP que recebe uma consulta SQL, executa no [Trino](https://trino.io/) e
devolve o resultado em JSON, CSV ou Excel.

Feita em Python 3.10 com `aiohttp`, `aiotrino` e `pandas`.

## Configuração

A configuração é feita por variáveis de ambiente:

| Variável | Padrão | Descrição |
|---|---|---|
| `TRINO_HOST` | `localhost` | Endereço do Trino |
| `TRINO_PORT` | `8080` | Porta do Trino |
| `TOKEN_AUTH` | obrigatória | Token exigido no header `Authorization` |

Ao iniciar, a aplicação verifica as variáveis e mostra no log as que faltam:

- sem `TOKEN_AUTH`, exibe um erro e não inicia;
- sem `TRINO_HOST` ou `TRINO_PORT`, exibe um aviso e usa o valor padrão.

A API escuta na porta `8000` e se conecta ao Trino por HTTP, com o usuário
`sync`.

## Como executar

### Local

```bash
python3.10 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export TRINO_HOST=localhost
export TRINO_PORT=8080
export TOKEN_AUTH=troque-este-token
python app.py
```

### Docker

```bash
docker build -t api-gateway-db .
docker run --rm -p 8000:8000 \
  -e TRINO_HOST=endereco-do-trino \
  -e TRINO_PORT=8080 \
  -e TOKEN_AUTH=troque-este-token \
  api-gateway-db
```

### Docker Compose

Copie o arquivo de exemplo, preencha as variáveis em `.env`, que fica fora do
Git, e suba o container:

```bash
cp .env.example .env
# edite o .env antes de continuar
docker compose up -d
```

Dentro do container, `localhost` é o próprio container. Em `TRINO_HOST`, use um
endereço do Trino que seja acessível a partir dele.

## Uso

### `POST /query/{type}`

| `type` | Resposta |
|---|---|
| `json` | Lista de objetos, um por linha do resultado |
| `csv` | Arquivo `resultado.csv` |
| `xlsx` | Arquivo `resultado.xlsx`, com os dados na aba `dados` |

O token vai puro no header `Authorization`, sem o prefixo `Bearer`. O corpo é um
JSON com o campo `query`:

```bash
curl -X POST http://localhost:8000/query/json \
  -H "Authorization: troque-este-token" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT 1 AS id, '\''teste'\'' AS nome"}'
```

```json
[{"id":1,"nome":"teste"}]
```

Para salvar em CSV:

```bash
curl -X POST http://localhost:8000/query/csv \
  -H "Authorization: troque-este-token" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT 1 AS id"}' \
  -o resultado.csv
```

### Respostas de erro

| Situação | Status |
|---|---|
| Token ausente ou incorreto | `403` |
| Corpo inválido, `query` ausente ou erro no Trino | `500` |
| `type` desconhecido | `200`, com o texto `Tipo não identificado` |

### Datas com fuso horário

A API remove o fuso (`UTC`, `-03:00`, `America/Sao_Paulo`) das colunas que o
Trino informa como `timestamp with time zone` ou `time with time zone`, **sem
converter o horário**. As demais colunas não são alteradas.

## Limitações conhecidas

- O resultado inteiro é carregado em memória antes do envio.
- Qualquer SQL recebido é executado. Restrinja no Trino as permissões do usuário
  `sync`.

## Testes

Os testes simulam o Trino e não precisam de dependências extras:

```bash
python -m unittest -v
```

## Deploy

A cada push na `main`, o GitLab CI (`.gitlab-ci.yml`) gera a imagem Docker e a
publica no registry do projeto com a tag `latest`.

## Estrutura

| Arquivo | Conteúdo |
|---|---|
| `app.py` | Aplicação: rota, autenticação e formatação da resposta |
| `test_app.py` | Testes automatizados |
| `requirements.txt` | Dependências Python |
| `Dockerfile` | Imagem da aplicação |
| `docker-compose.yml` | Execução com a imagem publicada |
| `.env.example` | Modelo do `.env` usado pelo Docker Compose |
| `.gitlab-ci.yml` | Build e publicação da imagem |
