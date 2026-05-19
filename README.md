# Conciliacao VC x Razao (arquitetura web)

Esta versao migra a aplicacao original NiceGUI para uma arquitetura web em duas camadas:

- **Backend Python (FastAPI)**: exposto em `backend/main.py`, concentra toda a logica de conciliacao em `backend/service.py`, consulta o Databricks sob demanda, gera agregados/exportacoes e integra (opcionalmente) com Azure OpenAI.
- **Frontend Ruby (Sinatra)**: localizado em `frontend/`, consome a API Python, exibe as tabelas de conciliacao e disponibiliza os downloads diretamente no navegador.
- **Camada legado (opcional)**: `reconciliacao_core.py` permanece apenas para compatibilidade com versoes anteriores (NiceGUI) e nao e usado pelo backend atual.

A interface replica as funcionalidades anteriores: filtro de periodo, resumo por status/dia/cliente, aprofundamento por cliente com itens das views `VW_A` e `VW_B`, exportacao das tabelas em CSV e chat opcional com Azure OpenAI.

## Requisitos

- Python 3.9+ com `pip`
- Ruby 3.0+ com `bundler`
- (Opcional) Endpoint Databricks SQL (hostname, HTTP path e token)
- (Opcional) Azure OpenAI com deployment de modelo de chat

## Variaveis de ambiente

O backend necessita do Databricks para funcionar. Copie `.env.example` para `.env` e preencha as credenciais abaixo (Azure OpenAI continua opcional):

```
DATABRICKS_SERVER_HOSTNAME=adb-XXXXXXXXXX.XX.azuredatabricks.net
DATABRICKS_HTTP_PATH=/sql/1.0/endpoints/XXXXXXXXXXXXXXXX
DATABRICKS_ACCESS_TOKEN=dapiXXXXXXXXXXXX
#DATABRICKS_CATALOG=seu_catalogo
#DATABRICKS_SCHEMA=seu_schema
AZURE_OPENAI_ENDPOINT=https://seu-endpoint.openai.azure.com/
AZURE_OPENAI_KEY=azure-openai-key
AZURE_OPENAI_DEPLOYMENT=nome-do-deployment
#AZURE_OPENAI_API_VERSION=2024-05-01-preview
#RECON_API_CACHE_TTL=60
#RECON_API_CACHE_MAX=128
```

Sem os parÃ¢metros de Databricks a API nÃ£o inicializa. O chat permanece opcional â€” sem as credenciais Azure as rotas continuam disponÃ­veis, apenas o chatbot fica desativado.
As variÃ¡veis `RECON_API_CACHE_TTL` (em segundos) e `RECON_API_CACHE_MAX` controlam o cache in-memory do backend (utilize `0` para desabilitar).

## Backend Python (FastAPI)

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt

# rodar API (desenvolvimento)
uvicorn backend.main:app --reload --port 8000

# rodar API (producao/local otimizado)
uvicorn backend.main:app --host 0.0.0.0 --port 8000 --workers 2 --loop uvloop
```

A documentacao interativa fica em `http://127.0.0.1:8000/docs` e o healthcheck em `http://127.0.0.1:8000/health`.

Principais endpoints:
- `GET /api/period/default` - limites e periodo sugerido para inicializar a tela.
- `GET /api/period/summary` - retorna os DataFrames agregados e os clientes com diferenca (parametros `inicio` e `fim` sao opcionais; quando ausentes o backend usa o periodo padrao).
- `GET /api/clientes/{cliente}/diferencas?inicio=...&fim=...` - lista diferencas do cliente no intervalo.
- `GET /api/clientes/{cliente}/detalhes?atribuicao=...` - itens VW_A/VW_B e totais.
- `POST /api/chat` - endpoint usado pelo frontend para enviar perguntas ao Azure OpenAI.
- `GET /api/.../export/...` - exportacao CSV das tabelas (mesmos nomes da interface).

## Frontend Ruby (Sinatra)

```powershell
cd frontend
bundle install
$env:BACKEND_URL = "http://127.0.0.1:8000"
bundle exec ruby app.rb
# ou, para usar o servidor Rack/Puma
# bundle exec rackup -p 4567
```

A interface fica acessivel em `http://127.0.0.1:4567`. Ajuste `BACKEND_URL` se o backend FastAPI estiver rodando em outra porta/host.

## Estrutura do repositorio

- `backend/` - API FastAPI (`main.py`) com servico (`service.py`) responsável por todas as consultas ao Databricks e calculos de conciliacao.
- `frontend/` - aplicacao Sinatra (`app.rb`, `views/`, `config.ru`) que renderiza as tabelas e encaminha solicitacoes ao backend.
- `reconciliacao_core.py` - camada legada reutilizada apenas pela interface NiceGUI.
- `reconciliacao_app.py` - interface NiceGUI original (legado).
- `data/` - CSVs de exemplo usados somente em implementacoes antigas.
- `requirements.txt`, `frontend/Gemfile` - dependencias Python e Ruby, respectivamente.
- `.env.example` - modelo de configuracao para Databricks e Azure OpenAI.

## Fluxo recomendado de execucao
## Fluxo recomendado de execucao

1. Inicie o backend Python (`uvicorn backend.main:app --port 8000`).
2. Inicie o frontend Ruby (`bundle exec ruby app.rb`) ou com Rack (`bundle exec rackup -p 4567`), garantindo que `BACKEND_URL` aponte para o backend.
3. Acesse `http://127.0.0.1:4567` e utilize os filtros/exportacoes. Os downloads sao servidos diretamente pelo backend.

## Notas adicionais

- O chat com Azure OpenAI so fica ativo quando as variaveis `AZURE_OPENAI_*` estao definidas. Caso contrario, o frontend exibe um aviso e o formulario fica desabilitado.
- Para ambientes Linux/macOS adapte os comandos de ativacao do virtualenv e das variaveis de ambiente.
- A aplicacao NiceGUI (`reconciliacao_app.py`) pode ser executada como antes caso deseje comparar as interfaces. Ela continua dependente das mesmas variaveis `.env`.
- Ajuste as consultas SQL de `reconciliacao_core.py` para refletir os nomes de views e schemas do seu workspace Databricks.
## Executavel local (Windows)

O script `launcher.py` fornece uma interface grafica simples para controlar o backend FastAPI e o frontend Sinatra. Para gerar um executavel standalone:

1. Garanta que Python 3.9+ e Ruby 3.0+ estejam instalados e que as dependencias do projeto estejam resolvidas (`pip install -r requirements.txt` e, em `frontend/`, `bundle install`).
2. Ative o ambiente virtual Python (se utilizar) e instale o PyInstaller: `pip install pyinstaller`.
3. A partir da raiz do repositorio execute: `pyinstaller --onefile launcher.py`.
4. Ao executar `launcher.py` (ou `dist/launcher.exe`), uma janela exibira os botoes **Iniciar** e **Encerrar** e o log da aplicacao. Clique em **Iniciar** para subir os servicos; o navegador sera aberto automaticamente apos ambos ficarem disponiveis.

Observacoes:
- Certifique-se de que `.env` contenha as credenciais do Databricks e, opcionalmente, as variaveis Azure OpenAI, pois o backend depende dessas configuracoes para inicializar.
- O executavel pressupoe que as ferramentas `python`, `bundle` e `ruby` estejam acessiveis no `PATH` da maquina onde for executado.
- Se o launcher nao localizar o Bundler automaticamente, instale-o com `gem install bundler` e defina a variavel `BUNDLE_EXECUTABLE` com o caminho completo para `bundle` (ex.: `C:\Ruby32-x64\bin\bundle.bat`).
- Caso rode o executavel do PyInstaller, defina `PYTHON_EXECUTABLE` com o caminho do Python instalado (ex.: `C:\Python312\python.exe`) se ele nao estiver no PATH.
- Para indicar explicitamente outro arquivo de configuracao, defina `LAUNCHER_ENV_FILE` com o caminho completo do `.env` a ser carregado.
- Para distribuir o executavel, gere-o com `pyinstaller --clean --onefile launcher.py --add-data "backend;backend" --add-data "frontend;frontend"`, ou copie os diretorios `backend/`, `frontend/` e o arquivo `.env` para a mesma pasta do executavel.
- Para modo somente console, execute `python launcher.py --no-gui` (ou `launcher.exe --no-gui`).





