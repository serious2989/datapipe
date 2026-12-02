# DataPipe - ETL Pipeline Framework
# Python 3.11+ • FastAPI • SQLAlchemy • Pandas • AsyncIO • Docker

FastAPI | REST API (Swagger UI), async  | PostgresSQL (asyncpg), SQLite  | 
SQLAlchemy | ORM  | Pandas | DataFrame transformation, cleaning      | Pydantic v2 | JSON request validation
Loguru | Structured logging              | pytest | Test coverage         | aiohttp | HTTP client for async CSV fetches
aiofiles | Async file operations         | asyncio.gather | Concurrent extractions

---

# 🚀 Quick Start

## 1. Setup environment

```bash
cd datapipe

# Create virtual environment
python -m venv venv

# Activate (Windows PowerShell)
.\venv\Scripts\Activate.ps1

# Activate (Linux/Mac)
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

## 2. Configure

Copy `.env.example` to `.env` and fill in your database credentials:

```bash
cp .env.example .env
```

## 3. Run

### Option A: SQLite (development, no external deps)
```bash
uvicorn app.main:app --reload
# Open http://localhost:8000/docs (Swagger UI)
```

### Option B: PostgreSQL + App (Docker Compose)
```bash
docker-compose up -d

# Watch logs
docker-compose logs -f app

# Teardown
docker-compose down
```

---

# 📡 API Endpoints

See Swagger UI at `http://localhost:8000/docs` or:

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET`  | `/api/v1/health`          | Health check   |
| `POST` | `/api/v1/pipelines/orders-etl/run` | Run Orders ETL pipeline |
| `POST` | `/api/v1/pipelines/{name}/run`     | Run any pipeline |
| `GET`  | `/api/v1/pipelines/{name}/runs`    | Get run history |
| `GET`  | `/api/v1/pipelines/runs`           | Get all runs   |
| `GET`  | `/api/v1/pipelines/stats`          | Aggregate stats|

---

# 🏗 Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    DataPipe Framework                     │
├──────────────┬──────────────────────────┬───────────────┤
│  Extractors  │      Transformers        │    Loaders    │
│              │                          │               │
│ ┌──────────┐ │ ┌──────────────────────┐ │ ┌───────────┐ │
│ │ CsvExtractor│ │ DropDuplicates       │ │ PostgresLoader│ │
│ │          │ │ │ DropNulls            │ │ └───────────┘ │
│ └──────────┘ │ │ NormalizePhoneNumbers│ │ ┌───────────┐ │
│              │ │ AddDerivedColumns    │ │ SqliteLoader  │ │
│              │ │ CategorizeProducts   │ │             │ │
│              │ │ RenameColumns        │ │             │ │
│              │ └──────────────────────┘ │             │ │
└──────────────┴──────────────────────────┴───────────────┘
                        │
              ┌─────────▼─────────┐
              │  Pipeline         │
              │  Orchestrator     │
              │  (OrdersETL)      │
              │                   │
              │  build() → run()  │
              │  → track()        │
              └───────────────────┘
```

**Builder pattern**: each pipeline configures its own chain of components:
```python
pipeline = OrdersETL(config=config)  # auto-configured
result = await pipeline.run_with_tracking()
```

---

# 🔄 Pipelines Included

## OrdersETL
Adapted from real production scripts (`dv_get_orders.py`).

**Extract**: CSV files from local filesystem or HTTP URLs  
**Transform**: 
- Remove duplicates by key columns
- Drop rows with critical null values (phone)
- Normalize phone numbers to +7XXXXXXXXXX format  
- Categorize products by device type (IPTV, Camera, Broadband)
- Add derived columns (date_extracted, has_valid_phone)

**Load**: PostgreSQL or SQLite with append/replace/upsert modes  
**Track**: Every run is recorded in DB (rows, duration, errors, transform stats)

---

# 🧪 Testing

```bash
# Run all tests
pytest tests/ -v

# With HTML coverage report
pytest tests/ --cov=app --cov-report=html

# Single test
pytest tests/test_pipeline.py::test_run_simple_pipeline -v
```

---

# 🔧 Extending DataPipe

### New Extractor

```python
from app.services.extractor import BaseExtractor

class JsonApiExtractor(BaseExtractor):
    def get_source_type(self) -> str:
        return "json_api"

    def extract(self, url: str, **kwargs) -> pd.DataFrame:
        response = requests.get(url)
        data = response.json()
        return pd.DataFrame(data["items"])
```

### New Transformer

```python
from app.services.transformer import BaseTransformer

class MyCustomTransformer(BaseTransformer):
    def get_description(self) -> str:
        return "My custom transformation"

    def transform(self, df: pd.DataFrame, **kwargs) -> pd.DataFrame:
        # Your logic here
        return df
```

### New Pipeline

```python
from app.services.orchestrator import BasePipeline

class MyPipeline(BasePipeline):
    def __init__(self, config=None):
        super().__init__(name="my_pipeline")
        self.config = config or {}
        self._configure()

    def _configure(self):
        from app.services.extractor import CsvExtractor
        self.set_extractor(CsvExtractor())
        self.add_transformer(MyCustomTransformer())
        self.set_loader(SqliteLoader("./output.db"))

    def run(self, **kwargs):
        return self.run_debug(**kwargs)
```

Register in API: add new route in `app/api/pipelines.py`.

---

# 📝 Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PG_HOST` | localhost | PostgreSQL host |
| `PG_PORT` | 5432 | PostgreSQL port |
| `PG_DB` | datapipe | Database name |
| `PG_USER` | datapipe | Database user |
| `PG_PASSWORD` | datapipe_secret | Database password |
| `SQLITE_PATH` | ./datapipe.db | SQLite path (dev mode) |
| `SOURCE_API_URL` | "" | Source API URL for extractors |
| `DEBUG` | false | Enable debug mode |

---

## 📦 What's Inside

The project is organized into independent modules:

| Module | Purpose |
|--------|---------|
| `app/base.py` | ABC base classes for extractors, transformers, and loaders |
| `app/services/extractor.py` | CSV data extraction (local files and HTTP URLs) |
| `app/services/transformer.py` | DataFrame cleaning & transformation (dedup, phone normalization, product categorization) |
| `app/services/loader.py` | Writing to PostgreSQL and SQLite |
| `app/services/orchestrator.py` | OrdersETL pipeline orchestration with DB result tracking |
| `app/api/pipelines.py` | REST endpoints for triggering and monitoring pipelines |
| `app/models.py` | SQLModel ORM models for run tracking |
| `app/schemas.py` | Pydantic v2 validation schemas |
| `tests/test_pipeline.py` | pytest unit tests for individual components |

Also includes Dockerfile and docker-compose.yml for running with PostgreSQL locally.

👉 Companion project: [ProvisioningEngine](https://github.com/serious2989/provisioning-engine) — FastAPI service for telecom provisioning.

---

# Author

Dmitry Vasiliev — Automation Engineer

---

# License

MIT
