# DataPipe — Фреймворк ETL-пайплайнов

*Python 3.11+ • FastAPI • SQLAlchemy • Pandas • AsyncIO • Docker*

FastAPI | REST API (Swagger UI), асинхронно | PostgreSQL (asyncpg), SQLite
SQLAlchemy | ORM | Pandas | Обработка и очистка DataFrames
Pydantic v2 | Валидация JSON-запросов/ответов | Loguru | Структурированное логирование
pytest | Тесты с покрытием | aiohttp | HTTP-клиент для асинхронных запросов
aiofiles | Асинхронная работа с файлами | asyncio.gather | Параллельное извлечение данных

---

## 🚀 Быстрый старт

### 1. Настройка окружения

```bash
cd datapipe

# Создание виртуального окружения
python -m venv venv

# Активация (Windows PowerShell)
.\venv\Scripts\Activate.ps1

# Активация (Linux/Mac)
source venv/bin/activate

# Установка зависимостей
pip install -r requirements.txt
```

### 2. Конфигурация

Скопируйте `.env.example` в `.env` и укажите параметры подключения к БД:

```bash
cp .env.example .env
```

### 3. Запуск

#### Вариант A: SQLite (для разработки, без внешних сервисов)
```bash
uvicorn app.main:app --reload
# Swagger UI откроется по адресу http://localhost:8000/docs
```

#### Вариант B: PostgreSQL + App (через Docker Compose)
```bash
docker-compose up -d

# Просмотр логов
docker-compose logs -f app

# Остановка
docker-compose down
```

---

## 📡 API Эндпоинты

Swagger UI доступен по адресу `http://localhost:8000/docs`. Основные эндпоинты:

| Метод    | Эндпоинт                                      | Описание                              |
|----------|-----------------------------------------------|---------------------------------------|
| `GET`    | `/api/v1/health`                              | Проверка работоспособности сервиса    |
| `POST`   | `/api/v1/pipelines/orders-etl/run`            | Запустить пайплайн Orders ETL         |
| `POST`   | `/api/v1/pipelines/{name}/run`                | Запустить любой настроенный пайплайн  |
| `GET`    | `/api/v1/pipelines/{name}/runs`               | История запусков конкретного пайплайна|
| `GET`    | `/api/v1/pipelines/runs`                      | Все запуски                           |
| `GET`    | `/api/v1/pipelines/stats`                     | Общая статистика                      |

---

## 🏗 Архитектура

```
┌─────────────────────────────────────────────────────────┐
│                    Framework DataPipe                     │
├──────────────┬──────────────────────────┬───────────────┤
│  Экстракторы │     Трансформеры         │   Лоадеры     │
│              │                          │               │
│ ┌──────────┐ │ ┌──────────────────────┐ │ ┌───────────┐ │
│ │CsvExtractor│ │ DropDuplicates        │ │ PostgresLoader│ │
│ │          │ │ │ DropNulls             │ │ └───────────┘ │
│ └──────────┘ │ │ NormalizePhoneNumbers │ │ ┌───────────┐ │
│              │ │ AddDerivedColumns     │ │ SqliteLoader  │ │
│              │ │ CategorizeProducts    │ │             │ │
│              │ │ RenameColumns         │ │             │ │
│              │ └──────────────────────┘ │             │ │
└──────────────┴──────────────────────────┴───────────────┘
                        │
              ┌─────────▼─────────┐
              │  Оркестратор      │
              │  Пайплайнов       │
              │  (OrdersETL)      │
              │                   │
              │  build() → run()  │
              │  → track()        │
              └───────────────────┘
```

**Паттерн билдера**: каждый пайплайн сам настраивает свою цепочку компонентов:
```python
pipeline = OrdersETL(config=config)  # автоконфигурация
result = await pipeline.run_with_tracking()
```

---

## 🔄 Доступные пайплайны

### OrdersETL
Адаптирован из реальных продакшен-скриптов (`dv_get_orders.py`).

**Извлечение**: CSV-файлы с локальной файловой системы или через HTTP-URL  
**Трансформация**:
- Удаление дубликатов по ключевым столбцам
- Отбрасывание строк с критическими пропусками (телефон)
- Нормализация телефонных номеров до формата +7XXXXXXXXXX
- Категоризация продуктов по типу устройства (IPTV, Камера, ШПД)
- Добавление производных столбцов (дата_выгрузки, has_valid_phone)

**Загрузка**: PostgreSQL или SQLite в режимах append / replace / upsert  
**Мониторинг**: Каждый запуск сохраняется в БД (строки, время выполнения, ошибки, статистика трансформаций)

---

## 🧪 Тестирование

```bash
# Запуск всех тестов
pytest tests/ -v

# С HTML-отчётом о покрытии
pytest tests/ --cov=app --cov-report=html

# Один тест
pytest tests/test_pipeline.py::test_run_simple_pipeline -v
```

---

## 🔧 Расширение DataPipe

### Новый экстрактор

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

### Новый трансформер

```python
from app.services.transformer import BaseTransformer

class MyCustomTransformer(BaseTransformer):
    def get_description(self) -> str:
        return "Моя кастомная трансформация"

    def transform(self, df: pd.DataFrame, **kwargs) -> pd.DataFrame:
        # Ваша логика здесь
        return df
```

### Новый пайплайн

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

Зарегистрируйте в API — добавьте новый маршрут в `app/api/pipelines.py`.

---

## 📝 Переменные окружения

| Переменная       | По умолчанию       | Описание                                |
|------------------|--------------------|-----------------------------------------|
| `PG_HOST`        | localhost          | Адрес сервера PostgreSQL               |
| `PG_PORT`        | 5432               | Порт PostgreSQL                         |
| `PG_DB`          | datapipe           | Имя базы данных                         |
| `PG_USER`        | datapipe           | Пользователь базы данных                |
| `PG_PASSWORD`    | datapipe_secret    | Пароль пользователя базы данных         |
| `SQLITE_PATH`    | ./datapipe.db      | Путь к SQLite (режим разработки)        |
| `SOURCE_API_URL` | ""                 | URL исходного API для экстракторов      |
| `DEBUG`          | false              | Включить режим отладки                  |

---

## 📦 Что внутри

Проект построен из нескольких самостоятельных модулей:

| Модуль | Назначение |
|--------|-----------|
| `app/base.py` | Абстрактные базовые классы для экстракторов, трансформеров и лоадеров |
| `app/services/extractor.py` | Загрузка данных из CSV (локально и по HTTP) |
| `app/services/transformer.py` | Очистка и трансформация DataFrames (удаление дубликатов, нормализация телефонных номеров, категоризация) |
| `app/services/loader.py` | Сохранение в PostgreSQL и SQLite |
| `app/services/orchestrator.py` | Оркестрация пайплайна OrdersETL с записью результатов в БД |
| `app/api/pipelines.py` | REST-эндпоинты для запуска и мониторинга |
| `app/models.py` | ORM-модели SQLModel для трекинга запусков |
| `app/schemas.py` | Pydantic-схемы валидации запросов/ответов |
| `tests/test_pipeline.py` | pytest-тесты на каждый компонент |

Также есть Dockerfile и docker-compose.yml для локального запуска с PostgreSQL.

---

## ✍️ Автор

Васильев Дмитрий Сергеевич — Automation Engineer

Переход с системного администрирования на Automation/Integration Engineer. 6 лет IT-опыта, включая автоматизацию бизнес-процессов, работу с REST API, базами данных и разработку Telegram-ботов.

---

## 📄 Лицензия

MIT
