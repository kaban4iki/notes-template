---
{"dg-publish":true,"permalink":"/interview/interview-preparations/ai-projects/document-processing-pipeline-details/"}
---

## 1. Storage & Ingestion Layer

### Назначение

Единая точка входа для приёма неструктурированных документов (PDF, JPG, PNG, TIFF) и надёжное хранилище бинарных данных и их промежуточных артефактов (постраничные рендеры, кропы таблиц).

### Как работает

1. Клиент присылает документ через REST API (FastAPI) или загружает напрямую в MinIO/S3 через presigned URL.
    
2. Сервис генерирует уникальный `document_id` (UUIDv7) и сохраняет исходный файл в S3 бакет `raw-documents/{year}/{month}/{uuid}.pdf`.
    
3. Запись о начале обработки создаётся в БД, а события отправляются в очереди задач.
    

### Почему было выбрано

- **FastAPI**: Высокая производительность асинхронной обработки I/O-bound задач, нативная интеграция с Pydantic.
    
- **MinIO / AWS S3**: Стандарт индустрии для хранения блобов. Позволяет не забивать базу данных тяжелыми сканами и даёт доступ всем воркерам через распределенный кеш.
    

### Пример кода: Async S3 Uploader (FastAPI + `aioboto3`)

```python
from fastapi import FastAPI, UploadFile, File, HTTPException
import aioboto3
import uuid
from datetime import datetime

app = FastAPI(title="Document Ingestion Service")

S3_BUCKET = "raw-documents"
SESSION = aioboto3.Session()

@app.post("/api/v1/documents/upload")
async def upload_document(file: UploadFile = File(...)):
    if not file.filename.endswith(('.pdf', '.png', '.jpg', '.jpeg', '.tiff')):
        raise HTTPException(status_code=400, detail="Unsupported file format")
    
    doc_id = str(uuid.uuid4())
    today = datetime.utcnow().strftime("%Y/%m")
    s3_key = f"{today}/{doc_id}/{file.filename}"
    
    async with SESSION.client("s3", endpoint_url="http://minio:9000") as s3:
        await s3.upload_fileobj(file.file, S3_BUCKET, s3_key)
        
    return {"document_id": doc_id, "s3_key": s3_key, "status": "QUEUED"}
```

## 2. Async Orchestrator

### Назначение

Оркестрация распределенного долгоживущего пайплайна обработки документов. Гарантирует отказоустойчивость уровня _Durable Execution_ (надежное выполнение с гарантией At-least-once), управление таймаутами на GPU-емких этапах, изоляцию шагов и прозрачную обработку сбоев.

### Как работает

Пайплайн представляет собой детерминированный DAG (Directed Acyclic Graph), выполняемый под управлением **Temporal**:

1. **Ingestion Task**: FastAPI-сервис инициализирует запуск `DocumentProcessingWorkflow` и передаёт управление Temporal Cluster.
    
2. **Layout Activity**: Изолированный воркер забирает задачу, скачивает PDF из S3, выполняет OCR/разметку через Docling и сохраняет растровые страницы обратно в S3.
    
3. **VLM Activity**: Вызов GPU-сервера vLLM. Активность отправляет _Heartbeats_ в Temporal. Если GPU-нода падает по OOM или перезагружается, Temporal фиксирует потерю таймаута и перенаправляет задачу на резервный воркер.
    
4. **Validation Activity & Self-Correction Loop**: Результат VLM проверяется Pydantic-схемой. При несоответствии данных прямо внутри Workflow запускается повторный цикл: сформированный массив ошибок передаётся контекстом в следующий вызов VLM Activity.
    
5. **Event Sourcing & Replay**: Каждое успешное действие фиксируется в Event History. В случае аварийного завершения процесса Temporal восстанавливает состояние памяти (Replay) и продолжает работу строго с упавшего шага, не повторяя уже выполненный OCR или инференс.
    

### Почему было выбрано (Temporal)

- **Durable Execution**: В отличие от классических очереди-ориентированных брокеров (Celery, RabbitMQ), Temporal гарантирует сохранение состояния всего процесса. Падение инфраструктуры во время длительного инференса VLM не требует повторной дорогостоящей обработки OCR.
    
- **Встроенные Heartbeats и Retry Policies**: Нативный механизм отслеживания зависания GPU-задач и перезапуска сбоящих сервисов без написания ручной логики повторов на стороне приложения.
    

### Пример кода: Temporal Workflow

```python
from datetime import timedelta
from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from tasks import extract_layout_activity, run_vlm_inference_activity, validate_schema_activity

@workflow.defn
class DocumentProcessingWorkflow:
    @workflow.run
    async def run(self, s3_key: str) -> dict:
        retry_policy = workflow.RetryPolicy(maximum_attempts=3)
        
        # Шаг 1: Извлечение верстки и конвертация в изображения
        layout_data = await workflow.execute_activity(
            extract_layout_activity,
            s3_key,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=retry_policy
        )
        
        # Шаг 2: Извлечение данных через Vision LLM с циклом повторов при ошибках валидации
        validated_result = None
        validation_error = None
        
        for attempt in range(3):
            raw_json = await workflow.execute_activity(
                run_vlm_inference_activity,
                args=[layout_data, validation_error],
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=retry_policy
            )
            
            validation_res = await workflow.execute_activity(
                validate_schema_activity,
                raw_json,
                start_to_close_timeout=timedelta(seconds=30)
            )
            
            if validation_res["is_valid"]:
                validated_result = validation_res["data"]
                break
            else:
                validation_error = validation_res["errors"]
                
        if not validated_result:
            raise RuntimeError(f"Failed to parse document validly: {validation_error}")
            
        return validated_result
```

## 3. Layout Parser & OCR Layer

### Назначение

Предобработка сложных неструктурированных файлов (PDF с векторным текстом, сканы с шумами, таблицы без границ). Превращает «сырой» документ в структурированную иерархию элементов (заголовки, блоки текста, координаты таблиц, Bounding Boxes) и генерирует высококачественные растровые изображения страниц для Vision LLM.

### Как работает

1. Принимает документ из S3.
    
2. Проводит классификацию страниц (нативный PDF или скан).
    
3. Применяет OCR (Tesseract / RapidOCR), если документ — скан.
    
4. **Docling** строит AST (Abstract Syntax Tree) документа, вырезает таблицы и возвращает Markdown с сохранением чтения текста
    

### Почему было выбрано

**Docling (от IBM)**: Передовой Open-Source парсер, превосходящий классические библиотеки (PyPDF/pdfplumber). Отлично сохраняет структуру таблиц и сложную многоколоночную верстку, переводя её в clean Markdown.

### Пример кода: Парсинг документа через Docling

```python
from docling.document_converter import DocumentConverter, PdfFormatOption
from docling.datamodel.pipeline_options import PdfPipelineOptions
from docling.datamodel.base_models import InputFormat

def process_pdf_layout(pdf_path: str):
    pipeline_options = PdfPipelineOptions()
    pipeline_options.do_ocr = True  # Включаем OCR для сканов
    pipeline_options.do_table_structure = True  # Распознавание структуры таблиц
    
    converter = DocumentConverter(
        format_options={
            InputFormat.PDF: PdfFormatOption(pipeline_options=pipeline_options)
        }
    )
    
    result = converter.convert(pdf_path)
    
    # Экспорт в Markdown для промпта
    markdown_content = result.document.export_to_markdown()
    
    # Извлечение координат Bounding Boxes элементов
    tables_data = []
    for table in result.document.tables:
        tables_data.append({
            "dataframe": table.export_to_dataframe().to_dict(),
            "bbox": table.prov[0].bbox.as_tuple() if table.prov else None
        })
        
    return markdown_content, tables_data
```

## 4. Vision LLM Inference Engine

### Назначение

Высокопроизводительный инференс мультимодальных моделей (Vision-Language Models / VLM), извлекающих смысловые реквизиты, суммы, специфичные номенклатуры и неявные связи из сканов и таблиц с произвольным дизайном.

### Как работает

Инференс-сервер **vLLM** разворачивает модель **Qwen2-VL-7B-Instruct** и выполняет следующую цепочку обработки:

1. **Multimodal Ingestion**: Принимает растровые PNG-изображения страниц, текстовый Markdown-контекст от Docling и JSON-схему целевых данных.
    
2. **Vision Encoding & PagedAttention**: Графический адаптер (Vision Encoder) конвертирует сканы страниц в векторные патчи токенов. vLLM аллоцирует тяжелые KV-кеши мультимодального контекста в видеопамяти через **PagedAttention**, исключая фрагментацию VRAM при плавающем разрешении документов.
    
3. **Continuous Batching**: Сервер объединяет параллельные запросы на уровне отдельных токенов (а не целых последовательностей), обеспечивая стопроцентную утилизацию тензорных ядер GPU при параллельной обработке документов разной страничности.
    
4. **Constrained Decoding (Outlines/XGrammar)**: При генерации ответа vLLM накладывает маску на logits на каждом шаге сэмплинга с помощью конечного автомата (FSA), сформированного из Pydantic-схемы. Это гарантирует синтаксическую валидность JSON на выходе из модели.
    

### Почему было выбрано

- **vLLM Engine**: Обеспечивает кратно больший Throughput (RPS) по сравнению с базовыми фреймворками за счёт Continuous Batching и оптимизированного обслуживания длинных Vision-промптов.
    
- **Qwen2-VL-7B-Instruct**: Топовая VLM-модель для работы с документами. Уверенно распознает мелкие шрифты, плотные финансовые таблицы, печати и наклонные сканы, полностью устраняя необходимость подстраиваться под шаблоны верстки конкретных контрагентов.
    

### Пример конфигурации и вызова: vLLM Client

```python
from openai import AsyncOpenAI
import base64

client = AsyncOpenAI(
    api_key="EMPTY",
    base_url="http://vllm-server:8000/v1"
)

def encode_image(image_path: str) -> str:
    with open(image_path, "rb") as image_file:
        return base64.b64encode(image_file.read()).decode('utf-8')

async def extract_invoice_data(image_path: str, layout_md: str, pydantic_schema_json: dict):
    base64_image = encode_image(image_path)
    
    prompt = f"""You are an expert OCR and Invoice Parser.
Extract data strictly matching the provided JSON Schema.
Layout text hints:
{layout_md}
"""

    response = await client.chat.completions.create(
        model="Qwen/Qwen2-VL-7B-Instruct",
        messages=[
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": prompt},
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:image/png;base64,{base64_image}"}
                    }
                ]
            }
        ],
        extra_body={
            "guided_json": pydantic_schema_json  # Принудительная генерация по схеме через vLLM
        },
        temperature=0.0
    )
    
    return response.choices[0].message.content
```

## 5. Schema Extraction & Validation Layer

### Назначение

Десериализация, строгое приведение типов и бизнес-валидация извлеченных LLM-данных. Содержит правила контрольных сумм, проверки валидности ИНН/КПП, корректности расчёта НДС и равенства позиций итоговой сумме.

### Как работает

1. `Instructor` / `Pydantic` парсит полученную от vLLM JSON-строку в строго типизированный объект Python.
    
2. Запускаются кастомные `@field_validator` и `@model_validator`.
    
3. В случае несоответствия математики (например: $\sum \text{items} \neq \text{total}$) выдаётся ошибка `ValidationError`.
    
4. Ошибка форматируется в человекопонятный контекст и отправляется обратно в VLM для исправления (Self-Correction Loop).
    

### Почему было выбрано

- **Pydantic v2**: Максимальная скорость валидации (написан на Rust), строгая интеграция с OpenAPI/JSON Schema.
    
- **Instructor**: Популярная обёртка для управления структурированным выводом LLM с поддержкой автоматических ретраев.
    

### Пример кода: Pydantic Schema с бизнес-валидацией

```python
from pydantic import BaseModel, Field, field_validator, model_validator
from typing import List, Optional
from decimal import Decimal

class InvoiceItem(BaseModel):
    description: str = Field(description="Наименование товара/услуги")
    quantity: Decimal = Field(gt=0, description="Количество")
    unit_price: Decimal = Field(ge=0, description="Цена за единицу без НДС")
    total_amount: Decimal = Field(ge=0, description="Итоговая сумма по позиции")

    @model_validator(mode='after')
    def validate_item_total(self):
        calculated = round(self.quantity * self.unit_price, 2)
        if abs(calculated - self.total_amount) > Decimal('0.05'):
            raise ValueError(f"Calculated sum ({calculated}) != Total ({self.total_amount})")
        return self

class InvoiceSchema(BaseModel):
    invoice_number: str = Field(description="Номер счета/инвойса")
    date: str = Field(description="Дата документа в ISO формате YYYY-MM-DD")
    seller_vat_id: str = Field(description="ИНН продавца")
    items: List[InvoiceItem] = Field(description="Cписок позиций счета")
    grand_total: Decimal = Field(ge=0, description="Итоговая сумма к оплате")

    @model_validator(mode='after')
    def validate_grand_total(self):
        items_sum = sum(item.total_amount for item in self.items)
        if abs(items_sum - self.grand_total) > Decimal('0.05'):
            raise ValueError(f"Grand total ({self.grand_total}) does not match sum of items ({items_sum})")
        return self
```

## 6. Storage & Result Persistence

### Назначение

Хранение нормализованных, прошедших валидацию структурированных данных, метаданных документов, журналов ретраев и audit trail (истории изменений).

### Как работает

1. Итоговый структурированный JSON раскладывается по реляционным таблицам PostgreSQL (Документы -> Позиции счета).
    
2. Полный сырой JSON-ответ сохраняется в столбце формата `JSONB` для возможности перепарсинга без повторного вызова GPU.
    
3. Сохраняются индексы Bounding Boxes для обратной подсветки полей на UI (Highlighting).
    

### Почему было выбрано

- **PostgreSQL**: Надёжная реляционная СУБД с отличной поддержкой `JSONB`, транзакций и индексов (GIN).
    

### Пример структуры таблицы (DDL)

```sql
CREATE TABLE documents (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    s3_key VARCHAR(512) NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE parsed_invoices (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id UUID REFERENCES documents(id) ON DELETE CASCADE,
    invoice_number VARCHAR(100),
    invoice_date DATE,
    seller_vat_id VARCHAR(20),
    grand_total NUMERIC(15, 2),
    raw_vlm_output JSONB,
    validated_payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_invoices_doc_id ON parsed_invoices(document_id);
CREATE INDEX idx_invoices_payload_gin ON parsed_invoices USING GIN (validated_payload);
```

## 7. Observability & Monitoring

### Назначение

Непрерывный мониторинг работоспособности пайплайна, отслеживание ключевых метрик SLA, стоимости инференса, процента ошибок парсинга (Validation Error Rate) и задержек моделей (VLM Latency).

### Как работает

1. Каждый компонент пайплайна генерирует метрики с помощью библиотеки `prometheus_client`.
    
2. **Prometheus** собирает метрики методом pull с пода эндпоинтов `/metrics`.
    
3. **Grafana** отображает ключевые дашборды:
    
    - **Throughput**: Обработано страниц в минуту (PPM).
        
    - **Quality Metric**: % успешных парсингов с первого раза (First-Pass Yield).
        
    - **Error Taxonomy**: Ошибки OCR, схемы, таймауты vLLM.
        
    - **GPU Utilization**: Загрузка памяти и тензорных ядер сервера vLLM.
        

### Почему было выбрано

- **Prometheus + Grafana**: Де-факто стандарт мониторинга в cloud-native инфраструктуре (Kubernetes / Docker).
    

### Пример кода: Prometheus Metrics Exporter

```python
from prometheus_client import Counter, Histogram, start_http_server
import time

# Объявление метрик
PARSING_REQUESTS_TOTAL = Counter(
    'doc_parsing_requests_total', 
    'Total document parsing requests', 
    ['status']
)

VALIDATION_ERRORS_TOTAL = Counter(
    'doc_validation_errors_total', 
    'Validation errors breakdown', 
    ['error_type']
)

PROCESSING_TIME_SECONDS = Histogram(
    'doc_processing_time_seconds', 
    'Time spent processing document',
    buckets=[1.0, 5.0, 10.0, 30.0, 60.0, 120.0]
)

# Пример использования в коде
def process_document_with_metrics(doc_id: str):
    start_time = time.time()
    try:
        # Логика обработки
        # ...
        PARSING_REQUESTS_TOTAL.labels(status="success").inc()
    except ValueError as ve:
        VALIDATION_ERRORS_TOTAL.labels(error_type="math_mismatch").inc()
        PARSING_REQUESTS_TOTAL.labels(status="validation_error").inc()
        raise ve
    except Exception as e:
        PARSING_REQUESTS_TOTAL.labels(status="system_error").inc()
        raise e
    finally:
        PROCESSING_TIME_SECONDS.observe(time.time() - start_time)
```

### Архитектурные нюансы Production-эксплуатации (Tech Lead Insights)

1. **GPU Memory Management**: При работе с vLLM важно правильно ограничивать параметр `--gpu-memory-utilization` (например, `0.85`), оставляя резерв под хранение динамического контекста изображений высокой четкости.
    
2. **Fallback Strategy**: В случае падения accuracy на сложных/рукописных сканах реализуется fallback-ветка с автоматической отправкой таски на ручной ввод/верификацию оператором (Human-in-the-Loop).