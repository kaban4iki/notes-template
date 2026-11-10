---
{"dg-publish":true,"permalink":"/interview/interview-preparations/ai-projects/customer-support-agent-details/"}
---

### 1. FastAPI Microservice

**Назначение:** Единая точка входа для всех чат-виджетов маркетплейсов и сервисов уведомлений.

#### Что это за инструмент:

**FastAPI** — это современный асинхронный веб-фреймворк на Python для создания REST API и WebSockets. Он работает поверх асинхронного сервера **Uvicorn** и библиотеки **Pydantic** для строгой проверки типов данных.

#### Почему именно он:

- **Асинхронность (`async/await`):** Агент тратит 90% времени на ожидание ответов от векторной БД, API маркетплейсов и нейросетей (I/O-bound операции). FastAPI не блокирует поток исполнения и позволяет обрабатывать тысячи одновременных пользователей на одном ядре CPU.
    
- **Потоковая передача ответов (Streaming via SSE):** Клиент получает ответ модели по мере генерации (по токенам) через Server-Sent Events, снижая воспринимаемую задержку (Time to First Token) с 4 секунд до 200 миллисекунд.
    
#### Пример реализации:

```python
# app/api/v1/chat.py
from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
import json
from app.services.agent_service import SupportAgentService

router = APIRouter(prefix="/v1/chat", tags=["Support Chat"])

class UserMessageRequest(BaseModel):
    user_id: str = Field(..., example="usr_982341")
    message: str = Field(..., min_length=1, max_length=2000)

@router.post("/stream")
async def handle_chat_stream(
    payload: UserMessageRequest,
    agent_service: SupportAgentService = Depends()
):
    """
    Принимает сообщение пользователя и транслирует ответ агента чанками (SSE).
    """
    async def event_generator():
        async for chunk in agent_service.process_user_message_stream(
            user_id=payload.user_id,
            message=payload.message
        ):
            # Формат Server-Sent Events (SSE)
            yield f"data: {json.dumps({'content': chunk})}\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")
```


### 2. Security Guardrails Module

**Назначение:** Двунаправленный защитный слой (прокси) между пользователем и LLM-системой. Он проверяет входящее сообщение пользователя до его отправки в модель (**Inbound**), а также валидирует сгенерированный ответ LLM перед отправкой пользователю (**Outbound**).

#### Что это за инструмент

Это внутренний Python-модуль (может быть реализован как микросервис), который объединяет несколько методов проверки:

- **Правила и паттерны** (регулярные выражения) — для быстрой блокировки известных атак.
    
- **NER-модели (Named Entity Recognition)** — алгоритмы извлечения именованных сущностей, которые находят в тексте имена, адреса, телефоны и номера карт.
    
- **Классификаторы текста** — легкие и быстрые нейросети, определяющие тему запроса или попытку взлома за несколько миллисекунд.
    

> **Пояснение инструментов:**
> 
> - **Microsoft Presidio** — готовая библиотека от Microsoft для автоматического поиска и маскирования персональных данных (PII).
>     
> - **NeMo Guardrails** — фреймворк от NVIDIA для настройки правил и «коридоров» поведения LLM.
>     
> - **Lakera Guard** — специализированный сервис/классификатор для выявления атак на промпты.
>

#### Полная схема процесса (Guardrails Pipeline)

```
[ Пользователь ]
       │
       ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                           INBOUND PIPELINE                               │
│                                                                          │
│  1. Fast Checks       ──► Проверка длины текста и частоты запросов       │
│  2. Injection Check   ──► Поиск попыток обхода инструкций / взлома       │
│  3. Topic Scope       ──► Проверка: относится ли вопрос к домену бизнеса │
│  4. PII Anonymize     ──► Замена реальных данных на токены ([PHONE], etc)│
└──────────────────────────────────────────────────────────────────────────┘
       │ (Очищенный текст)
       ▼
[ LLM / LangGraph Orchestrator ]
       │ (Сгенерированный ответ)
       ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                           OUTBOUND PIPELINE                              │
│                                                                          │
│  1. Safety Check      ──► Проверка ответа на запрещенный контент         │
│  2. Hallucination     ──► Сверка ответа с источниками из базы знаний     │
│  3. PII Restoration   ──► Обратная подстановка данных (при необходимости)│
└──────────────────────────────────────────────────────────────────────────┘
       │
       ▼
[ Ответ Пользователю ]
```

#### Пример реализации

```python
def check_lakera_guard(text: str, api_key: str) -> bool:
    """
    Проверяет текст через Lakera Guard API.
    Возвращает True, если обнаружена атака (Prompt Injection).
    """
    response = requests.post(
        "https://api.lakera.ai/v2/guard",
        json={"input": text},
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=2.0
    )
    data = response.json()
    
    # Флаг 'flagged' равен True, если зафиксирована атака на промпт
    return data.get("flagged", False)
```

```python
from presidio_analyzer import AnalyzerEngine
from presidio_anonymizer import AnonymizerEngine

# Инициализация движков (делается один раз при старте приложения)
analyzer = AnalyzerEngine()
anonymizer = AnonymizerEngine()

def anonymize_pii(text: str) -> str:
    """
    Находит персональные данные и заменяет их на <ENTITY_TYPE>.
    """
    # 1. Анализ текста на наличие сущностей
    results = analyzer.analyze(
        text=text,
        entities=["PHONE_NUMBER", "EMAIL_ADDRESS", "CREDIT_CARD", "PERSON"],
        language="en"
    )
    
    # 2. Маскирование найденных PII
    anonymized_result = anonymizer.anonymize(
        text=text,
        analyzer_results=results
    )
    
    return anonymized_result.text
```

```python
from nemoguardrails import LLMRails, RailsConfig

# Загрузка конфигурации правил (config.yml, rails.co)
config = RailsConfig.from_path("./config")
rails = LLMRails(config)

async def generate_safe_response(anonymized_input: str) -> str:
    """
    Прогоняет запрос через NeMo Guardrails (диалоговые правила + LLM).
    """
    # Если запрос нарушает правила диалога, NeMo перехватит его
    # и вернет предопределенный безопасный ответ
    response = await rails.generate_async(prompt=anonymized_input)
    return response
```

### 3. Redis Storage

**Назначение:** Оперативное хранилище сессий, блокировок и защита от спама.

#### Что это за инструмент:

**Redis** — это сверхбыстрая база данных, хранящая все данные в оперативной памяти.

#### Как используется в проекте:

- **Rate Limiting:** Защита от атаки «отказа в обслуживании». Если один пользователь отправляет больше 5 сообщений в секунду, Redis мгновенно блокирует его.
    
- **Сессионный кеш:** Хранение текущей темы диалога и контекста данных пользователя, чтобы не запрашивать их из основной базы данных при каждом сообщении.
    

### 4. LangGraph State Machine

**Назначение:** Циклическая оркестрация логики ИИ-агента в виде конечного автомата (State Machine). Управляет последовательностью шагов диалога, динамическим роутингом, обращением к внешним инструментам (RAG, ERP API), сохранением состояния между запросами (Persistence) и передачей контроля человеку (Human-in-the-loop).

#### Что это за инструмент

**LangGraph** — фреймворк от разработчиков LangChain для построения агентов с управляемой, циклической и детерминированной логикой.

В отличие от классических цепочек (LangChain Chains), где данные идут строго линейно (`A -> B -> C`), LangGraph позволяет описывать **циклы, ветвления и возвраты**. Это необходимо, когда модель заходит в тупик, получает ошибку от API, требует уточнения у пользователя или должна пройти повторную валидацию.

#### Ключевые механизмы LangGraph

Для понимания кода важно знать 5 базовых концепций фреймворка:

1. **State (Состояние):**
    
    Единый Python-объект (обычно `TypedDict` или `Pydantic`-модель), который передается от узла к узлу. Все данные о сессии (история сообщений, контекст из RAG, статус заказа) хранятся здесь.
    
2. **Reducers (Правила обновления состояния):**
    
    Специальные аннотации типов (например, `Annotated[List[Message], operator.add]`), которые указывают LangGraph, _как именно_ сливать новые данные с существующими в State. Не перезаписывать весь список, а добавлять элементы в конец.
    
3. **Nodes (Узлы графа):**
    
    Python-функции (синхронные или асинхронные), выполняющие конкретное действие: вызов LLM, запрос к векторной БД, обращения к REST API. Каждая функция получает текущий `State` и возвращает словарь с изменёнными полями.
    
4. **Conditional Edges (Условные переходы / Роутер):**
    
    Функции-ветвления, которые анализируют текущий `State` и возвращают имя следующего узла, куда нужно направить выполнение.
    
5. **Checkpointer (Сохранение состояния / Память):**
    
    Механизм автоматической записи снимка `State` в БД (Memory, Redis, Postgres) после выполнения каждого узла. Очищает разработчика от ручного сохранения истории диалога между HTTP-запросами и обеспечивает отказоустойчивость (Fault Tolerance).
    

#### Зачем это нужно бизнес-логике

1. **Управляемость вместо хаоса промпта:** В обычном ReAct-агенте модель сама решает, какой инструмент вызвать. В LangGraph переходы между узлами жестко ограничиваются кодом. Модель не может вызвать API возврата денег, пока узел валидации не подтвердит статус заказа.
    
2. **Обработка нелинейных сценариев:** Диалог поддержки редко идет прямо:
    
    - _Клиент:_ «Где мой заказ?» $\rightarrow$ _Агент:_ «Назовите номер» $\rightarrow$ _Клиент:_ «Забыл, вот мой телефон» $\rightarrow$ _Агент:_ Поиск по телефону $\rightarrow$ Запрос статуса в ERP $\rightarrow$ Ответ.
        
3. **Точки остановки (Human-in-the-loop):** Позволяет заблокировать выполнение графа на определенном узле (например, `escalate_node`), сохранить состояние и ждать, пока реальный оператор поддержки не отправит сигнальную команду через API для продолжения.
    

#### Полная схема работы графа поддержки

```
                      ┌───────────────┐
                      │  START NODE   │
                      └───────┬───────┘
                              │
                              ▼
                   ┌─────────────────────┐
                   │  Supervisor Router  │
                   └──────────┬──────────┘
                              │ (Анализ интента)
        ┌─────────────────────┼─────────────────────┐
        │ [Нужен контекст]    │ [Нужно действие]    │ [Сложный конфликт]
        ▼                     ▼                     ▼
┌───────────────┐     ┌───────────────┐     ┌───────────────────┐
│   RAG Node    │     │ Action Node   │     │  Escalate Node    │
│ (Поиск в БД)  │     │ (ERP / Order) │     │ (Перевод на человека)
└───────┬───────┘     └───────┬───────┘     └─────────┬─────────┘
        │                     │                       │
        └─────────────────────┼───────────────────────┘
                              │
                              ▼
                  ┌──────────────────────┐
                  │ Generate Answer Node │
                  └───────────┬──────────┘
                              │
                              ▼
                       ┌─────────────┐
                       │  END NODE   │
                       └─────────────┘
```

#### Пример реализации графа и интеграции в FastAPI

Ниже приведен рабочая структура графа поддержки клиентов с использованием `langgraph`.

```python
import operator
from typing import Annotated, Any, Dict, List, Optional, TypedDict
from fastapi import APIRouter
from pydantic import BaseModel

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph

# ==========================================
# 1. СОСТОЯНИЕ (State)
# ==========================================
class SupportState(TypedDict):
    user_id: str
    session_id: str
    messages: Annotated[List[Dict[str, str]], operator.add]  # operator.add накапливает историю
    retrieved_docs: List[str]            # Контекст RAG
    order_info: Optional[Dict[str, Any]] # Данные из ERP
    next_step: str                       # Имя следующего узла для роутинга
    is_escalated: bool                   # Флаг передачи оператору


# ==========================================
# 2. УЗЛЫ (Nodes)
# ==========================================
async def supervisor_node(state: SupportState) -> Dict[str, Any]:
    """Маршрутизатор: анализирует намерение и выбирает шаг."""
    msg = state["messages"][-1]["content"].lower()
    if any(k in msg for k in ["где заказ", "отмена"]):
        step = "action"
    elif any(k in msg for k in ["как вернуть", "гарантия"]):
        step = "rag"
    elif any(k in msg for k in ["оператор", "жалоба"]):
        step = "escalate"
    else:
        step = "answer"
    return {"next_step": step}

async def rag_node(state: SupportState) -> Dict[str, Any]:
    """Узел поиска в базе знаний (PgVector/RAG)."""
    return {"retrieved_docs": ["Правила возврата: 14 дней с чеком."]}

async def action_node(state: SupportState) -> Dict[str, Any]:
    """Узел обращения к ERP / внешнему API."""
    return {"order_info": {"order_id": "12345", "status": "В пути"}}

async def escalate_node(state: SupportState) -> Dict[str, Any]:
    """Узел перевода на оператора."""
    return {"is_escalated": True}

async def answer_node(state: SupportState) -> Dict[str, Any]:
    """Узел генерации финального ответа из собранных данных."""
    if state.get("is_escalated"):
        text = "Запрос передан оператору. Ожидайте ответа."
    elif state.get("order_info"):
        info = state["order_info"]
        text = f"Статус заказа #{info['order_id']}: {info['status']}."
    elif state.get("retrieved_docs"):
        text = f"Информация из БЗ: {state['retrieved_docs'][0]}"
    else:
        text = "Чем я могу вам помочь?"

    return {"messages": [{"role": "assistant", "content": text}]}


# ==========================================
# 3. СБОРКА И КОМПИЛЯЦИЯ ГРАФА
# ==========================================
builder = StateGraph(SupportState)

# Регистрация узлов
builder.add_node("supervisor", supervisor_node)
builder.add_node("rag", rag_node)
builder.add_node("action", action_node)
builder.add_node("escalate", escalate_node)
builder.add_node("answer", answer_node)

# Входная точка
builder.add_edge(START, "supervisor")

# Динамическое ветвление: маршрутизация по полю `next_step`
builder.add_conditional_edges(
    "supervisor",
    lambda state: state["next_step"],
    {"rag": "rag", "action": "action", "escalate": "escalate", "answer": "answer"}
)

# Сведение всех веток в узел ответа -> Завершение
for node in ["rag", "action", "escalate"]:
    builder.add_edge(node, "answer")
builder.add_edge("answer", END)

# Компиляция с сохранением состояния (MemorySaver хранит диалог по thread_id)
graph = builder.compile(checkpointer=MemorySaver())


# ==========================================
# 4. ИНТЕГРАЦИЯ С FASTAPI
# ==========================================
router = APIRouter(prefix="/api/v1/agent", tags=["Agent"])

class ChatRequest(BaseModel):
    user_id: str
    session_id: str
    message: str

@router.post("/chat")
async def chat_endpoint(payload: ChatRequest):
    # thread_id изолирует истории сообщений разным пользователям/сессиям
    config = {"configurable": {"thread_id": payload.session_id}}

    input_state = {
        "user_id": payload.user_id,
        "session_id": payload.session_id,
        "messages": [{"role": "user", "content": payload.message}],
        "retrieved_docs": [],
        "order_info": None,
        "is_escalated": False,
    }

    final_state = await graph.ainvoke(input_state, config=config)

    return {
        "response": final_state["messages"][-1]["content"],
        "is_escalated": final_state.get("is_escalated", False)
    }
```

### 5. Supervisor Router

**Назначение:** Принятие решения о том, какой модуль должен обрабатывать текущий запрос пользователя.

#### Как это работает:

Узел `Supervisor` — это вызов компактной и быстрой LLM, которой передается текущее состояние диалога и жесткая инструкция классификации. На выходе роутер должен вернуть строго структурированное решение через библиотеку **Instructor**.

#### Что такое Instructor:

**Instructor** — это Python-библиотека, которая гарантирует, что нейросеть вернет ответ строго в формате **Pydantic**-схемы. Если модель допускает ошибку в JSON, Instructor автоматически отправляет ошибку обратно модели с просьбой исправить синтаксис.

```python
# app/agent/nodes/supervisor.py
import instructor
from openai import AsyncOpenAI
from pydantic import BaseModel, Field
from typing import Literal

# Схема строгой классификации
class AgentRoutingDecision(BaseModel):
    target_node: Literal["rag_node", "action_node", "escalate_node", "respond_node"] = Field(
        description="Куда направить запрос пользователя"
    )
    reasoning: str = Field(description="Краткая причина выбора")

client = instructor.from_openai(AsyncOpenAI())

async def supervisor_node(state: dict) -> dict:
    user_message = state["messages"][-1]["content"]
    
    # Модель выбирает следующий шаг
    decision: AgentRoutingDecision = await client.chat.completions.create(
        model="gpt-4o-mini",
        response_model=AgentRoutingDecision,
        messages=[
            {"role": "system", "content": "Ты супервизор чата поддержки e-commerce. Классифицируй намерение пользователя."},
            {"role": "user", "content": user_message}
        ],
        temperature=0.0
    )
    
    return {"next_step": decision.target_node}
```

### 6. RAG Node & PostgreSQL + pgvector

**Назначение:** Поиск ответов в базе знаний (правила возврата товаров, свойства товаров, условия доставки на разных маркетплейсах).

#### Что это за инструменты:

- **RAG (Retrieval-Augmented Generation):** Технология, при которой нейросети перед ответом подсовывают актуальные документы из внутренней базы знаний компании. Это полностью предотвращает галлюцинации относительно правил магазина.
    
- **PostgreSQL + pgvector:** Дополнение к нашей основной реляционной БД PostgreSQL, которое позволяет хранить математические векторы (эмбеддинги) текстов и выполнять по ним быстрый семантический поиск.
    

#### Как работает гибридный поиск (Hybrid Search):

Мы используем два типа поиска одновременно:

1. **Векторный поиск (Dense):** Находит тексты, близкие по смыслу (например, «Хочу вернуть сапоги» близко к «Инструкция по возврату обуви»).
    
2. **Текстовый поиск (BM25 / Full-Text):** Находит точные совпадения по артикулам и названиям моделей товаров (например, «Артикул-98123»).
    

Затем результаты объединяются и переранжируются модели **Cross-Encoder** (FlashRank) для выбора 3 самых точных фрагментов.

```python
from typing import Dict, Any

async def rag_node(state: SupportState, db_session: AsyncSession) -> Dict[str, Any]:
    """
    Узел RAG: 
    1. Берёт последний запрос пользователя.
    2. Генерирует вектор.
    3. Выполняет гибридный поиск в БД через ORM.
    4. Записывает найденный контекст в State для следующего узла (answer_node).
    """
    user_query = state["messages"][-1]["content"]

    # 1. AI-шаг: Векторизация запроса
    query_vector = await get_embedding(user_query)

    # 2. DB-шаг: Гибридный поиск в Postgres
    chunks = await hybrid_search(
        session=db_session, 
        query_text=user_query, 
        query_vector=query_vector,
        top_k=5, 
        top_n=3
    )

    # 3. Извлечение текстового контекста
    retrieved_docs = [chunk.content for chunk in chunks]

    # Возвращаем обновленный контекст и указываем следующий шаг
    return {
        "retrieved_docs": retrieved_docs,
        "next_step": "answer"
    }
```

### 7. Marketplace Action Node

**Назначение:** Выполнение реальных действий в системе через внутренние API маркетплейсов и ERP.

#### Что делает этот узел:

Если клиент спрашивает: _«Где мой заказ №48123?»_ или _«Отмените доставку»_, RAG-база знаний не поможет. Нужно выполнить действие.

Агент через вызов функций обращается к микросервису заказов:

1. Авторизует клиента по `user_id`.
2. Запрашивает статус посылки из службы доставки.
3. Возвращает агенту точные данные для ответа.

### 8. Human Escalate Node

**Назначение:** Перевод диалога на живого человека, если агент не может помочь.

#### Триггеры эскалации:

- Клиент прямо просит оператора (_«Соедини с человеком!»_).
    
- Агент не смог найти ответ в БЗ за 2 попытки.
    
- Обнаружен высокий уровень негатива пользователя (Sentiment Analysis).
    

#### Как работает механизм:

Агент ставит флаг `is_escalated = True` в графе, сохраняет всю историю общения в базовую БД и создает тикет в Helpdesk-системе операторов поддержки, передавая контекст, чтобы клиенту не пришлось повторять проблемы.

### 9. Langfuse Observability & Evals

**Назначение:** Полный трекинг работы нейросетей, контроль затрат на токены и автоматическая проверка качества ответов.

#### Что это за инструмент:

**Langfuse** — это специализированная платформа с открытым исходным кодом для мониторинга LLM-приложений.

#### Что мы отслеживаем:

1. **Трейсинг (Tracing):** Полный граф вызовов для каждого сообщения — видно, сколько миллисекунд занял векторный поиск, сколько потрачено токенов и какой ответ дала модель.
    
2. **Стоимость (Cost Tracking):** Расчет стоимости каждого диалога в центрах.
    
3. **LLM-as-a-Judge (Авто-оценка):** Отдельная фоновая нейросеть берет ответ агента, контекст из RAG и проверяет его по критерию **Faithfulness** (Достоверность): _Не соврал ли агент клиенту? Есть ли факты, которых нет в БЗ?_
    

## 🔄 Сценарий работы: Обработка вопроса о возврате товара

Проследим путь сообщения клиента: **«Пришел разбитый товар на Ozon, хочу вернуть деньги»**.

1. **Прием и чистка (`FastAPI` + `Guardrails`):**
    
    - Запрос поступает в API. Модуль безопасности проверяет текст. Утечек данных и инжекций не обнаружено.
        
2. **Сессионный контекст (`Redis`):**
    
    - Из Redis достается профиль клиента: у него действительно есть доставленный заказ Ozon 2 часа назад.
        
3. **Запуск графа (`LangGraph`):**
    
    - Инициализируется состояние диалога. Сообщение попадает в `Supervisor Router`.
        
4. **Маршрутизация на RAG (`Supervisor` -> `RAG Node`):**
    
    - Супервизор понимает, что нужно узнать правила возврата поврежденных товаров Ozon.
        
5. **Гибридный поиск (`PostgreSQL + pgvector`):**
    
    - Система ищет статьи по запросу «разбитый товар возврат Ozon» и достает инструкцию: _«Клиент должен приложить фото брака и оформить заявку в течение 3 дней»_.
        
6. **Формирование ответа (`Respond Node`):**
    
    - Агент генерирует пошаговую инструкцию и транслирует ее клиенту по частям через поток (SSE).
        
7. **Асинхронный аудит (`Langfuse`):**
    
    - В фоновом режиме Langfuse записывает метрики диалога. Фоновый эвалуатор подтверждает, что ответ на 100% соответствует правилам компании.