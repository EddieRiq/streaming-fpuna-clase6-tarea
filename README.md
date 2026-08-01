# Tarea 3 — Beam avanzado

Proyecto base autocontenido para la asignatura **Streaming de datos y sus
aplicaciones**. La tarea consiste en completar un pipeline de pagos con tiempo
de evento, ventanas, estado por clave y una salida idempotente.

El repositorio es deliberadamente un esqueleto: `notebook.py` contiene la
consigna, contratos y funciones sin implementación. No incluye la solución.

## Objetivo

Producir totales confirmados por comercio y minuto:

- usando `event_time`, no el tiempo de llegada;
- tolerando hasta 120 segundos de atraso;
- descartando estados distintos de `CONFIRMED`;
- deduplicando `event_id` dentro de cada comercio;
- conservando metadatos de ventana y pane;
- materializando la salida mediante una clave idempotente.

## Ejecutar con Docker

Desde este directorio:

```bash
docker compose up --build notebook
```

Abrir <http://localhost:2718>. Docker inicia Marimo en modo editor porque la
tarea requiere completar las celdas de código. Los cambios en `notebook.py` se
guardan en el directorio local.

El editor usa `--no-token` para simplificar el trabajo en `localhost`; no debe
exponerse directamente a una red pública.

## Ejecutar con uv

```bash
uv sync --frozen
uv run marimo edit notebook.py
```

## Trabajar con tests

```bash
uv run pytest
```

Los tests se entregan deliberadamente en rojo: las funciones del notebook
lanzan `NotImplementedError`. El objetivo es implementar las celdas hasta
obtener una suite completamente verde.

Los tests cargan las funciones directamente desde `notebook.py`; no hay que
copiar la solución a otro módulo.

Para validar además estilo y estructura:

```bash
uv run ruff check notebook.py
uv run marimo check --strict notebook.py
```

Dentro del contenedor también se puede ejecutar:

```bash
docker compose exec notebook uv run pytest
```

## Entrega

Entregar un repositorio propio que incluya:

- `notebook.py` con todas las funciones implementadas;
- evidencia de ejecución del pipeline;
- todas las pruebas provistas para desorden, duplicados, atraso y reintentos
  ejecutadas y aprobadas;
- un README breve con decisiones y trade-offs;
- instrucciones reproducibles con Docker o `uv`.

No modificar `data/payments.jsonl`; puede agregarse un conjunto de datos
adicional para las pruebas.

## Decisiones de implementación

El pipeline usa `event_time` para asignar cada pago a una ventana fija de un minuto. El tiempo de llegada se conserva para medir el atraso, pero no define la ventana del resultado.

Solo se acumulan eventos con estado `CONFIRMED`. La deduplicación usa `event_id` y queda aislada por `merchant_id`, por lo que dos comercios pueden tener el mismo identificador sin compartir estado.

La política temporal admite hasta 120 segundos de atraso y usa panes acumulativos. Cada revisión contiene el total conocido para el comercio y la ventana. El estado de deduplicación se limpia mediante un timer de tiempo de evento.

La salida usa la clave `merchant_id|window_start`. Los reintentos se escriben mediante `UPSERT`, por lo que varias escrituras del mismo resultado dejan una sola fila materializada. La simulación también incluye un modo append-only para mostrar qué ocurre cuando el sink no es idempotente.

## Verificación

La entrega se verificó con:

    uv run pytest
    uv run ruff check notebook.py
    uv run marimo check --strict notebook.py

Resultado:

    13 passed
    All checks passed!
    marimo check --strict: exit 0

Los resultados completos están en la carpeta `evidence/`.
