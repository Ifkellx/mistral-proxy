# Mistral Proxy

Proxy HTTP local compatible con la API de OpenAI (`/v1/chat/completions`, `/v1/responses`, `/v1/models`) que ejecuta las peticiones a través del runtime oficial de **Mistral Vibe** (`vibe-app-server --multiplex` + harness local).

> Proyecto personal/no oficial. No está afiliado ni respaldado por Mistral AI. Usa únicamente credenciales y cuotas que te correspondan y revisa los términos de tu plan.

La [documentación de suscripciones](https://docs.mistral.ai/admin/billing-usage/subscriptions) asigna las aplicaciones y herramientas externas a la cuota API. Usar el ejecutable oficial no acredita que este adaptador pueda consumir la cuota Vibe. Antes de conectarlo a una cuenta, confirma el uso permitido y la facturación con Mistral. Mantén el servicio privado, respeta los límites y consulta los [términos aplicables](https://legal.mistral.ai/terms/).

Consulta [las pruebas de rendimiento](PERFORMANCE.md) para reproducir la comparación sin credenciales.

## Arquitectura

```
Cliente OpenAI  ──HTTP──>  bridge.py (auth, cola, /v1/*)
                              │
                              ▼
                         app_server.py (transporte stdio ACP + sandbox mínimo)
                              │
                              ▼
                 vibe-app-server --multiplex (runtime oficial Vibe 3.2.7)
                              │
                              ▼
                       Servicios de Mistral
```

- **`bridge.py`**: servidor HTTP (`asyncio + h11`), autenticación Bearer, cola de admisión, límites de concurrencia, prewarm, caché de bootstrap persistente, reintento de respuesta vacía y logs estructurados.
- **`app_server.py`**: lanza y multiplexa `vibe-app-server`; traduce OpenAI ↔ ACP; implementa un sandbox mínimo (sin tools, skills, worktree ni project context) y expone `agent.sock` con backlog 128.
- **`Dockerfile.ultra`**: imagen `3.2.7-ultra-p6` que además aplica overrides para desactivar el worker de fondo de Vibe (`vibe-background`) y el rebuild del índice de suscripciones, y evitar el escaneo/copia de skills builtin en sesiones headless.
- **`Dockerfile.slim`**: variante slim sin overrides internos de Vibe.

## Características

- Endpoints:
  - `GET /health` y `/healthz`
  - `GET /v1/models` (y `/models`)
  - `POST /v1/chat/completions`
  - `POST /v1/responses`
- Concurrencia configurable con cola: `MAX_ACTIVE` activas, `MAX_WAITING` en espera y timeout de cola.
- Prewarm en segundo plano al iniciar (`VIBE_BRIDGE_PREWARM=1`).
- Caché de bootstrap persistente en `/run/vibe/bootstrap-cache` (catálogo de modelos y configuración gestionada).
- Reciclado de worker configurable (`VIBE_BRIDGE_MAX_TURNS`) y apagado por inactividad (`VIBE_BRIDGE_IDLE_SECONDS`).
- Reintento único de turnos vacíos y captura redactada de errores del app-server.
- Endurecimiento del contenedor: usuario `1002:1002`, root filesystem read-only, `cap_drop: ALL`, `no-new-privileges`, tmpfs para `/run/vibe` y `/tmp`, límites de CPU/RAM/PIDs.

## Configuración

Crea los secretos locales antes de arrancar (no se versionan):

```bash
mkdir -p secrets bootstrap-cache
printf 'MISTRAL_API_KEY=%s\n' 'TU_CREDENCIAL_VIBE' > secrets/vibe.env
openssl rand -hex 32 > secrets/bridge.token
chmod 600 secrets/vibe.env secrets/bridge.token
chown -R 1002:1002 bootstrap-cache
```

`secrets/vibe.env` debe contener una credencial autorizada para este uso. `secrets/bridge.token` es el Bearer token que deben enviar los clientes del proxy.

Variables de entorno principales (`compose.yaml`):

| Variable | Default en código | Descripción |
|---|---:|---|
| `VIBE_BRIDGE_MAX_ACTIVE` | `2` | Peticiones ejecutándose a la vez (máx. 16) |
| `VIBE_BRIDGE_ADAPTIVE` | `0` | Con 1 y ROLLING_LEAD positivo estima cuándo iniciar el relevo según la demanda reciente y el tiempo de preparación |
| `VIBE_BRIDGE_ROLLING_LEAD` | `0` | Turnos de anticipación para preparar un relevo con carga concurrente. 0 desactiva el solapamiento. Debe ser menor que MAX_TURNS |
| `VIBE_BRIDGE_WORKER_GC` | `0` | Ajusta el umbral de recolección del hijo cuando está montado runtime/sitecustomize.py. Usa 0 para conservar el valor de Python |
| `VIBE_BRIDGE_PIN_DEFAULT` | `1` | Usa la configuración inicial para Nano con esfuerzo bajo. Con `0` vuelve a la selección explícita de P2 tras recrear el servicio |
| `VIBE_BRIDGE_MAX_OPENING` | `MAX_ACTIVE` | Máximo de aperturas en paralelo, de 1 a MAX_ACTIVE. Incluye prewarm y catálogo |
| `VIBE_BRIDGE_RSS_SOFT_MIB` | `300` | RSS del proceso Vibe para reciclado durante una pausa. 0 desactiva este umbral |
| `VIBE_BRIDGE_RSS_HARD_MIB` | `512` | Umbral para dejar de admitir sesiones en ese proceso y drenarlo. 0 desactiva este umbral |
| `VIBE_BRIDGE_RECYCLE_QUIET` | `30` | Segundos sin sesiones antes de renovar por RSS o por alcanzar el 90 % de MAX_TURNS. 0 desactiva esta renovación |
| `VIBE_BRIDGE_MAX_WAITING` | `12` | Peticiones en cola (máx. 64) |
| `VIBE_BRIDGE_QUEUE_WAIT` | `45` | Timeout de espera en cola en segundos (1–90) |
| `VIBE_BRIDGE_IDLE_SECONDS` | `90` | Apagado del worker inactivo (30–3600) |
| `VIBE_BRIDGE_MAX_TURNS` | `24` | Turnos antes de reciclar el worker (1–1000) |
| `VIBE_BRIDGE_REQUEST_TIMEOUT` | `180` | Presupuesto HTTP en segundos (1–600), incluye cola y reintento |
| `VIBE_BRIDGE_TRACE_PHASES` | `0` | Con `1` registra tiempos de la solicitud y RPC en milisegundos, sin texto de entrada o salida |
| `VIBE_BRIDGE_PREWARM` | `1` | `1` para calentar el worker al arrancar |

El `compose.yaml` de ejemplo usa `MAX_ACTIVE=12`, `MAX_WAITING=24`, 4 CPU y 2 GiB.

## Aperturas y memoria

[P6 y sus pruebas offline](P6.md) añade una opción adaptativa. Para ensayarla usar VIBE_BRIDGE_ADAPTIVE=1 y VIBE_BRIDGE_ROLLING_LEAD=60 con MAX_TURNS=100. El valor 60 sirve de respaldo y de límite superior durante la carga. P6 reutiliza el Dockerfile Ultra de P5. La política fija de P5 sigue disponible con VIBE_BRIDGE_ADAPTIVE=0.

P5 usa el recolector estándar de Python por defecto. El [relevo anticipado y sus mediciones](P5.md) requieren memoria para dos procesos temporalmente. Para probarlo con MAX_TURNS=100 se puede usar VIBE_BRIDGE_ROLLING_LEAD=60. La imagen de P5 mantiene el contenido de Ultra P4.

P4 requiere reconstruir Ultra con su etiqueta independiente para excluir las cinco habilidades integradas que el puente ya desactiva. El ajuste del recolector se aplica al hijo Python con un montaje de solo lectura. Consulta [P4 y las pruebas HTTP con sesiones reales sin inferencia](P4.md).

P3 evita volver a configurar Nano con razonamiento bajo en cada sesión. Conserva la validación del catálogo y del modelo antes de enviar el prompt. Las trazas identifican la selección mediante `selection` (`default`, `explicit` o `fallback`). Consulta [las mediciones y la reproducción de P3](P3.md).

El Compose admite 12 solicitudes activas y 24 en cola. Por defecto permite 12 aperturas. Para ensayar cuatro, establece `VIBE_BRIDGE_MAX_OPENING=4` sin cambiar MAX_ACTIVE. Con trazas, `opening_wait` mide la espera del permiso y `session_setup` el tiempo de preparar la sesión incluyendo los RPC. Los tiempos se solapan. `worker_memory` informa cada 5 s del proceso hijo por generación. La medición de RSS con procfs es independiente de la memoria total del contenedor.

Los dos umbrales requieren dos muestras consecutivas. Con sesiones en curso, el umbral alto espera a que terminen y no impone un tope físico. Docker conserva su límite. Una renovación durante una pausa vuelve a preparar el proceso si PREWARM está habilitado. El apagado normal por inactividad tiene prioridad y lo deja apagado. El límite original de turnos sigue vigente. Una solicitud que llegue durante la renovación podría esperar un arranque en frío.

Compose activa `PYTHONNODEBUGRANGES=1` para reducir metadatos de depuración. Para restaurar las columnas detalladas de los tracebacks, asigna una cadena vacía a esta variable. Para recuperar la política anterior, usa `VIBE_BRIDGE_RECYCLE_QUIET=0`, `VIBE_BRIDGE_RSS_HARD_MIB=0` y tantas aperturas como solicitudes activas. [Comparativa y reproducción](PERFORMANCE.md#aperturas-y-reciclado).

## Arranque

Para aprovechar el bytecode de las dependencias reconstruye la imagen. Ambos Dockerfiles lo conservan para reducir el coste de arranque del proceso. El evento `prewarm` incluye `phases_ms` incluso con las trazas de solicitudes desactivadas. [Mediciones y límites de la comparación](PERFORMANCE.md#arranque-y-cierre-de-sesiones).

```bash
docker compose build --no-cache
docker compose up -d
curl -sS http://127.0.0.1:8080/health
curl -sS -H "Authorization: Bearer $(cat secrets/bridge.token)" \
  http://127.0.0.1:8080/v1/models
```

Prueba rápida:

```bash
curl -sS http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $(cat secrets/bridge.token)" \
  -H 'Content-Type: application/json' \
  -d '{"model":"mistral-5-0-nano","messages":[{"role":"user","content":"Reply with only OK."}],"temperature":0}'
```

## Desarrollo y tests

```bash
python3 -m py_compile bridge.py app_server.py overrides/*.py
python3 -m unittest -v
```

## Notas y limitaciones

- **Overrides de Vibe:** `overrides/_background_worker.py` y `overrides/_subscription_index_rebuild.py` están parcheados para la versión fijada `mistral-vibe==3.2.7`. Al actualizar la dependencia hay que revisar/reaplicar los parches. Están pensados para un proxy headless de un solo turno con tools/skills/worktrees desactivados; no son adecuados para una instalación interactiva completa de Vibe.
- **Worker de fondo desactivado:** no se ejecutan tareas de mantenimiento de worktrees, skill-store ni reindexado de suscripciones dentro de este contenedor efímero.
- **Caché de bootstrap:** el volumen `./bootstrap-cache` debe ser escribible por UID 1002. Sin él, el arranque/prewarm tarda más, aunque funciona igual.
- **Sin tools/código:** las peticiones se resuelven sin exponer herramientas, comandos ni acceso al filesystem del host; el sandbox responde solo a lo mínimo para el protocolo.
- **Capacidad:** las pruebas de desarrollo con prompts mínimos mostraron ~275 MiB de pico y ~177 % de CPU para 16 peticiones concurrentes en la variante ultra-slim; los prompts reales más grandes consumen más tiempo y CPU. Ajusta CPU/RAM/límites según tu carga.
