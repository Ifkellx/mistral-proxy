# Rendimiento del adaptador HTTP

Comparación local con `9df81c3`. Cada celda muestra base → rama. Se usó la mediana de tres tandas independientes de 96 solicitudes por combinación. Los fallos se suman. No hubo reintentos de red. Cada respuesta correcta contenía el identificador exclusivo de su solicitud.

| Tráfico | Clientes | Turnos simultáneos máximos | Fallos / 288 | RSS pico MiB | CPU ms/éxito | Éxitos/s | p50 ms | p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Texto | 4 | 4 → 4 | 0 → 0 | 25.04 → 22.67 | 1.77 → 1.88 | 71.45 → 70.82 | 54.3 → 55.77 | 61.49 → 61.1 |
| Texto | 12 | 12 → 12 | 0 → 0 | 25.48 → 23.08 | 1.46 → 1.88 | 193.63 → 185.14 | 59.43 → 59.28 | 66.66 → 72.14 |
| Texto | 24 | 12 → 12 | 0 → 0 | 25.81 → 23.17 | 1.77 → 1.98 | 87.28 → 181.15 | 96.78 → 123.96 | 219.5 → 145.17 |
| Texto | 32 | 12 → 12 | 1 → 0 | 26.05 → 23.22 | 1.89 → 1.67 | 87.52 → 190.54 | 113.32 → 141.49 | 1073.56 → 188.63 |
| JSON | 4 | 4 → 4 | 0 → 0 | 25.17 → 26.48 | 3.65 → 1.98 | 65.83 → 69.04 | 57.69 → 57.56 | 68.01 → 60.16 |
| JSON | 12 | 9 → 12 | 0 → 0 | 25.56 → 27.03 | 4.38 → 2.08 | 88.4 → 183.27 | 77.28 → 61.24 | 104.26 → 72.75 |
| JSON | 24 | 10 → 12 | 16 → 0 | 25.55 → 27.11 | 4.24 → 1.77 | 69.43 → 198.39 | 84.55 → 112.08 | 1096.65 → 125.99 |
| JSON | 32 | 12 → 12 | 29 → 0 | 25.71 → 27.15 | 4.12 → 1.77 | 76.36 → 185.04 | 89.85 → 145.39 | 1107.15 → 193.58 |

## Control del backlog

En Python 3.12 el servidor original tiene un backlog TCP de 5. En otra copia de la base se cambió únicamente `ThreadingHTTPServer.request_queue_size = 128` antes de crear el servidor. La comparación con ese control es más representativa cuando ya se dispone de un backlog grande. Los fallos y la latencia de la base bajo ráfagas dependen del servidor y del sistema operativo.

| 32 clientes | Versión | RSS pico MiB | CPU ms/éxito | Éxitos/s | p50 ms | p95 ms |
|---|---|---:|---:|---:|---:|---:|
| Texto | Base con backlog 128 | 26.45 | 1.67 | 189.44 | 145.33 | 216.16 |
| Texto | Rama | 23.22 | 1.67 | 190.54 | 141.49 | 188.63 |
| JSON | Base con backlog 128 | 26.73 | 4.17 | 136.84 | 195.09 | 326.73 |
| JSON | Rama | 27.15 | 1.77 | 185.04 | 145.39 | 193.58 |

La rama ahorra memoria para texto simple al cargar jsonschema bajo demanda. La primera solicitud estructurada paga la importación y el proceso conserva esas bibliotecas. Con esquemas repetidos mejora el coste de CPU, aunque sube el RSS. En texto con 12 clientes subieron tanto CPU como p95. La latencia de solicitudes completadas puede aumentar al dejar de perder conexiones. Conviene medir también la tasa de éxito y las colas antes de subir la concurrencia.

La prueba adicional de 300 solicitudes JSON con 32 clientes y reciclado configurado cada 100 turnos terminó sin fallos. Pico de 12 turnos activos, 27,30 MiB de RSS, 1,97 ms de CPU por éxito, 169,90 éxitos/s y p95 de 289,53 ms.

## Alcance y reproducción

Linux x86-64, Python 3.12.16, entrada de aproximadamente 1 KiB, endpoint Responses, conexión HTTP nueva por solicitud, esquema repetido de diez propiedades en modo schema. Un proceso separado simula el protocolo multiplexado, espera 50 ms por turno y envía entrada, parche y fin de turno. El adaptador usa HTTP, stdio y subprocesos reales con secretos ficticios. El socket Unix del sandbox se sustituye porque el entorno de pruebas no permite crearlo.

Se excluye una solicitud de calentamiento. El RSS del proceso del proxy se muestrea cada 5 ms. CPU es tiempo de usuario más sistema del proxy dividido por éxitos, con resolución limitada por el sistema. Las latencias incluyen red local y cola para respuestas correctas. El cliente y el simulador quedan excluidos del RSS y de la CPU. Las cifras no predicen el consumo del contenedor ni los límites o la latencia de Mistral.

Se comprobó aparte el intercambio initialize en dos canales con el ejecutable oficial 3.2.7 sin credenciales de cuenta en ambas versiones. No se hizo inferencia remota ni se verificaron Docker, el sandbox real o la facturación.

Desde la rama, en un entorno virtual de pruebas con Python 3.12 o posterior, ejecutar lo siguiente.

```bash
python -m pip install python-dotenv jsonschema jsonpatch psutil h11==0.16.0
python -m unittest -v
git worktree add --detach ../proxy-base 9df81c3
for run in 1 2 3; do
  for kind in plain schema; do
    for clients in 4 12 24 32; do
      for tree in ../proxy-base .; do
        python bench_offline.py "$tree" "$clients" "$kind"
      done
    done
  done
done
LAB_COUNT=300 python bench_offline.py . 32 schema
```

El banco imprime ruta, tipo, clientes, turnos simultáneos máximos, errores de transporte, RSS, CPU por éxito, éxitos/s, p50 y p95. Desde la revisión de arranque añade dos tiempos de pared en ms, hasta la última respuesta y hasta observar los cierres de canal. Un código HTTP inesperado o una respuesta cruzada interrumpe la prueba. Los datos por tanda se conservan en [bench-results.txt](bench-results.txt).

## Operación

- Se mantiene un proceso multiplexado y una sesión nueva por solicitud. El límite de turnos inicia el drenaje. Los turnos en curso pueden superar el umbral. La siguiente generación espera a que se cierre la anterior.
- Se mantienen los límites del Compose. Los clientes que esperan no ocupan hilos de inferencia. El catálogo caliente conserva autenticación y evita la cola. Solo una consulta actualiza la caché a la vez.
- Cada sesión admite hasta 4096 eventos pendientes, 8 MiB de eventos en cola y 32 MiB acumulados por turno. El presupuesto compartido en cola es 32 MiB. Son bytes de protocolo, no un límite de RSS. Un exceso aborta la sesión afectada con 502.
- Se almacenan hasta 128 comprobaciones válidas de esquemas de hasta 8192 caracteres serializados. Se valida cada salida. Los fragmentos de texto se agrupan hasta el siguiente cambio de destino o parche general.
- El presupuesto HTTP incluye la cola. La cancelación es cooperativa y usa el cierre habitual de sesión. La limpieza puede continuar tras la respuesta HTTP y conserva su plaza hasta finalizar. No se garantiza que el proveedor deje de contabilizar trabajo iniciado. Los cierres tienen un presupuesto independiente de 10 s por defecto (`VIBE_BRIDGE_CLEANUP_TIMEOUT`, 1–90 s). Los cierres confirmados a partir de 3 s generan un evento `session_cleanup` con estado 200 y mantienen el proceso. Un error o un cierre sin confirmar al vencer el plazo genera el mismo evento con estado de error e inicia el drenaje. `worker_retire` incluye el primer motivo y, si están disponibles, el método y el identificador de petición. Las tablas anteriores corresponden a la versión previa a este ajuste.
- Se mantiene un único reintento temprano de turno vacío con un máximo de dos reintentos simultáneos. Los errores de cuota identificados devuelven 429 sin reintento. No se modifica la autenticación, la clasificación del consumo ni los límites del proveedor.


### Regresión de cierre lento

```bash
LAB_COUNT=32 LAB_SLOW_STOP=1 python bench_offline.py . 32 schema
```

El simulador demora únicamente el cierre del segundo canal 3,5 s. Se espera un evento `session_cleanup` con estado 200 sin `worker_retire` por ese cierre. La primera solicitud de calentamiento también cuenta como turno. La versión a8db4e5 espera el cierre antes de responder. La revisión posterior permite entregar el resultado validado durante la limpieza cuando no hay cola. El experimento no identifica por sí solo la causa de un reciclado anterior sin trazas.

## Arranque y cierre de sesiones

Comparación con `a8db4e5`. Se mantuvieron el ejecutable, la autenticación, el multiplexado, la creación de una sesión por solicitud, los límites y la política de reciclado. No se probó la imputación de cuota ni se enviaron prompts a Mistral.

### Inicio del proceso real

En Linux x86-64 con CPython 3.12.16 se prepararon dos entornos de Vibe 3.2.7 con los mismos dos overrides Ultra y las mismas exclusiones de módulos de Vibe que en la imagen. Uno sin bytecode de site-packages y otro con los archivos compilados de pip y los dos overrides recompilados. Se deshabilitó la escritura de bytecode en ejecución en ambos casos. La mediana de tres lanzamientos por versión fue la siguiente.

| Métrica del proceso Vibe | Sin bytecode | Con bytecode |
|---|---:|---:|
| Desde lanzamiento hasta respuesta initialize | 6,940 s | 3,479 s |
| RSS un segundo después de initialize | 204,94 MiB | 154,47 MiB |
| CPU acumulada al tomar esa muestra | 6,91 s | 3,46 s |
| Espacio de entorno virtual en disco, aprox. | 244 MiB | 318 MiB |

El ahorro corresponde a la inicialización local del proceso. Faltan el socket de agente real, la preparación de sesión y el catálogo de cuenta. No se midió memoria estabilizada del contenedor ni se construyeron las imágenes Docker de Python 3.14. Hace falta reconstruir la imagen para conservar las cachés. No cambia la caducidad por inactividad.

Para repetir la prueba, usar dos entornos virtuales desechables e independientes con la misma instalación de Vibe. Aplicar los overrides en ambos antes de compilar. En la copia de referencia eliminar únicamente los archivos pyc de site-packages. El script usa un directorio temporal y solo realiza initialize.

```bash
python bench_startup.py /tmp/real /tmp/nopyc /tmp/nopyc /tmp/real /tmp/real /tmp/nopyc
```

### Latencia concurrente

Se mide el servicio HTTP del proxy en loopback con salida estructurada, 32 clientes, 12 plazas y 24 posiciones de espera. El simulador responde al turno en 50 ms. La última escritura de cierre se observa en el adaptador para incluir la limpieza aunque el simulador termine al reciclar. No se mide latencia de inferencia real.

Con un solo cierre de 3,5 s en una tanda de 32, el tiempo hasta la última respuesta pasó de 3613 a 280 ms. Hasta cerrar los canales transcurrieron 3613 y 3587 ms respectivamente. Las 32 respuestas fueron correctas en ambos casos. Es una muestra de cola larga, no una mejora general de la velocidad de generación.

Medianas de tres tandas de 96 solicitudes por escenario, sin errores. La variabilidad entre tandas es considerable. Los tiempos de CPU corresponden al proxy, incluido el observador de cierres.

| Cierre simulado | Versión | CPU ms/éxito | Éxitos/s HTTP | p50 ms | p95 ms | Pared HTTP ms | Con cierres ms |
|---|---|---:|---:|---:|---:|---:|---:|
| Inmediato | Base | 2,92 | 168,51 | 156,66 | 200,07 | 569,71 | 569,84 |
| Inmediato | Rama | 3,44 | 161,41 | 167,16 | 206,20 | 594,76 | 595,25 |
| 100 ms | Base | 3,44 | 69,31 | 413,50 | 499,96 | 1385,17 | 1385,31 |
| 100 ms | Rama | 4,69 | 71,45 | 416,21 | 510,02 | 1343,59 | 1402,32 |

Las medianas de CPU y p95 empeoraron en estos dos escenarios. El beneficio de responder antes es mayor con cierres lentos aislados. Una tanda adicional de 300 solicitudes con cierre de 100 ms terminó con 300 éxitos, un máximo de 12 turnos simultáneos y p95 de 643,48 ms.

```bash
git worktree add --detach ../proxy-before a8db4e5
for tree in ../proxy-before .; do
  LAB_COUNT=32 LAB_SLOW_STOP=1 python bench_offline.py "$tree" 32 schema
  for delay in 0 100; do
    LAB_COUNT=96 LAB_CLOSE_MS="$delay" python bench_offline.py "$tree" 32 schema
  done
done
LAB_CLOSE_MS=100 LAB_COUNT=300 python bench_offline.py . 32 schema
```

### Trazas y garantías

El resultado solo queda disponible tras validar y formatear la salida. Mientras se espera el cierre, el bucle HTTP revisa cada 100 ms si puede entregarlo sin cola. La plaza de admisión y el hilo siguen reservados hasta finalizar la limpieza. Los intentos fallidos cierran su sesión antes del reintento. Una respuesta recibida no implica que se haya liberado la sesión.

El evento prewarm incluye los tiempos RPC. Con `VIBE_BRIDGE_TRACE_PHASES=1` se emite además request_phases. Los nombres de método indican tiempo de RPC. before_worker incluye lectura, admisión y despacho. turn incluye turn/start. validated_response y total_with_cleanup son tiempos acumulados desde el inicio y no deben sumarse. Correlacionar por request_id con session_cleanup y worker_retire.

[Datos sin resumir](startup-results.txt)

## Aperturas y reciclado

Referencia `ed9bc67`. El banco local usa HTTP en loopback y un proceso de prueba que habla el protocolo multiplexado. Se simularon 30 ms por apertura, 100 ms por turno y 10 ms por cierre, con dos capacidades del simulador. Cada fila combina tres tandas de 32 clientes por capacidad. La admisión total del laboratorio se mantuvo en 36 para no sesgar el resultado con rechazos. Los 1536 resultados coincidieron con el marcador de la solicitud. No hubo inferencia externa.

| Activas / aperturas | p95 con capacidad 4 | p95 con capacidad 16 |
|---|---:|---:|
| Base 12 / 12 | 470 ms | 454 ms |
| 4 / 2 | 1179 ms | 1201 ms |
| 6 / 2 | 856 ms | 862 ms |
| 8 / 2 | 666 ms | 678 ms |
| 8 / 4 | 613 ms | 628 ms |
| 12 / 2 | 615 ms | 639 ms |
| 12 / 4 | 482 ms | 472 ms |
| 12 / 12 | 462 ms | 442 ms |

Se conserva el máximo de aperturas igual al de activas. El simulador limita capacidad y aplica tiempos definidos, sin reproducir la contención interna de Vibe. Estas diferencias pequeñas no acreditan una mejora en el VPS. En una tanda adicional de 300 solicitudes por versión con capacidad 4, el p50 pasó de 410,68 a 404,88 ms y el p95 de 579,22 a 595,27 ms. El rendimiento pasó de 72,52 a 72,44 éxitos/s y el RSS pico del proxy de 27,56 a 29,10 MiB. El gasto de CPU por éxito pasó de 3,47 a 3,40 ms.

En una comprobación separada de mantenimiento se forzó un umbral bajo de 1 MiB sobre un hijo simulado, con pausa mínima de 2 s. Tras dos muestras a intervalos de 5 s se observó un único reciclado rss_idle sin sesiones activas, seguido de prewarm exitoso. El segundo proceso sin turnos se mantuvo durante dos muestras más. Los umbrales de 300 y 512 MiB son configurables y requieren validación en el VPS. El primero apunta a la meseta de RSS del hijo observada tras 97 turnos. No se ha medido un ahorro de RAM del runtime real en esta revisión.

### Reproducción de la matriz

Desde esta rama con las dependencias del banco anterior, usa una copia de la base en `ed9` y ejecuta el mismo banco sobre ambas versiones.

```bash
git worktree add --detach ed9 ed9bc67
bash bench_openings.sh
```

[Resultados por tanda](opening-results.txt). Las dos primeras columnas son capacidad simulada y configuración. La etiqueta 12:0 identifica la base sin limitador independiente. La columna final indica el máximo de session/start simultáneos observado cuando LAB_START_MS es positivo. El resto de las columnas sigue el formato del banco anterior.

Para el VPS conviene alternar 12/12 y 12/4 con la misma imagen y carga autorizada. Registrar por separado la espera de apertura, el p95 HTTP, los éxitos por segundo, los cierres y los eventos de memoria. Para observar la renovación en reposo hay que dejar la traza activa al menos 60 s tras la carga y medir la primera solicitud posterior. Si se modifica el número de activas en Compose, ajustar también MAX_WAITING para mantener la misma admisión total.
