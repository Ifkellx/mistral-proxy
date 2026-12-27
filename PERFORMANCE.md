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

El banco imprime ruta, tipo, clientes, turnos simultáneos máximos, errores de transporte, RSS, CPU por éxito, éxitos/s, p50 y p95. Un código HTTP inesperado o una respuesta cruzada interrumpe la prueba. Los datos por tanda se conservan en [bench-results.txt](bench-results.txt).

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

El simulador demora únicamente el cierre del segundo canal 3,5 s. Se espera un evento `session_cleanup` con estado 200 sin `worker_retire` por ese cierre. La primera solicitud de calentamiento también cuenta como turno. El tiempo de la petición afectada incluye la espera del cierre. El experimento no identifica por sí solo la causa de un reciclado anterior sin trazas.
