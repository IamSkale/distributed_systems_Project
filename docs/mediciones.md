# Mediciones

Retardo de propagación, convergencia tras una desconexión y costos de las decisiones, **en un solo nodo**. Las mediciones entre dispositivos reales salen de `bluejay.medir --cluster` (`mediciones_cluster.md`).

> Archivo generado por `uv run python -m bluejay.medir`. No editarlo a mano: volver a correr el script. El método está en el docstring de `bluejay/medir.py`.

## Entorno

- Fecha: 2026-12-28 21:56 UTC
- Máquina: Linux 7.3.11-zen1-2-zen, 4 CPU lógicas
- Python 3.12.16, Ray 2.60.0, un solo nodo
- `ConfigRay`: 6 intentos con esperas de 1, 2, 4, 8, 16 s, *timeout* de 2 s, cola de 1000 por destino
- Detector de fallos (D22): *ping* cada 1 s, caído tras 3 fallos seguidos. Reconciliación periódica (D23): cada 10 s

## Cómo se mide

El retardo de una publicación es `recibida − publicada` de la copia que guarda el receptor. `publicada` es la hora de pared de beta al publicar y `recibida`, la del receptor al guardarla, justo antes de insertarla en las líneas de inicio (D8). Incluye todo el camino: encolar en el `EntregadorActor`, esperar en la cola, la llamada al `inbox` y el procesamiento en el receptor.

Restar horas de pared de procesos distintos solo es válido porque los tres servidores corren en la misma máquina y comparten el reloj. Entre máquinas, la resta incluiría el **desfase** entre sus relojes, y la hora de pared puede ajustarse o saltar (Conf. 6). Para la prueba con varias máquinas (F.3) habría que medir desde un solo proceso con un reloj monotónico (ida y vuelta) o acotar el desfase sincronizando los relojes (Cristian o Berkeley; Conf. 6). Para medir un intervalo dentro de una máquina, Conf. 6 recomienda el reloj monotónico, no la hora de pared.

## 1. Propagación sin fallos

Ana (alpha) y Caro (gamma) siguen a Beto (beta). **De a una:** Beto publica y el script espera a que llegue a los dos servidores antes de la siguiente. **En ráfaga:** las N publicaciones se piden a beta a la vez, sin esperar ninguna.

| Modo | Destino | n | Promedio | p50 | p95 | Máximo |
|---|---|---|---|---|---|---|
| De a una | alpha.local | 100 | 3.2 ms | 2.7 ms | 5.3 ms | 11.6 ms |
| De a una | gamma.local | 100 | 3.1 ms | 2.8 ms | 4.8 ms | 8.6 ms |
| Ráfaga | alpha.local | 500 | 371.1 ms | 382.0 ms | 643.9 ms | 675.5 ms |
| Ráfaga | gamma.local | 500 | 402.6 ms | 414.1 ms | 678.6 ms | 699.6 ms |

Beta aceptó las 500 publicaciones de la ráfaga en 0.53 s (948 por segundo): el actor atiende sus llamadas de a una (Conf. 2), así que la ráfaga no entra a las colas de golpe. Llegaron completas a los dos destinos en 1.23 s (407 por segundo).

**Lectura.**
- **De a una**, el retardo es el costo de las dos llamadas entre actores (servidor → entregador → `inbox` del receptor) más el procesamiento. Ninguna espera en cola.
- **En ráfaga**, cada cola por destino entrega de a una: solo se intenta la cabeza (D6). Mientras beta publica más rápido de lo que una cola entrega, la diferencia se acumula como atraso: las primeras publicaciones llegan en milisegundos y las siguientes esperan a todas las anteriores hacia el mismo destino. El retardo crece hasta que los dos ritmos se igualan. Es el precio del orden FIFO por destino (orden por clave, Conf. 4). Las dos colas (beta → alpha y beta → gamma) avanzan en paralelo, por eso los dos destinos tienen retardos parecidos.
- En un solo nodo, los actores de los tres servidores comparten las mismas CPU: los ritmos de la ráfaga dependen de la máquina y no son los de un despliegue real.
- La cola acotada (D6) pone un techo: con más de 1000 pendientes hacia un destino, lo nuevo va a *dead letter* en lugar de seguir acumulando retardo y memoria (Conf. 3).

## 2. Convergencia tras una desconexión

Gamma se desconecta X segundos (`set_online(False)`, D14). Apenas se desconecta, Beto publica K veces. Después gamma se reconecta y se mide cuánto tarda en tener todo lo que le corresponde. Cada X se mide con las dos configuraciones:

- **solo reintentos (D6)**: la Entrega 1. La columna *esperada* es lo que predice el calendario de reintentos de D6 (`convergencia_esperada` en `bluejay/medir.py`).
- **detector + reconciliación (D22, D23)**: la Entrega 2. Lo *esperado* es, como mucho, un período del detector: el próximo *ping* que responde despierta al entregador.

| Modo | Offline | K | Llegaron a gamma | *Dead letters* | Convergencia esperada | Convergencia medida | Retardo a alpha (p95) |
|---|---|---|---|---|---|---|---|
| solo reintentos (D6) | 2 s | 5 | 5 | 0 (esperadas: 0) | 1.00 s | 1.02 s | 4.7 ms |
| detector + reconciliación (D22, D23) | 2 s | 5 | 5 | 0 (esperadas: 0) | ≤ 1.00 s | 1.02 s | 4.0 ms |
| solo reintentos (D6) | 5 s | 5 | 5 | 0 (esperadas: 0) | 2.00 s | 2.02 s | 3.2 ms |
| detector + reconciliación (D22, D23) | 5 s | 5 | 5 | 0 (esperadas: 0) | ≤ 1.00 s | 0.78 s | 3.1 ms |
| solo reintentos (D6) | 10 s | 5 | 5 | 0 (esperadas: 0) | 5.00 s | 5.02 s | 4.4 ms |
| detector + reconciliación (D22, D23) | 10 s | 5 | 5 | 0 (esperadas: 0) | ≤ 1.00 s | 0.81 s | 3.2 ms |
| solo reintentos (D6) | 20 s | 5 | 5 | 0 (esperadas: 0) | 11.00 s | 11.04 s | 10.0 ms |
| detector + reconciliación (D22, D23) | 20 s | 5 | 5 | 0 (esperadas: 0) | ≤ 1.00 s | 0.51 s | 19.3 ms |
| solo reintentos (D6) | 40 s | 5 | 4 | 1 (esperadas: 1) | 6.00 s | 6.04 s | 5.4 ms |
| detector + reconciliación (D22, D23) | 40 s | 5 | 5 | 0 (esperadas: 0) | ≤ 1.00 s | 0.90 s | 3.7 ms |

**Lectura.**
- El entregador de beta intenta la cabeza de la cola hacia gamma en los segundos 0, 1, 3, 7, 15, 31 desde la desconexión. Al reconectarse, gamma no recibe nada hasta el **próximo intento**: la convergencia es lo que falta para ese intento, no un tiempo fijo. Por eso no crece de forma pareja con X: depende de en qué parte del calendario cae la reconexión. El peor caso es reconectarse justo después de un intento.
- Cuando la cabeza llega, el resto de la cola sale enseguida, en orden. Las K publicaciones llegan casi juntas.
- **Solo reintentos:** con más de 31 s offline, la cabeza agota sus 6 intentos y va a *dead letter*: gamma nunca la recibe. Cada actividad tiene su propio contador, así que la siguiente empieza su calendario desde cero: se pierde **una por cada 31 s** de corte, no toda la cola.
- **Con detector y reconciliación:** a los 3 *pings* fallidos gamma figura caída y el entregador deja de gastar intentos (D22): no hay *dead letters*, sin importar cuánto dure el corte. Al volver, el primer *ping* que responde despierta la cola, así que la convergencia ya no depende de en qué punto del calendario cae la reconexión. Si algo se hubiera perdido igual, la reconciliación lo pide al reconectar (D23).
- **Alpha no se entera** del corte de gamma: su retardo queda en milisegundos, porque cada destino tiene su propia cola (D6) y publicar no espera a nadie (D4).

## 3. Costos de las decisiones

Medidos en este proceso con un reloj monotónico, sin Ray (`bluejay/medir_costos.py`). Son medianas.

**Persistencia (D20).** Cada operación que modifica serializa el estado completo y lo guarda en SQLite con `synchronous=FULL` (transacción + `fsync`) antes de responder:

| Publicaciones en el servidor | Tamaño del estado | Serializar | Guardar | Total |
|---|---|---|---|---|
| 0 | 0 KiB | 0.01 ms | 1.01 ms | 1.01 ms |
| 100 | 61 KiB | 0.59 ms | 2.22 ms | 2.81 ms |
| 1000 | 611 KiB | 6.14 ms | 3.54 ms | 9.68 ms |
| 5000 | 3056 KiB | 33.37 ms | 18.23 ms | 51.60 ms |

El costo crece con el tamaño del estado, no con lo que cambió: es el precio de guardar el núcleo entero (D20). Para una demo con cientos de publicaciones son milisegundos; con decenas de miles convendría pasar a tablas por entidad, como anticipa D20.

**Firmas (D24).** Firmar una actividad: 35 µs. Verificarla: 100 µs. Frente al milisegundo de una llamada entre actores, es despreciable.

**Fan-out al escribir (D5, D8).** Beto tiene N seguidores repartidos en M servidores y publica:

| Seguidores | Servidores | Entregas con *shared inbox* | Sin él (una por seguidor) | `publicar` en el núcleo |
|---|---|---|---|---|
| 1000 | 1 | 1 | 1000 | 6.92 ms |
| 1000 | 10 | 10 | 1000 | 6.90 ms |
| 1000 | 100 | 100 | 1000 | 7.04 ms |

Con *shared inbox* las entregas crecen con los **servidores**, no con los seguidores: es lo que hace viable el *fan-out* al escribir en una federación. El receptor reparte a sus usuarios localmente (D8).

## 4. Compromisos

- **Disponibilidad antes que consistencia** (CAP, Conf. 1). Mientras gamma está desconectado, beta y alpha siguen funcionando sin demora, y gamma también para sus usuarios (D14). El costo es que gamma queda desactualizado: la consistencia es **eventual**, y el retardo hasta converger depende del calendario de reintentos.
- **Retardo de convergencia frente a carga sobre un servidor caído.** Reintentar más seguido acorta la convergencia, pero insiste más sobre un destino que no responde. El *backoff* exponencial (Conf. 1) espera poco ante cortes breves y cada vez más ante cortes largos. Con los valores de producción (minutos a horas, D6) la convergencia tras un corte largo se mediría en minutos.
- **Durabilidad frente a memoria.** Rendirse tras 6 intentos y acotar la cola evita que un destino que no vuelve consuma memoria sin límite (Conf. 3). En la Entrega 1 eso perdía mensajes; con la reconciliación (*push-pull*, Conf. 5; D23) se recuperan mientras sigan dentro de la ventana de retención del origen (D30). El costo es disco en el origen y una ronda periódica de reconciliación por par.
- **Detectar antes frente a falsas sospechas.** Un *ping* más frecuente o menos fallos para declarar caído reaccionan antes, pero confunden más seguido un servidor lento con uno caído (Conf. 5). Como el detector solo deja de gastar intentos y nunca descarta nada, una falsa sospecha cuesta retardo, no mensajes.
- **Orden frente a retardo.** El FIFO por destino garantiza que un `Delete` nunca adelanta a su `Create` (D13), pero serializa: en ráfaga, el retardo de cada publicación incluye el de todas las anteriores hacia el mismo destino.
