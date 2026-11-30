# Mediciones

Retardo de propagación y convergencia tras una desconexión en la **Entrega 1 (versión con Ray)**.

> Archivo generado por `uv run python -m bluejay.medir`. No editarlo a mano: volver a correr el script. El método está en el docstring de `bluejay/medir.py`.

## Entorno

- Fecha: 2026-11-27 21:31 UTC
- Máquina: Linux 7.3.6-zen1-1-zen, 4 CPU lógicas
- Python 3.12.16, Ray 2.60.0, un solo nodo
- `ConfigRay`: 6 intentos con esperas de 1, 2, 4, 8, 16 s, *timeout* de 2 s, cola de 1000 por destino

## Cómo se mide

El retardo de una publicación es `recibida − publicada` de la copia que guarda el receptor. `publicada` es la hora de pared de beta al publicar y `recibida`, la del receptor al guardarla, justo antes de insertarla en las líneas de inicio (D8). Incluye todo el camino: encolar en el `EntregadorActor`, esperar en la cola, la llamada al `inbox` y el procesamiento en el receptor.

Restar horas de pared de procesos distintos solo es válido porque los tres servidores corren en la misma máquina y comparten el reloj. Entre máquinas, la resta incluiría el **desfase** entre sus relojes, y la hora de pared puede ajustarse o saltar (Conf. 6). Para la prueba con varias máquinas (F.3) habría que medir desde un solo proceso con un reloj monotónico (ida y vuelta) o acotar el desfase sincronizando los relojes (Cristian o Berkeley; Conf. 6). Para medir un intervalo dentro de una máquina, Conf. 6 recomienda el reloj monotónico, no la hora de pared.

## 1. Propagación sin fallos

Ana (alpha) y Caro (gamma) siguen a Beto (beta). **De a una:** Beto publica y el script espera a que llegue a los dos servidores antes de la siguiente. **En ráfaga:** las N publicaciones se piden a beta a la vez, sin esperar ninguna.

| Modo | Destino | n | Promedio | p50 | p95 | Máximo |
|---|---|---|---|---|---|---|
| De a una | alpha.local | 100 | 2.6 ms | 2.4 ms | 3.8 ms | 5.2 ms |
| De a una | gamma.local | 100 | 2.9 ms | 2.7 ms | 4.3 ms | 5.7 ms |
| Ráfaga | alpha.local | 500 | 482.3 ms | 559.9 ms | 652.9 ms | 672.3 ms |
| Ráfaga | gamma.local | 500 | 470.9 ms | 548.0 ms | 632.2 ms | 651.3 ms |

Beta aceptó las 500 publicaciones de la ráfaga en 0.83 s (602 por segundo): el actor atiende sus llamadas de a una (Conf. 2), así que la ráfaga no entra a las colas de golpe. Llegaron completas a los dos destinos en 1.47 s (340 por segundo).

**Lectura.**
- **De a una**, el retardo es el costo de las dos llamadas entre actores (servidor → entregador → `inbox` del receptor) más el procesamiento. Ninguna espera en cola.
- **En ráfaga**, cada cola por destino entrega de a una: solo se intenta la cabeza (D6). Mientras beta publica más rápido de lo que una cola entrega, la diferencia se acumula como atraso: las primeras publicaciones llegan en milisegundos y las siguientes esperan a todas las anteriores hacia el mismo destino. El retardo crece hasta que los dos ritmos se igualan. Es el precio del orden FIFO por destino (orden por clave, Conf. 4). Las dos colas (beta → alpha y beta → gamma) avanzan en paralelo, por eso los dos destinos tienen retardos parecidos.
- En un solo nodo, los actores de los tres servidores comparten las mismas CPU: los ritmos de la ráfaga dependen de la máquina y no son los de un despliegue real.
- La cola acotada (D6) pone un techo: con más de 1000 pendientes hacia un destino, lo nuevo va a *dead letter* en lugar de seguir acumulando retardo y memoria (Conf. 3).

## 2. Convergencia tras una desconexión

Gamma se desconecta X segundos (`set_online(False)`, D14). Apenas se desconecta, Beto publica K veces. Después gamma se reconecta y se mide cuánto tarda en tener todo lo que le corresponde. La columna *esperada* es lo que predice el calendario de reintentos de D6 (`convergencia_esperada` en `bluejay/medir.py`).

| Offline | K | Llegaron a gamma | *Dead letters* | Convergencia esperada | Convergencia medida | Retardo a alpha (p95) |
|---|---|---|---|---|---|---|
| 2 s | 5 | 5 | 0 (esperadas: 0) | 1.00 s | 1.02 s | 3.3 ms |
| 5 s | 5 | 5 | 0 (esperadas: 0) | 2.00 s | 2.03 s | 2.4 ms |
| 10 s | 5 | 5 | 0 (esperadas: 0) | 5.00 s | 5.04 s | 4.8 ms |
| 20 s | 5 | 5 | 0 (esperadas: 0) | 11.00 s | 11.08 s | 2.3 ms |
| 40 s | 5 | 4 | 1 (esperadas: 1) | 6.00 s | 6.19 s | 5.6 ms |

**Lectura.**
- El entregador de beta intenta la cabeza de la cola hacia gamma en los segundos 0, 1, 3, 7, 15, 31 desde la desconexión. Al reconectarse, gamma no recibe nada hasta el **próximo intento**: la convergencia es lo que falta para ese intento, no un tiempo fijo. Por eso no crece de forma pareja con X: depende de en qué parte del calendario cae la reconexión. El peor caso es reconectarse justo después de un intento.
- Cuando la cabeza llega, el resto de la cola sale enseguida, en orden. Las K publicaciones llegan casi juntas.
- Con más de 31 s offline, la cabeza agota sus 6 intentos y va a *dead letter*. Es una pérdida: gamma nunca la recibe (`docs/fallos.md`, 2). Cada actividad tiene su propio contador, así que la siguiente empieza su calendario desde cero: se pierde **una por cada 31 s** de corte, no toda la cola.
- **Alpha no se entera** del corte de gamma: su retardo queda en milisegundos, porque cada destino tiene su propia cola (D6) y publicar no espera a nadie (D4).

## 3. Compromisos

- **Disponibilidad antes que consistencia** (CAP, Conf. 1). Mientras gamma está desconectado, beta y alpha siguen funcionando sin demora, y gamma también para sus usuarios (D14). El costo es que gamma queda desactualizado: la consistencia es **eventual**, y el retardo hasta converger depende del calendario de reintentos.
- **Retardo de convergencia frente a carga sobre un servidor caído.** Reintentar más seguido acorta la convergencia, pero insiste más sobre un destino que no responde. El *backoff* exponencial (Conf. 1) espera poco ante cortes breves y cada vez más ante cortes largos. Con los valores de producción (minutos a horas, D6) la convergencia tras un corte largo se mediría en minutos.
- **Durabilidad frente a memoria.** Rendirse tras 6 intentos y acotar la cola evita que un destino que no vuelve consuma memoria sin límite (Conf. 3), pero pierde mensajes. Recuperarlos requeriría *pull* al reconectarse (*push-pull*, Conf. 5), que queda fuera de esta entrega.
- **Orden frente a retardo.** El FIFO por destino garantiza que un `Delete` nunca adelanta a su `Create` (D13), pero serializa: en ráfaga, el retardo de cada publicación incluye el de todas las anteriores hacia el mismo destino.
