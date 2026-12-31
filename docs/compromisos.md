# Compromisos: disponibilidad, retardo y consistencia

El enunciado pide analizar los compromisos entre **disponibilidad**, **retardo de propagación** y **consistencia**. Este documento los recorre uno por uno: qué eligió Blue Jay, qué gana, qué paga y con qué número se respalda. Las decisiones (D1–D31) están en `decisiones.md`; los números, en `mediciones.md` (un nodo) y `mediciones_cluster.md` (entre dispositivos).

> Los números de este documento son de `mediciones.md`, medidos en un solo nodo (`uv run python -m bluejay.medir`). Los de entre dispositivos reales salen de `uv run python -m bluejay.medir --cluster` y **todavía no están**: hay que correrlo en los equipos de la demo (`despliegue.md`). Donde un número de un solo nodo no vale para varios dispositivos, se dice.

---

## 1. Dónde está cada cosa en el triángulo CAP

Ante una partición, un sistema distribuido elige entre seguir respondiendo (disponibilidad) o no responder lo que podría estar desactualizado (consistencia) (CAP, Conf. 1). Blue Jay tiene **dos capas** que eligen distinto:

| Capa | Qué elige | Por qué |
|---|---|---|
| **La federación** (servidores entre sí) | **Disponibilidad**, con consistencia eventual y causal para las republicaciones | Publicar nunca espera a los destinos (D4); un servidor caído no frena a los demás (D6, D14) y lo que se perdió se recupera después (D23) |
| **El plano de control de Ray** (GCS en el nodo cabeza) | **Consistencia del clúster** antes que disponibilidad del lado aislado | Ray decide qué nodos están vivos desde un único lugar; un nodo que pierde contacto con el GCS se da por muerto (Conf. 2) |

Qué queda disponible según qué falla (D19):

| Falla | Los demás servidores | El servidor afectado | Sus usuarios |
|---|---|---|---|
| Un trabajador se apaga | Siguen; lo encolado para él espera (D22) | Se reinicia con su estado al volver (D21) | Sin servicio hasta que vuelve |
| Un trabajador pierde la red (partición) | Siguen | El GCS lo da por muerto | **Sin servicio**, aunque su equipo funcione |
| Se cae el nodo cabeza | **Todos sin servicio** | — | — |
| Modo *offline* (D14, simulado) | Siguen | Sigue atendiendo localmente | Pueden publicar y leer lo local |

**Lectura.** La federación es AP; el andamiaje no. Una federación real sobre HTTP (Mastodon, `comparacion.md`) no tiene GCS: cada servidor sigue atendiendo a los suyos durante una partición. Blue Jay hereda de Ray un punto único de falla y la pérdida de servicio del lado aislado. Es un costo **aceptado a sabiendas**: el enunciado de esta entrega pedía Ray y un sistema probado en varios dispositivos, y el núcleo está separado del transporte (D2) para poder cambiarlo por HTTP sin tocar la lógica (Etapa N, opcional). Por eso, en la demo, los fallos se provocan en los trabajadores, nunca en el nodo cabeza.

---

## 2. Disponibilidad frente a consistencia: entrega asíncrona

**Elección.** Publicar devuelve en cuanto el origen guardó la publicación y su entrega (D4, D20). Los destinos la reciben después.

**Qué se gana.** El autor nunca espera a la red: si un destino está caído, publicar tarda lo mismo. En la medición, con gamma desconectado, el retardo hacia alpha (que sí estaba conectado) siguió en milisegundos (p95 de 3 a 19 ms; `mediciones.md`, sección 2): cada destino tiene su cola (D6).

**Qué se paga.** Consistencia **eventual**: durante un rato, dos servidores muestran cosas distintas. Las garantías que sí se dan están en `visibilidad.md` (sección 7): leer lo propio enseguida, FIFO por origen, una republicación nunca antes que su original (causal, Conf. 6) y efecto *exactly-once* (D7).

**La alternativa descartada**, entregar de forma síncrona a todos los destinos antes de responder, daría consistencia más fuerte a costa de que un solo servidor lento frene a todos sus seguidores: el peor caso de un sistema acoplado (Conf. 2).

---

## 3. Retardo frente a orden: la cola FIFO por destino

**Elección.** Una cola FIFO por destino, que solo intenta la cabeza (D6). Garantiza que un `Delete` nunca adelanta a su `Create` del mismo origen.

**Números** (un nodo; `mediciones.md`, sección 1):

| Carga | Retardo p50 | Retardo p95 |
|---|---|---|
| De una en una | ~3 ms | ~5 ms |
| Ráfaga de 500 | ~0,4 s | ~0,65 s |

**Lectura.** Sin cola, una publicación tarda lo que dos llamadas entre actores. En ráfaga, cada una espera a todas las anteriores hacia el mismo destino: el orden se paga en retardo cuando la carga supera el ritmo de entrega. Entre dispositivos, cada llamada agrega la latencia de la red (el RTT de `mediciones_cluster.md`), así que el retardo de una en una crece con la red, pero la forma es la misma.

El núcleo **no depende** de ese orden: tolera el desorden con deduplicación, *tombstones*, espera de dependencias y versiones (D7, D12, D13, D25). Eso es lo que permite que la reconciliación (D23) traiga lo perdido fuera de orden sin romper nada.

---

## 4. Push, pull y el híbrido: cuánto tarda en converger y qué se pierde

**Elección.** *Push* para el camino normal (rápido) y *pull* para recuperar (Conf. 5): cada origen numera lo que envía a cada destino; el receptor detecta huecos y pide reconciliar; el origen reenvía lo que retiene (D23). Un detector de fallos evita gastar reintentos contra un destino caído (D22).

**Números** (un nodo, gamma desconectado X segundos mientras beta publica 5 veces; `mediciones.md`, sección 2):

| Offline | Solo reintentos (Entrega 1): convergencia | Perdidas | Con detector y reconciliación (Entrega 2): convergencia | Perdidas |
|---|---|---|---|---|
| 2 s | 1,0 s | 0 | 1,0 s | 0 |
| 5 s | 2,0 s | 0 | 0,8 s | 0 |
| 10 s | 5,0 s | 0 | 0,8 s | 0 |
| 20 s | 11,0 s | 0 | 0,5 s | 0 |
| 40 s | 6,0 s | **1** | 0,9 s | 0 |

**Lectura.**
- **Solo *push* con reintentos** converge en lo que falta para el próximo reintento, que con *backoff* exponencial puede ser mucho (11 s tras 20 s de corte) y depende de en qué punto del calendario cae la reconexión. Y cada 31 s de corte se pierde una actividad para siempre.
- **Con el detector**, a los 3 *pings* fallidos el destino figura caído y la cola espera sin gastar intentos: **ninguna pérdida, dure lo que dure el corte**. Al volver, el primer *ping* que responde despierta la cola: la convergencia queda **por debajo de un período del detector** (1 s), sin importar cuánto duró el corte. Con 2 s de corte el detector todavía no lo había marcado caído, y los dos modos se comportan igual.
- **Con la reconciliación**, lo que igual se pierde (una cola llena, un error de transporte antes de que el detector reaccione) se recupera mientras siga dentro de la ventana de retención del origen (D30). Un `Delete` perdido ya no deja contenido eliminado visible para siempre (`fallos.md`, 14).

**Qué se paga.**
- **Disco y tráfico de control:** el origen retiene lo enviado (hasta 1000 actividades por destino, 7 días), cada servidor hace un *ping* por par por segundo y una ronda de reconciliación por par cada 10 s. Con 3 a 5 servidores es despreciable; el *ping* a todos crece de forma cuadrática con la cantidad de servidores, y para una federación grande haría falta membresía por gossip (SWIM, Conf. 5).
- **Falsas sospechas:** un servidor lento puede figurar caído. Como el detector solo deja de gastar intentos y nunca descarta nada, una falsa sospecha cuesta retardo, no mensajes.
- **Una ventana finita:** si un servidor estuvo fuera más que la ventana de retención, lo anterior no vuelve y el receptor lo informa como perdido (D23, D30).

---

## 5. Escribir caro o leer caro: el *fan-out*

**Elección.** *Fan-out* al escribir (D8): al llegar una publicación, el receptor la agrega a la línea de inicio de cada usuario local que la debe ver. Leer el inicio no recorre el grafo. Entre servidores, una sola entrega por servidor destino, no una por seguidor (*shared inbox*, D5).

**Números** (`mediciones.md`, sección 3): con 1000 seguidores repartidos en 1, 10 o 100 servidores, `publicar` genera 1, 10 o 100 entregas, en lugar de 1000, y tarda ~7 ms en el núcleo.

**Lectura.** Las entregas crecen con la cantidad de **servidores**, no de seguidores: es lo que hace viable el *fan-out* al escribir en una federación. La lectura del inicio, que es la operación más frecuente en una red social (Conf. 1), queda barata. El costo es escribir más (el receptor actualiza una línea por seguidor local) y guardar más estado. Twitter/X usa un híbrido para las cuentas con muchísimos seguidores (`comparacion.md`); con los tamaños de Blue Jay no hace falta.

---

## 6. Durabilidad frente a latencia: guardar antes de responder

**Elección.** Cada cambio y las entregas que genera se guardan en una transacción de SQLite, con `fsync`, **antes** de responder (D20, *outbox* transaccional). Un reinicio no pierde nada confirmado (D21).

**Números** (`mediciones.md`, sección 3):

| Publicaciones en el servidor | Costo por operación (serializar + guardar) |
|---|---|
| 100 | ~2,8 ms |
| 1000 | ~10 ms |
| 5000 | ~52 ms |

**Lectura.** Se pasó de *crash-stop* a *crash-recovery* (Conf. 3) a cambio de unos milisegundos por operación en una demo. El costo crece con el tamaño del estado porque se serializa el núcleo entero: es la simplificación de D20, que mantiene el núcleo en Python puro (D2). Con decenas de miles de publicaciones habría que pasar a tablas por entidad. `synchronous=FULL` es deliberado: `NORMAL` es más rápido pero puede perder las últimas transacciones en un corte de energía, justo el fallo que se quiere tolerar.

---

## 7. Seguridad frente a costo: firmar cada actividad

**Elección.** Cada entrega va firmada con Ed25519, atada a su remitente, destino y número de secuencia (D24).

**Números** (`mediciones.md`, sección 3): firmar cuesta unas decenas de microsegundos y verificar, alrededor de 0,1 ms: menos que una llamada entre actores.

**Lectura.** Por menos de un milisegundo por actividad, un servidor deja de poder hacerse pasar por otro (falacia 4, Conf. 1). La primera clave de cada par se aprende pidiéndola por nombre al GCS (*trust on first use*): la seguridad entre servidores depende de que el plano de control no esté comprometido.

---

## 8. Qué inconsistencias puede ver un usuario y por qué son aceptables

| Lo que puede ver | Por qué pasa | Por qué es aceptable |
|---|---|---|
| Una publicación aparece en otro servidor un rato después | Entrega asíncrona (D4) | El autor no espera a nadie; con red sana son milisegundos |
| Una publicación eliminada o editada sigue igual en otro servidor por un rato | El `Delete` o el `Update` todavía no llegó | Llega, y el *tombstone* y la versión hacen que lo viejo nunca gane (D13, D25). Con la reconciliación, aunque se pierda en el camino (D23) |
| Dos publicaciones independientes en distinto orden en dos servidores | El orden es de presentación, por hora del origen (D9) | La consistencia causal permite que lo concurrente aparezca distinto (Conf. 6); lo que sí depende (republicación → original) se respeta (D12) |
| El perfil de un usuario remoto incompleto | Cada servidor muestra lo que recibió (`visibilidad.md`, 4) | Pedir todo el historial al origen en cada lectura acoplaría la lectura a otro servidor |
| La línea federada distinta en cada servidor | Cada uno conoce una parte de la red (D28) | Es una vista local por definición, como en Mastodon |
| Un "me gusta" con números distintos según el servidor por un rato | El `Like` o el `Update(Likes)` todavía no llegó (D32) | Converge al llegar: el origen lleva el conteo y la versión evita que uno viejo pise a uno nuevo |
| Algo que se perdió fuera de la ventana de retención | El servidor estuvo fuera más de 7 días o se perdió más de 1000 actividades de un origen (D30) | Se informa como perdido en Configuración; retener sin límite es un anti-patrón (Conf. 3) |
| Lo que un servidor bloqueado ya tenía | El bloqueo no puede borrar en otro servidor (D26) | Mismo límite que Mastodon; depende de que el otro servidor se comporte bien |

Ninguna de estas inconsistencias **viola una garantía documentada**: o se resuelven solas al llegar lo que falta, o son límites declarados.

---

## 9. Resumen

| Decisión | A favor | En contra | Evidencia |
|---|---|---|---|
| Entrega asíncrona (D4) | Publicar no espera; un caído no frena a nadie | Consistencia eventual | `mediciones.md` 2: alpha no se entera del corte de gamma |
| FIFO por destino (D6) | Un `Delete` no adelanta a su `Create` | En ráfaga, el retardo se acumula | `mediciones.md` 1: 3 ms de una en una, 0,4 s en ráfaga |
| Detector (D22) | Sin pérdidas por cortes largos; convergencia < 1 s | *Pings* N², falsas sospechas | `mediciones.md` 2 |
| Reconciliación (D23) | Lo perdido vuelve, también un `Delete` | Disco en el origen, ventana finita | `tests/federacion/test_reconciliacion.py` |
| *Fan-out* al escribir + *shared inbox* (D5, D8) | Leer es barato; entregas por servidor, no por seguidor | Escritura y estado más grandes | `mediciones.md` 3 |
| Persistencia antes de responder (D20) | *Crash-recovery* | ms por operación, crece con el estado | `mediciones.md` 3 |
| Firmas (D24) | Sin suplantación entre servidores | < 1 ms por actividad; depende del GCS para la primera clave | `mediciones.md` 3, `test_firmas.py` |
| Ray como plataforma (D19) | Un dispositivo por servidor con el mismo código | GCS punto único de falla; partición = sin servicio | `fallos.md` 12 y 13 |
