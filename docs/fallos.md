# Cambios remotos, eliminaciones y desconexiones

Qué pasa en Blue Jay cuando algo sale mal entre servidores: qué hace el sistema, qué ve el usuario y cómo converge. Las secciones 1 a 9 vienen de la **Entrega 1**; las 10 a 16 son de la **Entrega 2**: *crashes* reales (D20, D21), partición y caída del nodo cabeza (D19), detector de fallos (D22), reconciliación (D23), firmas (D24) y ediciones (D25). Las decisiones citadas (D1–D31) están en `decisiones.md`; las conferencias, en la tabla de referencias de ese documento.

Cada escenario tiene una prueba con actores de Ray en `tests/federacion/` y, cuando la lógica es del núcleo, otra sin Ray en `tests/dominio/test_federacion_manual.py`.

---

## 0. Modelo de fallos

**Qué fallos se consideran.**
- **Servidor no disponible.** Se simula con `set_online(False)` (D14): los métodos federados (`inbox`, `obtener_objeto`, `obtener_actor`) fallan con `ServidorNoDisponible` y el entregador propio se pausa. Las operaciones locales siguen funcionando. Para quien llama, un servidor caído, lento o particionado se ve igual (Conf. 1 y 3): las tres situaciones llegan como un error o un *timeout*.
- **Actor muerto o reiniciado.** `RayActorError`. El directorio descarta la referencia en caché y la vuelve a resolver en el próximo intento (*stale reference*, Conf. 4; D16).
- **Destino desconocido.** `ServidorDesconocido`: no hay un actor registrado con ese dominio. Se trata como un error de transporte, porque el servidor puede aparecer más tarde.
- **Mensajes duplicados o desordenados.** La entrega es *at-least-once* (Conf. 4), así que puede haber duplicados. En Ray el orden por destino está garantizado (D6), pero el modelo no depende de eso: el núcleo tolera el desorden, como hará falta en la versión HTTP.
- **Mensajes defectuosos.** Una actividad que el receptor rechaza (`ActividadInvalida`) o que lo hace fallar de forma inesperada.

- **Suplantación.** Un proceso del clúster que llama a un `inbox` diciendo ser otro servidor. Lo frenan las firmas (D24, sección 16).

**Qué no se considera.** La pérdida del disco de un dispositivo (no hay réplicas) y un servidor malicioso que, firmando con su propia clave, miente sobre su propio contenido o no borra lo que recibió (límite de D13 y D26). En modo de un solo nodo el estado vive en memoria (D3) y matar un actor borra sus datos; en multinodo se persiste (D20, secciones 10 y 11).

**Clasificación de errores en el entregador** (`bluejay/ray_app/entregador.py`):

| Error | Ejemplo | Qué hace | Por qué |
|---|---|---|---|
| De transporte | `ServidorNoDisponible`, `RayActorError`, `ServidorDesconocido`, *timeout* | Reintenta con *backoff*; tras el máximo de intentos, *dead letter*. Si el detector ve caído al destino, no cuenta el intento y espera (D22) | No es culpa de la actividad: puede funcionar más tarde (Conf. 4) |
| Rechazo del receptor | `ActividadInvalida` (también una firma inválida, D24) | *Dead letter* directa, sin reintentos | Reintentar no la arregla: es una *poison pill* (Conf. 4) |
| Inesperado | cualquier otra excepción del receptor | *Dead letter* directa ("error inesperado") | Igual que una *poison pill*: si no, la cola de ese destino quedaría bloqueada |

**Valores** (`ConfigRay`): 6 intentos con esperas de 1, 2, 4, 8 y 16 s (31 s en total antes de rendirse), *timeout* de 2 s por llamada y cola de 1000 actividades por destino. En producción las esperas serían de minutos a horas (D6). Las pruebas usan valores más cortos (`config_pruebas`, `config_paciente`).

**Resumen de escenarios:**

| # | Escenario | Mecanismo | ¿Converge? | Prueba con Ray |
|---|---|---|---|---|
| 1 | Servidor destino caído | Cola por destino + reintentos (D6, D14) | Sí, al reconectar | `test_destino_caido.py`, `test_offline_reintento.py` |
| 2 | Reintentos agotados | *Dead letter* (D6) + reconciliación (D23) | Sí, desde la Entrega 2 (sección 14) | `test_reintentos_agotados.py` |
| 3 | `Delete` antes que `Create` | *Tombstone* (D13) | Sí | `test_delete_antes_que_create.py` |
| 4 | Actividad duplicada | Deduplicación + idempotencia (D7) | Sí | `test_actividad_duplicada.py` |
| 5 | `Announce` de algo desconocido, origen caído | Pendientes por dependencia + *pull* (D12) | Sí, al volver el origen | `test_announce_origen_caido.py`, `test_republicar_dependencia.py` |
| 6 | Solicitud pendiente y "solo seguidores" | Destinos y filtro por seguidor aceptado | — (no hay nada que converger) | `test_pendiente_solo_seguidores.py` |
| 7 | Dejar de seguir con entregas en vuelo | Decisión local en el receptor (D11) | Sí | `test_dejar_de_seguir_en_vuelo.py`, `test_dejar_de_seguir.py` |
| 8 | Actividad inválida (*poison pill*) | *Dead letter* sin reintentos (D6) | La cola sigue | `test_actividad_invalida.py`, `test_error_inesperado.py` |
| 9 | Cola llena | Cola acotada + *load shedding* (D6) | Sí por reconciliación, dentro de la ventana (D23, D30) | `test_cola_llena.py` |
| 10 | *Crash* de un servidor o de su dispositivo | SQLite + reinicio del actor (D20, D21) | Sí, cuando vuelve | `tests/multinodo/test_recuperacion.py`, `test_persistencia.py` |
| 11 | *Crash* entre guardar y entregar | *Outbox* transaccional (D20) + deduplicación (D7) | Sí | `tests/multinodo/test_persistencia.py` |
| 12 | Partición de un trabajador | Plano de control de Ray (D19) | Sí, al volver la red; el lado aislado queda sin servicio | Manual, en los dispositivos (`despliegue.md`) |
| 13 | Caída del nodo cabeza | — | **No**: cae todo el clúster | Manual |
| 14 | Lo perdido se recupera | Números de secuencia + reconciliación (D23) | Sí, dentro de la ventana (D30) | `test_reconciliacion.py`, `test_reintentos_agotados.py` |
| 15 | Destino caído con detector | Sospecha y encarnación (D22) | Sí, en menos de un período del detector | `test_detector.py` |
| 16 | Firma inválida o ausente | Ed25519 (D24) | — (se rechaza) | `test_firmas.py` |
| 17 | Edición concurrente con eliminación o fuera de orden | Versión + *tombstone* (D25) | Sí | `tests/dominio/test_edicion.py` |

---

## 1. Servidor destino caído

**Escenario.** Ana (alpha) y Caro (gamma) siguen a Beto (beta). Gamma se desconecta y Beto publica.

**Qué pasa.**
1. `publicar` responde de inmediato en beta: encola una entrega por servidor destino (D4, D5) y no espera a nadie.
2. La entrega hacia alpha sale enseguida. La de gamma falla con `ServidorNoDisponible`, que es un error de transporte. El entregador de beta suma un intento y espera antes de volver a probar (1, 2, 4… s).
3. Cada destino tiene su propia cola y su propio bucle (D6). Que gamma esté caído no demora la entrega a alpha. El bloqueo de cabeza de línea (Conf. 2) queda **acotado a gamma**, y no cuesta nada: los demás mensajes para gamma también fallarían.
4. Cuando gamma vuelve (`set_online(True)`), el próximo reintento entra y la cola hacia gamma se vacía **en orden**.

**Qué ve el usuario.**
- Beto publica sin notar nada.
- Ana ve la publicación al instante.
- Caro no la ve mientras gamma está desconectado. Su servidor sigue funcionando para lo local: puede leer su inicio y publicar, y lo que publica queda en la cola pausada de gamma (D14).
- Al reconectarse, la publicación aparece en el inicio de Caro, en su lugar cronológico según la hora de origen (D9), no arriba de todo como si fuera nueva.

**Cómo converge.** Sin intervención, siempre que gamma vuelva antes de agotar los reintentos (31 s con la configuración de la demo). Es la reconciliación de Conf. 5: durante la partición cada lado funciona con lo que tiene, y al reconectarse se intercambian las novedades pendientes. La cola de salida hace de *buffer*, como un broker (Conf. 2 y 4). Es una elección **AP** (CAP, Conf. 1): Blue Jay sigue disponible y acepta que gamma esté desactualizado un rato.

**Prueba.** `test_destino_caido.py` comprueba que alpha la recibe mientras gamma está caído, que la entrega hacia gamma se reintenta y que, al reconectar, Caro la ve sin *dead letters*. `test_offline_reintento.py` hace lo mismo con un `Follow`.

---

## 2. Reintentos agotados (*dead letter*)

**Escenario.** Gamma está desconectado más tiempo que el total de los reintentos.

**Qué pasa.** Tras el sexto intento fallido, el entregador de beta saca la actividad de la cola y la guarda en *dead letter* con el motivo `máximo de intentos agotado (...)`. La cola hacia gamma queda libre: lo próximo que Beto publique se entrega normalmente cuando gamma vuelva.

El contador de intentos es **de cada actividad**, no del destino. Cuando la cabeza va a *dead letter*, la siguiente empieza su propio calendario desde cero. Con un corte largo se pierde **una actividad cada 31 s**, no toda la cola. Con 40 s de corte y 5 publicaciones encoladas, se pierde 1 y llegan 4 (`docs/mediciones.md`, 2).

Rendirse es una decisión deliberada. Reintentar para siempre haría crecer la memoria sin límite si gamma no vuelve nunca (cola ilimitada = anti-patrón, Conf. 3). Además, un *timeout* no dice si el destino cayó o solo está lento (Conf. 4): en algún momento hay que dejar de esperar.

**Qué ve el usuario.**
- Caro **nunca** ve esa publicación, ni siquiera cuando gamma se reconecta. Sí ve las siguientes.
- La publicación sigue existiendo en beta: el perfil de Beto la muestra a quien lo mire desde beta.
- Beto no recibe ningún aviso. La *dead letter* solo se observa con `transporte()` (administración y pruebas).

**Qué se pierde según el tipo de actividad.** Es la parte más delicada, porque no todas las pérdidas son iguales:

| Actividad perdida | Efecto | ¿Grave? |
|---|---|---|
| `Create` | La publicación falta en el destino | Leve: falta contenido, pero lo que se muestra es correcto |
| `Announce` | La republicación falta en el destino | Leve |
| `Follow` | El seguidor queda en `pending` para siempre en su servidor | Hay que volver a intentar a mano (dejar de seguir y seguir de nuevo) |
| `Accept` | Igual: el seguidor queda en `pending`, pero el seguido ya lo cuenta como aceptado y le entrega | Divergencia entre los dos servidores |
| `Undo(Follow)` | El seguido sigue entregando al servidor del exseguidor | Leve: el receptor lo descarta (sección 7). Es tráfico de más |
| `Delete` | **La copia sigue visible en el destino** | Grave para la privacidad: lo eliminado no desaparece |

**Cómo se resolvió en la Entrega 2.** Con *push-pull* (Conf. 5): cada actividad lleva su número en la secuencia hacia su destino; gamma detecta el hueco (o reconcilia al reconectarse) y beta le reenvía lo que retiene (D23, sección 14). Eso cubre todas las filas de la tabla, incluido el `Delete`. Además, con el detector (D22) un destino que se sabe caído ya no agota sus reintentos (sección 15).

**Prueba.** `test_reintentos_agotados.py` comprueba que la entrega termina en *dead letter* con el motivo correcto, que la publicación sigue en el perfil de Beto, que la siguiente llega y que, con ella, gamma ve el hueco y recupera la perdida en su lugar cronológico.

---

## 3. `Delete` antes que `Create`

**Escenario.** Alpha recibe el `Delete` de una publicación de Beto antes que su `Create`.

**¿Cuándo puede pasar?** Entre dos servidores no pasa en el camino normal: la cola FIFO por destino (D6) entrega las actividades de beta a alpha en el orden en que se generaron (FIFO por emisor, Conf. 6). Pero el núcleo no puede depender de eso:
- **El original pedido por *pull*** (D12). Gamma pide a beta un original con `obtener_objeto`. Beta lo sirve y anota a gamma como destino del `Delete`. Si Beto lo elimina enseguida, el `Delete` puede llegar al `inbox` de gamma mientras gamma todavía espera la respuesta: el actor es asíncrono y atiende otras llamadas durante un `await` (D17).
- **La versión HTTP.** Dos peticiones concurrentes no tienen orden garantizado (Conf. 4).

**Qué pasa.** El `Delete` de una publicación desconocida no falla: borra lo que haya (nada) y deja un ***tombstone*** con la URI (D13). Cuando llega el `Create`, el *tombstone* hace que se ignore. Funciona como el número de encarnación de SWIM (Conf. 5): la noticia más nueva (la eliminación) gana sobre una más vieja que llega tarde. En el caso del *pull*, `recibir_objeto` revisa los *tombstones* al volver del `await` (D17), así que el original tampoco entra.

**Qué ve el usuario.** Ana no ve la publicación en ningún momento, ni siquiera por un instante.

**Cómo converge.** De inmediato. El resultado es el mismo que con el orden correcto: los dos servidores coinciden en que la publicación no existe.

**Costo.** Los *tombstones* no se borran nunca en esta entrega. Crecen con el número de eliminaciones. En la entrega final tendrían una ventana de tiempo mayor que el reintento más largo posible.

**Prueba.** `test_delete_antes_que_create.py` entrega a mano, directo al `inbox` de alpha, el `Delete` y después el `Create` (más un reintento del `Create`). Hay que hacerlo a mano porque el entregador nunca las invierte.

---

## 4. Actividad duplicada

**Escenario.** Alpha recibe dos veces el mismo `Create`.

**¿Cuándo puede pasar?** La entrega es *at-least-once* (D6): si el *timeout* del entregador vence **después** de que alpha procesó la actividad, el entregador no puede saber que llegó (se perdió el "ACK", Conf. 4) y la reintenta. También pasa si el mismo contenido llega por dos caminos.

**Qué pasa.** Hay dos defensas (D7):
1. **Deduplicación por ID de actividad.** Alpha guarda los IDs procesados. Un ID repetido se responde como éxito, sin volver a ejecutarse. Hay que responder éxito: si se respondiera error, el emisor reintentaría para siempre.
2. **Handlers idempotentes.** Un `Create` con otro ID pero de una publicación que ya existe no crea otra copia. Esto cubre el caso en que el registro de IDs no es suficiente (por ejemplo, si se perdiera al reiniciar el actor, D3).

*Exactly-once* no es una propiedad de la red: se construye con *at-least-once* más idempotencia y deduplicación en el receptor (Conf. 4).

**Qué ve el usuario.** La publicación aparece una sola vez.

**Prueba.** `test_actividad_duplicada.py` entrega el mismo `Create` dos veces (el contador de actividades procesadas no cambia la segunda vez) y una tercera con otro ID para la misma publicación.

---

## 5. `Announce` de una publicación desconocida

**Escenario.** Caro (gamma) sigue a Ana (alpha), pero no a Beto (beta). Ana republica una publicación de Beto. Gamma nunca recibió el original, y además beta está desconectado.

**Qué pasa** (D12).
1. Gamma **acepta** el `Announce`: le confirma la entrega a alpha y lo guarda en **pendientes por dependencia**. Rechazarlo para que alpha reintente trabaría toda la cola de alpha hacia gamma por culpa de un tercero (D6).
2. Gamma le pide el original a beta con `obtener_objeto` (*pull*, Conf. 5). Beta no responde, así que gamma reintenta con *backoff*, cada original por separado, sin frenar a los demás.
3. Mientras tanto, lo demás que alpha le entrega a gamma sigue pasando: la dependencia pendiente no bloquea la cola.
4. Cuando beta vuelve, gamma obtiene el original, lo guarda y solo entonces la republicación entra al inicio de Caro.

**Qué ve el usuario.**
- Mientras falta el original, Caro **no ve la republicación**, pero sí lo demás que publica Ana.
- Cuando llega el original, la republicación aparece con la etiqueta "republicado por Ana".
- Nunca ve una republicación "vacía" o de algo que no puede leer. Es la garantía causal "el original antes que la republicación" (Conf. 6): el protocolo la cumple con **espera y almacenamiento temporal**, no con marcas de tiempo.

**Casos borde.**
- **Ana deshace la republicación mientras gamma espera:** el `Undo` saca la dependencia de pendientes. Si el original llega después, nadie lo espera y se descarta (verificar de nuevo al volver del `await`, D17).
- **Beto elimina el original mientras gamma espera:** beta responde con un `Tombstone` y gamma abandona la dependencia.
- **El original es "solo seguidores" o no existe:** beta responde `None` y gamma abandona la dependencia.
- **Beta no vuelve antes de agotar los reintentos:** gamma abandona la dependencia y la republicación no se muestra nunca. Es la misma pérdida de la sección 2, pero nunca muestra algo incorrecto.

**Prueba.** `test_announce_origen_caido.py` comprueba que gamma queda con una dependencia pendiente, que lo que Ana publica mientras tanto llega igual, y que al volver beta la republicación aparece y la dependencia se libera. `test_republicar_dependencia.py` cubre el caso con beta conectado. Los casos borde están en `test_federacion_manual.py`.

---

## 6. Solicitud de seguimiento pendiente y publicación "solo seguidores"

**Escenario.** Ana (alpha) pide seguir a Bea (beta), que tiene la cuenta protegida. Mientras la solicitud está pendiente, Bea publica una publicación "solo seguidores" y una pública.

**Qué pasa.** Un seguimiento `pending` no cuenta como seguidor para nada (`visibilidad.md`, 1). La privacidad se aplica dos veces:
- **Al enviar:** los destinos de una publicación de Bea son los servidores con al menos un seguidor **aceptado** de Bea (D5). Alpha no tiene ninguno, así que no se le envía nada, ni siquiera la pública.
- **Al leer:** aunque alpha tuviera la publicación (porque otro usuario de alpha sí sigue a Bea), el inicio de Ana solo incluye publicaciones de cuentas que ella sigue con seguimiento aceptado, y el perfil se filtra por observador.

**Qué ve el usuario.**
- Ana no ve nada de Bea, ni en su inicio ni en el perfil de Bea consultado desde alpha.
- Cuando Bea acepta, Ana empieza a recibir **solo lo publicado después**. No se rellena el historial (D11, `visibilidad.md`).

**Prueba.** `test_pendiente_solo_seguidores.py`. Para comprobar que "no llegó nada" sin esperar un tiempo arbitrario se usa el orden FIFO por destino como barrera: después de aceptar, Bea publica otra cosa. Cuando esa llega a alpha, cualquier entrega anterior ya habría llegado, y el inicio de Ana contiene solo esa última.

---

## 7. Dejar de seguir con entregas en vuelo

**Escenario.** Alpha está desconectado cuando Beto publica, así que el `Create` queda reintentándose en la cola de beta. Mientras tanto Ana deja de seguir a Beto: es una operación local y funciona aunque alpha esté desconectado (D14). Su `Undo(Follow)` queda en la cola pausada de alpha. Al reconectarse, las dos actividades se cruzan.

**Qué pasa.** Hay dos órdenes posibles:
- El `Create` llega a alpha antes de que el `Undo` llegue a beta.
- El `Undo` llega a beta antes, y beta ya no tiene a quién enviar en alpha (aunque el `Create` ya estaba encolado).

En los dos casos alpha decide con **su estado local**: el efecto de dejar de seguir fue inmediato en alpha (D11), así que una publicación de Beto que llega después no entra al inicio de Ana. La decisión no depende de qué servidor se entere primero. Esto es "capturar → liberar → llamar → **verificar**" (Conf. 3; D17): el estado en el que se tomó la decisión de enviar ya no vale cuando el mensaje llega, y el receptor vuelve a verificar.

Si la publicación es pública, alpha guarda una copia que nadie ve. Si es "solo seguidores", no la guarda (`visibilidad.md`).

**Qué ve el usuario.** Al dejar de seguir, las publicaciones de Beto desaparecen del inicio de Ana de inmediato, y no reaparecen con las entregas atrasadas.

**Cómo converge.** Cuando el `Undo(Follow)` llega a beta, Beto deja de tener a Ana como seguidora y beta deja de enviarle. Si el `Undo` se perdiera (sección 2), beta seguiría enviando a alpha y alpha seguiría descartando: es tráfico de más, pero no un error visible.

**Prueba.** `test_dejar_de_seguir_en_vuelo.py` arma el escenario con entregas que de verdad están en vuelo (alpha desconectado). `test_dejar_de_seguir.py` cubre el caso normal.

---

## 8. Actividad inválida (*poison pill*)

**Escenario.** Alpha envía un `Follow` a `@ghost@beta.local`, un usuario que no existe. Detrás, en la misma cola, va un `Follow` válido a Beto.

**Qué pasa.** Beta lo rechaza con `ActividadInvalida`. El entregador de alpha lo manda **directo** a *dead letter*, sin reintentos, y sigue con el siguiente. Si se reintentara, fallaría siempre y trabaría la cola de alpha hacia beta: un mensaje defectuoso con reintento infinito detiene los mensajes válidos (*poison pill*, Conf. 4). La *dead letter* es la cola de cuarentena que rompe ese ciclo y deja el mensaje disponible para diagnosticarlo (Conf. 4).

Lo mismo pasa con un error inesperado del receptor (un fallo interno al procesar): se trata como una *poison pill*, porque reintentar no lo arregla. Si el entregador no lo capturara, el bucle de ese destino moriría con la actividad en la cabeza y la cola quedaría bloqueada para siempre.

Otros motivos de rechazo: una actividad sin firma o con una firma que no verifica (D24, sección 16), una cuyo `actor` no pertenece al dominio que la entrega (D15), un `Delete` de una publicación ajena, un `Announce` de una publicación "solo seguidores" o campos obligatorios faltantes.

**Qué ve el usuario.** El seguimiento a `ghost` queda en `pending` en alpha (no llega ningún `Accept`). El seguimiento a Beto funciona normalmente.

**Prueba.** `test_actividad_invalida.py` comprueba la *dead letter* sin reintentos y que el `Follow` válido que iba detrás llega. `test_error_inesperado.py` hace lo mismo con un receptor que falla de forma inesperada.

---

## 9. Cola llena

**Escenario.** Un destino lleva mucho tiempo sin responder y hay más de 1000 actividades pendientes hacia él.

**Qué pasa.** La cola por destino está **acotada** (D6). Cuando se llena, las actividades nuevas para ese destino van a *dead letter* con el motivo "cola llena". Se descartan las nuevas, no las viejas, para no romper el orden de lo que ya está en la cola. El usuario que publica no se bloquea: bloquearlo lo haría depender de un servidor remoto (acoplamiento síncrono, D4).

Es *load shedding*. Una cola sin límite es un anti-patrón: se acumula en memoria hasta que el sistema muere. La alternativa es rechazar de forma explícita (*backpressure*) o descartar (Conf. 3 y 4).

**Qué ve el usuario.** Lo mismo que en la sección 2: lo descartado nunca llega a ese destino. Los demás destinos no se ven afectados.

**Memoria.** Lo pendiente está acotado: como mucho 1000 actividades por destino.

**Prueba.** `test_cola_llena.py` (con una cola de 5): con la cola pausada, de 7 publicaciones quedan 5 pendientes y 2 en *dead letter* con "cola llena".

---

## 10. *Crash* de un servidor

**Escenario.** Se apaga el dispositivo de epsilon con dos publicaciones de Eva todavía sin entregar a alpha, donde Ana la sigue.

**Qué pasa.**
1. El GCS da el nodo por muerto. Los actores de epsilon quedan esperando: ningún otro nodo ofrece su recurso (D19).
2. Para los demás es la sección 1: las entregas hacia epsilon fallan con `RayActorError` y se reintentan. Alpha sigue atendiendo a Ana.
3. Cuando el dispositivo se une otra vez con el mismo recurso, Ray reinicia sus actores ahí. El servidor carga su base y reenvía su *outbox*. No hace falta ejecutar `bluejay.nodo`, salvo para volver a abrir la web.

**Qué ve el usuario.** Eva no puede usar su servidor mientras está apagado. Al volver, encuentra todo lo que se le había confirmado. Ana recibe entonces las dos publicaciones.

**Cómo converge.** Lo que **sale** de epsilon no se pierde. Lo que **va hacia** epsilon espera en la cola del remitente: a los tres *pings* fallidos el detector de los demás marca caído a epsilon y deja de gastar intentos (D22, sección 15). Si algo igual se pierde en el camino, epsilon lo pide al volver (D23, sección 14).

**Prueba.** `test_recuperacion.py` quita el nodo sin apagado ordenado y lo vuelve a agregar. `test_persistencia.py` mata solo los actores.

---

## 11. *Crash* entre guardar y entregar

**Escenario.** Beto publica, beta guarda y responde, y algún proceso muere antes de que la entrega llegue a alpha.

**Qué pasa.** La publicación y su entrega se guardaron en la misma transacción (D20): están las dos o ninguna.

| Qué muere | Cómo se recupera |
|---|---|
| Servidor y entregador | El servidor carga el *outbox* y se lo pasa entero al entregador nuevo |
| Solo el servidor | El entregador sigue entregando; al volver el servidor, le dice hasta qué `id` ya tiene y confirma lo terminado |
| Solo el entregador | El servidor nota en 1 s que el entregador no tiene nada y le reenvía lo no confirmado |
| Después de entregar y antes de confirmar | Se entrega dos veces; el receptor descarta la segunda (D7) |

Si el *crash* ocurre **antes** de guardar, el usuario no recibió confirmación y la publicación no existe en ningún lado.

**Qué ve el usuario.** Ana ve las publicaciones en orden y una sola vez.

**Prueba.** `test_entregas_pendientes_llegan_en_orden_y_una_vez` cubre las tres primeras filas. La última es la sección 4, y `test_serializacion.py` comprueba que la deduplicación sobrevive a guardar y cargar.

---

## 12. Partición de un trabajador

**Escenario.** Se corta el wifi del dispositivo de beta durante unos segundos.

**Qué pasa.**
1. Ray deja de recibir los latidos del nodo de beta y, tras su propio *timeout*, el GCS lo da por muerto. Sus actores quedan "reiniciándose" hasta que vuelva un nodo con `bluejay_beta` (D19, D21).
2. Para alpha y gamma, beta se ve caída: el detector la marca así (D22) y lo que le envían espera sin gastar intentos.
3. **Beta queda sin servicio aunque su equipo funcione**: su web no puede hablar con un actor que Ray considera muerto.
4. Al volver la red, el nodo se reconecta (o hay que volver a unirlo con `ray start`); Ray reinicia los actores con su estado (D21), y los demás reconcilian con beta al verla con una encarnación nueva (D22, D23).

**Qué ve el usuario.** Los de alpha y gamma, nada raro. Los de beta, un error en la web mientras dura el corte.

**Por qué.** La federación es AP, pero el plano de control de Ray no (`compromisos.md`, 1). En una federación sobre HTTP, beta seguiría atendiendo a sus usuarios durante la partición.

**Prueba.** Manual, en los dispositivos reales (guion de la demo, paso 9). El reinicio con estado está probado en `tests/multinodo/test_recuperacion.py`.

---

## 13. Caída del nodo cabeza

**Escenario.** Se apaga el dispositivo 1, que tiene el GCS.

**Qué pasa.** Se pierde el plano de control: ningún actor se puede resolver por nombre ni reiniciar. **Todo el clúster deja de funcionar**, no solo `alpha.local`. El estado de cada servidor queda en su disco (D20): al volver a formar el clúster y ejecutar `bluejay.nodo` en cada dispositivo, cada servidor carga lo suyo.

**Por qué no se resolvió.** Ray admite tolerancia a fallos del GCS con un Redis externo, pero eso solo mueve el punto único a otro lado. La solución de fondo es no tener plano de control central (federación por HTTP, Etapa N, opcional). En la demo, el nodo cabeza va en el equipo más estable y los fallos se provocan en los trabajadores.

---

## 14. Lo perdido se recupera: reconciliación

**Escenario.** Ana (alpha) sigue a Beto. Alpha se desconecta y Beto elimina una publicación que alpha ya tenía. El `Delete` agota sus reintentos y va a *dead letter*.

**Qué pasa.**
1. Beta había numerado el `Delete` en su secuencia hacia alpha y lo había guardado en `enviadas` (D23).
2. Al reconectarse, alpha reconcilia con todos sus pares: le dice a beta hasta qué número recibió todo seguido.
3. Beta vuelve a poner en su *outbox* lo retenido después de ese número, con su número y su firma de siempre. El `Delete` llega y alpha borra la publicación.
4. Sin reconexión de por medio, basta con que llegue cualquier actividad posterior de beta: alpha ve el **hueco** y pide lo que falta. Y si no llega nada más, la ronda periódica (cada 10 s) lo cubre.

**Fuera de la ventana.** Beta retiene hasta 1000 actividades por destino y hasta 7 días (D30). Si lo pedido ya no está, beta informa desde qué número retiene; alpha da lo anterior por perdido, lo cuenta y lo muestra en Configuración.

**Prueba.** `test_reconciliacion.py`: un `Delete` perdido se recupera al volver, un hueco se pide solo, y con una retención de 1 se recupera la última y se informan dos pérdidas.

---

## 15. Destino caído con detector de fallos

**Escenario.** Gamma se cae. Beta sigue publicando.

**Qué pasa.** El detector de beta hace *ping* a gamma cada segundo: al primer fallo la marca **sospechosa** y al tercero, **caída** (D22). Desde ahí, el entregador de beta no cuenta los intentos fallidos hacia gamma y su cola espera: nada va a *dead letter* por reintentos agotados, dure lo que dure el corte (la cola sigue acotada). Cuando gamma responde de nuevo (o con una encarnación nueva, si se reinició), el entregador se despierta en el acto y gamma reconcilia con beta.

**Qué ve el usuario.** En la pantalla Configuración de beta, gamma pasa a "sospechoso" y a "caído", y vuelve a "vivo". Caro recibe todo al volver.

**Números.** Con detector, la convergencia tras la reconexión quedó por debajo de 1 s para cortes de 5 a 40 s, sin pérdidas; con solo reintentos, entre 2 y 11 s y una pérdida a los 40 s (`mediciones.md`, sección 2).

**Prueba.** `test_detector.py`: con gamma caída, una publicación espera con 0 intentos mucho más que todo el calendario de reintentos, y llega al volver.

---

## 16. Firma inválida o ausente

**Escenario.** Un proceso del clúster llama al `inbox` de alpha diciendo ser beta: sin firma, o firmando con otra clave, o reutilizando una firma de beta hecha para otro destino o con otro número.

**Qué pasa.** Alpha verifica la firma con la clave pública de beta (en caché, o pidiéndosela por nombre). Si no verifica, la pide de nuevo una vez (por si beta rotó su clave) y, si sigue sin verificar, rechaza la actividad con `ActividadInvalida`: no se aplica nada (D24).

**Prueba.** `test_firmas.py`: sin firma, con firma de otra clave, con firma para otro destino, un `Undo(Follow)` falso que intenta cortar un seguimiento, y la rotación de la clave de beta.

---

## 17. Edición concurrente con eliminación, o ediciones fuera de orden

**Escenario.** Beto edita una publicación y enseguida la elimina; o edita dos veces y las ediciones llegan al revés (por ejemplo, una recuperada por reconciliación).

**Qué pasa.** Cada edición lleva la versión que pone el origen, y el receptor solo aplica una versión mayor que la que tiene (D25). El *tombstone* gana sobre cualquier edición: un `Update` atrasado no resucita lo eliminado. Un `Update` de algo que el receptor no tenía vale como `Create`.

**Prueba.** `tests/dominio/test_edicion.py`.

---

## 18. Limitaciones conocidas

- **El nodo cabeza es un punto único de falla** y **una partición deja sin servicio al lado aislado** (secciones 12 y 13). Son del plano de control de Ray, no de la federación.
- **Lo que sale de la ventana de retención no vuelve** (D30): un servidor que estuvo fuera más de 7 días, o que se perdió más de 1000 actividades de un origen, recupera solo lo retenido.
- **Las *dead letters* no se persisten:** si el entregador se reinicia, se pierde la lista (no lo que contenía, que sigue en `enviadas` para reconciliar).
- **En modo de un solo nodo el estado vive en memoria** (D3): `bluejay.web` y la demo no persisten. Solo lo hace `bluejay.nodo` (D20).
- **Si se rompe el disco de un dispositivo, se pierde su servidor**: no hay réplicas.
- **Un bloqueo no borra en el otro servidor** lo que ya recibió (D26).
- **El autor no se entera** de que una entrega se perdió fuera de la ventana; lo ve el administrador en Configuración del receptor.
