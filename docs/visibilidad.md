# Semántica de visibilidad y líneas de tiempo

Qué ve cada usuario, dónde, en qué orden y con qué garantías. Cubre la Entrega 1 y lo que agregó la Entrega 2: las visibilidades no listada y directa (D27), las líneas local y federada con paginación (D28), los bloqueos (D26) y las ediciones (D25). Las decisiones citadas (D1–D31) están en `decisiones.md`.

---

## 1. Conceptos

- **Seguidor aceptado:** quien tiene un seguimiento en estado `accepted` hacia el autor. Un seguimiento `pending` (solicitud a una cuenta protegida sin responder) **no cuenta como seguidor** para ningún efecto.
- **Cuenta protegida:** solo cambia **cómo se aceptan los seguidores** (con aprobación manual). No cambia la visibilidad de cada publicación, que la elige el autor al publicar.
- **Observador:** el usuario que mira una línea de tiempo. Las operaciones de lectura reciben `visto_por` (un usuario local) o `None` (anónimo). En la web con sesión (D29) lo pone la sesión, no el navegador.
- **Mencionado:** el actor de un `@usuario@dominio` escrito en el texto al publicar.
- **Bloqueo:** si A bloqueó a B (o B a A), ninguno ve lo del otro y no se pueden seguir (D26, sección 6).

---

## 2. Niveles de visibilidad

Cuatro niveles, como Mastodon. La Entrega 1 tenía los dos primeros de la tabla de abajo (pública y solo seguidores); la Entrega 2 agregó no listada y directa (D27).

| Visibilidad | ¿En el perfil del autor? | ¿En el inicio de...? | ¿En las líneas local y federada? | ¿Se puede republicar? | ¿A qué servidores se envía? | Prueba |
|---|---|---|---|---|---|---|
| **Pública** (`public`) | Sí, para cualquiera, incluido un anónimo | Los seguidores aceptados | **Sí** | Sí, por cualquiera que la vea | A cada servidor con al menos un seguidor aceptado del autor (una copia por servidor, D5) | `test_visibilidad.py` |
| **No listada** (`unlisted`) | Sí, para cualquiera | Los seguidores aceptados | **No** | Sí | Igual que una pública | `test_visibilidades_nuevas.py` |
| **Solo seguidores** (`followers`) | Solo para el autor y sus seguidores aceptados | Los seguidores aceptados | No | **No**, ni siquiera el autor | **Solo** a servidores con al menos un seguidor aceptado. Nunca a otros | `test_visibilidad.py`, `test_pendiente_solo_seguidores.py` |
| **Directa** (`direct`) | Solo para el autor y los **mencionados** | Los **mencionados** (no los seguidores) | No | No | **Solo** a los servidores de los mencionados, tengan o no seguidores del autor (D27) | `test_visibilidades_nuevas.py` |

**Regla de privacidad:** una publicación "solo seguidores" o "directa" nunca sale hacia un servidor que no tenga a quién mostrársela: uno con seguidores aceptados del autor, o con un mencionado, respectivamente. Se aplica **al enviar** (cálculo de destinos), **al pedirla** (`obtener_objeto` usa la misma regla) y **al leer** (filtro por observador). En el receptor solo la ven los seguidores aceptados, o los mencionados, no los demás usuarios de ese servidor. Una "directa" tiene que mencionar a alguien. Editarla no cambia su audiencia.

---

## 3. Línea de tiempo de inicio

Es la línea de un usuario local. Contiene:

1. Sus propias publicaciones (de cualquier visibilidad) y sus propias republicaciones.
2. Las publicaciones de quienes sigue con seguimiento **aceptado**, públicas y "solo seguidores".
3. Las republicaciones hechas por quienes sigue. Solo existen republicaciones de publicaciones públicas.

No contiene:
- Publicaciones de cuentas a las que el usuario solo tiene una **solicitud pendiente**.
- Publicaciones **eliminadas** (D13).
- Republicaciones cuyo original **todavía no llegó** a este servidor. Quedan en espera hasta tenerlo (D12).

---

## 4. Línea de tiempo de perfil

Muestra las publicaciones y republicaciones de un usuario, filtradas según quién mira:

| Observador | Ve las públicas | Ve las "solo seguidores" |
|---|---|---|
| El propio autor | Sí | Sí |
| Seguidor aceptado | Sí | Sí |
| Seguidor con solicitud pendiente | Sí | No |
| Usuario que no lo sigue | Sí | No |
| Anónimo (`visto_por=None`) | Sí | No |

**Perfil de un usuario remoto:** cada servidor solo muestra **lo que conoce**, es decir, las copias que recibió o pidió. No consulta el historial completo al servidor de origen. El perfil remoto puede estar incompleto: es una vista local y parcial, como la de cada participante en Conf. 5.

---

## 4 bis. Líneas local y federada (D28)

| Línea | Contiene | No contiene |
|---|---|---|
| **Local** | Las publicaciones **públicas** de los usuarios de este servidor | Republicaciones, no listadas, "solo seguidores", directas |
| **Federada** | Las publicaciones **públicas** que este servidor conoce, de cualquier servidor | Lo mismo que la local |

La federada no es "toda la red": es lo que llegó a este servidor porque alguno de sus usuarios sigue al autor (o lo pidió por una republicación). Como el perfil remoto, es una vista local y parcial. Las dos se filtran por bloqueos según quién mira.

---

## 5. Orden

- Ambas líneas se ordenan de la más reciente a la más antigua según la **hora de publicación en el servidor de origen** (`published`), con la URI como desempate (D9).
- Una republicación se ordena por la hora en que se **republicó**, no por la del original.
- Es un **orden de presentación**. La hora de pared no prueba qué ocurrió antes (Conf. 6). Las dependencias se garantizan con otros mecanismos (sección 7).
- Una publicación que llega tarde (por ejemplo, tras una desconexión o por reconciliación, D23) aparece en su lugar cronológico, no arriba de todo.
- Editar una publicación no cambia su lugar: se ordena por cuándo se publicó (D25).
- **Paginación (D28):** todas las líneas se piden por páginas. "Cargar más" pide lo que va **después** del último elemento mostrado (su clave de orden, el *cursor*), no "a partir del elemento 20": así, si mientras tanto llegan publicaciones nuevas arriba, la página siguiente no salta ni repite elementos. Una publicación que llega tarde con una hora vieja aparece en su lugar, que puede ser una página ya leída.

---

## 6. Casos particulares

| Situación | Comportamiento |
|---|---|
| **Empiezo a seguir a alguien** | Solo recibo sus publicaciones **nuevas**, desde que el seguimiento queda aceptado. No se trae el historial anterior; la interfaz lo avisa al seguir. |
| **Mi solicitud a una cuenta protegida está pendiente** | No recibo nada. Si después me acepta, solo recibo lo nuevo. |
| **Me rechazan la solicitud** | El seguimiento se borra. Puedo volver a pedirlo. |
| **Dejo de seguir** | Se quitan de mi inicio sus publicaciones y republicaciones. Lo que llegue después (entregas en vuelo) se descarta (D11). |
| **Dos personas que sigo republican lo mismo** | Salen **las dos** republicaciones, cada una con la etiqueta de quien la hizo y en su hora (D10). |
| **Alguien que sigo republica algo que ya vi** | Salen las dos: la original en su lugar y la republicación arriba, con la etiqueta "X republicó". Si la deshace, desaparece solo esa republicación (D10). |
| **Republico algo dos veces** | La segunda vez no tiene efecto (idempotente). |
| **Intento republicar algo "solo seguidores"** | Se rechaza, incluso si soy el autor. |
| **El autor elimina una publicación** | Desaparece del perfil y de todas las líneas de inicio, en su servidor y en los que la recibieron o pidieron. También desaparecen sus republicaciones (D13). En los otros servidores desaparece cuando llega el `Delete`, no al instante. |
| **Llega una republicación de algo que no tengo** | Se guarda en espera, se pide el original al origen y solo se muestra cuando el original llega (D12). |
| **El servidor del autor está desconectado** | Sigo viendo las copias que ya tenía. Sus publicaciones nuevas me llegan cuando vuelva (D14). |
| **Mi propio servidor está desconectado** | Puedo publicar y ver mi inicio local. Mis publicaciones salen cuando el servidor vuelva (D14). |
| **El autor edita una publicación** | Cambia el texto en todos los servidores que tienen copia, cuando llega el `Update`. Se marca "(editada)". Si dos ediciones llegan al revés, gana la de versión mayor; si llega después de eliminarla, no la resucita (D25). |
| **Bloqueo a alguien** | Se cortan los seguimientos en los dos sentidos. No veo lo que publica ni lo que republica, y no ve lo mío, en mi servidor ni en el suyo (le llega un `Block`). No nos podemos volver a seguir mientras dure (D26). |
| **Me bloquean** | Veo el perfil vacío con el aviso de que me bloquearon. Si intento seguir, se rechaza. |
| **Desbloqueo** | Podemos volver a seguirnos, pero los seguimientos cortados no vuelven solos. |
| **Escribo una "directa" que menciona a alguien de otro servidor** | Le llega solo a su servidor, y solo esa persona la ve allí, aunque ningún usuario de ese servidor me siga. |

---

## 7. Garantías de consistencia

El sistema es de **consistencia eventual** entre servidores (D4). Concretamente:

| Garantía | Qué asegura | Mecanismo |
|---|---|---|
| **Leer lo propio** (*read-your-writes*) local | El autor ve su publicación en su inicio y perfil inmediatamente. | Se inserta localmente antes de encolar las entregas. |
| **FIFO por origen** | Las actividades de un servidor llegan a cada destino en el orden en que se emitieron. Un `Delete` nunca adelanta a su `Create` del mismo origen; el *tombstone* cubre el caso del original pedido por *pull* (`fallos.md`, 3). | Cola FIFO por destino (D6), orden FIFO de Conf. 6. |
| **Causalidad de republicaciones** | Una republicación nunca se ve antes que su original. | Espera de dependencias (D12), consistencia causal de Conf. 6. |
| **Efecto exactamente una vez** | Una actividad reintentada no duplica nada. | *At-least-once* + deduplicación + idempotencia (D7), Conf. 4. |
| **Convergencia** | Tras una desconexión o un *crash*, el servidor que vuelve recibe lo que se perdió, incluido lo que pasó a *dead letter*, mientras siga en la ventana de retención del origen. Con el detector, en menos de un período del detector tras volver (`mediciones.md`, 2). | Reintentos (D6), detector de fallos (D22), reconciliación (D23, D30). |
| **Ediciones** | Todas las copias terminan con la misma versión, la mayor, y una eliminación gana sobre cualquier edición. | Versión del único escritor (D25), *tombstone* (D13). |

**Inconsistencias que el usuario puede observar** (y por qué son aceptables):

- **Retardo de propagación:** una publicación aparece en otros servidores después que en el de origen. Es el costo de no bloquear al autor (D4).
- **Eliminaciones no instantáneas:** una publicación borrada sigue visible en otro servidor hasta que llega el `Delete`.
- **Orden distinto entre servidores** para publicaciones independientes con horas muy cercanas. La consistencia causal permite que eventos concurrentes aparezcan en posiciones distintas (Conf. 6).
- **Perfiles remotos incompletos:** cada servidor muestra solo lo que conoce (sección 4).
- **Pérdida fuera de la ventana:** lo que un origen ya no retiene (más de 7 días o más de 1000 actividades hacia ese destino, D30) no se recupera; el receptor lo cuenta como perdido.
- **Ediciones no instantáneas:** como las eliminaciones, una edición se ve en otro servidor cuando llega el `Update`.

---

## 8. Límite de la privacidad

Una vez que una publicación "solo seguidores" llega a otro servidor, que la siga ocultando depende de que **ese servidor se comporte correctamente**. Ningún mecanismo de esta entrega impide que un servidor malicioso la muestre o no la borre (D13; falacia 8 de Conf. 1: no todos los nodos son iguales ni confiables). Mastodon tiene exactamente el mismo límite.
