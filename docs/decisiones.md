# Decisiones de diseño

Registro de las decisiones de Blue Jay en formato ADR (*Architecture Decision Record*): contexto, decisión, alternativas descartadas y consecuencias. D1 a D18 son de la **Entrega 1 (versión con Ray, un nodo)**; D19 a D31, de la **Entrega 2 (distribuida, un servidor por dispositivo)**. D32 ("me gusta" federado) quedó sin implementar: D18 sigue vigente.

Cada decisión se justifica con los conceptos de las conferencias del curso:

| Ref. | Conferencia |
|---|---|
| Conf. 1 | Introducción: falacias, CAP, objetivos de diseño, Ray como andamiaje |
| Conf. 2 | Arquitecturas y middleware: seis dimensiones, estilos, Ray |
| Conf. 3 | El nodo y sus fronteras: concurrencia, vivacidad, colas acotadas, dominio de fallo |
| Conf. 4 | Comunicación: paradigmas, semánticas de entrega, idempotencia, mensajería |
| Conf. 5 | Comunicación II: diseminación, gossip, membresía |
| Conf. 6 | Tiempo, eventos y causalidad: relojes físicos y lógicos, órdenes de entrega |

**Estado:** todas aceptadas. Las que la Entrega 2 cambió llevan al principio una nota "Reemplazada por DX" o "Ampliada por DX":

| Decisión | Qué pasó en la Entrega 2 |
|---|---|
| D1. Un actor por servidor | Ampliada por D19: un actor por servidor **y un dispositivo por servidor** |
| D3. Estado en memoria | Reemplazada por D20 (SQLite) en multinodo |
| D6. Cola con reintentos y *dead letter* | Ampliada por D22 (no gasta intentos con un destino caído) y D23 (lo que va a *dead letter* se recupera) |
| D7. Deduplicación | Ampliada por D30 (ventana de retención) |
| D13. *Tombstones* | Ampliada por D25 (el *tombstone* gana sobre una edición) y D30 (se podan) |
| D15. Sin autenticación | Reemplazada por D24 (firmas) y D29 (sesiones) |

---

## D1. Un actor de Ray por servidor federado

> **Ampliada por D19:** en la Entrega 2 cada actor vive en su propio dispositivo, así que la independencia de fallos pasa de lógica a física.

**Contexto.** El enunciado pide servidores *administrados de forma independiente*, es decir, escalabilidad administrativa: sin autoridad única ni configuración global (Conf. 1). La Entrega 1 debe construirse con Ray, que ofrece dos unidades de ejecución: *tasks* sin estado y *actors* con estado aislado en memoria propia (Conf. 2). Cada servidor tiene estado (usuarios, publicaciones, seguimientos) que debe pertenecerle solo a él.

**Decisión.** Cada servidor (`alpha.local`, `beta.local`, `gamma.local`) es un **actor de Ray con nombre**, `ServidorActor`, con su estado privado. Los servidores no comparten memoria: solo intercambian mensajes (actividades).

**Alternativas.**
- *Tasks + almacén externo* (Redis): es el patrón "microservicio con estado" (Conf. 4). Agrega un componente más y una dependencia de su disponibilidad (Conf. 2, enfoque "servicio").
- *Un único actor para todos los servidores:* sería un sistema centralizado y rompería la independencia que pide el enunciado.
- *Procesos separados comunicados por HTTP:* es la entrega final; para la Entrega 1 se pide Ray.

**Consecuencias.**
- Es una arquitectura **shared-nothing**: el estado tiene un propietario y los demás le envían comandos. Es "exclusión por diseño" y no "por contención" (Conf. 3), así que no hacen falta *locks*.
- Ray serializa las llamadas a un actor, lo que evita *data races* dentro de un servidor (Conf. 2). Las carreras lógicas siguen siendo posibles (ver D17).
- Se respeta el anti-patrón "Actors para todo" (Conf. 2): solo son actores los componentes que mantienen estado (servidor y entregador).
- Ray funciona como **middleware** (Conf. 1 y 2): resuelve descubrimiento, *scheduling* y transporte. Lo usamos como "andamiaje temporal" (Conf. 1): primero se usa, después se reemplaza por HTTP.
- **Limitación:** si todos los actores corren en una sola máquina, comparten un **único dominio de fallo** (Conf. 3): si cae la máquina, caen los tres servidores. La independencia es lógica, no física. La tarea opcional F.3 (clúster con un nodo por servidor) la convierte en física.

---

## D2. Separar el dominio del transporte

**Contexto.** La arquitectura define los límites de fallo y los contratos antes del código, y cambiarla en etapas avanzadas cuesta reescrituras (Conf. 2). Sabemos de antemano que el transporte cambiará de Ray a HTTP. Además, un middleware que oculta toda la complejidad viola la "ley de las abstracciones permeables" (Conf. 2).

**Decisión.** Toda la lógica (publicar, seguir, visibilidad, líneas de tiempo, procesamiento de actividades) vive en un **núcleo de Python puro** (`bluejay/dominio/`) que no importa Ray. El núcleo no envía nada: **devuelve la lista de entregas** (`[(dominio_destino, actividad), ...]`) y el actor se encarga de transportarlas.

**Alternativas.** Escribir la lógica directamente en los actores. Es más rápido al principio, pero acopla el diseño a Ray y obliga a reescribir para la entrega final.

**Consecuencias.**
- El **contrato** entre servidores son las actividades (formato inspirado en ActivityPub), no los métodos de Ray. Esto favorece la **apertura** (Conf. 1): interfaces y formatos estándar.
- El núcleo se prueba sin levantar Ray (pruebas rápidas y deterministas).
- Los fallos de red no quedan ocultos: el núcleo los recibe como resultado de las entregas, no como excepciones invisibles.

---

## D3. Estado en memoria dentro de cada actor

> **Reemplazada por D20** en el despliegue multinodo (Entrega 2). Sigue vigente para la demo y las mediciones en un solo nodo.

**Contexto.** Ray no es una base de datos: los objetos viven en memoria y no sirven para persistencia a largo plazo (Conf. 2). Un proceso puede morir en cualquier punto sin código de limpieza (*crash-stop*, Conf. 3).

**Decisión.** En la Entrega 1 el estado de cada servidor vive en la memoria de su actor. La persistencia con SQLite por servidor queda como tarea opcional (F.2).

**Alternativas.** SQLite desde el principio: agrega trabajo que no es el foco de la entrega. Postgres por servidor: es el plan de la entrega final.

**Consecuencias.**
- Si un actor muere, pierde su estado. Por eso las desconexiones se simulan con un **modo offline** (D14) y no matando el actor.
- Si un actor se reinicia, las referencias que otros tenían a él quedan inválidas (*stale reference*, Conf. 4). El directorio debe volver a resolverlas (D16).
- El registro de actividades procesadas (D7) también se pierde con el actor; ver las consecuencias de D7.

---

## D4. Propagación por *push* asíncrono

**Contexto.** La comunicación puede ser síncrona o asíncrona, y transitoria o persistente (Conf. 4). La síncrona y transitoria es simple pero frágil: el retardo de un servicio se propaga **en cascada** a los demás (Conf. 2 y 4), y separar componentes por red manteniendo un acoplamiento síncrono es el anti-patrón del **monolito distribuido** (Conf. 2). En la diseminación existen tres modalidades: *push*, *pull* y *push-pull* (Conf. 5).

**Decisión.** Cuando un usuario publica, su servidor responde de inmediato y **encola** la actividad para cada servidor destino. El `EntregadorActor` la entrega después al inbox remoto (*push*). Es comunicación **asíncrona y persistente** mientras el actor vive: la cola de salida funciona como el *buffer* de un broker (Conf. 2).

**Alternativas.**
- *Push síncrono* (publicar espera a todos los destinos): si `gamma` está caído, publicar en `beta` falla o se bloquea. Es acoplamiento temporal y monolito distribuido.
- *Pull* (cada servidor consulta periódicamente a los demás): el retardo depende del periodo de consulta y hay que consultar aunque no haya novedades.
- *Gossip* entre servidores (Conf. 5): sirve cuando el grupo es grande, cambiante y cada nodo solo conoce una vista parcial. Aquí los destinatarios están **definidos por el grafo de seguimiento** y el emisor los conoce, así que el envío directo es más simple y no repite mensajes.
- *Push-pull* (push normal + pull para reconciliar tras una partición): queda como trabajo futuro.

**Consecuencias.**
- Publicar nunca depende de la disponibilidad de otros servidores. Medido: con gamma desconectado, el retardo hacia alpha sigue en pocos milisegundos (`mediciones.md`, sección 2).
- El sistema es de **consistencia eventual** entre servidores: una publicación tarda un tiempo en verse en los demás (retardo de propagación) y puede no verse mientras el destino esté desconectado.
- Se elige **disponibilidad** frente a consistencia (CAP, Conf. 1): ante una partición, cada lado sigue funcionando con lo que tiene.

---

## D5. Una entrega por servidor destino (*shared inbox*)

**Contexto.** Una forma de medir la carga es el **fan-out**: cuántas cosas toca una petición (Conf. 1). Enviar una copia a cada destinatario por separado no escala (Conf. 4, multicast), y conocer a todos los destinatarios tiene costo (Conf. 5).

**Decisión.** El servidor de origen envía **una sola copia por servidor destino**, sin importar cuántos seguidores tenga allí. El servidor receptor calcula a qué usuarios locales corresponde. Es la misma idea que IP multicast, donde el paquete se replica en las bifurcaciones (Conf. 4): el servidor destino es la bifurcación.

**Alternativas.** Una entrega por seguidor: con 100 seguidores en `alpha`, `beta` enviaría 100 copias idénticas.

**Consecuencias.**
- El receptor necesita saber cuáles de sus usuarios siguen al autor. Lo sabe porque fue él quien envió el `Follow` y recibió el `Accept`.
- Las publicaciones "solo seguidores" se envían solo a servidores con al menos un seguidor **aceptado** (ver `visibilidad.md`).

---

## D6. Cola de entrega FIFO por destino, acotada, con reintentos y *dead letter*

> **Ampliada por D22 y D23:** con un destino que el detector ve caído no se gastan intentos, y lo que igual termina en *dead letter* se recupera por reconciliación.

**Contexto.**
- Un *timeout* no dice si el mensaje se perdió o si el servidor cayó (Conf. 4).
- Para no perder mensajes hay que reintentar, es decir, entregar **al menos una vez** (*at-least-once*, Conf. 4).
- La red no garantiza el orden: "crear" y "eliminar" pueden llegar al revés. La solución es ordenar **por clave de partición**: los mensajes con la misma clave se procesan en secuencia (Conf. 4).
- Un mensaje defectuoso que falla siempre (*poison pill*) bloquea la cola si se reintenta para siempre. Se aparta tras N intentos en una *dead letter queue* (Conf. 4).
- Una cola sin límite es un anti-patrón: acumula memoria hasta que el sistema muere. Hay que aplicar **backpressure** o *load shedding* (Conf. 3 y 4).

**Decisión.**
- **Una cola FIFO por servidor destino.** El dominio destino es la clave de partición: solo se intenta el primer mensaje de cada cola. Así se garantiza **orden FIFO por emisor** (Conf. 6) para cada par origen → destino.
- **Reintentos con espera exponencial** (*backoff*): en pruebas y demo, 1, 2, 4, 8 y 16 s; en producción serían 1 min, 5 min, 30 min, 2 h y 12 h.
- **Se distinguen dos tipos de fallo:**
  - *Error de transporte* (destino offline, actor muerto, *timeout*): se reintenta.
  - *Rechazo del receptor* (actividad inválida): es una *poison pill* y va directo a *dead letter*, sin reintentos.
- **Tras 6 intentos** el mensaje pasa a *dead letter* y se registra.
- **Cola acotada** (1000 mensajes por destino, configurable). Si se llena, los mensajes nuevos para ese destino van a *dead letter* con el motivo "cola llena" (*load shedding*). No se bloquea al usuario que publica, porque eso lo haría depender de un servidor remoto (D4).

**Alternativas.**
- *Una sola cola global:* un destino caído bloquearía las entregas a todos los demás.
- *Sin orden por destino* (reintentar cada mensaje por separado): un `Delete` podría llegar antes que su `Create`.
- *Reintentar para siempre:* un destino que no vuelve nunca acumula memoria sin límite.

**Consecuencias.**
- Mientras un destino está caído, sus mensajes esperan en orden. Es un bloqueo de cabeza de línea (*head-of-line blocking*, Conf. 2) **acotado a ese destino**, y es aceptable porque los demás mensajes para ese destino también fallarían.
- Un *timeout* puede ocurrir después de que el receptor ya procesó el mensaje. El reintento lo duplica, y por eso existe D7.
- El contador de intentos es **de cada actividad**. Cuando la cabeza va a *dead letter*, la siguiente empieza de cero: un corte largo pierde una actividad cada 31 s (con los valores de la demo), no toda la cola. Lo confirma `mediciones.md` (sección 2).

---

## D7. Idempotencia y deduplicación por ID de actividad

> **Ampliada por D30:** el registro de IDs procesados se poda con una ventana de retención.

**Contexto.** *Exactly-once* no es una propiedad de la red: se construye combinando *at-least-once* en el transporte con **idempotencia** y **deduplicación por ID** en el receptor (Conf. 4). Un identificador de actualización permite reconocer duplicados (Conf. 5).

**Decisión.**
- Toda actividad tiene un ID único (`https://<dominio>/activities/<uuid>`).
- El receptor guarda los IDs ya procesados y, si recibe uno repetido, **responde éxito sin volver a ejecutarlo**.
- Además, cada *handler* es idempotente por sí mismo: un `Create` de una URI que ya existe no crea otra copia, y un `Follow` repetido no crea otra relación.

**Alternativas.** Solo deduplicar por ID. Si el registro se pierde (actor reiniciado), el receptor ya no distingue un reintento de una actividad nueva (Conf. 4). La idempotencia natural de cada *handler* cubre ese caso.

**Consecuencias.**
- El **efecto** es *exactly-once* aunque la entrega sea *at-least-once*.
- El registro de IDs crece sin límite en la Entrega 1. En la entrega final se le pondrá una ventana de tiempo.

---

## D8. Líneas de tiempo con *fan-out* al escribir

**Contexto.** Una red social de micropublicaciones es el caso "muchos datos + mucha lectura" (Conf. 1, como un *feed*). La reingeniería distribuida del *timeline* fue la salida de Twitter a sus caídas (Conf. 1).

**Decisión.** Cuando una publicación llega al inbox de un servidor, este la **inserta en la línea de inicio de cada seguidor local**. Leer el inicio es solo leer esa lista ya armada.

**Alternativas.** *Fan-out* al leer: armar el inicio en cada lectura consultando las publicaciones de todos los seguidos. Escribir es barato, pero leer es caro, y la lectura es la operación más frecuente.

**Consecuencias.**
- Encaja con el *push* (D4): el trabajo se hace al recibir, una vez.
- El costo de escribir crece con el número de seguidores locales.
- Eliminar o dejar de seguir obliga a quitar elementos de esas listas (D11, D13).

---

## D9. Orden de las líneas de tiempo: hora de origen, sin pretender causalidad

**Contexto.**
- Los relojes de distintas máquinas tienen **desfase** y **deriva**. La hora de pared puede ajustarse o saltar, y comparar lecturas de máquinas distintas no prueba el orden real (Conf. 6).
- La relación "ocurrió antes" la establecen los mensajes, no las horas. Los relojes de Lamport respetan la causalidad (a → b implica L(a) < L(b)), pero un número menor no demuestra causalidad. Los relojes vectoriales detectan concurrencia, a costa de O(N) metadatos y una membresía conocida (Conf. 6).
- La consistencia causal exige que una respuesta no se vea antes que su antecedente. Los eventos independientes pueden aparecer en posiciones distintas en cada réplica (Conf. 6).

**Decisión.**
- Las líneas de tiempo se ordenan por la **hora de pared del servidor de origen** (`published`), con la URI como desempate. Es un **orden de presentación**, no causal.
- Las garantías causales que el sistema sí ofrece no dependen del ordenamiento, sino de mecanismos explícitos:
  - **FIFO por origen**, por la cola por destino (D6).
  - **Una republicación nunca se muestra antes que su original**, por la espera de dependencias (D12).

**Alternativas.**
- *Hora de recepción:* cada servidor mostraría un orden distinto, y una publicación reintentada durante horas aparecería arriba como si fuera nueva.
- *Orden total (Lamport, dominio)* (Conf. 6): respeta la causalidad, pero los contadores de servidores que no se comunican avanzan a ritmos distintos. Un servidor muy activo tendría números altos y sus publicaciones viejas quedarían arriba. El orden no correspondería a lo que el usuario entiende por cronológico.
- *Relojes vectoriales:* necesitan un componente por servidor y conocer a todos los servidores. En una federación abierta los servidores entran y salen, así que no es viable.

**Consecuencias.**
- Una publicación que llega tarde aparece en su lugar cronológico, posiblemente debajo de otras más nuevas.
- Dos servidores pueden ordenar distinto publicaciones independientes con horas muy cercanas. Es aceptable según la consistencia causal (Conf. 6).
- En la Entrega 1 todos los actores comparten el reloj de una máquina, así que el desfase es prácticamente cero. En la versión HTTP o en un clúster el desfase existe y este documento ya lo contempla.

---

## D10. En el inicio salen la publicación y cada una de sus republicaciones

**Contexto.** Una misma publicación puede llegar al inicio por varios motivos: sigo a quien la escribió y también a una o más personas que la republican. Con *fan-out* al escribir (D8), cada motivo llega por separado.

**Decisión.** La publicación original aparece en su lugar y cada republicación, como otro elemento, en el suyo, con la etiqueta "X republicó". Si varias personas que sigo republican lo mismo, sale una vez por cada una.

**Alternativas.**
- Conservar solo la primera aparición (la decisión original): una republicación de algo que ya estaba en el inicio no se veía nunca.
- Mostrar una sola vez la publicación, por su motivo más reciente: la original desaparecía de su lugar.
- Mostrar solo la republicación más reciente: evita repetir contenido, pero oculta a los demás que republicaron.

**Consecuencias.**
- Se ve a todas las personas que republicaron, ordenadas por la hora de cada republicación, sin depender del orden de llegada.
- Una publicación muy republicada por quienes sigo ocupa varios lugares del inicio.
- Si no sigo a quien la escribió, solo salen las republicaciones.
- Al deshacer una republicación desaparece solo esa; las demás y la original no se mueven.

---

## D11. Dejar de seguir quita del inicio las publicaciones de esa persona

**Contexto.** Hay que definir si el inicio muestra "lo que alguna vez recibí" o "lo de quienes sigo ahora".

**Decisión.** Al dejar de seguir, se quitan del inicio las publicaciones y republicaciones de esa persona. Las que lleguen después del `Undo(Follow)` (entregas que ya estaban en vuelo) se descartan.

**Alternativas.** Conservar lo recibido. Es más barato, pero el inicio mostraría contenido de alguien a quien ya no se sigue.

**Consecuencias.** Si se vuelve a seguir, solo llegan las publicaciones nuevas: no hay relleno del historial (ver `visibilidad.md`).

---

## D12. Republicación de algo desconocido: pedirlo al origen y esperar

**Contexto.**
- Una republicación depende de su original. Mostrarla antes viola la consistencia causal (Conf. 6).
- Para entregar respetando la causalidad, el protocolo aplica **esperas o almacenamiento temporal** (Conf. 6).
- Pedir lo que falta a quien lo tiene es *pull* (Conf. 5).

**Decisión.**
- Cuando llega un `Announce` de una publicación que el receptor no tiene, **acepta la actividad** (confirma la entrega) y la guarda en una lista de **pendientes por dependencia**.
- Después pide el original al servidor de origen con `obtener_objeto`. Si el origen no responde, reintenta con *backoff*.
- La republicación solo aparece en las líneas de tiempo cuando el original está disponible.

**Alternativas.**
- *Rechazar el `Announce` para que el emisor reintente:* bloquearía toda la cola del emisor hacia ese destino (D6) por culpa de un tercer servidor.
- *Incluir el original dentro del `Announce`:* el receptor no podría verificar que el contenido es auténtico, porque lo afirma un tercero.

**Consecuencias.**
- La garantía causal "original antes que republicación" se cumple en todos los servidores.
- El origen registra qué servidores le pidieron cada publicación, para enviarles después el `Delete` (D13).
- Si el origen no responde antes de agotar los reintentos, o responde que el original no existe o no es visible, la dependencia se abandona y la republicación no se muestra nunca. Se pierde contenido, pero nunca se muestra algo incorrecto (`fallos.md`, 5).

---

## D13. Eliminación con `Delete` y *tombstone*

> **Ampliada por D25 y D30:** el *tombstone* también gana sobre cualquier edición, y se poda pasada la ventana de retención.

**Contexto.**
- Las actividades pueden llegar desordenadas o tarde (Conf. 4).
- Hace falta una regla para que una noticia vieja no reemplace a una más reciente. En SWIM se usa el número de **encarnación**: un rumor tardío con versión menor se descarta (Conf. 5).

**Decisión.**
- Al eliminar, el origen envía `Delete` a todos los servidores que **recibieron** la publicación (D5) o la **pidieron** (D12).
- El receptor borra su copia, la quita de las líneas de tiempo, elimina sus republicaciones locales y guarda un ***tombstone*** con la URI.
- Un `Create` que llega después de su `Delete` encuentra el *tombstone* y se ignora. El *tombstone* funciona como una versión "más nueva" que gana siempre.

**Alternativas.** Borrar sin dejar rastro. Un `Create` atrasado (por un reintento) "resucitaría" la publicación.

**Consecuencias.**
- Con D6 (FIFO por destino), el `Delete` del mismo origen nunca adelanta a su `Create`. El *tombstone* cubre los demás casos, como el original pedido por D12.
- **Límite de confianza:** una vez que el contenido llegó a otro servidor, que lo borre depende de que ese servidor se comporte bien. No se puede garantizar el borrado en un servidor malicioso (falacia 8, "la red es homogénea", Conf. 1).

---

## D14. Desconexiones simuladas con un modo *offline*

**Contexto.**
- Para quien observa desde fuera, un nodo caído, lento o particionado se ve igual (Conf. 1 y 3).
- Ante una partición, cada componente difunde solo lo que conoce y, al reconectarse, intercambia las novedades pendientes (Conf. 5).
- Probar solo el apagado elegante es probar el escenario más favorable (Conf. 3).

**Decisión.**
- `set_online(False)` hace que los métodos federados del servidor fallen con `ServidorNoDisponible` y pausa su entregador.
- Las operaciones locales siguen funcionando: los usuarios de ese servidor pueden publicar, y sus publicaciones se encolan.
- Al volver (`set_online(True)`), las colas se vacían en orden y el sistema converge.

**Alternativas.** `ray.kill(actor)`: simula un *crash-stop* real, pero sin persistencia (D3) se pierde todo el estado. Queda como prueba opcional junto con SQLite (F.2).

**Consecuencias.**
- Se prioriza la **disponibilidad** (CAP, Conf. 1): cada lado de la partición sigue funcionando.
- La convergencia tras reconectar es la "reconciliación" de Conf. 5: las colas de D6 guardan las novedades pendientes.

---

## D15. Sin autenticación entre servidores en la Entrega 1

> **Reemplazada por D24** (firmas Ed25519 entre servidores) **y D29** (inicio de sesión de los usuarios).

**Contexto.** La protección no es un adorno que se agrega al final: es la base de la identidad de los servicios (Conf. 1). La falacia 4 es "la red es segura" (Conf. 1).

**Decisión.**
- En la Entrega 1 no hay firmas entre servidores: los actores solo son accesibles desde dentro del clúster de Ray.
- Sí se valida la **coherencia**: el `actor` de una actividad debe pertenecer al dominio del servidor que la entrega. Esto no es autenticación, porque el remitente declara su propio dominio.

**Alternativas.** Firmar las actividades ya en la Entrega 1. Agrega trabajo criptográfico que no es el foco de esta entrega.

**Consecuencias.** **Es una limitación explícita.** La entrega final agrega HTTP Signatures (firma con la clave del actor y verificación con su clave pública).

---

## D16. Directorio de servidores: el registro de nombres de Ray

**Contexto.**
- Saber qué servicio se quiere no es saber dónde vive (Conf. 1).
- Hay tres mecanismos de descubrimiento: un **registro** con autoridad, una **DHT** y **gossip** (Conf. 5).
- En Ray, el *Global Control Service* (GCS) mantiene el estado del clúster y los actores con nombre (Conf. 2).

**Decisión.**
- Un servidor se encuentra por su dominio con `ray.get_actor(dominio, namespace="bluejay")`. Es un **registro** apoyado en el GCS, el equivalente a WebFinger/DNS en la versión HTTP.
- Las referencias obtenidas se guardan en caché. Si una llamada falla con `RayActorError` (el actor murió o se reinició), la referencia se descarta y se vuelve a resolver (*stale reference*, Conf. 4).

**Alternativas.**
- *DHT:* resuelve "quién es responsable de una clave", que no es nuestro problema. Cada dominio tiene un único responsable conocido.
- *Gossip de membresía:* útil sin autoridad central, pero aquí el clúster ya tiene una.

**Consecuencias.** El GCS es un **punto crítico**: si falla, el descubrimiento sufre durante su recuperación (Conf. 2). Es aceptable en la Entrega 1. En la versión HTTP cada dominio se resuelve por DNS y no existe esa autoridad única.

---

## D17. Concurrencia dentro de los actores: asíncronos, sin `ray.get` y con *timeouts*

**Contexto.**
- Un *deadlock* necesita cuatro condiciones a la vez; una de ellas es la **espera circular** (Conf. 3). Si `alpha` espera bloqueado a `beta` mientras `beta` espera a `alpha`, ninguno avanza.
- Mantener un bloqueo mientras dura una llamada remota es un error. El patrón correcto es "capturar estado → liberar → llamar → verificar al volver" (Conf. 3).
- Una **carrera lógica** ocurre cuando se protege cada instrucción pero no la decisión completa "leer → verificar → actualizar" (Conf. 3).
- Hay que usar `ray.get(ref, timeout=X)` para no bloquearse indefinidamente (Conf. 2).

**Decisión.**
- `ServidorActor` es un **actor asíncrono** (métodos `async def`). Dentro de un actor **nunca** se llama a `ray.get()`; se usa `await` con `asyncio.wait_for(..., timeout)`.
- **Ninguna decisión "leer → verificar → actualizar" se parte con un `await` en el medio.** Si hace falta una llamada remota, primero se captura lo necesario, después se llama y, al volver, se **verifica de nuevo** el estado antes de modificarlo.

**Alternativas.** Actores síncronos con `ray.get` dentro: es más simple de leer, pero dos servidores que se consultan entre sí (por ejemplo, con D12) pueden bloquearse mutuamente.

**Consecuencias.**
- Mientras un método espera una respuesta remota, el actor atiende otras llamadas. Esto evita el *deadlock*, pero el estado puede cambiar durante el `await`, y por eso existe la regla de volver a verificar.
- La vivacidad (Conf. 3) depende de que toda espera tenga *timeout*.

---

## D18. "Me gusta": estado local, no se federa

> **Reemplazada por D32:** los "me gusta" ahora se federan. Se conserva como registro de la Entrega 1.

**Contexto.**
- `plan_entrega_1.md`, sección 1, deja los "me gusta" y los comentarios fuera del alcance de la Entrega 1: no hay modelo, actividad ni endpoint para ellos en el contrato original.
- Aun así, a diferencia de un comentario (contenido nuevo, con su propio autor y visibilidad), un "me gusta" es solo un contador por publicación: el caso más simple para agregar sin tocar el contrato de federación.
- Federarlo de verdad necesitaría un tipo de actividad `Like`/`Undo(Like)` (como en ActivityPub) y que cada servidor que tiene una copia de la publicación reenvíe el conteo a su origen, para que sea un único número consistente entre servidores (la "fuente de verdad" sigue siendo del origen, D2).

**Decisión.**
- `dar_me_gusta` es un método más de `ServidorBlueJay` (como `publicar` o `eliminar`), pero a diferencia de esos, **no genera ninguna `Entrega`**: alterna un conjunto en memoria (`_likes: dict[uri, set[actor]]`) y devuelve el nuevo conteo. No viaja a otro servidor.
- Cada servidor que conoce una copia de la publicación (el origen o un servidor con un seguidor que la recibió) lleva su **propio** conteo, igual que ya pasa con los perfiles remotos ("vista local y parcial", `docs/visibilidad.md`, sección 4): dos servidores pueden mostrar un número distinto de "me gusta" para la misma publicación.

**Alternativas.**
- *Actividad `Like` federada hacia el origen:* da un conteo único y consistente, pero amplía el contrato de federación (una actividad más, un `inbox` que la procese, reintentos si el origen está caído) para una función que la entrega no pedía. Queda para la entrega final si hace falta.
- *Solo en el frontend (sin backend):* ni persiste entre pedidos ni se puede probar contra el núcleo o los actores de Ray; no demuestra nada de la arquitectura distribuida.

**Consecuencias.**
- Es observable y testeable igual que el resto de la API (`tests/dominio/test_servidor.py`, `tests/federacion/test_me_gusta.py` con actores de Ray reales, `tests/web/test_api.py`), pero el número que ve un usuario depende de qué servidor atendió el pedido.
- Al eliminar una publicación se borran también sus "me gusta" (mismo criterio que con `_enviada_a`): no tiene sentido mantener un contador de algo que ya no existe.

---

## D19. Plataforma de la Entrega 2: un servidor por dispositivo en un clúster de Ray

**Contexto.**
- El requisito de la Entrega 2 es que el sistema sea distribuido y se pueda probar en varios dispositivos a la vez.
- En la Entrega 1 los tres servidores compartían una máquina: un **único dominio de fallo** (Conf. 3, limitación de D1).
- Ray ubica los actores donde quiere, salvo que se le pidan recursos. Un recurso propio de cada nodo permite fijar un actor a un nodo (Conf. 2: nodos, GCS y ubicación).

**Decisión.**
- Un clúster de Ray con un nodo por dispositivo. Cada dispositivo se une ofreciendo un **recurso propio** de su servidor (`bluejay_beta` para `beta.local`) y los dos actores de ese dominio (servidor y entregador) piden ese recurso.
- Los actores son `detached` (sobreviven al proceso que los crea) y se crean con `get_if_exists` (volver a ejecutar `bluejay.nodo` recupera el mismo servidor).
- Cada dispositivo sirve su propia web, que atiende solo a su dominio: los demás se alcanzan por federación.

**Alternativas.**
- *Federación sobre HTTP* (un proceso independiente por servidor, `plan.md`): elimina el plano de control central, pero obliga a reescribir el transporte, el descubrimiento y los reintentos. Queda como Etapa N opcional; el núcleo no cambiaría (D2).
- *Dejar que Ray ubique los actores:* dos servidores podrían terminar en el mismo dispositivo y volvería el dominio de fallo compartido.

**Consecuencias.**
- Apagar un dispositivo apaga **solo** su servidor (Conf. 3). Se puede demostrar con un equipo real.
- La transparencia de ubicación (Conf. 1) se mantiene: el código de federación no cambió entre uno y varios nodos; solo `levantar_servidores(..., multinodo=True)`.
- **El nodo cabeza es un punto único de falla:** si cae, cae el GCS y con él todo el clúster. Y **una partición deja sin servicio al lado aislado**: el GCS da por muerto al nodo y su servidor deja de atender incluso a sus propios usuarios. Es el costo de usar Ray como andamiaje (Conf. 1); se analiza en `compromisos.md`.
- Requisitos de despliegue estrictos: Linux en todos los nodos y la misma versión de Python y de Ray (`despliegue.md`).

---

## D20. Persistencia: SQLite por servidor y *outbox* transaccional

**Contexto.**
- Ray no es una base de datos (Conf. 2): con D3, un *crash* se lleva usuarios, publicaciones, colas y registro de deduplicación.
- La comunicación persistente guarda el mensaje hasta entregarlo (Conf. 4). La cola de D4 solo es persistente mientras vive el actor.
- Guardar el estado y encolar la entrega son dos pasos. Si el proceso muere entre los dos, la publicación existe en el origen y nadie más se entera.

**Decisión.**
- Cada servidor tiene **su archivo SQLite** (`data/<dominio>.db`) en el disco de su nodo, y es el único que lo escribe (*shared-nothing*, Conf. 3).
- El estado nuevo y las entregas que genera se guardan en **la misma transacción**, **antes** de responder. Entre modificar el núcleo y guardar no hay ningún `await` (D17).
- Las entregas pasan al entregador **desde el *outbox***, por un único bucle y en orden de `id`. Así el orden FIFO de D6 no depende de qué actor se reinició.
- Si el disco falla, el núcleo vuelve al último estado guardado y la operación falla con `ServidorNoDisponible` (503 en la web). Un remitente remoto lo trata como error de transporte y reintenta.
- Se usa `synchronous=FULL`: en modo WAL, `NORMAL` puede perder las últimas transacciones en un corte de energía, que es justo el fallo que se quiere tolerar.
- Primera versión: se guarda **todo el estado del núcleo serializado** en JSON, con número de versión.

**Alternativas.**
- *Una tabla por entidad:* cada operación escribiría solo lo que cambia, pero el núcleo dejaría de ser Python puro o habría que duplicar el modelo. Queda para cuando el costo moleste.
- *Guardar cada cierto tiempo (snapshots):* más barato, pero se confirman operaciones que un *crash* borra.

**Consecuencias.**
- El costo de cada escritura crece con el tamaño del estado, además de un `fsync`: unos 2 ms con 100 publicaciones y unos 10 ms con 1000 en la máquina de desarrollo (`mediciones.md`, sección 3). Con decenas de miles convendría pasar a tablas por entidad.
- Al agregar un atributo a `ServidorBlueJay` hay que agregarlo a `serializacion.py`; `test_serializacion.py` falla si se olvida.
- No se persisten las *dead letters*, los contadores de intentos ni el modo *offline*.
- Solo se admite en modo multinodo: si los actores no son `detached`, al morir el servidor Ray destruye también a su entregador, porque nadie más lo referencia.

---

## D21. Reinicio tras un *crash*

**Contexto.** Con D20 un servidor puede pasar de *crash-stop* a *crash-recovery* (Conf. 3): se cae, vuelve y sigue desde lo que guardó.

**Decisión.**
- Los dos actores son `detached` con `max_restarts=-1`. Como piden el recurso de su dominio (D19), Ray los reinicia **solo en su dispositivo**, cuando vuelve al clúster.
- El constructor del servidor carga el estado, suma uno a su **encarnación** (que usará el detector de fallos, D22) y retoma el *outbox* y las dependencias pendientes (D12).
- El entregador confirma cada entrega terminada (entregada o *dead letter*) y el servidor borra la fila.
- Cada lote lleva el último `id` que el servidor cree entregado al entregador, y este responde con el último que aceptó. Si no coinciden, el servidor sigue desde el valor recibido. Un entregador que se acaba de reiniciar responde 0 y recibe todo lo no confirmado; uno que sobrevivió no encola nada dos veces. El servidor lo comprueba cada `periodo_outbox` (1 s).

**Alternativas.** *Confirmar antes de entregar* (*at-most-once*): evita duplicados, pero un *crash* pierde entregas.

**Consecuencias.**
- La entrega sigue siendo *at-least-once* (Conf. 4). Si el *crash* ocurre entre entregar y confirmar, se entrega otra vez y el receptor la descarta (D7), también si el receptor se reinició, porque su registro está en disco.
- Tras un reinicio, los intentos de cada entrega empiezan de cero.

---

## D22. Detector de fallos con sospecha y encarnación

**Contexto.**
- No se puede distinguir un servidor caído de uno lento o de una red cortada (falacias 1 y 2, Conf. 1).
- Con D6, un destino caído consume sus 6 intentos en unos 31 s y lo que se le envía termina en *dead letter*, aunque vuelva un segundo después.
- SWIM separa *sospechar* de *declarar caído* y usa un número de **encarnación** para que la noticia nueva gane sobre la vieja (Conf. 5).

**Decisión.**
- Cada servidor hace *ping* (`latido`) con *timeout* a los servidores que conoce, cada `periodo_detector` (1 s). Estados: **vivo**, **sospechoso** tras 1 fallo seguido, **caído** tras 3 (`bluejay/dominio/detector.py`).
- La respuesta trae la **encarnación** del par, que se persiste y sube en cada reinicio (D21). Una encarnación mayor es un evento de **reinicio**.
- El servidor avisa a su entregador: con un destino **caído**, un intento fallido no cuenta y la cola espera. Al verlo **vivo** otra vez (o reiniciado), el entregador se despierta de inmediato, sin esperar al próximo *backoff*, y el receptor pide reconciliar (D23).

**Alternativas.**
- *Solo reintentos (D6):* simple, pero pierde mensajes en cortes de más de 31 s y la convergencia depende de en qué punto del calendario cae la reconexión.
- *Membresía por gossip (SWIM completo):* escala mejor, pero con 3 a 5 servidores el *ping* directo a todos es barato y más fácil de explicar.
- *Usar el estado de nodos del GCS:* depende del plano de control central y no ve el modo *offline* (D14).

**Consecuencias.**
- Con un destino caído ya no hay *dead letters* por reintentos agotados, dure lo que dure el corte (`mediciones.md`, sección 2). La cola acotada (D6) sigue siendo el límite: si se llena, *load shedding*.
- Una falsa sospecha (un servidor lento) cuesta retardo, no mensajes: el detector nunca descarta nada.
- Cada servidor genera N−1 *pings* por período: cuadrático en el número de servidores, aceptable para una federación chica.
- La pantalla Configuración muestra el estado de cada par.

---

## D23. Reconciliación con números de secuencia por destino

**Contexto.**
- Con D6, lo que va a *dead letter* no se recupera: la pérdida de un `Delete` deja contenido eliminado visible en otro servidor (`fallos.md`).
- *Push* es rápido pero puede perder; *pull* periódico recupera lo perdido; la anti-entropía *push-pull* combina los dos (Conf. 5).
- Un número de secuencia por emisor permite detectar huecos en un canal FIFO (Conf. 6).

**Decisión.**
- Cada origen numera lo que envía **a cada destino** (1, 2, 3…). El número se asigna en la misma transacción que guarda la entrega en el *outbox* (D20) y viaja firmado con ella (D24).
- El receptor recuerda, por origen, el último número **consecutivo** recibido (`bluejay/dominio/reconciliacion.py`). Si llega uno más adelante hay un **hueco**, y le pide al origen `reconciliar(yo, último_consecutivo)`.
- El origen retiene lo enviado a cada destino (tabla `enviadas`) y **lo vuelve a enviar** por el *outbox*, firmado y al actor verdadero del destino. No devuelve el contenido en la respuesta: así nadie puede pedir lo de otro servidor haciéndose pasar por él.
- También se reconcilia al arrancar, al reconectarse (D14), cuando el detector ve a un par revivir o reiniciarse (D22) y cada 10 s: eso cubre lo último que se perdió, que no deja hueco porque no llega nada después.
- Si lo pedido ya salió de la ventana de retención (D30), el origen informa desde qué número retiene y el receptor da lo anterior por perdido (y lo cuenta).
- Una actividad que llega pero es inválida igual cuenta como recibida: no es un hueco y no se vuelve a pedir.

**Alternativas.**
- *Vectores de versión o árboles de Merkle por usuario:* más precisos, pero mucho más complejos que un contador por par de servidores.
- *Reenviar todo lo retenido periódicamente:* sin números no se sabe qué falta; la deduplicación (D7) lo absorbería, pero con mucho tráfico inútil.

**Consecuencias.**
- Lo que terminaba en *dead letter* llega igual, en su lugar cronológico; un `Delete` perdido termina aplicándose (`tests/federacion/test_reconciliacion.py`).
- Lo recuperado puede llegar **fuera de orden** respecto de lo nuevo. El núcleo ya lo tolera: deduplicación (D7), *tombstones* (D13), espera de dependencias (D12) y versiones (D25).
- Retener lo enviado cuesta disco en el origen, acotado por D30.

---

## D24. Firmas Ed25519 entre servidores

**Contexto.**
- En un `inbox`, el remitente es un parámetro que declara quien llama: cualquier proceso del clúster podría hacerse pasar por otro servidor (falacia 4, la red no es segura; Conf. 1). D15 lo dejó como limitación.
- La protección es la base de la identidad de los servicios, no un agregado (Conf. 1).

**Decisión.**
- Cada servidor tiene un par de claves **Ed25519**, generado al crearlo y guardado en su base (D20). La pública se obtiene con `clave_publica()` y se guarda en caché.
- Cada entrega va firmada sobre su forma canónica: la actividad **más** remitente, destino y número de secuencia (`bluejay/dominio/firmas.py`). Una firma válida no sirve para otro destino ni con otro número.
- El receptor verifica antes de procesar. Si falla con la clave en caché, la pide de nuevo una vez (rotación, `rotar_clave`). Una firma inválida es `ActividadInvalida`: va a *dead letter* sin reintentos.
- Las respuestas a `obtener_objeto` no se firman: vienen del actor que el receptor eligió por nombre, no de quien dice ser alguien.

**Alternativas.**
- *Una clave por usuario* (HTTP Signatures de ActivityPub): más fiel al estándar, pero aquí el que entrega es el servidor, no el usuario; una clave por servidor es más simple y protege lo mismo frente a otro servidor.
- *Confiar en el clúster:* era D15.

**Consecuencias.**
- Un servidor ya no puede inyectar actividades a nombre de otro (`tests/federacion/test_firmas.py`).
- Costo: unas decenas de microsegundos por firma y verificación (`mediciones.md`, sección 3).
- La primera clave de un par se aprende pidiéndosela por nombre al GCS (*trust on first use*): si el GCS estuviera comprometido, también lo estaría esto. Un servidor que filtró su clave privada puede rotarla.

---

## D25. Edición con versión del origen

**Contexto.**
- El enunciado pide manejar cambios remotos. Dos ediciones pueden llegar en otro orden (reconciliación, D23; otro transporte) y la hora de pared de dos máquinas no las ordena (Conf. 6).
- Solo el autor edita su publicación: hay un **único escritor**.

**Decisión.**
- `editar` cambia el texto y sube la **versión** de la publicación, que pone el origen. Se envía `Update` con el `Note` completo a los servidores que tienen copia (los que la recibieron o la pidieron, D13).
- El receptor aplica un `Update` solo si su versión es **mayor** que la guardada. Un *tombstone* gana sobre cualquier `Update`. Un `Update` de algo que no se tiene vale como `Create` (trae el `Note` entero).
- Editar no cambia la visibilidad ni la audiencia: un `Update` que lo intente es inválido.

**Alternativas.** *Última escritura gana por hora de pared:* depende de relojes sincronizados (Conf. 6). *Relojes vectoriales:* innecesarios con un único escritor.

**Consecuencias.**
- Las ediciones convergen sin importar el orden de llegada; la edición concurrente con una eliminación termina siempre en eliminación (`tests/dominio/test_edicion.py`).
- Se ordena por la hora de publicación, no por la de edición: editar no "sube" una publicación en las líneas.

---

## D26. Bloqueos

**Contexto.** El enunciado pide controles de privacidad. Un bloqueo involucra a dos servidores que no se controlan entre sí (Conf. 1: límites de la confianza).

**Decisión.**
- `bloquear` corta el seguimiento **en los dos sentidos** y oculta, en este servidor, lo del bloqueado al que bloquea y viceversa: en el inicio, en el perfil y en las republicaciones que trae el bloqueado.
- Si el bloqueado es remoto, se envía `Block` a su servidor, que corta los seguimientos de su lado y lo oculta también. Un `Follow` del bloqueado se responde con `Reject`. `desbloquear` envía `Undo(Block)`; los seguimientos no vuelven.

**Alternativas.** *Bloqueo solo local* (no avisar al otro servidor): es lo que recomienda ActivityPub (§6.9: "Servers SHOULD NOT deliver Block Activities to their `object`"), pero no corta el seguimiento del lado del bloqueado, que seguiría recibiendo lo público. Blue Jay hace lo mismo que Mastodon, que sí envía el `Block` (`comparacion.md`, 3).

**Consecuencias.**
- **Límite documentado:** lo que el servidor del bloqueado ya recibió no se puede borrar desde aquí, y que oculte lo nuevo depende de que se comporte bien. Mastodon tiene el mismo límite.

---

## D27. Visibilidades no listada y directa

**Contexto.** El enunciado pide líneas de tiempo con visibilidad documentada. Mastodon tiene cuatro niveles.

**Decisión.**
- **No listada:** como pública (cualquiera la ve, se republica, va a los servidores de los seguidores), pero no entra en las líneas local y federada (D28).
- **Directa:** la ven solo el autor y los **mencionados** (`@usuario@dominio` en el texto). Va **solo** a los servidores de los mencionados, nunca a los de los seguidores: *fan-out* dirigido (unicast en lugar de multicast, Conf. 1 y 4). No se republica ni se puede pedir con `obtener_objeto` desde otro servidor.
- Las menciones se calculan al publicar y no cambian al editar.

**Consecuencias.** `visibilidad.md` tiene las cuatro filas, cada una con su prueba (`tests/dominio/test_visibilidades_nuevas.py`).

---

## D28. Líneas local y federada, y paginación por cursor

**Contexto.** Una línea que se lee mientras llegan publicaciones nuevas arriba no se puede paginar con *offset*: la página siguiente saltaría o repetiría elementos.

**Decisión.**
- **Local:** las publicaciones públicas de los usuarios de este servidor. **Federada:** las públicas que este servidor conoce, de cualquier origen (es una vista parcial, como el perfil remoto).
- Todas las líneas se paginan con un **cursor** `(published, uri)`: la clave de orden de D9 del último elemento mostrado. "Cargar más" pide lo que va después de ese cursor.

**Consecuencias.** El orden sigue siendo de presentación, no causal (D9). Un elemento que llega tarde con una hora vieja aparece en su lugar, que puede ser una página ya leída.

---

## D29. Identidad local: contraseña y sesión por servidor

**Contexto.** En la Entrega 1 el frontend elegía el usuario: cualquiera podía actuar como cualquiera. En varios dispositivos, cada persona usa la web de su servidor desde su navegador.

**Decisión.**
- Registro con contraseña. Se guarda solo su *hash* **argon2**, que calcula la web; el núcleo lo guarda sin saber qué es y nunca lo envía a otros servidores.
- Sesión en una *cookie* `HttpOnly` y `SameSite=Lax`, propia de cada servidor. Con sesión, las rutas que modifican exigen que el usuario de la ruta sea el de la sesión, y quién mira (`visto_por`) lo dice la sesión, no el navegador.
- `bluejay.nodo` exige sesión; `bluejay.web` (un solo nodo, pruebas) sigue en modo abierto.

**Consecuencias.** Sin HTTPS la *cookie* viaja en claro por la red local de la demo (no lleva `Secure`); con HTTPS habría que activarlo. Las sesiones viven en la memoria de la web: si se reinicia, hay que volver a entrar.

---

## D30. Límites de crecimiento

**Contexto.**
- Una cola o un registro sin límite es un anti-patrón: se acumula hasta agotar la memoria (Conf. 3).
- La deduplicación necesita una **ventana**, no memoria infinita: basta con recordar los IDs mientras alguno pueda volver a llegar (Conf. 4).

**Decisión.**
- Las *dead letters* tienen tope (1000 por servidor; se olvidan las más viejas, pero se cuentan todas).
- Los IDs procesados (D7), los *tombstones* (D13) y lo retenido para reconciliar (D23) se podan con **la misma ventana** (7 días), y lo retenido además se acota a 1000 actividades por destino.
- La ventana es mucho mayor que todo lo que puede volver a entregar algo viejo (31 s de reintentos, D6; reconciliación, D23): pasado ese plazo, nada puede reaparecer y olvidarlo es seguro.

**Consecuencias.** Un servidor que estuvo fuera más que la ventana, o que se perdió más de 1000 actividades de un origen, recupera solo lo retenido y el resto se informa como perdido (D23). La poda usa la hora de pared solo para medir antigüedad, no para ordenar (Conf. 6).

---

## D31. Medir con un solo reloj entre dispositivos

**Contexto.** En la Entrega 1 el retardo se medía restando la hora de pared del origen a la del receptor, válido solo porque compartían máquina. Entre dispositivos, la resta incluiría el desfase entre sus relojes, y la hora de pared puede saltar (Conf. 6).

**Decisión.** `bluejay.medir --cluster` mide desde **un solo proceso** con un reloj monotónico: marca antes de pedir la acción y cuando **observa** el efecto en el destino. Se informa también el RTT de esa observación. Se recomienda NTP en todos los nodos solo para que el orden de presentación (D9) sea razonable, no para medir.

**Consecuencias.** Los tiempos son una cota superior del retardo real (incluyen una consulta de ida y vuelta), pero no dependen de ningún desfase entre relojes.

---

## D32. "Me gusta" federado: el origen lleva el conteo (reemplaza a D18)

**Contexto.** Con D18, cada servidor contaba solo los "me gusta" de sus usuarios: si a una publicación le daban "me gusta" personas de tres servidores, cada uno mostraba 1 y no 3.

**Decisión.**
- El servidor de **origen** de la publicación es la fuente de verdad del conteo (D2). Un "me gusta" de otro servidor le llega como `Like`, y quitarlo, como `Undo(Like)`.
- Cuando el conteo cambia, el origen envía `Update(Likes)` a los servidores que tienen una copia. A cada uno le informa cuántos hay **sin contar a los usuarios de ese servidor**, que ese servidor ya conoce. El total que muestra es la suma de las dos partes.
- El conteo lleva una **versión** que solo aumenta: uno viejo que llega tarde no pisa a uno nuevo, igual que en la edición (D25).
- Quien pide una publicación por una republicación (D12) recibe también su conteo.
- El origen ignora el "me gusta" de quien no puede ver la publicación.

**Alternativas.**
- *Conteo local (D18):* sin mensajes, pero con un número distinto en cada servidor.
- *Que cada servidor avise a todos los demás:* un servidor no sabe quién más tiene una copia; solo el origen lo sabe (`_enviada_a`).
- *Enviar el total completo:* el servidor que acaba de sumar un "me gusta" propio no podría saber si el total recibido ya lo incluye, y lo contaría dos veces o ninguna.

**Consecuencias.**
- Quien da "me gusta" ve el cambio enseguida, aunque el origen esté caído. Los demás convergen cuando el `Like` llega: usa la misma cola, los mismos reintentos y la misma deduplicación que el resto (D6, D7).
- Mientras tanto, dos servidores pueden mostrar números distintos: es consistencia eventual.
- Cada "me gusta" genera hasta una entrega por servidor con copia. En una publicación muy popular convendría agrupar los avisos; no se hace.
- Los que se dieron antes de este cambio a publicaciones de otro servidor no se envían solos: hay que quitarlos y volver a darlos.
