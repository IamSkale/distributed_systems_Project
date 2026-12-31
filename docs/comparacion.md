# Comparación arquitectónica

Se compara Blue Jay con tres referencias:

- **Twitter/X:** comparación funcional histórica de un sistema **centralizado**. Solo se usa como referencia; Blue Jay no reutiliza su marca ni su terminología.
- **ActivityPub:** estándar abierto del W3C para federación entre servidores sociales (Recomendación del 23 de enero de 2018). Es un **protocolo**, no una implementación.
- **Mastodon:** implementación desplegada de micropublicaciones federadas sobre ActivityPub.

**Fuentes.** Lo de ActivityPub se verificó contra la especificación (<https://www.w3.org/TR/activitypub/>) y se cita por sección (§). Lo de Mastodon, contra su documentación oficial (<https://docs.joinmastodon.org/>: `spec/activitypub`, `spec/security`, `user/posting`, `admin/scaling`); donde la documentación **no** dice algo, se aclara en lugar de suponerlo. Lo de Twitter/X es la descripción histórica que usa el curso (Conf. 1) y no se verificó contra fuentes primarias: se toma solo como contraste de un sistema centralizado.

---

## 1. Clasificación general (Conf. 1)

| | Twitter/X (histórico) | ActivityPub | Mastodon | Blue Jay, Entrega 1 (Ray, un nodo) | Blue Jay, Entrega 2 (Ray, un dispositivo por servidor) |
|---|---|---|---|---|---|
| **Organización** | Distribuido pero **centralizado en control**: un solo dueño | Define cómo se federan servidores **descentralizados** | **Descentralizado**: instancias independientes | Descentralizado **lógicamente**: un actor por servidor, una máquina | Descentralizado en control y en **fallos**: un dispositivo por servidor (D19), con un plano de control central (GCS de Ray) |
| **Eje de escala dominante** | Tamaño | Administrativo | Administrativo | Administrativo (simulado) | Administrativo |
| **¿Dónde está la verdad?** | En el sistema central | En el servidor de cada actor | En la instancia de cada usuario | En el servidor de cada usuario | En el servidor de cada usuario, en su disco (D20) |
| **Ante una partición (CAP)** | Puede priorizar consistencia dentro de su infraestructura | No lo fija | Cada instancia sigue atendiendo a sus usuarios | Disponibilidad (D4, D14), simulada | La federación elige disponibilidad, pero **el lado aislado queda sin servicio** por el plano de control de Ray (`compromisos.md`, 1) |

---

## 2. Las seis dimensiones (Conf. 2)

| Dimensión | Twitter/X (histórico) | ActivityPub | Mastodon | Blue Jay (Entrega 2) |
|---|---|---|---|---|
| **1. Estado y datos** | Un único dueño de todos los datos. Empezó con MySQL y Ruby on Rails (Conf. 1) | Cada actor tiene su servidor; los demás guardan copias | Base de datos por instancia; feeds y colas en Redis ("Home feeds, list feeds, and Sidekiq queues … are backed by Redis", `admin/scaling`) | SQLite por servidor en su dispositivo, estado y *outbox* en la misma transacción (D20) |
| **2. Acoplamiento** | Interno | La entrega "SHOULD be performed asynchronously" y "SHOULD … retry … if it fails due to network error" (§7.1) | Asíncrono: la cola `push` de Sidekiq hace la "Delivery of payloads to other servers" (`admin/scaling`) | Asíncrono: *outbox* + `EntregadorActor` (D4, D6, D20) |
| **3. Topología y escala** | Particionado y replicado en infraestructura propia | Federación entre servidores iguales | Federación de instancias | Partición por dominio, un dispositivo por servidor (D19) |
| **4. Descubrimiento** | Interno | Fuera del estándar | WebFinger + documento del actor (no revisado en detalle) | Registro de nombres de Ray / GCS (D16) |
| **5. Fallos parciales** | Caídas visibles al saturarse (la *fail whale*, Conf. 1) | §7.5 deja "timeframes and behavior for dealing with unreachable actors" a cada servidor | La documentación oficial **no** especifica reintentos ni *backoff* | Reintentos con *backoff* (D6), detector de fallos (D22), reconciliación por números de secuencia (D23), *crash-recovery* (D21) |
| **6. Semántica y observabilidad** | Consistencia más fuerte dentro del sistema central | El receptor "MUST perform de-duplication … by comparing the `id`" (§5.2); no define garantías de entrega | Consistencia eventual entre instancias | *At-least-once* + deduplicación = efecto *exactly-once* (D7); FIFO por origen; causal para republicaciones; convergencia medida (`mediciones.md`) |

---

## 3. Aspectos funcionales

| Aspecto | ActivityPub | Mastodon | Blue Jay |
|---|---|---|---|
| **Propagación** | `POST` al inbox de los destinatarios (§7.1). El `sharedInbox` (§4.1, §7.1.3) permite "wide delivery of publicly addressed activities and activities sent to followers" | Entrega asíncrona por Sidekiq. La documentación revisada **no** dice si usa `sharedInbox` | *Push* asíncrono, una copia por servidor destino (equivalente al *shared inbox*, D5); *pull* para dependencias (D12) y reconciliación (D23) |
| **Líneas de tiempo** | No lo define | Feeds en Redis (`admin/scaling`); la documentación no describe si es *fan-out* al escribir o al leer | *Fan-out* al escribir (D8); local y federada (D28); paginación por cursor (D28) |
| **Visibilidad** | Por direccionamiento: `to`, `cc`, … (§6.1) y la colección pública (§5.6) | Cuatro niveles: pública, "Quiet public" (no listada), solo seguidores y "Private mention" (`user/posting`). En el protocolo: `as:Public` en `to` (pública), en `cc` (no listada), colección de seguidores sin `as:Public` (privada), solo mencionados (directa) (`spec/activitypub`) | Los mismos cuatro niveles (D27), con un campo `visibility` y la lista de menciones en el `Note` en lugar de `to`/`cc` |
| **Cuentas protegidas** | `Follow` / `Accept` / `Reject` | Aprobación manual de seguidores | `pending` → `accepted` |
| **Edición** | `Update` reemplaza el objeto entero y el receptor debe verificar que el `Update` y su objeto tengan el mismo origen (§7.3) | Edita una publicación "when the `updated` timestamp is present" (desde 3.5.0, `spec/activitypub`) | `Update` con el `Note` entero y una **versión** que pone el origen; gana la mayor y el *tombstone* gana siempre (D25). No compara relojes de dos máquinas (Conf. 6) |
| **Eliminación** | El receptor "SHOULD remove its representation" y "MAY replace that representation with a `Tombstone`"; nada "can *enforce* remote deletion" (§7.4) | `Delete` "Removes a status from the database" | `Delete` a quien la recibió o la pidió, *tombstone* (D13), y recuperación por reconciliación si el `Delete` se pierde (D23) |
| **Bloqueos** | El servidor debe impedir que el bloqueado interactúe, y "Servers SHOULD NOT deliver Block Activities to their `object`" (§6.9) | **Sí** envía `Block` al servidor del bloqueado, como señal para ocultar; "Not guaranteed" (`spec/activitypub`) | Como Mastodon: envía `Block`, que corta los seguimientos de los dos lados (D26). Se aparta de la recomendación del estándar a cambio de que el bloqueado tampoco siga recibiendo lo público en su servidor |
| **Duplicados y orden** | Deduplicación por `id` (§5.2) | No revisado | Deduplicación + idempotencia (D7); FIFO por destino (D6); espera causal (D12); números de secuencia para detectar pérdidas (D23) |
| **Autenticación entre servidores** | No la define: "there are no strongly agreed upon mechanisms for authentication" (Apéndice B.1) | HTTP Signatures obligatorias, con la clave de **cada actor** (`publicKey` en el documento del actor) y el `Date` dentro de las últimas 12 horas (`spec/security`) | Firma Ed25519 con la clave **del servidor**, atada a remitente, destino y número de secuencia (D24) |
| **Identidad local** | Fuera del estándar | Cuentas con contraseña | Contraseña con *hash* argon2 y sesión por servidor (D29) |
| **Moderación** | Fuera del estándar | Por instancia | Solo bloqueos de usuario (D26) |

---

## 4. Qué toma Blue Jay de cada referencia y en qué difiere

**De ActivityPub** toma:
- el modelo de actores con inbox y las URIs como identificadores;
- los tipos de actividad (`Create`, `Update`, `Delete`, `Follow`, `Accept`, `Reject`, `Announce`, `Undo`, `Block`, `Like`) y el `Tombstone`;
- la deduplicación por `id` (§5.2) y el `Update` como reemplazo completo (§7.3).

Se aparta en el direccionamiento (un campo `visibility` en lugar de `to`/`cc`), en la autenticación (que el estándar no define) en el `Block`, que sí se entrega (§6.9 lo desaconseja), y en el conteo de "me gusta", que el origen envía con un `Update` de un tipo propio (`Likes`, D32).

**De Mastodon** toma:
- la entrega asíncrona por una cola aparte;
- las cuatro visibilidades;
- las cuentas con aprobación manual;
- el envío de `Block` al servidor del bloqueado;
- la autenticación obligatoria entre servidores.

**Difiere de Mastodon** en:
- La cola es **FIFO por destino y acotada**, con *dead letter* explícita (D6), siguiendo Conf. 3 y Conf. 4.
- **Detecta y recupera pérdidas** con números de secuencia por par de servidores y reconciliación (D23), y un detector con sospecha y encarnación (D22). La documentación de Mastodon no describe un mecanismo así.
- **Retiene una republicación hasta tener su original** (D12), para garantizar consistencia causal (Conf. 6).
- Ordena las ediciones con una **versión** del único escritor, no con la hora (`updated`) del origen (D25).
- Firma con una clave por **servidor**, no por actor (D24): más simple, protege lo mismo entre servidores.
- Define por escrito qué pasa en cada caso de visibilidad (`visibilidad.md`) y de fallo (`fallos.md`).
- **No es independiente de un plano de control**: Mastodon no tiene GCS; Blue Jay sí, por Ray (D19). Es su mayor diferencia arquitectónica y la razón de la Etapa N opcional (transporte HTTP sobre el mismo núcleo, D2).

**Frente a Twitter/X**, Blue Jay renuncia a que un solo dueño garantice consistencia fuerte y borrado efectivo. A cambio obtiene independencia administrativa y, en la federación, disponibilidad ante la caída de un servidor. Es el compromiso CAP de Conf. 1. Los números de ese compromiso están en `compromisos.md` (convergencia en menos de 1 s tras un corte, sin pérdidas, con detector y reconciliación; `mediciones.md`, 2).

---

## 5. Lo que no se verificó

- La arquitectura histórica de Twitter/X (modelo híbrido de líneas de tiempo, almacenamiento) más allá de lo que cita Conf. 1.
- En Mastodon: la política de reintentos de la cola `push`, el uso del `sharedInbox` y cómo arma las líneas de inicio. La documentación oficial revisada no lo especifica; habría que leer su código fuente.
