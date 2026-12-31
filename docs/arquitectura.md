# Arquitectura

Arquitectura de Blue Jay: la **Entrega 1** (versión con Ray en un nodo) y la **Entrega 2** (un servidor por dispositivo, con persistencia, detector de fallos, reconciliación y firmas). Las decisiones citadas (D1–D31) están en `decisiones.md`; la semántica de visibilidad, en `visibilidad.md`; el comportamiento ante fallos, en `fallos.md`; los retardos medidos, en `mediciones.md`; el análisis de compromisos, en `compromisos.md`; y cómo desplegarlo, en `despliegue.md`.

---

## 1. Visión general

Blue Jay es una red social **federada**: varios servidores, cada uno administrado por separado, cuyos usuarios se siguen y se leen entre servidores.

Según la clasificación de Conf. 1:
- Es un sistema **descentralizado**: el **control** está repartido. Ningún servidor manda sobre los demás y cada uno es dueño de sus usuarios y publicaciones.
- Es una **topología híbrida**: entre usuarios y su servidor es cliente-servidor; entre servidores es de igual a igual (todos los servidores tienen el mismo rol).
- El eje de escalabilidad principal es el **administrativo**: no hay autoridad única ni configuración global.

Según los estilos de Conf. 2, la arquitectura es **híbrida**:
- **Dentro de un servidor**, las operaciones de sus usuarios son llamadas directas a su actor (cliente/servidor).
- **Entre servidores**, la comunicación es **orientada a eventos**: el servidor de origen emite actividades y no espera a que los destinos las procesen (D4).

Ray es el **middleware** (Conf. 1 y 2): resuelve el transporte, el descubrimiento por nombre y la ubicación de los procesos. En la Entrega 1 todo corría en una máquina; en la Entrega 2 cada servidor vive en su propio dispositivo (D19), con el mismo código de federación.

---

## 2. Componentes

```mermaid
flowchart LR
    D["Driver<br/>bluejay.demo / bluejay.medir / API web / pruebas"]

    subgraph RAY["Clúster de Ray (namespace bluejay)"]
        GCS[("GCS<br/>registro de actores con nombre")]

        subgraph A["alpha.local"]
            SA["ServidorActor<br/>(núcleo ServidorBlueJay)"]
            EA["EntregadorActor<br/>colas por destino"]
            SA -- encolar --> EA
        end

        subgraph B["beta.local"]
            SB["ServidorActor<br/>(núcleo ServidorBlueJay)"]
            EB["EntregadorActor<br/>colas por destino"]
            SB -- encolar --> EB
        end

        subgraph G["gamma.local"]
            SG["ServidorActor<br/>(núcleo ServidorBlueJay)"]
            EG["EntregadorActor<br/>colas por destino"]
            SG -- encolar --> EG
        end

        EA -- "inbox(actividad)" --> SB
        EA -- "inbox(actividad)" --> SG
        EB -- "inbox(actividad)" --> SA
        EB -- "inbox(actividad)" --> SG
        EG -- "inbox(actividad)" --> SA
        EG -- "inbox(actividad)" --> SB
    end

    D -- "publicar, seguir, leer..." --> SA
    D -- "publicar, seguir, leer..." --> SB
    D -- "publicar, seguir, leer..." --> SG
    SA -. "get_actor(dominio)" .-> GCS
    EA -. "get_actor(dominio)" .-> GCS
```

| Componente | Qué es | Responsabilidad |
|---|---|---|
| **Driver** (`bluejay/demo.py`, `bluejay/medir.py`, pruebas; también la API web con `BLUEJAY_BACKEND=ray`) | Proceso principal de Ray (Conf. 2) | Crea los servidores y actúa en nombre de los usuarios: publicar, seguir, leer. La demo de esta entrega es un script; la interfaz web es un complemento que usa los mismos actores (`docs/api.md`). |
| **`ServidorActor`** | Actor asíncrono con nombre, uno por dominio (D1, D17) | Envuelve el núcleo. Recibe las operaciones de sus usuarios y las actividades de otros servidores (`inbox`). Responde a `obtener_objeto` y `obtener_actor`. |
| **`ServidorBlueJay`** (núcleo) | Clase de Python puro, dentro de cada `ServidorActor` (D2) | Todo el estado y la lógica: usuarios, publicaciones, seguimientos, visibilidad, líneas de tiempo. Devuelve las entregas a realizar. |
| **`EntregadorActor`** | Actor, uno por dominio | Colas FIFO acotadas por destino, reintentos con *backoff* y *dead letter* (D6). Es el *buffer* que desacopla al servidor de los destinos (D4). |
| **GCS** | Servicio de control de Ray (Conf. 2) | Registro de actores con nombre: resuelve un dominio a su actor (D16). |

En la Entrega 2 se suman, dentro de cada `ServidorActor`:

| Pieza | Dónde | Responsabilidad |
|---|---|---|
| **`Almacen`** | `bluejay/ray_app/almacen.py` | SQLite del servidor en el disco de su dispositivo: estado, *outbox*, lo enviado (para reconciliar), secuencias y metadatos (D20, D23) |
| **Detector de fallos** | `bluejay/dominio/detector.py` + bucle en el actor | *Ping* periódico a los pares: vivo / sospechoso / caído, con encarnación (D22) |
| **Registro de entrada** | `bluejay/dominio/reconciliacion.py` | Último número consecutivo recibido de cada origen; detecta huecos (D23) |
| **Firmante** | `bluejay/dominio/firmas.py` | Clave Ed25519 del servidor; firma lo que sale y verifica lo que entra (D24) |
| **Web del dispositivo** | `bluejay/nodo.py` + `bluejay/web/` | API y frontend de **su** dominio, con inicio de sesión (D29) |

### 2.1 Despliegue (Entrega 2)

```mermaid
flowchart TB
    subgraph D1["Dispositivo 1 · nodo cabeza · recurso bluejay_alpha"]
        GCS[("GCS de Ray")]
        WA["Web alpha<br/>bluejay.nodo :8000"]
        SA["ServidorActor alpha.local"] --- EA["EntregadorActor"]
        DBA[("data/alpha.local.db")]
        SA --- DBA
        WA --> SA
    end
    subgraph D2["Dispositivo 2 · trabajador · recurso bluejay_beta"]
        WB["Web beta"] --> SB["ServidorActor beta.local"]
        SB --- EB["EntregadorActor"]
        DBB[("data/beta.local.db")]
        SB --- DBB
    end
    subgraph D3["Dispositivo 3 · trabajador · recurso bluejay_gamma"]
        WG["Web gamma"] --> SG["ServidorActor gamma.local"]
        SG --- EG["EntregadorActor"]
        DBG[("data/gamma.local.db")]
        SG --- DBG
    end
    N1["Navegador"] --> WA
    N2["Navegador"] --> WB
    N3["Celular"] --> WG
    EA -- "inbox firmado" --> SB
    EB -- "inbox firmado" --> SG
    EG -- "inbox firmado" --> SA
    SB -. "registro y ubicación" .-> GCS
    SG -. "registro y ubicación" .-> GCS
```

- Cada dispositivo se une al clúster ofreciendo el recurso de su servidor; el servidor y su entregador piden ese recurso, así que **solo** pueden vivir ahí (D19). Son `detached` y se reinician solos cuando su nodo vuelve (D21).
- Cada servidor escribe solo en su disco (*shared-nothing*, Conf. 3). No hay base compartida.
- El GCS está en el dispositivo 1: es el plano de control central de Ray y un **punto único de falla** (`fallos.md`, 13; `compromisos.md`).

---

## 3. Las seis dimensiones aplicadas a Blue Jay

Las seis dimensiones de responsabilidad de Conf. 2 permiten evaluar la arquitectura sin bajar todavía a los mecanismos:

| Dimensión | En Blue Jay (Entrega 1; los cambios de la Entrega 2 entre corchetes) |
|---|---|
| **1. Estado y datos** | Estado encapsulado y privado por servidor (*shared-nothing*, Conf. 3). Cada servidor es **la fuente de verdad** de sus usuarios y publicaciones. Las copias de contenido remoto son **cachés**, no fuentes de verdad. [Persistido en el disco del dispositivo de cada servidor, D20.] |
| **2. Acoplamiento** | **Asíncrono** entre servidores: publicar no espera a los destinos (D4). Síncrono solo en dos casos: las operaciones del driver sobre su propio servidor y `obtener_objeto` (D12), que siempre tiene *timeout*. |
| **3. Topología y escala** | Particionamiento **por dominio**: cada usuario vive en un solo servidor. La escala viene de agregar servidores independientes, no de replicar uno. |
| **4. Descubrimiento y scheduling** | Descubrimiento por **registro** (GCS de Ray, D16). Ray decide en qué proceso corre cada actor. [Ubicación forzada con un recurso por dispositivo, D19.] |
| **5. Fallos parciales** | Se asume que los servidores fallan de forma independiente: modo *offline* (D14), reintentos con *backoff*, *dead letter*, *timeouts* en toda llamada remota (D6, D17). Un destino caído degrada solo sus entregas, sin derrumbar a los demás. [Fallos reales: *crash-recovery* con SQLite y reinicio del actor (D20, D21), detector de fallos (D22), reconciliación de lo perdido (D23).] |
| **6. Semántica y observabilidad** | Entrega *at-least-once* con efecto *exactly-once* (D7); orden FIFO por origen; consistencia eventual y causal para republicaciones (`visibilidad.md`, sección 7). Observabilidad con `estado()` y `transporte()` (pendientes y *dead letters* del entregador). Retardos y convergencia medidos en `mediciones.md`. [Estado de los pares, encarnación y reconciliación en la pantalla Configuración; mediciones entre dispositivos con un solo reloj, D31.] |

---

## 4. Flujos principales

### 4.1 Publicar y llegar a un seguidor remoto

Beto (`beta`) publica y Ana (`alpha`), que lo sigue, lo ve en su inicio.

```mermaid
sequenceDiagram
    autonumber
    participant Dr as Driver
    participant SB as ServidorActor beta
    participant EB as EntregadorActor beta
    participant SA as ServidorActor alpha

    Dr->>SB: publicar("beto", "Hola", public)
    SB->>SB: núcleo: crea la publicación, la pone en el perfil e inicio de Beto,<br/>calcula destinos (servidores con seguidores aceptados)
    SB-)EB: encolar("alpha.local", Create)
    SB-->>Dr: URI de la publicación (sin esperar la entrega)
    EB->>SA: inbox(Create) [con timeout]
    SA->>SA: ¿ID ya procesado? No → guarda la copia<br/>y la inserta en el inicio de Ana (fan-out al escribir)
    SA-->>EB: OK
    EB->>EB: quita el mensaje de la cola de alpha
```

Si `alpha` está *offline* en el paso 5, la llamada falla y el mensaje se queda primero en la cola de `alpha`. El entregador lo reintenta con *backoff* hasta que `alpha` vuelva o se agoten los intentos (D6, D14).

### 4.2 Seguir a una cuenta protegida remota

```mermaid
sequenceDiagram
    autonumber
    participant Dr as Driver
    participant SA as ServidorActor alpha
    participant SB as ServidorActor beta

    Dr->>SA: seguir("ana", "@beto@beta.local")
    SA->>SA: Seguimiento(ana → beto, pending, actividad=F)
    SA-)SB: Follow (id F) [vía EntregadorActor alpha]
    SB->>SB: Beto es protegida → solicitud pendiente
    Dr->>SB: aceptar("beto", ana)
    SB->>SB: Seguimiento(ana → beto, accepted)
    SB-)SA: Accept(F) [vía EntregadorActor beta]
    SA->>SA: busca el seguimiento por F → accepted
    Note over SA,SB: Desde aquí, las publicaciones de Beto se envían a alpha.
```

Si Beto no fuera protegida, `beta` respondería con `Accept` sin intervención (pasos 4 y 5 automáticos).

### 4.3 Republicar contenido de un tercer servidor

Ana (`alpha`) republica una publicación de Beto (`beta`). Caro (`gamma`) sigue a Ana, pero `gamma` no tiene la publicación original.

```mermaid
sequenceDiagram
    autonumber
    participant SA as alpha
    participant SG as gamma
    participant SB as beta (origen)

    SA-)SG: Announce(original = URI de beta)
    SG->>SG: no tiene el original → guarda el Announce<br/>en pendientes por dependencia (D12)
    SG-->>SA: OK (entrega confirmada)
    SG->>SB: obtener_objeto(URI, solicitante = gamma) [con timeout]
    SB->>SB: ¿gamma puede verla? Es pública → sí.<br/>Registra que gamma la pidió (para el Delete)
    SB-->>SG: publicación original
    SG->>SG: guarda el original y luego inserta la republicación<br/>en el inicio de Caro (original antes que republicación)
```

Si `beta` no responde en el paso 4, `gamma` reintenta la obtención con *backoff*. La republicación sigue sin mostrarse mientras tanto.

### 4.4 Eliminar

`beta` envía `Delete` a todos los servidores que recibieron la publicación (D5) o la pidieron (D12). Cada receptor borra su copia, la quita de las líneas de tiempo, elimina las republicaciones locales y guarda un *tombstone* (D13).

---

### 4.5 *Crash* de un dispositivo y recuperación (Entrega 2)

```mermaid
sequenceDiagram
    autonumber
    participant SB as ServidorActor beta
    participant GCS as GCS
    participant Ray as Ray (nodo de gamma)
    participant SG as ServidorActor gamma
    participant DB as SQLite de gamma

    Note over SG: el dispositivo de gamma se apaga
    SB->>SG: inbox(Create, seq=7, firma) ✗ RayActorError
    SB->>SB: reintenta con backoff (D6)
    SB->>SG: latido ✗ ✗ ✗ → gamma "caído" (D22)
    SB->>SB: la cola hacia gamma espera, sin gastar intentos
    Note over GCS,Ray: el dispositivo vuelve a unirse con bluejay_gamma
    GCS->>Ray: reiniciar los actores de gamma (max_restarts=-1, D21)
    Ray->>SG: constructor
    SG->>DB: carga estado, outbox, secuencias, clave; encarnación+1
    SG->>SB: reconciliar(gamma, último consecutivo) (D23)
    SB->>SG: latido ✓ encarnación nueva → "reinicio" → despierta la cola
    SB->>SG: inbox(Create, seq=7, firma) ✓
```

### 4.6 Reconciliación de una pérdida (Entrega 2)

Beta envió a alpha los números 1 a 5; el 3 quedó en *dead letter*.

```mermaid
sequenceDiagram
    autonumber
    participant EB as EntregadorActor beta
    participant SA as ServidorActor alpha
    participant SB as ServidorActor beta

    EB->>SA: inbox(..., seq=4)
    SA->>SA: consecutivo=2, llega 4 → hueco
    SA->>SB: reconciliar("alpha.local", desde=2)
    SB->>SB: busca en "enviadas" lo de alpha con seq > 2
    SB-->>SA: {ultimo: 5, primero_retenido: 1}
    SB->>EB: (vuelve a poner 3, 4 y 5 en el outbox, ya firmados)
    EB->>SA: inbox(..., seq=3) → consecutivo=4
    EB->>SA: inbox(..., seq=4) → repetido, se ignora (D7)
```

El origen **reenvía** en lugar de devolver el contenido: así nadie puede pedir lo destinado a otro servidor diciendo ser él.

---

## 5. Contrato entre servidores: las actividades

Los servidores solo se comunican mediante **actividades**: diccionarios con la forma de ActivityPub (subconjunto). Son el contrato de la federación (D2).

| Tipo | Significado | Lo envía |
|---|---|---|
| `Create` | Nueva publicación | Autor → servidores con seguidores |
| `Delete` | Publicación eliminada | Autor → servidores que la recibieron o pidieron |
| `Announce` | Republicación | Quien republica → servidores con sus seguidores |
| `Undo(Announce)` | Deshacer republicación | Igual que `Announce` |
| `Follow` | Solicitud de seguimiento | Seguidor → servidor del seguido |
| `Accept` / `Reject` | Respuesta a un `Follow` | Seguido → servidor del seguidor |
| `Undo(Follow)` | Dejar de seguir | Seguidor → servidor del seguido |
| `Update(Note)` | Edición, con versión (D25) | Autor → servidores que tienen copia |
| `Update(Person)` | Cambio de perfil | Usuario → servidores de quienes lo siguen o él sigue |
| `Block` / `Undo(Block)` | Bloquear / desbloquear (D26) | Quien bloquea → servidor del bloqueado |
| `Like` / `Undo(Like)` | Dar / quitar "me gusta" (D32) | Quien lo da → servidor de origen de la publicación |
| `Update(Likes)` | Nuevo conteo de "me gusta", con versión (D32) | Origen → servidores que tienen copia |

En la Entrega 2, cada entrega viaja como `inbox(actividad, remitente, seq, firma)`: el número de secuencia hacia ese destino (D23) y la firma Ed25519 de la actividad con su sobre (D24).

Reglas del contrato (Conf. 4):

- **Identidad:** toda actividad lleva un `id` único. Es la base de la deduplicación (D7).
- **Compatibilidad hacia adelante:** el receptor **ignora los campos que no conoce**. Una versión más nueva de un servidor puede agregar campos sin romper a las anteriores.
- **Serialización:** dentro de Ray las actividades viajan con la serialización del middleware (`pickle`). Se mantienen como diccionarios de tipos simples para que la versión HTTP las envíe como JSON sin cambios.

---

## 6. Semántica de la comunicación

| Interacción | Tipo (Conf. 4) | Semántica |
|---|---|---|
| Driver → su `ServidorActor` | Síncrona (llamada a un objeto remoto con estado) | El driver espera la respuesta. |
| `ServidorActor` → su `EntregadorActor` | Asíncrona respecto de la entrega | El servidor espera solo a que la cola acepte la actividad (`encolar` vuelve enseguida), no a que llegue al destino. La operación del usuario no depende de otros servidores. |
| `EntregadorActor` → `inbox` remoto | Asíncrona + persistente (en la cola; en la Entrega 2, también en el *outbox* de SQLite, D20) | *At-least-once* con reintentos; FIFO por destino; *dead letter* tras N intentos (D6). |
| `inbox` (receptor) | — | Deduplicación por ID e idempotencia: efecto *exactly-once* (D7). |
| `latido` (detector, D22) | Síncrona con *timeout* | *Ping* periódico; responde la encarnación. Un servidor *offline* no responde. |
| `reconciliar` (D23) | Síncrona con *timeout*, respuesta por *push* | El receptor pide desde qué número le falta; el origen lo vuelve a poner en su *outbox* (persistente) y responde solo qué retiene. |
| `clave_publica` (D24) | Síncrona con *timeout* | Se pide la primera vez y al fallar una verificación (rotación). |
| `obtener_objeto` | Síncrona con *timeout* | Petición–respuesta puntual (*pull*, Conf. 5) para resolver dependencias (D12). Solo el origen sirve sus publicaciones. Responde el `Note`, un `Tombstone` si se eliminó (como el `410 Gone` de ActivityPub) o nada si no existe o el servidor que la pide no puede verla. |

**Llamar a un método de un actor de Ray es un RPC hacia un objeto remoto** (Conf. 4). No se puede tratar como una llamada local:
- Un *timeout* no dice si el destino procesó la actividad.
- La referencia puede quedar inválida si el actor se reinicia.

Por eso toda llamada remota tiene *timeout* y reintento (D6, D16).

---

## 7. Concurrencia dentro de un servidor

- Cada `ServidorActor` procesa sus mensajes **uno por vez entre puntos de espera**: no hay *data races* en su estado (D1).
- Los métodos son asíncronos. Mientras uno espera una respuesta remota (`await`), el actor puede atender otro. Así se evita el *deadlock* por espera circular entre servidores (Conf. 3).
- **Regla de diseño (D17):** ninguna decisión "leer → verificar → actualizar" se parte con un `await` en el medio. Si se necesita una respuesta remota, al volver se **vuelve a verificar** el estado antes de modificarlo, para evitar carreras lógicas (Conf. 3).
- **Ninguna espera es infinita:** toda llamada remota usa `asyncio.wait_for(..., timeout)`.

---

## 8. Modelo de datos

Los modelos están en `bluejay/dominio/modelos.py`. Todas las fechas están en UTC.

```mermaid
classDiagram
    class Usuario {
        username
        dominio
        nombre
        protegida
        creado
        clave_hash
        uri()
        handle()
    }
    class ActorRemoto {
        uri
        nombre
        protegida
        obtenido
    }
    class Publicacion {
        uri
        autor
        contenido
        visibilidad
        publicada
        recibida
        menciones
        version
        editada
        es_republicable()
        clave_orden()
    }
    class Republicacion {
        uri
        actor
        publicacion
        publicada
        recibida
    }
    class Seguimiento {
        seguidor
        seguido
        estado
        actividad
        creado
        aceptar()
    }
    class Tombstone {
        uri
        eliminada
    }
    Publicacion --> Usuario : autor (o ActorRemoto)
    Republicacion --> Publicacion : publicacion
    Seguimiento --> Usuario : seguidor / seguido
    Tombstone ..> Publicacion : reemplaza a la eliminada
```

| Modelo | Qué representa | Fuente de verdad |
|---|---|---|
| `Usuario` | Usuario alojado en este servidor | Este servidor |
| `ActorRemoto` | Copia en caché de un usuario de otro servidor (con fecha de obtención) | Su servidor de origen |
| `Publicacion` | Publicación propia, o copia de una remota. `publicada` es la hora del origen (orden, D9); `recibida`, la hora de llegada (medición del retardo). `menciones` es la audiencia de una "directa" (D27); `version` ordena las ediciones (D25). | Su servidor de origen |
| `Republicacion` | Republicación (`Announce`); su URI es el ID de la actividad | El servidor de quien republica |
| `Seguimiento` | Relación dirigida A → B, `pending` o `accepted`, con el ID del `Follow` | Ambos servidores guardan su lado |
| `Tombstone` | Marca de una publicación eliminada (D13) | — |

**Estado de cada servidor** (en `ServidorBlueJay`, `bluejay/dominio/servidor.py`):

| Estructura | Uso |
|---|---|
| Usuarios locales y actores remotos en caché | Identidades |
| Publicaciones, republicaciones y *tombstones* | Contenido propio y copias |
| Seguimientos | Grafo dirigido; de él salen los destinos de cada entrega (D5) |
| Línea de inicio por usuario local | *Fan-out* al escribir (D8) |
| IDs de actividades procesadas, con su fecha | Deduplicación (D7), podada con una ventana (D30) |
| Republicaciones pendientes por dependencia | Espera causal (D12) |
| Servidores que recibieron o pidieron cada publicación propia | Destinos del `Delete` y del `Update` (D13, D25) |
| Bloqueos (quien bloquea, a quién) | Filtro al leer y al seguir (D26) |

**Estado de cada entregador:** una cola FIFO acotada por dominio destino, con la actividad, su número de secuencia, su firma y su contador de intentos (el contador es de cada actividad, no del destino; ver `fallos.md`, 2), un bucle `asyncio` por destino que intenta la cabeza de su cola, los destinos que el detector ve caídos (D22) y la lista acotada de *dead letters* con su motivo (D6, D30).

**Estado persistido** (D20), en `data/<dominio>.db`. Sin persistencia (un solo nodo) es la misma base en memoria:

| Tabla | Contenido |
|---|---|
| `estado` | Una fila: todo el estado del núcleo en JSON, con número de versión del formato (se migra al cargar) |
| `outbox` | Entregas no confirmadas: `id` creciente, destino, actividad, número de secuencia y firma. Se insertan en la misma transacción que el estado que las generó |
| `enviadas` | Lo enviado a cada destino, con su número y firma, aunque ya esté confirmado: lo que se reenvía al reconciliar (D23). Se poda (D30) |
| `secuencias` | Último número usado hacia cada destino (D23) |
| `metadatos` | Encarnación (D21, D22), clave privada (D24) y registro de entrada (D23) |

---

## 9. Límites conocidos de esta arquitectura

| Límite | Consecuencia | Estado |
|---|---|---|
| Todos los actores en una máquina: **un solo dominio de fallo** (Conf. 3) | La independencia de los servidores es lógica, no física | **Resuelto** en la Entrega 2: un dispositivo por servidor (D19) |
| Estado en memoria (D3) | Un *crash* pierde el estado del servidor | **Resuelto** en multinodo: SQLite y reinicio del actor (D20, D21). Sigue en memoria en un solo nodo |
| Sin autenticación entre servidores (D15) | Un servidor podría hacerse pasar por otro | **Resuelto**: firmas Ed25519 (D24) |
| Sin reconciliación por *pull* | Lo que pasa a *dead letter* no se recupera | **Resuelto** dentro de la ventana de retención (D23, D30) |
| *Dead letters*, *tombstones* e IDs procesados sin límite | Crecen con el uso | **Resuelto**: topes y ventana (D30) |
| **GCS en el nodo cabeza** (D16, D19) | Si cae el dispositivo 1, cae todo el clúster | **Abierto.** Es el plano de control de Ray. Lo eliminaría la federación por HTTP (Etapa N, opcional) |
| **Partición** | El lado aislado queda sin servicio, incluso para sus propios usuarios | **Abierto.** Compromiso de CAP heredado de Ray (`compromisos.md`) |
| Estado serializado entero en cada escritura (D20) | El costo crece con el tamaño del estado (`mediciones.md`, 3) | Aceptable para la demo; tablas por entidad si creciera |
| Sin réplicas | Si se rompe el disco de un dispositivo, se pierde su servidor | **Abierto**, fuera del alcance |

El detalle de cada escenario de fallo, con su prueba, está en `fallos.md`.
