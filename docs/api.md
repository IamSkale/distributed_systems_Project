# API web (frontend)

Contrato JSON entre el frontend (`templates/`, `static/`) y el sistema. Es estable: responde igual sobre los núcleos en un solo proceso (`BackendLocal`, por defecto) y sobre los actores de Ray (`BackendRay`, con `BLUEJAY_BACKEND=ray`), **sin cambiar rutas ni formatos**.

## Arranque

```bash
uv run python -m bluejay.web            # http://127.0.0.1:8000
uv run python -m bluejay.web --reload   # reinicia al cambiar el código Python
```

- `/`: el frontend (`templates/index.html`). `/static/...`: los archivos de `static/`.
- `/docs`: documentación interactiva generada por FastAPI, para probar cada ruta desde el navegador.
- Al arrancar se cargan **datos de ejemplo** (el comienzo del guion de la demo):

| Servidor | Usuarios | Relaciones y contenido |
|---|---|---|
| `alpha.local` | `ana`, `dani` | Ana sigue a Beto (aceptado); Dani sigue a Ana. Ana publicó y republicó "Hola desde beta". |
| `beta.local` | `beto` (cuenta protegida) | Una publicación pública y una "solo seguidores". |
| `gamma.local` | `caro` | Caro sigue a Ana y ve la republicación. |

- Con `bluejay.web` el estado está **en memoria**: al reiniciar se pierde y se vuelve a cargar la semilla. Con `bluejay.nodo` se guarda en disco (D20).
- Si el servidor no puede guardar un cambio (p. ej., disco lleno), responde **503** y el cambio no se aplica.
- El frontend llama a la API del **mismo origen** que sirvió la página. CORS está abierto: también puede servirse desde otro servidor de desarrollo (p. ej., Live Server) indicando la API con `?api=http://127.0.0.1:8000`.
- **Un servidor por dispositivo** (Entrega 2): `uv run python -m bluejay.nodo --dominio beta.local` sirve la misma API, pero `/api/servidores` devuelve solo su dominio y las rutas de otros dominios responden `404`. Arranca sin datos de ejemplo, salvo con `--semilla` (solo los de su dominio). **Exige iniciar sesión** (ver "Sesión"). Ver `despliegue.md`.
- Los usuarios de ejemplo tienen la contraseña `bluejay` (también en modo abierto, para poder probar el inicio de sesión).

## Conceptos

- **Dos modos** (D29), que se consultan con `GET /api/sesion`:
  - **Abierto** (`bluejay.web`, Entrega 1): sin inicio de sesión. El frontend elige **servidor** (`dominio`) y **usuario** (`username`) y los pone en la ruta. Las lecturas reciben `?visto_por=<username>` para aplicar la visibilidad (`visibilidad.md`).
  - **Con sesión** (`bluejay.nodo`, Entrega 2): cada persona entra con su contraseña. Las rutas `…/usuarios/{username}/…` que modifican o son personales (inicio, solicitudes, bloqueados) responden `401` sin sesión y `403` si `username` no es el de la sesión. `visto_por` se ignora: quién mira lo dice la sesión.
- **Identificadores:** los usuarios se identifican con su *handle* `@usuario@servidor`, que también vale sin la `@` inicial o como URI (`https://alpha.local/users/ana`). Las publicaciones, con su URI (`https://beta.local/posts/<uuid>`); como contiene `/`, va siempre **en el cuerpo**, no en la ruta.
- **Fechas:** texto ISO 8601 en UTC (`2026-11-23T21:51:05.894575Z`). El frontend las formatea ("Hace 2 h").
- **Consistencia eventual:** una acción en un servidor llega a los demás después. Con `BackendLocal` es casi inmediata; con Ray hay retardo real, así que **el frontend debe volver a pedir las líneas** (al enfocar la pestaña o cada pocos segundos) en vez de suponer que ya están al día.
- **Errores:** `{"detail": "mensaje"}` con `404` (no existe o no se puede ver), `400` (operación no permitida: texto vacío o de más de 500 caracteres, republicar algo "solo seguidores", una "directa" sin menciones, seguir a alguien con un bloqueo de por medio, un cursor mal formado, usuario repetido…), `401`/`403` (sesión, D29), `503` (el servidor no pudo guardar, D20, no está disponible o tardó demasiado en responder, D17) o `422` (cuerpo mal formado).

## Formatos

**Actor**

```json
{ "uri": "https://beta.local/users/beto", "handle": "@beto@beta.local", "nombre": "Beto" }
```

`nombre` puede ser `null` si el servidor aún no conoce a ese usuario remoto: mostrar el handle.

**Elemento de línea de tiempo** (inicio y perfil)

```json
{
  "uri": "https://beta.local/posts/07ae…",
  "autor": { "uri": "…", "handle": "@beto@beta.local", "nombre": "Beto" },
  "contenido": "Hola desde beta 👋",
  "visibilidad": "public",
  "publicada": "2026-11-23T21:51:05.894575Z",
  "republicable": true,
  "republicacion": {
    "uri": "https://alpha.local/activities/0fdb…",
    "actor": { "uri": "…", "handle": "@ana@alpha.local", "nombre": "Ana" },
    "publicada": "2026-11-23T21:51:05.895107Z"
  },
  "republicada_por_mi": true,
  "likes": { "cantidad": 3, "le_gusta": false },
  "editada": null,
  "version": 1,
  "menciones": [],
  "cursor": "2026-11-23T21:51:05.895107+00:00|https://alpha.local/activities/0fdb…"
}
```

- `republicacion` es `null` si el elemento es la publicación misma. Si no, mostrar "🔁 Ana republicó" arriba de la publicación.
- La lista ya viene **ordenada** (más reciente primero). En el inicio, una misma `uri` puede salir **varias veces**: la publicación (`republicacion: null`) y una por cada persona seguida que la republicó (D10). Para distinguir elementos, usar `cursor`, no `uri`.
- `republicada_por_mi` es si `visto_por` ya la republicó: sirve para mostrar "Deshacer" aunque el elemento aparezca por otro motivo.
- `visibilidad`: `"public"`, `"unlisted"`, `"followers"` (candado) o `"direct"` (sobre). Si `republicable` es `false`, deshabilitar el botón de republicar.
- `editada`: fecha de la última edición, o `null`. `version` sube con cada edición (D25).
- `menciones`: handles mencionados al publicar; en una `"direct"` son su audiencia (D27).
- `cursor`: para pedir la página siguiente con `?antes=<cursor del último elemento>` (D28).
- Para saber si el usuario actual puede eliminar: `autor.handle == "@<username>@<dominio>"`.
- `likes.cantidad` suma los de todos los servidores (D32). Es consistencia eventual: tras un "me gusta", otro servidor puede tardar un poco en mostrarlo. `likes.le_gusta` es si `visto_por` ya le dio "me gusta".

**Perfil**

```json
{
  "uri": "https://beta.local/users/beto", "handle": "@beto@beta.local", "local": true,
  "nombre": "Beto", "protegida": true, "seguidores": 1, "siguiendo": 0,
  "relacion": "accepted"
}
```

- `relacion`: cómo se relaciona `visto_por` con este usuario: `"accepted"` (lo sigue), `"pending"` (solicitud enviada) o `null`. Sirve para el botón Seguir / Solicitud enviada / Dejar de seguir.
- `bloqueado`: `visto_por` bloqueó a este usuario. `te_bloquea`: este usuario bloqueó a `visto_por` (D26).
- `seguidores` y `siguiendo` son `null` para usuarios remotos: cada servidor solo conoce su parte del grafo.

## Rutas

### Sesión (D29)

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/sesion` | — | `{"modo": "abierto" \| "sesion", "usuario": {"dominio", "username"} \| null}` |
| POST | `/api/{dominio}/registro` | `{"username", "nombre", "clave", "protegida": false}` | `201` + Perfil, y abre la sesión |
| POST | `/api/{dominio}/sesion` | `{"username", "clave"}` | `{"dominio", "username"}` y la *cookie*; `401` si no coinciden |
| DELETE | `/api/sesion` | — | `{"ok": true}` |

La sesión es una *cookie* `bluejay_sesion`, `HttpOnly` y `SameSite=Lax`, propia de la web de cada servidor. La contraseña necesita al menos 6 caracteres; se guarda solo su *hash* argon2.

### Servidores

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/servidores` | — | `[{"dominio", "online"}]` |
| GET | `/api/servidores/{dominio}` | — | `{"dominio", "online", "estado": {...contadores}, "pendientes": [{"destino","tipo","id","intentos","seq"}], "dead_letters": [{"destino","tipo","id","motivo"}], "total_dead_letters", "encarnacion", "pares": [{"dominio","estado","encarnacion","fallos","ultimo_contacto"}], "reconciliacion": {"enviadas", "recibidas", "con_hueco", "perdidas"}}` |
| PUT | `/api/servidores/{dominio}/conexion` | `{"online": false}` | `{"dominio", "online"}` |

- `pares`: lo que el detector de fallos sabe de cada servidor conocido: `"vivo"`, `"sospechoso"` o `"caido"`, y su encarnación (D22).
- `reconciliacion`: último número enviado a cada destino y recibido de cada origen, orígenes con un hueco pendiente y actividades dadas por perdidas (D23). Con `BackendLocal` (sin Ray) es `null` y `pares` está vacío.
- `dead_letters` guarda las últimas 1000; `total_dead_letters` las cuenta todas (D30).

`conexion` simula la desconexión de un servidor (D14). Con sesión, solo un usuario de ese servidor puede cambiarla. Sus usuarios siguen pudiendo publicar y leer, pero no recibe ni envía actividades; las entregas quedan en `pendientes` y salen al reconectar. Es el paso 9 de la demo.

### Usuarios y perfiles

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/{dominio}/usuarios?visto_por=` | — | `[Perfil]` de los usuarios de ese servidor |
| POST | `/api/{dominio}/usuarios` | `{"username", "nombre", "protegida": false}` | `201` + Perfil. Solo en modo abierto (con sesión, `403`: usar `/registro`) |
| GET | `/api/{dominio}/perfiles/{handle}?visto_por=` | — | Perfil (local o remoto) |
| PATCH | `/api/{dominio}/usuarios/{username}/perfil` | `{"nombre"?, "protegida"?}` | Perfil. Envía `Update(Person)` a los servidores que lo conocen |
| GET | `/api/{dominio}/perfiles/{handle}/publicaciones?visto_por=&limite=20&antes=` | — | `[Elemento]`. Vacía si hay un bloqueo de por medio |

El perfil de un usuario **remoto** muestra solo lo que ese servidor conoce: puede estar incompleto (`visibilidad.md`, sección 4).

### Líneas de tiempo y publicaciones

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/{dominio}/usuarios/{username}/inicio?limite=20&antes=` | — | `[Elemento]` |
| GET | `/api/{dominio}/lineas/local?visto_por=&limite=20&antes=` | — | `[Elemento]`: lo público de este servidor (D28) |
| GET | `/api/{dominio}/lineas/federada?visto_por=&limite=20&antes=` | — | `[Elemento]`: lo público que este servidor conoce (D28) |
| POST | `/api/{dominio}/usuarios/{username}/publicaciones` | `{"texto", "visibilidad": "public" \| "unlisted" \| "followers" \| "direct"}` | `201` + Elemento. Una `"direct"` tiene que mencionar a alguien (`@usuario@dominio`) |
| POST | `/api/{dominio}/usuarios/{username}/editar` | `{"uri", "texto"}` | Elemento con la versión nueva (D25). Solo el autor |
| POST | `/api/{dominio}/usuarios/{username}/eliminar` | `{"uri"}` | `{"ok": true}` |
| POST | `/api/{dominio}/usuarios/{username}/republicar` | `{"uri"}` | `{"uri", "actor", "publicada"}` |
| POST | `/api/{dominio}/usuarios/{username}/deshacer-republicacion` | `{"uri"}` (de la publicación original) | `{"ok": true}` |
| POST | `/api/{dominio}/usuarios/{username}/me-gusta` | `{"uri"}` | `{"cantidad", "le_gusta"}` (alterna; se federa, D32) |

### Seguimiento

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| POST | `/api/{dominio}/usuarios/{username}/seguir` | `{"handle"}` | `{"seguido", "estado": "accepted" \| "pending"}` |
| POST | `/api/{dominio}/usuarios/{username}/dejar-de-seguir` | `{"handle"}` | `{"ok": true}` |
| GET | `/api/{dominio}/usuarios/{username}/solicitudes` | — | `[Actor]` pendientes de aprobar |
| POST | `/api/{dominio}/usuarios/{username}/aceptar` | `{"handle"}` del solicitante | `{"ok": true}` |
| POST | `/api/{dominio}/usuarios/{username}/rechazar` | `{"handle"}` del solicitante | `{"ok": true}` |
| GET | `/api/{dominio}/usuarios/{username}/seguidores` | — | `[Actor]` |
| GET | `/api/{dominio}/usuarios/{username}/siguiendo` | — | `[Actor]` |
| POST | `/api/{dominio}/usuarios/{username}/bloquear` | `{"handle"}` | `{"ok": true}` (D26) |
| POST | `/api/{dominio}/usuarios/{username}/desbloquear` | `{"handle"}` | `{"ok": true}` |
| GET | `/api/{dominio}/usuarios/{username}/bloqueados` | — | `[Actor]` |

Seguir a alguien **remoto** siempre empieza en `"pending"`: pasa a `"accepted"` cuando llega el `Accept` de su servidor (inmediato si la cuenta no es protegida). Ver la relación actualizada con `GET /perfiles/{handle}?visto_por=`.

## Frontend

`static/api.js` llama a estas rutas y `static/script.js` arma la interfaz:

- **Sesión:** en modo abierto, selector de servidor y usuario, y formulario "Nuevo usuario" para crear uno en el servidor elegido; con sesión, pantalla de entrada y registro, y "Salir" cierra la sesión.
- **Inicio**, **Explorar** (pestañas local y federada) y **perfiles**, todas con "Cargar más" (cursor, D28). Mientras se cargaron páginas de más, la actualización automática se detiene para no perderlas.
- **Publicaciones:** selector de las cuatro visibilidades, iconos de cada una, "(editada)", y Editar y Eliminar en las propias.
- **Personas:** "Buscar" por handle abre el perfil con sus publicaciones visibles y los botones Seguir y Bloquear. Al seguir, un aviso explica que solo llega lo nuevo.
- **Seguidores y siguiendo:** los contadores del perfil abren la lista, con acceso a cada perfil. Solo para usuarios de este servidor: de los remotos no se conoce la lista completa.
- **Configuración:** sesión, bloqueados (con Desbloquear) y, por servidor, pendientes y *dead letters* por destino, encarnación, estado de cada par según el detector y estado de la reconciliación.
