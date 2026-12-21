# Blue Jay

Red social federada de micropublicaciones. Varios servidores administrados de forma independiente que permiten a sus usuarios seguirse, publicar mensajes cortos, republicar y ver líneas de tiempo, aunque estén alojados en servidores distintos.

## Objetivo

Construir un servicio de micropublicaciones con:

- Identidades de usuario en servidores independientes.
- Relaciones dirigidas de seguimiento.
- Publicaciones cortas y republicaciones.
- Líneas de tiempo con una semántica de visibilidad documentada.
- Controles de privacidad.
- Interacción entre usuarios de servidores diferentes (federación).
- Manejo definido de cambios remotos, eliminaciones y desconexiones temporales.
- Análisis de los compromisos entre disponibilidad, retardo de propagación y consistencia.

## Referencias

- [ActivityPub (W3C)](https://www.w3.org/TR/activitypub/): estándar abierto de federación entre servidores sociales.
- [Mastodon](https://docs.joinmastodon.org/): implementación desplegada de micropublicaciones federadas sobre ActivityPub.
- Twitter/X: comparación funcional histórica (sin reutilizar su marca).

## Entrega 1: versión con Ray

Cada servidor federado es un actor de Ray con estado propio. Los servidores solo se comunican enviándose actividades con forma de ActivityPub. La documentación está en [docs/](docs/):

| Documento | Contenido |
|---|---|
| [decisiones.md](docs/decisiones.md) | Decisiones de diseño D1–D17 |
| [arquitectura.md](docs/arquitectura.md) | Componentes, flujos, contrato entre servidores y modelo de datos |
| [visibilidad.md](docs/visibilidad.md) | Qué ve cada usuario, en qué orden y con qué garantías |
| [fallos.md](docs/fallos.md) | Desconexiones, eliminaciones y casos límite, con su prueba |
| [mediciones.md](docs/mediciones.md) | Retardo de propagación, convergencia y compromisos |
| [comparacion.md](docs/comparacion.md) | Comparación con Twitter/X, ActivityPub y Mastodon (borrador) |
| [api.md](docs/api.md) | Contrato de la API web |

## Desarrollo

Requisitos: [uv](https://docs.astral.sh/uv/). `uv` descarga Python 3.12 si hace falta.

```bash
uv sync             # crea .venv e instala las dependencias
uv run pytest       # corre las pruebas (incluye tests/federacion/, con actores de Ray reales)
uv run ruff check   # lint
```

`tests/federacion/` levanta actores de Ray de verdad en cada prueba (sin mocks): es la forma de correr y probar la Etapa D sin interfaz, además de lo que sigue.

### Demo con Ray (sin interfaz, por terminal)

```bash
uv run python -m bluejay.demo           # recorre el guion completo (~6 s)
uv run python -m bluejay.demo --pausa   # espera Enter entre un paso y el siguiente
```

Levanta `alpha.local`, `beta.local` y `gamma.local` como actores de Ray (no hay opción de correrlo sobre `BackendLocal`: es la prueba de que la capa de Ray funciona de punta a punta) y recorre los diez pasos del guion: seguir una cuenta protegida, publicar, republicar entre tres servidores, "solo seguidores", eliminar y desconectar un servidor. En cada paso imprime las líneas de tiempo de Ana, Beto y Caro y cuánto tardó cada propagación. Si un efecto no llega a tiempo, termina con error: por sí solo es la prueba de que todo funciona sobre Ray.

### Mediciones

```bash
uv run python -m bluejay.medir          # ~2 min; escribe docs/mediciones.md
uv run python -m bluejay.medir --secuencial 20 --rafaga 100 --offline 2 5   # versión corta
```

Mide el retardo de propagación (promedio, p50 y p95, de a una y en ráfaga) y cuánto tarda gamma en converger después de estar desconectado 2, 5, 10, 20 y 40 s, comparado con lo que predice el calendario de reintentos. Los resultados y su análisis quedan en [docs/mediciones.md](docs/mediciones.md).

### API web y frontend

```bash
uv run python -m bluejay.web                      # BackendLocal (por defecto): núcleos en el mismo proceso, entrega síncrona
BLUEJAY_BACKEND=ray uv run python -m bluejay.web  # BackendRay: los tres servidores como actores de Ray, entrega asíncrona real
```

En los dos casos: `http://127.0.0.1:8000` (frontend en `/`, documentación interactiva de la API en `/docs`). Arranca con datos de ejemplo en `alpha.local`, `beta.local` y `gamma.local` (quién sigue a quién y qué publicó cada uno, en [docs/api.md](docs/api.md)). El contrato completo de las rutas también está ahí.

#### Un servidor por dispositivo

En un clúster de Ray de varios dispositivos (cada uno unido con `ray start` y el recurso de su dominio), cada dispositivo levanta **solo su** servidor y su web. Requisitos, cómo formar el clúster, prueba de humo y problemas frecuentes: **[docs/despliegue.md](docs/despliegue.md)**.

```bash
uv run python -m bluejay.nodo --dominio beta.local [--semilla]   # web en http://<ip-del-dispositivo>:8000
```

Crea (o recupera, si ya existe) el servidor de ese dominio fijado a este dispositivo y sirve una web que atiende solo a ese dominio: el selector de servidor desaparece y los demás dominios se alcanzan por federación (buscar `@usuario@otro.dominio`). Sin `--semilla` el servidor arranca vacío; con `--semilla` carga los datos de ejemplo de **su** dominio (sin relaciones entre dominios, que se hacen en vivo). Al cerrar la web, el servidor sigue vivo en el clúster. Lo mismo, sin crear el servidor: `BLUEJAY_BACKEND=ray BLUEJAY_DOMINIO=beta.local uv run python -m bluejay.web --host 0.0.0.0`.

Con `BackendRay`, una acción puede tardar un poco más en verse reflejada en otro servidor (la entrega es asíncrona de verdad, D4): el frontend vuelve a pedir la línea cada pocos segundos y al volver a la pestaña, así que no hace falta recargar a mano.

### Probarlo con la interfaz gráfica

No hay inicio de sesión en la Entrega 1 (`docs/api.md`, "Conceptos"): arriba de la navegación hay un selector de **servidor** y **usuario** — ahí elegís quién sos en cada momento, para cualquiera de los dos backends.

Un recorrido para ver la federación funcionando de verdad, con los datos de ejemplo:

1. Arrancar `uv run python -m bluejay.web` (o con `BLUEJAY_BACKEND=ray`) y abrir `http://127.0.0.1:8000/`.
2. Elegir `alpha.local` / `ana`: en su inicio aparece la publicación pública de Beto (porque Ana lo sigue) y su propia republicación de esa misma publicación.
3. Cambiar a `beta.local` / `beto`: sus dos publicaciones, una con el candado de "solo seguidores" (y el botón de republicar deshabilitado en esa).
4. En **Buscar**, escribir `@caro@gamma.local` y apretar "Seguir" (como Beto). Como Caro no es una cuenta protegida, queda aceptado al toque.
5. Cambiar a `gamma.local` / `caro`: en su inicio aparece la republicación de Ana, con el banner "Ana republicó".
6. En **Configuración**, desconectar `beta.local`. Volver a `beta.local` / `beto` y publicar algo: funciona igual (lo local no depende de la red, D14). En **Configuración** de nuevo, el contador de "pendientes" de `beta.local` sube. Reconectarlo y ver que vuelve a 0 (se entregó).
7. Pedir seguir a `beto` (protegido) desde otro usuario y aceptar/rechazar la solicitud en **Solicitudes**.

Con `BackendRay`, repetir el mismo recorrido: la única diferencia visible es que algunos pasos (sobre todo el 6) tardan un poco más en reflejarse, porque ahí la entrega es asíncrona de verdad y no solo en memoria.

#### Frontend servido aparte (p. ej. Live Server)

El frontend no tiene por qué servirse desde `bluejay.web`: CORS está abierto a propósito. Por defecto, `static/api.js` llama a la API del **mismo origen** que sirvió la página (así la web de cada dispositivo habla con su propio servidor). Para abrir `templates/index.html` desde otro servidor estático de desarrollo (la extensión Live Server de VS Code, o `python3 -m http.server 5500` desde la raíz del proyecto), se indica dónde está la API con `?api=`: `http://127.0.0.1:5500/templates/index.html?api=http://127.0.0.1:8000`.
