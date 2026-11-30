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
uv run pytest       # corre las pruebas
uv run ruff check   # lint
```

### Demo

```bash
uv run python -m bluejay.demo           # recorre el guion completo (~6 s)
uv run python -m bluejay.demo --pausa   # espera Enter entre un paso y el siguiente
```

Levanta `alpha.local`, `beta.local` y `gamma.local` como actores de Ray y recorre los diez pasos del guion: seguir una cuenta protegida, publicar, republicar entre tres servidores, "solo seguidores", eliminar y desconectar un servidor. En cada paso imprime las líneas de tiempo de Ana, Beto y Caro y cuánto tardó cada propagación. Si un efecto no llega a tiempo, termina con error.

### Mediciones

```bash
uv run python -m bluejay.medir          # ~2 min; escribe docs/mediciones.md
uv run python -m bluejay.medir --secuencial 20 --rafaga 100 --offline 2 5   # versión corta
```

Mide el retardo de propagación (promedio, p50 y p95, de a una y en ráfaga) y cuánto tarda gamma en converger después de estar desconectado 2, 5, 10, 20 y 40 s, comparado con lo que predice el calendario de reintentos. Los resultados y su análisis quedan en [docs/mediciones.md](docs/mediciones.md).

### API web y frontend

```bash
uv run python -m bluejay.web    # http://127.0.0.1:8000 (frontend en /, documentación interactiva en /docs)
```

Arranca con datos de ejemplo en `alpha.local`, `beta.local` y `gamma.local`. Por defecto los tres servidores son núcleos en el mismo proceso (entrega síncrona). Para levantarlos como actores de Ray:

```bash
BLUEJAY_BACKEND=ray uv run python -m bluejay.web
```

El contrato de las rutas está en [docs/api.md](docs/api.md).
