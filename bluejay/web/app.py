"""API web de Blue Jay (JSON) y servidor del frontend.

Contrato de las rutas: `docs/api.md`. Arranque:

    uv run python -m bluejay.web          # http://127.0.0.1:8000  (docs en /docs)

Todas las rutas de un servidor llevan su dominio: `/api/{dominio}/...`. Dos modos (D29):

- **Abierto** (Entrega 1, `bluejay.web`): sin inicio de sesión. El frontend elige servidor y
  usuario, y las lecturas reciben `visto_por` para aplicar la visibilidad
  (docs/visibilidad.md, sección 1). Sirve para la demo en una sola máquina y las pruebas.
- **Con sesión** (Entrega 2, `bluejay.nodo`): cada persona entra con su contraseña y solo
  actúa como sí misma. Las rutas que modifican exigen que el `username` de la ruta sea el de
  la sesión, y `visto_por` lo pone el servidor, no el navegador.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from bluejay.dominio.actividades import fecha_a_texto
from bluejay.dominio.lineas import ElementoLinea, cursor_de
from bluejay.dominio.modelos import (
    Publicacion,
    Republicacion,
    Visibilidad,
    handle_desde_uri,
    uri_desde_handle,
)
from bluejay.dominio.servidor import ErrorOperacion, NoEncontrado
from bluejay.ray_app.excepciones import ServidorNoDisponible
from bluejay.web.backend import Backend, BackendLocal, ServidorDesconocido, sembrar
from bluejay.web.sesiones import COOKIE, DURACION, Sesiones, clave_correcta, hashear_clave

RAIZ = Path(__file__).resolve().parents[2]


class NoAutorizado(PermissionError):
    """Hace falta iniciar sesión, o la sesión es de otro usuario (D29)."""

    def __init__(self, mensaje: str, estado: int = 401) -> None:
        super().__init__(mensaje)
        self.estado = estado


# --- Cuerpos de las peticiones -------------------------------------------------------


class NuevoUsuario(BaseModel):
    username: str
    nombre: str
    protegida: bool = False


class Registro(BaseModel):
    username: str
    nombre: str
    clave: str
    protegida: bool = False


class Credenciales(BaseModel):
    username: str
    clave: str


class CambioPerfil(BaseModel):
    nombre: str | None = None
    protegida: bool | None = None


class NuevaPublicacion(BaseModel):
    texto: str
    visibilidad: Visibilidad = Visibilidad.PUBLICA


class Edicion(BaseModel):
    uri: str
    texto: str


class RefPublicacion(BaseModel):
    uri: str


class RefUsuario(BaseModel):
    handle: str = Field(description="@usuario@servidor (también vale sin la @ inicial o una URI)")


class Conexion(BaseModel):
    online: bool


# --- Conversión a JSON ---------------------------------------------------------------


def a_uri(handle_o_uri: str) -> str:
    """Acepta `@ana@alpha.local`, `ana@alpha.local` o `https://alpha.local/users/ana`."""
    if handle_o_uri.startswith(("http://", "https://")):
        handle_desde_uri(handle_o_uri)  # valida
        return handle_o_uri
    return uri_desde_handle(handle_o_uri)


def a_handle(handle_o_uri: str) -> str:
    return handle_desde_uri(a_uri(handle_o_uri))


def json_actor(uri: str, nombres: dict[str, str | None]) -> dict[str, Any]:
    return {"uri": uri, "handle": handle_desde_uri(uri), "nombre": nombres.get(uri)}


def json_publicacion(
    p: Publicacion, nombres: dict[str, str | None], likes: dict[str, dict[str, Any]] | None = None
) -> dict[str, Any]:
    return {
        "uri": p.uri,
        "autor": json_actor(p.autor, nombres),
        "contenido": p.contenido,
        "visibilidad": str(p.visibilidad),
        "publicada": fecha_a_texto(p.publicada),
        "editada": None if p.editada is None else fecha_a_texto(p.editada),
        "version": p.version,
        "menciones": [handle_desde_uri(m) for m in p.menciones],
        "republicable": p.es_republicable,
        "likes": (likes or {}).get(p.uri, {"cantidad": 0, "le_gusta": False}),
    }


def json_republicacion(r: Republicacion, nombres: dict[str, str | None]) -> dict[str, Any]:
    return {
        "uri": r.uri,
        "actor": json_actor(r.actor, nombres),
        "publicada": fecha_a_texto(r.publicada),
    }


def json_elemento(
    e: ElementoLinea,
    nombres: dict[str, str | None],
    likes: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        **json_publicacion(e.publicacion, nombres, likes),
        "republicacion": None
        if e.republicacion is None
        else json_republicacion(e.republicacion, nombres),
        "cursor": cursor_de(e),  # para "Cargar más" (D28)
    }


async def json_linea(
    backend: Backend,
    dominio: str,
    elementos: list[ElementoLinea],
    visto_por: str | None = None,
) -> list[dict[str, Any]]:
    uris = {e.publicacion.autor for e in elementos} | {
        e.republicacion.actor for e in elementos if e.republicacion
    }
    nombres = await backend.nombres(dominio, sorted(uris))
    likes = await backend.llamar(
        dominio, "likes", [e.publicacion.uri for e in elementos], visto_por
    )
    return [json_elemento(e, nombres, likes) for e in elementos]


async def json_actores(backend: Backend, dominio: str, uris: list[str]) -> list[dict[str, Any]]:
    nombres = await backend.nombres(dominio, uris)
    return [json_actor(uri, nombres) for uri in uris]


# --- Aplicación -----------------------------------------------------------------------


def _backend_por_entorno() -> Backend:
    """Elige el *backend* según el entorno:

    - sin variables: `BackendLocal` (Etapa C);
    - `BLUEJAY_BACKEND=ray`: levanta los tres servidores de la demo como actores de Ray
      en un clúster local nuevo (Etapa D);
    - `BLUEJAY_BACKEND=ray` + `BLUEJAY_DOMINIO=beta.local`: se conecta al clúster ya
      levantado (`ray start`) y atiende solo a ese dominio, cuyo servidor ya debe existir
      (G.3). Lo normal es usar `bluejay.nodo`, que además lo crea.
    """
    if os.environ.get("BLUEJAY_BACKEND") != "ray":
        return BackendLocal()
    import ray

    from bluejay.web.backend import BackendRay

    dominio = os.environ.get("BLUEJAY_DOMINIO")
    if dominio:
        if not ray.is_initialized():
            ray.init(address="auto", namespace="bluejay")
        return BackendRay((dominio,), conectar=True)
    if not ray.is_initialized():
        ray.init(namespace="bluejay")
    return BackendRay()


def crear_app(
    backend: Backend | None = None, semilla: bool = True, exigir_sesion: bool = False
) -> FastAPI:
    backend = backend if backend is not None else _backend_por_entorno()
    sesiones = Sesiones()

    @asynccontextmanager
    async def ciclo_de_vida(_: FastAPI):
        if semilla:
            await sembrar(backend)
        yield

    app = FastAPI(
        title="Blue Jay",
        description="Red federada de micropublicaciones. Contrato: docs/api.md",
        lifespan=ciclo_de_vida,
    )
    app.state.backend = backend
    app.state.sesiones = sesiones
    # Permite abrir el frontend desde otro servidor de desarrollo (p. ej., Live Server). Con
    # `allow_origins=["*"]` el navegador no manda la cookie de sesión a otro origen: el modo
    # con sesión solo funciona desde el mismo origen, que es lo que se quiere.
    app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
    )

    def error(estado: int):
        async def manejador(_: Request, exc: Exception) -> JSONResponse:
            return JSONResponse(status_code=estado, content={"detail": str(exc).strip("'\"")})

        return manejador

    async def no_autorizado(_: Request, exc: NoAutorizado) -> JSONResponse:
        return JSONResponse(status_code=exc.estado, content={"detail": str(exc)})

    app.add_exception_handler(NoEncontrado, error(404))
    app.add_exception_handler(ServidorDesconocido, error(404))
    app.add_exception_handler(ServidorNoDisponible, error(503))  # p. ej., disco lleno (D20)
    app.add_exception_handler(ErrorOperacion, error(400))
    app.add_exception_handler(ValueError, error(400))
    app.add_exception_handler(NoAutorizado, no_autorizado)

    # --- Sesión (D29) ---

    def sesion_de(request: Request):
        return sesiones.buscar(request.cookies.get(COOKIE))

    def exigir_usuario(request: Request, dominio: str, username: str) -> None:
        """En modo con sesión, solo el propio usuario actúa sobre su cuenta."""
        if not exigir_sesion:
            return
        sesion = sesion_de(request)
        if sesion is None:
            raise NoAutorizado("Iniciá sesión para continuar")
        if (sesion.dominio, sesion.username) != (dominio, username):
            raise NoAutorizado("Solo podés actuar como vos mismo", estado=403)

    def observador(request: Request, dominio: str, visto_por: str | None) -> str | None:
        """Quién mira. Con sesión lo dice la sesión, no el parámetro (si no, cualquiera
        podría leer lo "solo seguidores" de otro diciendo ser un seguidor)."""
        if not exigir_sesion:
            return visto_por
        sesion = sesion_de(request)
        return sesion.username if sesion is not None and sesion.dominio == dominio else None

    def abrir_sesion(respuesta: Response, dominio: str, username: str) -> None:
        respuesta.set_cookie(
            COOKIE,
            sesiones.abrir(dominio, username),
            max_age=int(DURACION),
            httponly=True,
            samesite="lax",
        )

    @app.get("/api/sesion", tags=["sesión"])
    async def ver_sesion(request: Request) -> dict[str, Any]:
        sesion = sesion_de(request)
        return {
            "modo": "sesion" if exigir_sesion else "abierto",
            "usuario": None
            if sesion is None
            else {"dominio": sesion.dominio, "username": sesion.username},
        }

    @app.post("/api/{dominio}/registro", status_code=201, tags=["sesión"])
    async def registrarse(dominio: str, cuerpo: Registro, respuesta: Response) -> dict:
        """Crea la cuenta con contraseña y entra (D29)."""
        await backend.llamar(
            dominio,
            "registrar_usuario",
            cuerpo.username,
            cuerpo.nombre,
            cuerpo.protegida,
            hashear_clave(cuerpo.clave),
        )
        abrir_sesion(respuesta, dominio, cuerpo.username)
        return await backend.llamar(
            dominio, "perfil", f"@{cuerpo.username}@{dominio}", cuerpo.username
        )

    @app.post("/api/{dominio}/sesion", tags=["sesión"])
    async def entrar(dominio: str, cuerpo: Credenciales, respuesta: Response) -> dict:
        try:
            clave_hash = await backend.llamar(dominio, "credencial", cuerpo.username)
        except NoEncontrado:
            clave_hash = None
        # Mismo mensaje si el usuario no existe o la clave está mal: no se revela cuál.
        if not clave_correcta(clave_hash, cuerpo.clave):
            raise NoAutorizado("Usuario o contraseña incorrectos")
        abrir_sesion(respuesta, dominio, cuerpo.username)
        return {"dominio": dominio, "username": cuerpo.username}

    @app.delete("/api/sesion", tags=["sesión"])
    async def salir(request: Request, respuesta: Response) -> dict:
        sesiones.cerrar(request.cookies.get(COOKIE))
        respuesta.delete_cookie(COOKIE)
        return {"ok": True}

    # --- Servidores (administración y modo offline, D14) ---

    @app.get("/api/servidores", tags=["servidores"])
    async def listar_servidores() -> list[dict[str, Any]]:
        return [{"dominio": d, "online": await backend.online(d)} for d in await backend.dominios()]

    @app.get("/api/servidores/{dominio}", tags=["servidores"])
    async def ver_servidor(dominio: str) -> dict[str, Any]:
        """Estado, entregas pendientes, *dead letters* y lo que se sabe de los pares
        (detector de fallos, D22; reconciliación, D23)."""
        return {
            "dominio": dominio,
            "online": await backend.online(dominio),
            "estado": await backend.llamar(dominio, "estado"),
            **await backend.transporte(dominio),
        }

    @app.put("/api/servidores/{dominio}/conexion", tags=["servidores"])
    async def cambiar_conexion(dominio: str, cuerpo: Conexion, request: Request) -> dict:
        if exigir_sesion:
            sesion = sesion_de(request)
            if sesion is None or sesion.dominio != dominio:
                raise NoAutorizado("Solo un usuario de este servidor puede desconectarlo")
        await backend.set_online(dominio, cuerpo.online)
        return {"dominio": dominio, "online": await backend.online(dominio)}

    # --- Usuarios ---

    @app.get("/api/{dominio}/usuarios", tags=["usuarios"])
    async def listar_usuarios(
        dominio: str, request: Request, visto_por: str | None = None
    ) -> list[dict]:
        return await backend.llamar(dominio, "usuarios", observador(request, dominio, visto_por))

    @app.post("/api/{dominio}/usuarios", status_code=201, tags=["usuarios"])
    async def registrar(dominio: str, cuerpo: NuevoUsuario) -> dict[str, Any]:
        """Crear un usuario sin contraseña: solo en modo abierto (con sesión, `registro`)."""
        if exigir_sesion:
            raise NoAutorizado("Registrate con contraseña en /api/{dominio}/registro", 403)
        usuario = await backend.llamar(
            dominio, "registrar_usuario", cuerpo.username, cuerpo.nombre, cuerpo.protegida
        )
        return await backend.llamar(dominio, "perfil", usuario.handle)

    @app.get("/api/{dominio}/perfiles/{handle}", tags=["usuarios"])
    async def ver_perfil(
        dominio: str, handle: str, request: Request, visto_por: str | None = None
    ) -> dict:
        handle = a_handle(handle)
        visto_por = observador(request, dominio, visto_por)
        datos = await backend.llamar(dominio, "perfil", handle, visto_por)
        if datos["nombre"] is None:
            datos["nombre"] = (await backend.nombres(dominio, [datos["uri"]]))[datos["uri"]]
        return datos

    @app.patch("/api/{dominio}/usuarios/{username}/perfil", tags=["usuarios"])
    async def cambiar_perfil(
        dominio: str, username: str, cuerpo: CambioPerfil, request: Request
    ) -> dict:
        """Cambia nombre o cuenta protegida; los servidores que lo conocen se enteran por
        `Update(Person)` (K.5)."""
        exigir_usuario(request, dominio, username)
        return await backend.llamar(
            dominio, "actualizar_perfil", username, cuerpo.nombre, cuerpo.protegida
        )

    # --- Líneas de tiempo (paginadas con `antes`, D28) ---

    @app.get("/api/{dominio}/usuarios/{username}/inicio", tags=["líneas de tiempo"])
    async def inicio(
        dominio: str, username: str, request: Request, limite: int = 20, antes: str | None = None
    ) -> list[dict]:
        exigir_usuario(request, dominio, username)
        elementos = await backend.llamar(dominio, "linea_inicio", username, limite, antes)
        return await json_linea(backend, dominio, elementos, username)

    @app.get("/api/{dominio}/perfiles/{handle}/publicaciones", tags=["líneas de tiempo"])
    async def publicaciones_de_perfil(
        dominio: str,
        handle: str,
        request: Request,
        visto_por: str | None = None,
        limite: int = 20,
        antes: str | None = None,
    ) -> list[dict]:
        visto_por = observador(request, dominio, visto_por)
        elementos = await backend.llamar(
            dominio, "linea_perfil", a_handle(handle), visto_por, limite, antes
        )
        return await json_linea(backend, dominio, elementos, visto_por)

    @app.get("/api/{dominio}/lineas/{cual}", tags=["líneas de tiempo"])
    async def linea_publica(
        dominio: str,
        cual: str,
        request: Request,
        visto_por: str | None = None,
        limite: int = 20,
        antes: str | None = None,
    ) -> list[dict]:
        """`local`: lo público de este servidor. `federada`: lo público que conoce (D28)."""
        if cual not in ("local", "federada"):
            raise NoEncontrado(f"No existe la línea {cual!r}")
        visto_por = observador(request, dominio, visto_por)
        elementos = await backend.llamar(dominio, f"linea_{cual}", visto_por, limite, antes)
        return await json_linea(backend, dominio, elementos, visto_por)

    # --- Publicaciones ---

    @app.post(
        "/api/{dominio}/usuarios/{username}/publicaciones", status_code=201, tags=["publicaciones"]
    )
    async def publicar(
        dominio: str, username: str, cuerpo: NuevaPublicacion, request: Request
    ) -> dict:
        exigir_usuario(request, dominio, username)
        publicacion = await backend.llamar(
            dominio, "publicar", username, cuerpo.texto, cuerpo.visibilidad
        )
        nombres = await backend.nombres(dominio, [publicacion.autor])
        return json_elemento(ElementoLinea(publicacion), nombres)

    @app.post("/api/{dominio}/usuarios/{username}/editar", tags=["publicaciones"])
    async def editar(dominio: str, username: str, cuerpo: Edicion, request: Request) -> dict:
        """Solo el autor; la edición llega a los servidores con copia como `Update` (D25)."""
        exigir_usuario(request, dominio, username)
        publicacion = await backend.llamar(dominio, "editar", username, cuerpo.uri, cuerpo.texto)
        nombres = await backend.nombres(dominio, [publicacion.autor])
        return json_elemento(ElementoLinea(publicacion), nombres)

    @app.post("/api/{dominio}/usuarios/{username}/eliminar", tags=["publicaciones"])
    async def eliminar(
        dominio: str, username: str, cuerpo: RefPublicacion, request: Request
    ) -> dict:
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "eliminar", username, cuerpo.uri)
        return {"ok": True}

    @app.post("/api/{dominio}/usuarios/{username}/republicar", tags=["publicaciones"])
    async def republicar(
        dominio: str, username: str, cuerpo: RefPublicacion, request: Request
    ) -> dict:
        exigir_usuario(request, dominio, username)
        republicacion = await backend.llamar(dominio, "republicar", username, cuerpo.uri)
        nombres = await backend.nombres(dominio, [republicacion.actor])
        return json_republicacion(republicacion, nombres)

    @app.post("/api/{dominio}/usuarios/{username}/me-gusta", tags=["publicaciones"])
    async def dar_me_gusta(
        dominio: str, username: str, cuerpo: RefPublicacion, request: Request
    ) -> dict:
        """Alterna el "me gusta": no se federa, es estado local del servidor (D18)."""
        exigir_usuario(request, dominio, username)
        return await backend.llamar(dominio, "dar_me_gusta", username, cuerpo.uri)

    @app.post("/api/{dominio}/usuarios/{username}/deshacer-republicacion", tags=["publicaciones"])
    async def deshacer_republicacion(
        dominio: str, username: str, cuerpo: RefPublicacion, request: Request
    ) -> dict:
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "deshacer_republicacion", username, cuerpo.uri)
        return {"ok": True}

    # --- Seguimiento y bloqueos ---

    @app.post("/api/{dominio}/usuarios/{username}/seguir", tags=["seguimiento"])
    async def seguir(dominio: str, username: str, cuerpo: RefUsuario, request: Request) -> dict:
        exigir_usuario(request, dominio, username)
        seguimiento = await backend.llamar(dominio, "seguir", username, a_handle(cuerpo.handle))
        return {"seguido": seguimiento.seguido, "estado": str(seguimiento.estado)}

    @app.post("/api/{dominio}/usuarios/{username}/dejar-de-seguir", tags=["seguimiento"])
    async def dejar_de_seguir(
        dominio: str, username: str, cuerpo: RefUsuario, request: Request
    ) -> dict:
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "dejar_de_seguir", username, a_handle(cuerpo.handle))
        return {"ok": True}

    @app.get("/api/{dominio}/usuarios/{username}/solicitudes", tags=["seguimiento"])
    async def solicitudes(dominio: str, username: str, request: Request) -> list[dict]:
        exigir_usuario(request, dominio, username)
        uris = await backend.llamar(dominio, "solicitudes", username)
        return await json_actores(backend, dominio, uris)

    @app.post("/api/{dominio}/usuarios/{username}/aceptar", tags=["seguimiento"])
    async def aceptar(dominio: str, username: str, cuerpo: RefUsuario, request: Request) -> dict:
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "aceptar", username, a_uri(cuerpo.handle))
        return {"ok": True}

    @app.post("/api/{dominio}/usuarios/{username}/rechazar", tags=["seguimiento"])
    async def rechazar(dominio: str, username: str, cuerpo: RefUsuario, request: Request) -> dict:
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "rechazar", username, a_uri(cuerpo.handle))
        return {"ok": True}

    @app.get("/api/{dominio}/usuarios/{username}/seguidores", tags=["seguimiento"])
    async def seguidores(dominio: str, username: str) -> list[dict]:
        uris = await backend.llamar(dominio, "seguidores", username)
        return await json_actores(backend, dominio, uris)

    @app.get("/api/{dominio}/usuarios/{username}/siguiendo", tags=["seguimiento"])
    async def siguiendo(dominio: str, username: str) -> list[dict]:
        uris = await backend.llamar(dominio, "siguiendo", username)
        return await json_actores(backend, dominio, uris)

    @app.post("/api/{dominio}/usuarios/{username}/bloquear", tags=["seguimiento"])
    async def bloquear(dominio: str, username: str, cuerpo: RefUsuario, request: Request) -> dict:
        """Corta el seguimiento en los dos sentidos y oculta al bloqueado (D26)."""
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "bloquear", username, a_handle(cuerpo.handle))
        return {"ok": True}

    @app.post("/api/{dominio}/usuarios/{username}/desbloquear", tags=["seguimiento"])
    async def desbloquear(
        dominio: str, username: str, cuerpo: RefUsuario, request: Request
    ) -> dict:
        exigir_usuario(request, dominio, username)
        await backend.llamar(dominio, "desbloquear", username, a_handle(cuerpo.handle))
        return {"ok": True}

    @app.get("/api/{dominio}/usuarios/{username}/bloqueados", tags=["seguimiento"])
    async def bloqueados(dominio: str, username: str, request: Request) -> list[dict]:
        exigir_usuario(request, dominio, username)
        uris = await backend.llamar(dominio, "bloqueados", username)
        return await json_actores(backend, dominio, uris)

    # --- Frontend ---

    app.mount("/static", StaticFiles(directory=RAIZ / "static"), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(RAIZ / "templates" / "index.html")

    return app


_app: FastAPI | None = None


def __getattr__(nombre: str) -> Any:
    """`bluejay.web.app:app` (lo que importa `uvicorn`) se crea recién al pedirlo (PEP 562).

    Así, importar este módulo (por ejemplo desde `bluejay.nodo` o desde una prueba, para
    usar `crear_app`) no levanta servidores ni se conecta a Ray según el entorno. Con
    `BLUEJAY_DOMINIO` no hay semilla (los datos de ejemplo suponen los tres dominios de la
    demo en el mismo backend) y se exige sesión, como en `bluejay.nodo`.
    """
    global _app
    if nombre != "app":
        raise AttributeError(f"module {__name__!r} has no attribute {nombre!r}")
    if _app is None:
        un_dominio = bool(os.environ.get("BLUEJAY_DOMINIO"))
        _app = crear_app(semilla=not un_dominio, exigir_sesion=un_dominio)
    return _app
