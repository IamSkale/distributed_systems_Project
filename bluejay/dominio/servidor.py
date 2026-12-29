"""`ServidorBlueJay`: el estado y la lógica de un servidor federado.

Python puro, sin Ray ni red (D2). Cada operación actualiza el estado local y **devuelve las
entregas que hay que hacer** (`Entrega(dominio_destino, actividad)`) en vez de enviarlas:
el transporte (actores de Ray ahora, HTTP después) las encola y las entrega con reintentos
(D6). Por eso este núcleo se prueba conectando dos instancias a mano, sin levantar Ray.

Tipos de métodos:
- **API local** (`publicar`, `seguir`, ...): lo que hacen los usuarios de este servidor. Las
  que pueden generar actividades devuelven un `Resultado` (valor + entregas).
- **Federación** (`procesar`, `servir_objeto`, `recibir_objeto`, ...): lo que llega de otros
  servidores o se les responde.
- **Lectura** (`linea_inicio`, `linea_perfil`, `perfil`, ...): no cambian nada.

Garantías que implementa (docs/visibilidad.md, sección 7):
- *Read-your-writes* local: lo propio entra en las líneas locales antes de devolver las
  entregas.
- Efecto *exactly-once*: deduplicación por ID de actividad y *handlers* idempotentes por sí
  mismos (D7, Conf. 4).
- Una republicación nunca se muestra antes que su original: espera por dependencia (D12,
  consistencia causal de Conf. 6).
- Una eliminación gana sobre un `Create` atrasado gracias al *tombstone* (D13, Conf. 5).
- Una edición solo se aplica si su versión es mayor que la guardada, y nunca sobre un
  *tombstone* (D25).
- Un bloqueo corta el seguimiento en los dos sentidos y filtra al leer (D26).

Cada método es atómico respecto del estado: no espera nada externo en el medio. La regla
"volver a verificar tras un `await`" (D17) la cumple la capa de Ray llamando de nuevo al
núcleo, que siempre decide con el estado actual (por ejemplo, `recibir_objeto` descarta un
original que ya nadie espera).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from bluejay.dominio import actividades as act
from bluejay.dominio.actividades import Actividad, ActividadInvalida, Tipo
from bluejay.dominio.lineas import Cursor, ElementoLinea, LineaInicio, ordenar
from bluejay.dominio.modelos import (
    ActorRemoto,
    Entrega,
    EstadoSeguimiento,
    Publicacion,
    Republicacion,
    Seguimiento,
    Tombstone,
    Usuario,
    Visibilidad,
    ahora,
    dominio_de,
    extraer_menciones,
    handle_desde_uri,
    parsear_handle,
    uri_actividad,
    uri_actor,
    uri_desde_handle,
    uri_publicacion,
    validar_dominio,
)
from bluejay.dominio.visibilidad import destinos, destinos_de, puede_ver, servidor_puede_ver

LIMITE_CARACTERES = 500


class ErrorOperacion(ValueError):
    """Un usuario local pidió algo que no se puede hacer (texto muy largo, etc.)."""


class NoEncontrado(LookupError):
    """El usuario o la publicación no existe en este servidor (o el usuario no puede verla)."""


@dataclass(slots=True)
class Resultado[T]:
    """Lo que devuelve una operación: su valor y las entregas pendientes (D2)."""

    valor: T
    entregas: list[Entrega] = field(default_factory=list)


class ServidorBlueJay:
    """Estado de un servidor y sus operaciones.

    El núcleo lo mantiene en memoria; la capa de Ray puede persistirlo (D20) con
    `bluejay.dominio.serializacion`, que hay que actualizar si se agrega un atributo.
    """

    def __init__(self, dominio: str, limite_caracteres: int = LIMITE_CARACTERES) -> None:
        self.dominio = validar_dominio(dominio)
        self.limite_caracteres = limite_caracteres

        # Identidades
        self._usuarios: dict[str, Usuario] = {}  # username -> usuario local
        self._actores_remotos: dict[str, ActorRemoto] = {}  # URI -> copia en caché

        # Contenido: propio y copias de otros servidores
        self._publicaciones: dict[str, Publicacion] = {}
        self._republicaciones: dict[str, Republicacion] = {}
        self._tombstones: dict[str, Tombstone] = {}

        # Grafo de seguimientos que conoce este servidor: (seguidor, seguido) -> relación.
        # Un seguimiento local se guarda una vez; uno remoto, en ambos servidores.
        self._seguimientos: dict[tuple[str, str], Seguimiento] = {}

        # Líneas de inicio materializadas (D8)
        self._inicio: dict[str, LineaInicio] = {}  # username -> línea

        # Bloqueos (D26): (quien bloquea, a quién). Los de usuarios locales y los que
        # llegaron con un `Block` remoto contra un usuario local.
        self._bloqueos: set[tuple[str, str]] = set()

        # Federación
        # IDs de actividades ya aplicadas (D7) y cuándo, para podarlas (D30).
        self._procesadas: dict[str, datetime] = {}
        self._pendientes: dict[str, list[Republicacion]] = {}  # original -> Announce (D12)
        self._enviada_a: dict[str, set[str]] = {}  # URI propia -> servidores con copia (D13)

        # "Me gusta" (D18): estado local, no se federa.
        self._likes: dict[str, set[str]] = {}  # URI de publicación -> URIs de quien le dio

    # --- Utilidades -----------------------------------------------------------------

    def _es_local(self, uri: str) -> bool:
        return dominio_de(uri) == self.dominio

    def _usuario(self, username: str) -> Usuario:
        try:
            return self._usuarios[username]
        except KeyError:
            raise NoEncontrado(f"No existe el usuario {username!r} en {self.dominio}") from None

    def _usuario_de_uri(self, uri: str) -> Usuario | None:
        if not self._es_local(uri):
            return None
        try:
            username, _ = parsear_handle(handle_desde_uri(uri))
        except ValueError:
            return None
        return self._usuarios.get(username)

    def _observador(self, visto_por: str | None) -> str | None:
        return None if visto_por is None else self._usuario(visto_por).uri

    def _seguimientos_de(self, seguido: str, estado: EstadoSeguimiento) -> list[Seguimiento]:
        return sorted(
            (s for s in self._seguimientos.values() if s.seguido == seguido and s.estado == estado),
            key=lambda s: s.creado,
        )

    def _seguidores_aceptados(self, actor: str) -> list[str]:
        return [s.seguidor for s in self._seguimientos_de(actor, EstadoSeguimiento.ACEPTADO)]

    def _hay_bloqueo(self, a: str | None, b: str | None) -> bool:
        """¿Alguno de los dos bloqueó al otro? (D26)"""
        return (
            a is not None
            and b is not None
            and ((a, b) in self._bloqueos or (b, a) in self._bloqueos)
        )

    def _puede_ver(self, publicacion: Publicacion, observador: str | None) -> bool:
        if self._hay_bloqueo(publicacion.autor, observador):
            return False
        return puede_ver(publicacion, observador, self._seguidores_aceptados(publicacion.autor))

    def _puede_ver_elemento(self, elemento: ElementoLinea, observador: str | None) -> bool:
        """Como `_puede_ver`, y además oculta lo que trae alguien bloqueado (D26)."""
        if elemento.republicacion is not None and self._hay_bloqueo(
            elemento.republicacion.actor, observador
        ):
            return False
        return self._puede_ver(elemento.publicacion, observador)

    def _destinos(self, actor: str) -> list[str]:
        """Servidores con al menos un seguidor aceptado de `actor` (D5)."""
        return sorted(destinos(self._seguidores_aceptados(actor), self.dominio))

    def _destinos_publicacion(self, publicacion: Publicacion) -> list[str]:
        """Como `_destinos`, pero una "directa" va solo a los mencionados (D27)."""
        seguidores = self._seguidores_aceptados(publicacion.autor)
        return sorted(destinos_de(publicacion, seguidores, self.dominio))

    def _receptores_publicacion(self, publicacion: Publicacion) -> list[str]:
        """Usuarios locales en cuyo inicio puede entrar: los de `_receptores` y los
        mencionados locales. Después se filtra con `_puede_ver`."""
        receptores = self._receptores(publicacion.autor)
        for mencion in publicacion.menciones:
            local = self._usuario_de_uri(mencion)
            if local is not None and local.username not in receptores:
                receptores.append(local.username)
        return receptores

    def _alguien_puede_ver(self, publicacion: Publicacion) -> bool:
        return any(
            self._puede_ver(publicacion, uri_actor(self.dominio, username))
            for username in self._receptores_publicacion(publicacion)
        )

    def _receptores(self, actor: str) -> list[str]:
        """Usuarios locales en cuyo inicio entra lo que hace `actor`: él mismo y sus
        seguidores aceptados locales (docs/visibilidad.md, sección 3)."""
        receptores = []
        propio = self._usuario_de_uri(actor)
        if propio is not None:
            receptores.append(propio.username)
        for seguidor in self._seguidores_aceptados(actor):
            local = self._usuario_de_uri(seguidor)
            if local is not None:
                receptores.append(local.username)
        return receptores

    @staticmethod
    def _follow(seguimiento: Seguimiento) -> Actividad:
        """Reconstruye el `Follow` de un seguimiento remoto (para `Accept`, `Reject`, `Undo`)."""
        return {
            "id": seguimiento.actividad,
            "type": str(Tipo.FOLLOW),
            "actor": seguimiento.seguidor,
            "object": seguimiento.seguido,
        }

    @staticmethod
    def _entregas(dominios: list[str] | set[str], actividad: Actividad) -> list[Entrega]:
        return [Entrega(destino, actividad) for destino in sorted(dominios)]

    # --- Cambios de estado compartidos por la API local y la federación ---------------

    def _repartir_publicacion(self, publicacion: Publicacion) -> None:
        """*Fan-out* al escribir (D8)."""
        for username in self._receptores_publicacion(publicacion):
            if self._puede_ver(publicacion, uri_actor(self.dominio, username)):
                self._inicio[username].agregar_publicacion(publicacion)

    def _repartir_republicacion(self, republicacion: Republicacion) -> None:
        publicacion = self._publicaciones[republicacion.publicacion]
        for username in self._receptores(republicacion.actor):
            observador = uri_actor(self.dominio, username)
            if self._puede_ver(publicacion, observador) and not self._hay_bloqueo(
                republicacion.actor, observador
            ):
                self._inicio[username].agregar_republicacion(republicacion)

    def _guardar_publicacion(self, publicacion: Publicacion) -> None:
        """Guarda una publicación y libera las republicaciones que la esperaban (D12)."""
        self._publicaciones[publicacion.uri] = publicacion
        self._repartir_publicacion(publicacion)
        for republicacion in self._pendientes.pop(publicacion.uri, []):
            self._guardar_republicacion(republicacion)

    def _guardar_republicacion(self, republicacion: Republicacion) -> None:
        """Precondición: el original está guardado (D12)."""
        if republicacion.uri in self._republicaciones:
            return
        if not self._publicaciones[republicacion.publicacion].es_republicable:
            return  # una "solo seguidores" no se republica (docs/visibilidad.md)
        self._republicaciones[republicacion.uri] = republicacion
        self._repartir_republicacion(republicacion)

    def _quitar_republicacion(self, republicacion: Republicacion) -> None:
        self._republicaciones.pop(republicacion.uri, None)
        for linea in self._inicio.values():
            linea.quitar_republicacion(republicacion.publicacion, republicacion.uri)

    def _borrar_publicacion(self, uri: str) -> None:
        """Borra la publicación (si la hay) y deja el *tombstone* (D13).

        Funciona aunque la publicación todavía no haya llegado: el *tombstone* hace que
        un `Create` atrasado se ignore (`Delete` antes que `Create`).
        """
        self._publicaciones.pop(uri, None)
        self._tombstones.setdefault(uri, Tombstone(uri))
        self._pendientes.pop(uri, None)
        for republicacion in [r for r in self._republicaciones.values() if r.publicacion == uri]:
            self._republicaciones.pop(republicacion.uri)
            self._enviada_a.pop(republicacion.uri, None)
        for linea in self._inicio.values():
            linea.quitar_publicacion(uri)
        self._likes.pop(uri, None)

    def _republicacion_de(self, actor: str, uri_publicacion: str) -> Republicacion | None:
        for republicacion in self._republicaciones.values():
            if republicacion.actor == actor and republicacion.publicacion == uri_publicacion:
                return republicacion
        return None

    # --- API local: usuarios -------------------------------------------------------

    def registrar_usuario(
        self, username: str, nombre: str, protegida: bool = False, clave_hash: str | None = None
    ) -> Usuario:
        """No genera actividades: los demás servidores conocen al usuario al seguirlo.

        `clave_hash` lo calcula la web (argon2, D29); sin él, el usuario no puede iniciar
        sesión (modo abierto de la Entrega 1)."""
        if username in self._usuarios:
            raise ErrorOperacion(f"El usuario {username!r} ya existe en {self.dominio}")
        if not nombre.strip():
            raise ErrorOperacion("El nombre no puede estar vacío")
        usuario = Usuario(
            username=username,
            dominio=self.dominio,
            nombre=nombre,
            protegida=protegida,
            clave_hash=clave_hash,
        )
        self._usuarios[username] = usuario
        self._inicio[username] = LineaInicio()
        return usuario

    def credencial(self, username: str) -> str | None:
        """Hash de la contraseña, para que la web la verifique (D29). No sale del servidor:
        `servir_actor` y `perfil` no lo incluyen."""
        return self._usuario(username).clave_hash

    def actualizar_perfil(
        self, username: str, nombre: str | None = None, protegida: bool | None = None
    ) -> Resultado[dict[str, Any]]:
        """Cambia el nombre o la cuenta protegida y envía `Update(Person)` a los servidores
        que tienen al usuario en caché: los de quienes lo siguen y los de quienes él sigue
        (K.5). Así su nombre se refresca sin esperar a que caduque la caché."""
        usuario = self._usuario(username)
        if nombre is not None:
            if not nombre.strip():
                raise ErrorOperacion("El nombre no puede estar vacío")
            usuario.nombre = nombre
        if protegida is not None:
            usuario.protegida = protegida
        enviar_a = {
            dominio_de(otro)
            for (seguidor, seguido) in self._seguimientos
            for otro in (seguidor, seguido)
            if usuario.uri in (seguidor, seguido)
        } - {self.dominio}
        update = act.crear_update_persona(usuario)
        return Resultado(self.perfil(usuario.handle, username), self._entregas(enviar_a, update))

    # --- API local: publicaciones -----------------------------------------------------

    def _validar_texto(self, texto: str) -> None:
        if not texto.strip():
            raise ErrorOperacion("La publicación no puede estar vacía")
        if len(texto) > self.limite_caracteres:
            raise ErrorOperacion(
                f"La publicación tiene {len(texto)} caracteres; el límite es "
                f"{self.limite_caracteres}"
            )

    def publicar(
        self, username: str, texto: str, visibilidad: Visibilidad | str = Visibilidad.PUBLICA
    ) -> Resultado[Publicacion]:
        """Crea la publicación, la pone en las líneas locales y devuelve un `Create` por
        cada servidor que debe recibirla (D4, D5): los de los seguidores aceptados o, si es
        "directa", los de los mencionados (D27)."""
        usuario = self._usuario(username)
        self._validar_texto(texto)
        visibilidad = Visibilidad(visibilidad)
        menciones = tuple(m for m in extraer_menciones(texto) if m != usuario.uri)
        if visibilidad is Visibilidad.DIRECTA and not menciones:
            raise ErrorOperacion(
                "Una publicación directa tiene que mencionar a alguien (@usuario@servidor)"
            )
        publicacion = Publicacion(
            uri=uri_publicacion(self.dominio),
            autor=usuario.uri,
            contenido=texto,
            visibilidad=visibilidad,
            publicada=ahora(),
            menciones=menciones,
        )
        self._guardar_publicacion(publicacion)
        enviar_a = self._destinos_publicacion(publicacion)
        self._enviada_a[publicacion.uri] = set(enviar_a)
        return Resultado(publicacion, self._entregas(enviar_a, act.crear_create(publicacion)))

    def editar(self, username: str, uri: str, texto: str) -> Resultado[Publicacion]:
        """Cambia el texto de una publicación propia (D25). Solo el autor edita: hay un único
        escritor, así que la versión que pone el origen ordena las ediciones sin relojes.

        La visibilidad y la audiencia (menciones) no cambian: editar no puede mostrar algo
        a quien antes no podía verlo. Se envía `Update` a los servidores que tienen copia."""
        usuario = self._usuario(username)
        self._validar_texto(texto)
        publicacion = self._publicaciones.get(uri)
        if publicacion is None or publicacion.autor != usuario.uri:
            raise NoEncontrado(f"{usuario.handle} no tiene una publicación {uri!r}")
        if texto == publicacion.contenido:
            return Resultado(publicacion)
        editada = replace(
            publicacion, contenido=texto, version=publicacion.version + 1, editada=ahora()
        )
        self._publicaciones[uri] = editada  # las líneas guardan URIs: ya muestran la nueva
        enviar_a = self._enviada_a.get(uri, set())
        return Resultado(editada, self._entregas(enviar_a, act.crear_update(editada)))

    def eliminar(self, username: str, uri: str) -> Resultado[None]:
        """Borra una publicación propia y envía `Delete` a todos los servidores que la
        recibieron o la pidieron (D13). Eliminar dos veces no tiene efecto."""
        usuario = self._usuario(username)
        if uri in self._tombstones:
            return Resultado(None)
        publicacion = self._publicaciones.get(uri)
        if publicacion is None or publicacion.autor != usuario.uri:
            raise NoEncontrado(f"{usuario.handle} no tiene una publicación {uri!r}")
        self._borrar_publicacion(uri)
        enviar_a = self._enviada_a.pop(uri, set())
        return Resultado(None, self._entregas(enviar_a, act.crear_delete(usuario.uri, uri)))

    def republicar(self, username: str, uri: str) -> Resultado[Republicacion]:
        """Republica una publicación pública que este servidor conoce. Es idempotente."""
        usuario = self._usuario(username)
        publicacion = self._publicaciones.get(uri)
        if publicacion is None or not self._puede_ver(publicacion, usuario.uri):
            raise NoEncontrado(f"No se conoce la publicación {uri!r}")
        if not publicacion.es_republicable:
            raise ErrorOperacion("Solo se pueden republicar publicaciones públicas")
        existente = self._republicacion_de(usuario.uri, uri)
        if existente is not None:
            return Resultado(existente)
        republicacion = Republicacion(
            uri=uri_actividad(self.dominio),
            actor=usuario.uri,
            publicacion=uri,
            publicada=ahora(),
        )
        self._guardar_republicacion(republicacion)
        enviar_a = self._destinos(usuario.uri)
        self._enviada_a[republicacion.uri] = set(enviar_a)
        return Resultado(republicacion, self._entregas(enviar_a, act.crear_announce(republicacion)))

    def deshacer_republicacion(self, username: str, uri: str) -> Resultado[None]:
        """Envía `Undo(Announce)` a donde se envió el `Announce`. Es idempotente."""
        usuario = self._usuario(username)
        republicacion = self._republicacion_de(usuario.uri, uri)
        if republicacion is None:
            return Resultado(None)
        self._quitar_republicacion(republicacion)
        enviar_a = self._enviada_a.pop(republicacion.uri, set())
        undo = act.crear_undo(act.crear_announce(republicacion))
        return Resultado(None, self._entregas(enviar_a, undo))

    def dar_me_gusta(self, username: str, uri: str) -> Resultado[dict[str, Any]]:
        """Alterna el "me gusta" del usuario sobre una publicación que este servidor
        conoce (propia o copia). No genera actividades: es estado local, no federado
        (D18) — a diferencia de publicar/republicar/eliminar, que si viajan entre
        servidores."""
        usuario = self._usuario(username)
        publicacion = self._publicaciones.get(uri)
        if publicacion is None or not self._puede_ver(publicacion, usuario.uri):
            raise NoEncontrado(f"No se conoce la publicación {uri!r}")
        quienes = self._likes.setdefault(uri, set())
        if usuario.uri in quienes:
            quienes.discard(usuario.uri)
            le_gusta = False
        else:
            quienes.add(usuario.uri)
            le_gusta = True
        return Resultado({"cantidad": len(quienes), "le_gusta": le_gusta})

    def likes(self, uris: list[str], visto_por: str | None = None) -> dict[str, dict[str, Any]]:
        """Cantidad de "me gusta" de cada URI y si `visto_por` ya dio alguno.

        Una sola llamada para toda una línea de tiempo (en Ray, un solo viaje al
        actor), igual que `nombres`.
        """
        observador = self._observador(visto_por)
        resultado: dict[str, dict[str, Any]] = {}
        for uri in uris:
            quienes = self._likes.get(uri, set())
            resultado[uri] = {
                "cantidad": len(quienes),
                "le_gusta": observador is not None and observador in quienes,
            }
        return resultado

    # --- API local: seguimiento -------------------------------------------------------

    def seguir(self, username: str, handle: str) -> Resultado[Seguimiento]:
        """Seguir a un usuario local se resuelve aquí mismo. Seguir a uno remoto genera un
        `Follow` y queda `pending` hasta que llegue el `Accept` (docs/arquitectura.md, 4.2).

        Si ya hay un seguimiento (pendiente o aceptado), no hace nada.
        """
        usuario = self._usuario(username)
        seguido = uri_desde_handle(handle)
        existente = self._seguimientos.get((usuario.uri, seguido))
        if existente is not None:
            return Resultado(existente)

        if self._hay_bloqueo(usuario.uri, seguido):
            raise ErrorOperacion(
                f"No se puede seguir a {handle_desde_uri(seguido)}: hay un bloqueo"
            )

        if self._es_local(seguido):
            destino = self._usuario_de_uri(seguido)
            if destino is None:
                raise NoEncontrado(f"No existe el usuario {handle!r}")
            estado = (
                EstadoSeguimiento.PENDIENTE if destino.protegida else EstadoSeguimiento.ACEPTADO
            )
            seguimiento = Seguimiento(usuario.uri, seguido, estado)
            self._seguimientos[(usuario.uri, seguido)] = seguimiento
            return Resultado(seguimiento)

        follow = act.crear_follow(usuario.uri, seguido)
        seguimiento = Seguimiento(usuario.uri, seguido, actividad=follow["id"])
        self._seguimientos[(usuario.uri, seguido)] = seguimiento
        return Resultado(seguimiento, [Entrega(dominio_de(seguido), follow)])

    def dejar_de_seguir(self, username: str, handle: str) -> Resultado[None]:
        """Quita del inicio todo lo que llegó por esa persona (D11) y, si es remota, envía
        `Undo(Follow)`. También cancela una solicitud pendiente."""
        usuario = self._usuario(username)
        seguido = uri_desde_handle(handle)
        seguimiento = self._seguimientos.pop((usuario.uri, seguido), None)
        if seguimiento is None:
            return Resultado(None)
        self._inicio[username].quitar_actor(seguido)
        if self._es_local(seguido):
            return Resultado(None)
        undo = act.crear_undo(self._follow(seguimiento))
        return Resultado(None, [Entrega(dominio_de(seguido), undo)])

    # --- API local: bloqueos (D26) ------------------------------------------------------

    def _cortar_seguimientos(self, a: str, b: str) -> None:
        """Borra los seguimientos entre `a` y `b` en los dos sentidos y quita del inicio de
        los usuarios locales lo que llegó por el otro (D11)."""
        for seguidor, seguido in ((a, b), (b, a)):
            if self._seguimientos.pop((seguidor, seguido), None) is not None:
                local = self._usuario_de_uri(seguidor)
                if local is not None:
                    self._inicio[local.username].quitar_actor(seguido)

    def bloquear(self, username: str, handle: str) -> Resultado[None]:
        """Corta el seguimiento en ambos sentidos y oculta al bloqueado lo del usuario (y
        viceversa) en este servidor. Si el bloqueado es remoto, se envía `Block` a su
        servidor, que hace lo mismo del otro lado.

        Límite (D26): lo que ese servidor ya recibió no se puede borrar desde aquí; que lo
        oculte depende de que se comporte bien (falacia 8, Conf. 1)."""
        usuario = self._usuario(username)
        bloqueado = uri_desde_handle(handle)
        if bloqueado == usuario.uri:
            raise ErrorOperacion("No te podés bloquear a vos mismo")
        if self._es_local(bloqueado) and self._usuario_de_uri(bloqueado) is None:
            raise NoEncontrado(f"No existe el usuario {handle!r}")
        if (usuario.uri, bloqueado) in self._bloqueos:
            return Resultado(None)
        self._bloqueos.add((usuario.uri, bloqueado))
        self._cortar_seguimientos(usuario.uri, bloqueado)
        if self._es_local(bloqueado):
            return Resultado(None)
        block = act.crear_block(usuario.uri, bloqueado)
        return Resultado(None, [Entrega(dominio_de(bloqueado), block)])

    def desbloquear(self, username: str, handle: str) -> Resultado[None]:
        """Quita el bloqueo (y envía `Undo(Block)`). Los seguimientos cortados no vuelven."""
        usuario = self._usuario(username)
        bloqueado = uri_desde_handle(handle)
        if (usuario.uri, bloqueado) not in self._bloqueos:
            return Resultado(None)
        self._bloqueos.discard((usuario.uri, bloqueado))
        if self._es_local(bloqueado):
            return Resultado(None)
        # Basta con que el `id` sea nuevo: el receptor deshace por (actor, objeto).
        undo = act.crear_undo(act.crear_block(usuario.uri, bloqueado))
        return Resultado(None, [Entrega(dominio_de(bloqueado), undo)])

    def bloqueados(self, username: str) -> list[str]:
        uri = self._usuario(username).uri
        return sorted(b for a, b in self._bloqueos if a == uri)

    def solicitudes(self, username: str) -> list[str]:
        """URIs de quienes pidieron seguir a `username` y esperan respuesta."""
        usuario = self._usuario(username)
        return [s.seguidor for s in self._seguimientos_de(usuario.uri, EstadoSeguimiento.PENDIENTE)]

    def seguidores(self, username: str) -> list[str]:
        return self._seguidores_aceptados(self._usuario(username).uri)

    def siguiendo(self, username: str) -> list[str]:
        uri = self._usuario(username).uri
        return [
            s.seguido
            for s in sorted(self._seguimientos.values(), key=lambda s: s.creado)
            if s.seguidor == uri and s.aceptado
        ]

    def aceptar(self, username: str, seguidor: str) -> Resultado[Seguimiento]:
        """Acepta una solicitud pendiente. Si el seguidor es remoto, le envía `Accept`."""
        usuario = self._usuario(username)
        seguimiento = self._seguimientos.get((seguidor, usuario.uri))
        if seguimiento is None:
            raise NoEncontrado(f"{seguidor!r} no pidió seguir a {usuario.handle}")
        if seguimiento.aceptado:
            return Resultado(seguimiento)
        seguimiento.aceptar()
        if self._es_local(seguidor):
            return Resultado(seguimiento)
        accept = act.crear_accept(self._follow(seguimiento))
        return Resultado(seguimiento, [Entrega(dominio_de(seguidor), accept)])

    def rechazar(self, username: str, seguidor: str) -> Resultado[None]:
        """Rechaza una solicitud pendiente: el seguimiento se borra (puede volver a pedirse)."""
        usuario = self._usuario(username)
        seguimiento = self._seguimientos.get((seguidor, usuario.uri))
        if seguimiento is None:
            return Resultado(None)
        if seguimiento.aceptado:
            raise ErrorOperacion("Solo se pueden rechazar solicitudes pendientes")
        del self._seguimientos[(seguidor, usuario.uri)]
        if self._es_local(seguidor):
            return Resultado(None)
        reject = act.crear_reject(self._follow(seguimiento))
        return Resultado(None, [Entrega(dominio_de(seguidor), reject)])

    # --- Lectura ------------------------------------------------------------------

    # Todas las líneas se paginan con un cursor (`antes`, D28): el de `lineas.cursor_de`
    # del último elemento de la página anterior.

    def linea_inicio(
        self, username: str, limite: int = 20, antes: str | Cursor | None = None
    ) -> list[ElementoLinea]:
        observador = self._usuario(username).uri
        return self._inicio[username].elementos(
            self._publicaciones,
            limite,
            antes,
            mostrar=lambda e: self._puede_ver_elemento(e, observador),
        )

    def linea_perfil(
        self,
        handle: str,
        visto_por: str | None = None,
        limite: int = 20,
        antes: str | Cursor | None = None,
    ) -> list[ElementoLinea]:
        """Publicaciones y republicaciones de `handle` que este servidor conoce, filtradas
        según quién mira (docs/visibilidad.md, sección 4). De un usuario remoto puede estar
        incompleta: es una vista local y parcial. Con un bloqueo de por medio, vacía (D26)."""
        actor = uri_desde_handle(handle)
        if self._es_local(actor) and self._usuario_de_uri(actor) is None:
            raise NoEncontrado(f"No existe el usuario {handle!r}")
        observador = self._observador(visto_por)
        if self._hay_bloqueo(actor, observador):
            return []
        elementos = [
            ElementoLinea(p)
            for p in self._publicaciones.values()
            if p.autor == actor and self._puede_ver(p, observador)
        ]
        for republicacion in self._republicaciones.values():
            if republicacion.actor != actor:
                continue
            original = self._publicaciones.get(republicacion.publicacion)
            if original is not None and self._puede_ver(original, observador):
                elementos.append(ElementoLinea(original, republicacion))
        return ordenar(elementos, limite, antes)

    def linea_local(
        self, visto_por: str | None = None, limite: int = 20, antes: str | Cursor | None = None
    ) -> list[ElementoLinea]:
        """Publicaciones **públicas** de los usuarios de este servidor (D28). Sin
        republicaciones ni no listadas: es la "portada" del servidor."""
        observador = self._observador(visto_por)
        return ordenar(
            (
                ElementoLinea(p)
                for p in self._publicaciones.values()
                if p.es_listada and self._es_local(p.autor) and self._puede_ver(p, observador)
            ),
            limite,
            antes,
        )

    def linea_federada(
        self, visto_por: str | None = None, limite: int = 20, antes: str | Cursor | None = None
    ) -> list[ElementoLinea]:
        """Publicaciones públicas que **este servidor conoce**, locales o remotas (D28).
        Como el perfil remoto, es una vista parcial: no es "toda la red"."""
        observador = self._observador(visto_por)
        return ordenar(
            (
                ElementoLinea(p)
                for p in self._publicaciones.values()
                if p.es_listada and self._puede_ver(p, observador)
            ),
            limite,
            antes,
        )

    def perfil(self, handle: str, visto_por: str | None = None) -> dict[str, Any]:
        """Datos del usuario. De un remoto, los de la caché si la hay (`nombre` puede ser None)."""
        actor = uri_desde_handle(handle)
        observador = self._observador(visto_por)
        local = self._usuario_de_uri(actor)
        if self._es_local(actor) and local is None:
            raise NoEncontrado(f"No existe el usuario {handle!r}")
        remoto = self._actores_remotos.get(actor)
        relacion = self._seguimientos.get((observador, actor)) if observador else None
        return {
            "uri": actor,
            "handle": handle_desde_uri(actor),
            "local": local is not None,
            "nombre": local.nombre if local else (remoto.nombre if remoto else None),
            "protegida": local.protegida if local else (remoto.protegida if remoto else None),
            "seguidores": len(self._seguidores_aceptados(actor)) if local else None,
            "siguiendo": len(self.siguiendo(local.username)) if local else None,
            "relacion": str(relacion.estado) if relacion else None,
            # D26: el observador bloqueó a este actor / este actor bloqueó al observador.
            "bloqueado": observador is not None and (observador, actor) in self._bloqueos,
            "te_bloquea": observador is not None and (actor, observador) in self._bloqueos,
        }

    def usuarios(self, visto_por: str | None = None) -> list[dict[str, Any]]:
        """Perfiles de los usuarios de este servidor, por orden de registro."""
        ordenados = sorted(self._usuarios.values(), key=lambda u: u.creado)
        return [self.perfil(u.handle, visto_por) for u in ordenados]

    def nombres(self, uris: list[str]) -> dict[str, str | None]:
        """Nombre visible de cada actor: el local, el de la caché, o `None` si no se conoce.

        Una sola llamada para toda una línea de tiempo (en Ray, un solo viaje al actor).
        """
        resultado: dict[str, str | None] = {}
        for uri in uris:
            local = self._usuario_de_uri(uri)
            remoto = self._actores_remotos.get(uri)
            resultado[uri] = local.nombre if local else (remoto.nombre if remoto else None)
        return resultado

    # --- Federación: actividades recibidas -----------------------------------------

    def procesar(self, actividad: Any, dominio_remitente: str) -> list[Entrega]:
        """Aplica una actividad entregada por `dominio_remitente` (el `inbox`).

        - Inválida: lanza `ActividadInvalida`; el entregador no la reintenta (D6).
        - Ya procesada: no hace nada (deduplicación, D7).
        - Devuelve las entregas que genere (solo un `Follow` genera un `Accept`).
        """
        actividad = act.validar(actividad, dominio_remitente)
        if actividad["id"] in self._procesadas:
            return []
        entregas = self._MANEJADORES[Tipo(actividad["type"])](self, actividad)
        self._procesadas[actividad["id"]] = ahora()
        return entregas

    def _procesar_create(self, actividad: Actividad) -> list[Entrega]:
        uri = actividad["object"]["id"]
        if uri in self._tombstones or uri in self._publicaciones:
            return []  # Delete antes que Create (D13) o duplicado (D7)
        self._guardar_recibida(act.publicacion_desde_note(actividad["object"]))
        return []

    def _guardar_recibida(self, publicacion: Publicacion) -> None:
        if publicacion.visibilidad in (
            Visibilidad.SEGUIDORES,
            Visibilidad.DIRECTA,
        ) and not self._alguien_puede_ver(publicacion):
            # Nadie aquí la puede ver (p. ej., llegó después de un Undo(Follow), D11): no se
            # guarda contenido privado que ningún usuario local tiene derecho a leer.
            return
        self._guardar_publicacion(publicacion)

    def _procesar_update(self, actividad: Actividad) -> list[Entrega]:
        objeto = actividad["object"]
        if objeto["type"] == act.PERSON:
            self.guardar_actor_remoto(objeto, dominio_de(actividad["actor"]))
            return []
        uri = objeto["id"]
        if uri in self._tombstones:
            return []  # el tombstone gana sobre cualquier edición (D25, D13)
        nueva = act.publicacion_desde_note(objeto)
        actual = self._publicaciones.get(uri)
        if actual is None:
            # No teníamos el original (p. ej., su `Create` fue a dead letter): la edición
            # trae el `Note` completo, así que vale como si fuera el `Create`.
            self._guardar_recibida(nueva)
            return []
        if nueva.version <= actual.version:
            return []  # edición vieja o repetida: la versión mayor gana (D25)
        if nueva.visibilidad != actual.visibilidad or nueva.menciones != actual.menciones:
            raise ActividadInvalida("Una edición no puede cambiar la visibilidad ni la audiencia")
        self._publicaciones[uri] = replace(nueva, recibida=actual.recibida)
        return []

    def _procesar_block(self, actividad: Actividad) -> list[Entrega]:
        bloqueado = self._usuario_de_uri(actividad["object"])
        if bloqueado is None:
            return []  # no es de aquí: nada que cortar ni que ocultar
        self._bloqueos.add((actividad["actor"], bloqueado.uri))
        self._cortar_seguimientos(actividad["actor"], bloqueado.uri)
        return []

    def _procesar_announce(self, actividad: Actividad) -> list[Entrega]:
        republicacion = act.republicacion_desde_announce(actividad)
        if (
            republicacion.uri in self._republicaciones
            or republicacion.publicacion in self._tombstones
        ):
            return []
        if not self._receptores(republicacion.actor):
            return []  # ningún usuario local sigue a quien republica (p. ej., D11)
        original = self._publicaciones.get(republicacion.publicacion)
        if original is None:
            # Se acepta y queda esperando a su original (D12). La capa de transporte lo pide
            # con `obtener_objeto` (ver `dependencias_pendientes`).
            esperando = self._pendientes.setdefault(republicacion.publicacion, [])
            if republicacion not in esperando:
                esperando.append(republicacion)
            return []
        if not original.es_republicable:
            raise ActividadInvalida("No se puede republicar una publicación 'solo seguidores'")
        self._guardar_republicacion(republicacion)
        return []

    def _procesar_delete(self, actividad: Actividad) -> list[Entrega]:
        uri = actividad["object"]
        publicacion = self._publicaciones.get(uri)
        if publicacion is not None and publicacion.autor != actividad["actor"]:
            raise ActividadInvalida("Solo el autor puede eliminar la publicación")
        self._borrar_publicacion(uri)
        return []

    def _procesar_undo(self, actividad: Actividad) -> list[Entrega]:
        deshecha = actividad["object"]
        # Si la actividad deshecha llegara más tarde (reordenada), ya no tendrá efecto.
        self._procesadas[deshecha["id"]] = ahora()
        if deshecha["type"] == Tipo.BLOCK:
            self._bloqueos.discard((deshecha["actor"], deshecha["object"]))
        elif deshecha["type"] == Tipo.FOLLOW:
            clave = (deshecha["actor"], deshecha["object"])
            seguimiento = self._seguimientos.get(clave)
            if seguimiento is not None and seguimiento.actividad == deshecha["id"]:
                del self._seguimientos[clave]
        else:  # Announce
            republicacion = self._republicaciones.get(deshecha["id"])
            if republicacion is not None:
                self._quitar_republicacion(republicacion)
            esperando = self._pendientes.get(deshecha["object"], [])
            esperando[:] = [r for r in esperando if r.uri != deshecha["id"]]
            if not esperando:
                self._pendientes.pop(deshecha["object"], None)
        return []

    def _procesar_follow(self, actividad: Actividad) -> list[Entrega]:
        seguido = self._usuario_de_uri(actividad["object"])
        if seguido is None:
            # Reintentar no lo arreglaría: va a dead letter (D6).
            raise ActividadInvalida(
                f"No existe el usuario {actividad['object']!r} en {self.dominio}"
            )
        if self._hay_bloqueo(actividad["actor"], seguido.uri):
            return [Entrega(dominio_de(actividad["actor"]), act.crear_reject(actividad))]
        clave = (actividad["actor"], seguido.uri)
        seguimiento = self._seguimientos.get(clave)
        if seguimiento is None:
            seguimiento = Seguimiento(actividad["actor"], seguido.uri, actividad=actividad["id"])
            self._seguimientos[clave] = seguimiento
        else:
            seguimiento.actividad = actividad["id"]  # nueva solicitud del mismo seguidor
        if not seguido.protegida:
            seguimiento.aceptar()
        if seguimiento.aceptado:
            return [Entrega(dominio_de(actividad["actor"]), act.crear_accept(actividad))]
        return []  # cuenta protegida: espera a `aceptar` o `rechazar`

    def _procesar_accept(self, actividad: Actividad) -> list[Entrega]:
        seguimiento = self._seguimiento_de_respuesta(actividad)
        if seguimiento is not None:
            seguimiento.aceptar()
        return []

    def _procesar_reject(self, actividad: Actividad) -> list[Entrega]:
        seguimiento = self._seguimiento_de_respuesta(actividad)
        if seguimiento is not None:
            del self._seguimientos[(seguimiento.seguidor, seguimiento.seguido)]
            local = self._usuario_de_uri(seguimiento.seguidor)
            if local is not None:
                self._inicio[local.username].quitar_actor(seguimiento.seguido)
        return []

    def _seguimiento_de_respuesta(self, actividad: Actividad) -> Seguimiento | None:
        """El seguimiento al que responde un `Accept`/`Reject`, solo si es el del mismo
        `Follow`: una respuesta a una solicitud vieja (ya deshecha) se ignora."""
        follow = actividad["object"]
        seguimiento = self._seguimientos.get((follow["actor"], follow["object"]))
        if seguimiento is None or seguimiento.actividad != follow["id"]:
            return None
        return seguimiento

    _MANEJADORES: dict[Tipo, Callable[[ServidorBlueJay, Actividad], list[Entrega]]] = {
        Tipo.CREATE: _procesar_create,
        Tipo.UPDATE: _procesar_update,
        Tipo.BLOCK: _procesar_block,
        Tipo.ANNOUNCE: _procesar_announce,
        Tipo.DELETE: _procesar_delete,
        Tipo.UNDO: _procesar_undo,
        Tipo.FOLLOW: _procesar_follow,
        Tipo.ACCEPT: _procesar_accept,
        Tipo.REJECT: _procesar_reject,
    }

    # --- Federación: obtener objetos y actores (pull, D12) --------------------------

    def servir_objeto(self, uri: str, dominio_solicitante: str) -> dict[str, Any] | None:
        """Respuesta de `obtener_objeto`: una publicación propia, si el servidor que la
        pide puede verla. Registra al solicitante para enviarle el `Delete` (D13).

        Devuelve un `Tombstone` si se eliminó y `None` si no existe o no puede verla.
        """
        if not self._es_local(uri):
            return None  # solo el origen es fuente de verdad
        if uri in self._tombstones:
            return act.tombstone(uri)
        publicacion = self._publicaciones.get(uri)
        if publicacion is None:
            return None
        seguidores = self._seguidores_aceptados(publicacion.autor)
        if not servidor_puede_ver(publicacion, dominio_solicitante, seguidores):
            return None
        if dominio_solicitante != self.dominio:
            self._enviada_a.setdefault(uri, set()).add(dominio_solicitante)
        return act.note(publicacion)

    def dependencias_pendientes(self) -> list[str]:
        """Originales que hay que pedir con `obtener_objeto` (D12)."""
        return list(self._pendientes)

    def recibir_objeto(self, objeto: Any, dominio_origen: str) -> None:
        """Guarda un original obtenido de su origen y libera las republicaciones que lo
        esperaban (D12). Si ya nadie lo espera (por ejemplo, llegó un `Undo` mientras se
        pedía), se descarta: se decide con el estado actual, no con el de antes (D17)."""
        objeto = act.validar_objeto(objeto, dominio_origen)
        uri = objeto["id"]
        if objeto["type"] == act.TOMBSTONE:
            self._borrar_publicacion(uri)
            return
        if uri not in self._pendientes or uri in self._tombstones or uri in self._publicaciones:
            return
        self._guardar_recibida(act.publicacion_desde_note(objeto))

    def descartar_dependencia(self, uri: str) -> None:
        """El origen respondió que el original no existe o no es visible: se abandonan
        las republicaciones que lo esperaban."""
        self._pendientes.pop(uri, None)

    def servir_actor(self, uri: str) -> dict[str, Any] | None:
        """Respuesta de `obtener_actor`: el `Person` de un usuario local."""
        usuario = self._usuario_de_uri(uri)
        return None if usuario is None else act.persona(usuario)

    def guardar_actor_remoto(self, objeto: Any, dominio_origen: str) -> ActorRemoto:
        """Guarda (o renueva) la copia en caché de un actor remoto."""
        actor = act.actor_remoto_desde_persona(act.validar_persona(objeto, dominio_origen))
        self._actores_remotos[actor.uri] = actor
        return actor

    def dominios_conocidos(self) -> set[str]:
        """Servidores con los que este tiene relación: los vigila el detector de fallos
        (D22) y con ellos se reconcilia periódicamente (D23)."""
        actores = [uri for par in self._seguimientos for uri in par]
        actores += list(self._actores_remotos) + [b for par in self._bloqueos for b in par]
        dominios = {dominio_de(uri) for uri in actores}
        dominios |= {d for destinos_ in self._enviada_a.values() for d in destinos_}
        return dominios - {self.dominio}

    # --- Límites de crecimiento (D30) -------------------------------------------------

    def podar(self, ventana: timedelta, momento: datetime | None = None) -> dict[str, int]:
        """Olvida los IDs procesados y los *tombstones* más viejos que `ventana`.

        La ventana tiene que ser **mayor** que todo lo que puede volver a entregar una
        actividad vieja: los reintentos (D6) y la reconciliación (D23), cuya retención el
        transporte acota con la misma ventana. Pasado ese plazo, nada puede reaparecer y
        olvidarla es seguro (Conf. 4: la deduplicación necesita una ventana, no memoria
        infinita). Usa la hora de pared solo para medir antigüedad, no para ordenar (Conf. 6).
        """
        limite = (momento or ahora()) - ventana
        viejas = [i for i, cuando in self._procesadas.items() if cuando < limite]
        for id_actividad in viejas:
            del self._procesadas[id_actividad]
        tumbas = [u for u, t in self._tombstones.items() if t.eliminada < limite]
        for uri in tumbas:
            del self._tombstones[uri]
        return {"procesadas": len(viejas), "tombstones": len(tumbas)}

    # --- Observabilidad -------------------------------------------------------------

    def estado(self) -> dict[str, Any]:
        return {
            "dominio": self.dominio,
            "usuarios": len(self._usuarios),
            "actores_remotos": len(self._actores_remotos),
            "publicaciones": len(self._publicaciones),
            "republicaciones": len(self._republicaciones),
            "tombstones": len(self._tombstones),
            "seguimientos": len(self._seguimientos),
            "actividades_procesadas": len(self._procesadas),
            "dependencias_pendientes": sum(len(r) for r in self._pendientes.values()),
            "me_gusta": sum(len(quienes) for quienes in self._likes.values()),
            "bloqueos": len(self._bloqueos),
        }
