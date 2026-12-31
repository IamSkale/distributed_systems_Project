"""Estado y lógica de un servidor federado, independientes del transporte."""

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
    """La operación pedida no está permitida."""


class NoEncontrado(LookupError):
    """El usuario o la publicación no existe o no es visible."""


@dataclass(slots=True)
class Resultado[T]:
    """Valor de una operación y las entregas que genera."""

    valor: T
    entregas: list[Entrega] = field(default_factory=list)


class ServidorBlueJay:
    """Estado de un servidor y sus operaciones."""

    def __init__(self, dominio: str, limite_caracteres: int = LIMITE_CARACTERES) -> None:
        self.dominio = validar_dominio(dominio)
        self.limite_caracteres = limite_caracteres

        # Identidades
        self._usuarios: dict[str, Usuario] = {}
        self._actores_remotos: dict[str, ActorRemoto] = {}

        # Contenido propio y copias de otros servidores
        self._publicaciones: dict[str, Publicacion] = {}
        self._republicaciones: dict[str, Republicacion] = {}
        self._tombstones: dict[str, Tombstone] = {}

        # Relaciones de seguimiento
        self._seguimientos: dict[tuple[str, str], Seguimiento] = {}

        # Líneas de inicio
        self._inicio: dict[str, LineaInicio] = {}

        # Bloqueos
        self._bloqueos: set[tuple[str, str]] = set()

        # Federación
        self._procesadas: dict[str, datetime] = {}
        self._pendientes: dict[str, list[Republicacion]] = {}
        self._enviada_a: dict[str, set[str]] = {}

        # "Me gusta": quién lo dio y con qué actividad
        self._likes: dict[str, dict[str, str]] = {}
        # Cambios del conteo de las publicaciones propias
        self._likes_version: dict[str, int] = {}
        # Conteo y versión que informó el servidor de origen
        self._likes_ajenos: dict[str, tuple[int, int]] = {}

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
        """Indica si alguno de los dos bloqueó al otro."""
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
        """Indica si el observador puede ver un elemento de una línea."""
        if elemento.republicacion is not None and self._hay_bloqueo(
            elemento.republicacion.actor, observador
        ):
            return False
        return self._puede_ver(elemento.publicacion, observador)

    def _destinos(self, actor: str) -> list[str]:
        """Servidores con seguidores de un actor."""
        return sorted(destinos(self._seguidores_aceptados(actor), self.dominio))

    def _destinos_publicacion(self, publicacion: Publicacion) -> list[str]:
        """Servidores que deben recibir una publicación."""
        seguidores = self._seguidores_aceptados(publicacion.autor)
        return sorted(destinos_de(publicacion, seguidores, self.dominio))

    def _receptores_publicacion(self, publicacion: Publicacion) -> list[str]:
        """Usuarios locales que podrían recibir una publicación."""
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
        """Usuarios locales que reciben lo que hace un actor."""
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
        """Reconstruye la solicitud de un seguimiento."""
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
        """Agrega la publicación al inicio de quienes pueden verla."""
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
        """Guarda una publicación y las republicaciones que la esperaban."""
        self._publicaciones[publicacion.uri] = publicacion
        self._repartir_publicacion(publicacion)
        for republicacion in self._pendientes.pop(publicacion.uri, []):
            self._guardar_republicacion(republicacion)

    def _guardar_republicacion(self, republicacion: Republicacion) -> None:
        """Guarda una republicación cuyo original ya está disponible."""
        if republicacion.uri in self._republicaciones:
            return
        if not self._publicaciones[republicacion.publicacion].es_republicable:
            return
        self._republicaciones[republicacion.uri] = republicacion
        self._repartir_republicacion(republicacion)

    def _quitar_republicacion(self, republicacion: Republicacion) -> None:
        self._republicaciones.pop(republicacion.uri, None)
        for linea in self._inicio.values():
            linea.quitar_republicacion(republicacion.publicacion, republicacion.uri)

    def _borrar_publicacion(self, uri: str) -> None:
        """Borra una publicación y deja una marca de eliminación."""
        self._publicaciones.pop(uri, None)
        self._tombstones.setdefault(uri, Tombstone(uri))
        self._pendientes.pop(uri, None)
        for republicacion in [r for r in self._republicaciones.values() if r.publicacion == uri]:
            self._republicaciones.pop(republicacion.uri)
            self._enviada_a.pop(republicacion.uri, None)
        for linea in self._inicio.values():
            linea.quitar_publicacion(uri)
        for registro in (self._likes, self._likes_version, self._likes_ajenos):
            registro.pop(uri, None)

    def _republicacion_de(self, actor: str, uri_publicacion: str) -> Republicacion | None:
        for republicacion in self._republicaciones.values():
            if republicacion.actor == actor and republicacion.publicacion == uri_publicacion:
                return republicacion
        return None

    # --- API local: usuarios -------------------------------------------------------

    def registrar_usuario(
        self, username: str, nombre: str, protegida: bool = False, clave_hash: str | None = None
    ) -> Usuario:
        """Crea un usuario local."""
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
        """Hash de la contraseña de un usuario."""
        return self._usuario(username).clave_hash

    def actualizar_perfil(
        self, username: str, nombre: str | None = None, protegida: bool | None = None
    ) -> Resultado[dict[str, Any]]:
        """Cambia el perfil y avisa a los servidores relacionados."""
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
        """Crea una publicación y la envía a los servidores que corresponda."""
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
        """Cambia el texto de una publicación propia."""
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
        self._publicaciones[uri] = editada
        enviar_a = self._enviada_a.get(uri, set())
        return Resultado(editada, self._entregas(enviar_a, act.crear_update(editada)))

    def eliminar(self, username: str, uri: str) -> Resultado[None]:
        """Elimina una publicación propia."""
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
        """Republica una publicación."""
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
        """Deshace una republicación."""
        usuario = self._usuario(username)
        republicacion = self._republicacion_de(usuario.uri, uri)
        if republicacion is None:
            return Resultado(None)
        self._quitar_republicacion(republicacion)
        enviar_a = self._enviada_a.pop(republicacion.uri, set())
        undo = act.crear_undo(act.crear_announce(republicacion))
        return Resultado(None, self._entregas(enviar_a, undo))

    def dar_me_gusta(self, username: str, uri: str) -> Resultado[dict[str, Any]]:
        """Da o quita el "me gusta" de una publicación."""
        usuario = self._usuario(username)
        publicacion = self._publicaciones.get(uri)
        if publicacion is None or not self._puede_ver(publicacion, usuario.uri):
            raise NoEncontrado(f"No se conoce la publicación {uri!r}")
        quienes = self._likes.setdefault(uri, {})
        id_like = quienes.pop(usuario.uri, None)
        like = act.crear_like(usuario.uri, uri)
        if id_like is None:
            quienes[usuario.uri] = like["id"]
            actividad = like
        else:
            actividad = act.crear_undo({**like, "id": id_like})
        if self._es_local(uri):
            entregas = self._avisar_likes(uri)
        else:
            entregas = self._entregas([dominio_de(uri)], actividad)
        return Resultado(
            {"cantidad": self._cantidad_likes(uri), "le_gusta": id_like is None}, entregas
        )

    def _cantidad_likes(self, uri: str) -> int:
        """Los "me gusta" que este servidor registra más los que informó el origen."""
        ajenos, _ = self._likes_ajenos.get(uri, (0, 0))
        return len(self._likes.get(uri, ())) + ajenos

    def _conteo_para(self, uri: str, dominio: str) -> dict[str, Any]:
        """Conteo para otro servidor, sin contar a los usuarios de ese servidor."""
        cantidad = sum(1 for actor in self._likes.get(uri, ()) if dominio_de(actor) != dominio)
        return act.likes(uri, cantidad, self._likes_version.get(uri, 0))

    def _avisar_likes(self, uri: str, salvo: str | None = None) -> list[Entrega]:
        """Informa el nuevo conteo a los servidores que tienen la publicación."""
        self._likes_version[uri] = self._likes_version.get(uri, 0) + 1
        autor = self._publicaciones[uri].autor
        return [
            Entrega(dominio, act.crear_update_likes(autor, self._conteo_para(uri, dominio)))
            for dominio in sorted(self._enviada_a.get(uri, ()))
            if dominio != salvo
        ]

    def _guardar_conteo(self, conteo: dict[str, Any]) -> None:
        """Guarda el conteo del origen si es más nuevo que el conocido."""
        uri = conteo["id"]
        if uri not in self._publicaciones and uri not in self._pendientes:
            return
        actual = self._likes_ajenos.get(uri)
        if actual is None or conteo["version"] > actual[1]:
            self._likes_ajenos[uri] = (conteo["totalItems"], conteo["version"])

    def likes(self, uris: list[str], visto_por: str | None = None) -> dict[str, dict[str, Any]]:
        """Cantidad de "me gusta" de cada publicación."""
        observador = self._observador(visto_por)
        return {
            uri: {
                "cantidad": self._cantidad_likes(uri),
                "le_gusta": observador is not None and observador in self._likes.get(uri, ()),
            }
            for uri in uris
        }

    def republicadas(self, uris: list[str], visto_por: str | None = None) -> list[str]:
        """De esas publicaciones, las que republicó el observador."""
        observador = self._observador(visto_por)
        if observador is None:
            return []
        propias = {r.publicacion for r in self._republicaciones.values() if r.actor == observador}
        return [uri for uri in uris if uri in propias]

    # --- API local: seguimiento -------------------------------------------------------

    def seguir(self, username: str, handle: str) -> Resultado[Seguimiento]:
        """Sigue a un usuario local o remoto."""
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
        """Deja de seguir a un usuario o cancela la solicitud."""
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

    # --- API local: bloqueos ------------------------------------------------------

    def _cortar_seguimientos(self, a: str, b: str) -> None:
        """Elimina los seguimientos entre dos usuarios."""
        for seguidor, seguido in ((a, b), (b, a)):
            if self._seguimientos.pop((seguidor, seguido), None) is not None:
                local = self._usuario_de_uri(seguidor)
                if local is not None:
                    self._inicio[local.username].quitar_actor(seguido)

    def bloquear(self, username: str, handle: str) -> Resultado[None]:
        """Bloquea a un usuario."""
        usuario = self._usuario(username)
        bloqueado = uri_desde_handle(handle)
        if bloqueado == usuario.uri:
            raise ErrorOperacion("No puedes bloquearte a ti mismo")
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
        """Quita un bloqueo."""
        usuario = self._usuario(username)
        bloqueado = uri_desde_handle(handle)
        if (usuario.uri, bloqueado) not in self._bloqueos:
            return Resultado(None)
        self._bloqueos.discard((usuario.uri, bloqueado))
        if self._es_local(bloqueado):
            return Resultado(None)
        undo = act.crear_undo(act.crear_block(usuario.uri, bloqueado))
        return Resultado(None, [Entrega(dominio_de(bloqueado), undo)])

    def bloqueados(self, username: str) -> list[str]:
        uri = self._usuario(username).uri
        return sorted(b for a, b in self._bloqueos if a == uri)

    def solicitudes(self, username: str) -> list[str]:
        """Solicitudes de seguimiento pendientes."""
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
        """Acepta una solicitud de seguimiento."""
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
        """Rechaza una solicitud de seguimiento."""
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
        """Publicaciones y republicaciones de un usuario."""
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
        """Publicaciones públicas de los usuarios de este servidor."""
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
        """Publicaciones públicas que conoce este servidor."""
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
        """Datos del perfil de un usuario."""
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
            "bloqueado": observador is not None and (observador, actor) in self._bloqueos,
            "te_bloquea": observador is not None and (actor, observador) in self._bloqueos,
        }

    def usuarios(self, visto_por: str | None = None) -> list[dict[str, Any]]:
        """Perfiles de los usuarios de este servidor."""
        ordenados = sorted(self._usuarios.values(), key=lambda u: u.creado)
        return [self.perfil(u.handle, visto_por) for u in ordenados]

    def nombres(self, uris: list[str]) -> dict[str, str | None]:
        """Nombre visible de cada actor."""
        resultado: dict[str, str | None] = {}
        for uri in uris:
            local = self._usuario_de_uri(uri)
            remoto = self._actores_remotos.get(uri)
            resultado[uri] = local.nombre if local else (remoto.nombre if remoto else None)
        return resultado

    # --- Federación: actividades recibidas -----------------------------------------

    def procesar(self, actividad: Any, dominio_remitente: str) -> list[Entrega]:
        """Aplica una actividad recibida de otro servidor."""
        actividad = act.validar(actividad, dominio_remitente)
        if actividad["id"] in self._procesadas:
            return []
        entregas = self._MANEJADORES[Tipo(actividad["type"])](self, actividad)
        self._procesadas[actividad["id"]] = ahora()
        return entregas

    def _procesar_create(self, actividad: Actividad) -> list[Entrega]:
        uri = actividad["object"]["id"]
        if uri in self._tombstones or uri in self._publicaciones:
            return []
        self._guardar_recibida(act.publicacion_desde_note(actividad["object"]))
        return []

    def _guardar_recibida(self, publicacion: Publicacion) -> None:
        if publicacion.visibilidad in (
            Visibilidad.SEGUIDORES,
            Visibilidad.DIRECTA,
        ) and not self._alguien_puede_ver(publicacion):
            return
        self._guardar_publicacion(publicacion)

    def _procesar_update(self, actividad: Actividad) -> list[Entrega]:
        objeto = actividad["object"]
        if objeto["type"] == act.PERSON:
            self.guardar_actor_remoto(objeto, dominio_de(actividad["actor"]))
            return []
        if objeto["type"] == act.LIKES:
            publicacion = self._publicaciones.get(objeto["id"])
            if publicacion is not None and publicacion.autor != actividad["actor"]:
                raise ActividadInvalida("Solo el autor informa el conteo de su publicación")
            self._guardar_conteo(objeto)
            return []
        uri = objeto["id"]
        if uri in self._tombstones:
            return []
        nueva = act.publicacion_desde_note(objeto)
        actual = self._publicaciones.get(uri)
        if actual is None:
            self._guardar_recibida(nueva)
            return []
        if nueva.version <= actual.version:
            return []
        if nueva.visibilidad != actual.visibilidad or nueva.menciones != actual.menciones:
            raise ActividadInvalida("Una edición no puede cambiar la visibilidad ni la audiencia")
        self._publicaciones[uri] = replace(nueva, recibida=actual.recibida)
        return []

    def _procesar_block(self, actividad: Actividad) -> list[Entrega]:
        bloqueado = self._usuario_de_uri(actividad["object"])
        if bloqueado is None:
            return []
        self._bloqueos.add((actividad["actor"], bloqueado.uri))
        self._cortar_seguimientos(actividad["actor"], bloqueado.uri)
        return []

    def _procesar_like(self, actividad: Actividad) -> list[Entrega]:
        uri, actor = actividad["object"], actividad["actor"]
        publicacion = self._publicaciones.get(uri)
        if not self._es_local(uri) or publicacion is None:
            return []
        if not self._puede_ver(publicacion, actor):
            return []
        quienes = self._likes.setdefault(uri, {})
        nuevo = actor not in quienes
        quienes[actor] = actividad["id"]
        return self._avisar_likes(uri, salvo=dominio_de(actor)) if nuevo else []

    def _procesar_undo_like(self, like: Actividad) -> list[Entrega]:
        uri, actor = like["object"], like["actor"]
        quienes = self._likes.get(uri, {})
        if not self._es_local(uri) or quienes.get(actor) != like["id"]:
            return []
        del quienes[actor]
        return self._avisar_likes(uri, salvo=dominio_de(actor))

    def _procesar_announce(self, actividad: Actividad) -> list[Entrega]:
        republicacion = act.republicacion_desde_announce(actividad)
        if (
            republicacion.uri in self._republicaciones
            or republicacion.publicacion in self._tombstones
        ):
            return []
        if not self._receptores(republicacion.actor):
            return []
        original = self._publicaciones.get(republicacion.publicacion)
        if original is None:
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
        self._procesadas[deshecha["id"]] = ahora()
        if deshecha["type"] == Tipo.LIKE:
            return self._procesar_undo_like(deshecha)
        if deshecha["type"] == Tipo.BLOCK:
            self._bloqueos.discard((deshecha["actor"], deshecha["object"]))
        elif deshecha["type"] == Tipo.FOLLOW:
            clave = (deshecha["actor"], deshecha["object"])
            seguimiento = self._seguimientos.get(clave)
            if seguimiento is not None and seguimiento.actividad == deshecha["id"]:
                del self._seguimientos[clave]
        else:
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
            seguimiento.actividad = actividad["id"]
        if not seguido.protegida:
            seguimiento.aceptar()
        if seguimiento.aceptado:
            return [Entrega(dominio_de(actividad["actor"]), act.crear_accept(actividad))]
        return []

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
        """Seguimiento al que responde una aceptación o un rechazo."""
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
        Tipo.LIKE: _procesar_like,
    }

    # --- Federación: obtener objetos y actores --------------------------

    def servir_objeto(self, uri: str, dominio_solicitante: str) -> dict[str, Any] | None:
        """Entrega una publicación propia a otro servidor que puede verla."""
        if not self._es_local(uri):
            return None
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
        return {**act.note(publicacion), "likes": self._conteo_para(uri, dominio_solicitante)}

    def dependencias_pendientes(self) -> list[str]:
        """Publicaciones originales que faltan obtener."""
        return list(self._pendientes)

    def recibir_objeto(self, objeto: Any, dominio_origen: str) -> None:
        """Guarda una publicación original que se había pedido."""
        objeto = act.validar_objeto(objeto, dominio_origen)
        uri = objeto["id"]
        if objeto["type"] == act.TOMBSTONE:
            self._borrar_publicacion(uri)
            return
        if uri not in self._pendientes or uri in self._tombstones or uri in self._publicaciones:
            return
        if objeto.get("likes") is not None:
            self._guardar_conteo(objeto["likes"])
        self._guardar_recibida(act.publicacion_desde_note(objeto))

    def descartar_dependencia(self, uri: str) -> None:
        """Abandona las republicaciones que esperaban un original."""
        self._pendientes.pop(uri, None)
        if uri not in self._publicaciones:
            self._likes_ajenos.pop(uri, None)

    def servir_actor(self, uri: str) -> dict[str, Any] | None:
        """Datos públicos de un usuario local."""
        usuario = self._usuario_de_uri(uri)
        return None if usuario is None else act.persona(usuario)

    def guardar_actor_remoto(self, objeto: Any, dominio_origen: str) -> ActorRemoto:
        """Guarda en caché los datos de un actor remoto."""
        actor = act.actor_remoto_desde_persona(act.validar_persona(objeto, dominio_origen))
        self._actores_remotos[actor.uri] = actor
        return actor

    def dominios_conocidos(self) -> set[str]:
        """Servidores con los que este tiene relación."""
        actores = [uri for par in self._seguimientos for uri in par]
        actores += list(self._actores_remotos) + [b for par in self._bloqueos for b in par]
        dominios = {dominio_de(uri) for uri in actores}
        dominios |= {d for destinos_ in self._enviada_a.values() for d in destinos_}
        return dominios - {self.dominio}

    # --- Límites de crecimiento -------------------------------------------------

    def podar(self, ventana: timedelta, momento: datetime | None = None) -> dict[str, int]:
        """Borra los registros más viejos que la ventana indicada."""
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
