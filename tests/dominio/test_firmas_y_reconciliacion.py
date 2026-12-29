"""Piezas puras de las Etapas I y J: firmas (D24), secuencias (D23), detector de fallos
(D22), poda (D30) y migración del estado guardado. Sin Ray."""

from __future__ import annotations

import json
from datetime import timedelta

import pytest

from bluejay.dominio.detector import DetectorFallos, EstadoPar, Evento
from bluejay.dominio.firmas import Firmante, canonico, generar_clave, verificar
from bluejay.dominio.modelos import ahora
from bluejay.dominio.reconciliacion import RegistroEntrada
from bluejay.dominio.serializacion import cargar, volcar

ACTIVIDAD = {"id": "https://beta.local/activities/1", "type": "Follow"}

# --- Firmas (D24) ------------------------------------------------------------------------


def test_firma_valida_y_alterada():
    firmante = Firmante(generar_clave())
    mensaje = canonico(ACTIVIDAD, "beta.local", "alpha.local", 1)
    firma = firmante.firmar(mensaje)
    assert verificar(firmante.publica_hex, mensaje, firma)
    alterada = canonico({**ACTIVIDAD, "type": "Block"}, "beta.local", "alpha.local", 1)
    assert not verificar(firmante.publica_hex, alterada, firma)


@pytest.mark.parametrize(
    "sobre",
    [
        ("gamma.local", "alpha.local", 1),
        ("beta.local", "gamma.local", 1),
        ("beta.local", "alpha.local", 2),
    ],
)
def test_la_firma_ata_remitente_destino_y_numero(sobre):
    """Una firma válida no sirve para otro remitente, otro destino ni otro número."""
    firmante = Firmante(generar_clave())
    firma = firmante.firmar(canonico(ACTIVIDAD, "beta.local", "alpha.local", 1))
    assert not verificar(firmante.publica_hex, canonico(ACTIVIDAD, *sobre), firma)


def test_firma_de_otra_clave_o_basura():
    mensaje = canonico(ACTIVIDAD, "beta.local", "alpha.local", 1)
    impostor = Firmante(generar_clave()).firmar(mensaje)
    legitima = Firmante(generar_clave())
    assert not verificar(legitima.publica_hex, mensaje, impostor)
    assert not verificar(legitima.publica_hex, mensaje, "zz")
    assert not verificar(legitima.publica_hex, mensaje, None)


def test_el_canonico_no_depende_del_orden_de_las_claves():
    invertida = dict(reversed(list(ACTIVIDAD.items())))
    assert canonico(ACTIVIDAD, "b", "a", 1) == canonico(invertida, "b", "a", 1)


# --- Secuencias (D23) --------------------------------------------------------------------


def test_registro_en_orden_sin_huecos():
    registro = RegistroEntrada()
    assert [registro.recibir("beta.local", n) for n in (1, 2, 3)] == [False] * 3
    assert registro.consecutivo("beta.local") == 3


def test_registro_detecta_y_cierra_un_hueco():
    registro = RegistroEntrada()
    registro.recibir("beta.local", 1)
    assert registro.recibir("beta.local", 3) is True  # falta el 2
    assert registro.consecutivo("beta.local") == 1
    assert registro.recibir("beta.local", 2) is False  # la reconciliación lo trajo
    assert registro.consecutivo("beta.local") == 3


def test_registro_ignora_repetidos():
    registro = RegistroEntrada()
    for n in (1, 2, 2, 1):
        registro.recibir("beta.local", n)
    assert registro.consecutivo("beta.local") == 2 and not registro.hay_hueco("beta.local")


def test_saltar_lo_que_salio_de_la_ventana():
    registro = RegistroEntrada()
    registro.recibir("beta.local", 1)
    registro.recibir("beta.local", 5)
    # El origen ya no retiene del 2 al 3: se pierden 2 (el 4 todavía puede llegar).
    assert registro.saltar("beta.local", 3) == 2
    assert registro.consecutivo("beta.local") == 3 and registro.hay_hueco("beta.local")
    registro.recibir("beta.local", 4)
    assert registro.consecutivo("beta.local") == 5


def test_registro_ida_y_vuelta():
    registro = RegistroEntrada()
    registro.recibir("beta.local", 1)
    registro.recibir("beta.local", 3)
    copia = RegistroEntrada.cargar(json.loads(json.dumps(registro.volcar())))
    assert copia.volcar() == registro.volcar() and copia.hay_hueco("beta.local")


# --- Detector de fallos (D22) ------------------------------------------------------------


def test_vivo_sospechoso_caido_y_vuelta():
    detector = DetectorFallos(fallos_sospecha=1, fallos_caida=3)
    detector.exito("beta.local", 1, 0.0)
    assert detector.fallo("beta.local") is None
    assert detector.estado("beta.local") is EstadoPar.SOSPECHOSO
    assert detector.fallo("beta.local") is None
    assert detector.fallo("beta.local") is Evento.CAYO
    assert detector.caidos() == {"beta.local"}
    assert detector.fallo("beta.local") is None  # sigue caído: el evento no se repite
    assert detector.exito("beta.local", 1, 1.0) is Evento.REVIVIO
    assert detector.estado("beta.local") is EstadoPar.VIVO


def test_una_encarnacion_nueva_es_un_reinicio():
    detector = DetectorFallos()
    detector.exito("beta.local", 1, 0.0)
    assert detector.exito("beta.local", 2, 1.0) is Evento.REINICIO
    # Una respuesta atrasada con la encarnación vieja no la hace retroceder.
    assert detector.exito("beta.local", 1, 2.0) is None
    assert detector.volcar()[0]["encarnacion"] == 2


def test_un_exito_borra_la_sospecha():
    detector = DetectorFallos(fallos_sospecha=1, fallos_caida=2)
    detector.fallo("beta.local")
    detector.exito("beta.local", 1, 0.0)
    assert detector.fallo("beta.local") is None  # vuelve a contar desde cero


# --- Poda (D30) y migración del estado ---------------------------------------------------


def test_podar_olvida_lo_viejo(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola"))
    red.hacer("beta.local", beta.eliminar("beto", hola.uri))
    assert alpha.estado()["tombstones"] == 1
    ventana = timedelta(days=7)
    assert alpha.podar(ventana) == {"procesadas": 0, "tombstones": 0}  # nada es viejo
    podado = alpha.podar(ventana, momento=ahora() + timedelta(days=8))
    assert podado["tombstones"] == 1 and podado["procesadas"] >= 2
    assert alpha.estado()["actividades_procesadas"] == 0


def test_un_estado_de_la_version_1_se_migra(red):
    alpha = red["alpha.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    datos = json.loads(json.dumps(volcar(alpha)))
    # Así guardaba la Etapa H: sin bloqueos y con los IDs procesados sin fecha.
    datos["version"] = 1
    del datos["bloqueos"]
    datos["procesadas"] = sorted(datos["procesadas"])
    for usuario in datos["usuarios"]:
        del usuario["clave_hash"]
    copia = cargar(datos, "alpha.local")
    assert copia.siguiendo("ana") == alpha.siguiendo("ana")
    assert set(copia._procesadas) == set(alpha._procesadas)
