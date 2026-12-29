"""Visibilidades no listada y directa, líneas local y federada y paginación (Etapa K,
D27, D28), sin Ray. Una prueba por fila nueva de `docs/visibilidad.md`."""

from __future__ import annotations

import pytest

from bluejay.dominio.lineas import cursor_de
from bluejay.dominio.modelos import extraer_menciones
from bluejay.dominio.servidor import ErrorOperacion

ANA = "https://alpha.local/users/ana"
CARO = "https://gamma.local/users/caro"


def contenidos(linea):
    return [e.publicacion.contenido for e in linea]


# --- Menciones -------------------------------------------------------------------------


def test_extraer_menciones():
    texto = "Hola @ana@alpha.local y @Caro@gamma.local, mail: x@ana@alpha.local @ana@alpha.local"
    assert extraer_menciones(texto) == (ANA, CARO)


# --- No listada ------------------------------------------------------------------------


def test_no_listada_llega_a_los_seguidores_y_se_puede_republicar(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    nl = red.hacer("beta.local", beta.publicar("beto", "No listada", "unlisted"))
    assert contenidos(alpha.linea_inicio("ana")) == ["No listada"]
    red.hacer("alpha.local", alpha.republicar("ana", nl.uri))
    # Cualquiera la ve en el perfil, incluso un anónimo.
    assert contenidos(beta.linea_perfil("@beto@beta.local")) == ["No listada"]


def test_no_listada_no_entra_en_las_lineas_local_ni_federada(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    red.hacer("beta.local", beta.publicar("beto", "Pública"))
    red.hacer("beta.local", beta.publicar("beto", "No listada", "unlisted"))
    assert contenidos(beta.linea_local()) == ["Pública"]
    assert contenidos(alpha.linea_federada()) == ["Pública"]


# --- Directa ---------------------------------------------------------------------------


def test_directa_llega_solo_a_los_mencionados(red):
    """Beto le escribe a Caro, a quien no sigue nadie de beta; Ana sigue a Beto pero no
    está mencionada: ni su servidor la recibe."""
    alpha, beta, gamma = red["alpha.local"], red["beta.local"], red["gamma.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    directa = red.hacer("beta.local", beta.publicar("beto", "Hola @caro@gamma.local", "direct"))

    assert contenidos(gamma.linea_inicio("caro")) == ["Hola @caro@gamma.local"]
    assert alpha.linea_inicio("ana") == []
    assert directa.uri not in alpha._publicaciones  # alpha nunca la recibió
    assert beta.linea_perfil("@beto@beta.local", visto_por=None) == []


def test_directa_en_un_servidor_con_otros_usuarios(red):
    """En gamma, Caro (mencionada) la ve; Gus, que sigue a Beto, no."""
    beta, gamma = red["beta.local"], red["gamma.local"]
    gamma.registrar_usuario("gus", "Gus")
    red.hacer("gamma.local", gamma.seguir("gus", "@beto@beta.local"))
    red.hacer("beta.local", beta.publicar("beto", "Psst @caro@gamma.local", "direct"))
    assert contenidos(gamma.linea_inicio("caro")) == ["Psst @caro@gamma.local"]
    assert gamma.linea_inicio("gus") == []
    assert gamma.linea_perfil("@beto@beta.local", visto_por="gus") == []


def test_directa_no_se_republica_ni_se_obtiene_por_pull(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    directa = red.hacer("beta.local", beta.publicar("beto", "Para @ana@alpha.local", "direct"))
    with pytest.raises(ErrorOperacion):
        alpha.republicar("ana", directa.uri)
    assert beta.servir_objeto(directa.uri, "gamma.local") is None  # gamma no está mencionado
    assert beta.servir_objeto(directa.uri, "alpha.local") is not None


def test_directa_sin_menciones_se_rechaza(red):
    with pytest.raises(ErrorOperacion):
        red["alpha.local"].publicar("ana", "A nadie", "direct")


def test_eliminar_una_directa_llega_a_los_mencionados(red):
    beta, gamma = red["beta.local"], red["gamma.local"]
    directa = red.hacer("beta.local", beta.publicar("beto", "Hola @caro@gamma.local", "direct"))
    red.hacer("beta.local", beta.eliminar("beto", directa.uri))
    assert gamma.linea_inicio("caro") == []


# --- Líneas local y federada y paginación ---------------------------------------------


def test_linea_local_solo_tiene_lo_propio(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    red.hacer("beta.local", beta.publicar("beto", "De beta"))
    red.hacer("alpha.local", alpha.publicar("ana", "De alpha"))
    red.hacer("alpha.local", alpha.publicar("ana", "Privada", "followers"))
    assert contenidos(alpha.linea_local()) == ["De alpha"]
    assert contenidos(alpha.linea_federada()) == ["De alpha", "De beta"]


def test_paginacion_por_cursor_no_salta_ni_repite(red):
    alpha = red["alpha.local"]
    for i in range(5):
        alpha.publicar("ana", f"n{i}")
    pagina1 = alpha.linea_inicio("ana", limite=2)
    assert contenidos(pagina1) == ["n4", "n3"]
    # Llega algo nuevo arriba mientras se lee: no corre la página siguiente.
    alpha.publicar("ana", "nueva")
    pagina2 = alpha.linea_inicio("ana", limite=2, antes=cursor_de(pagina1[-1]))
    pagina3 = alpha.linea_inicio("ana", limite=2, antes=cursor_de(pagina2[-1]))
    assert contenidos(pagina2) == ["n2", "n1"]
    assert contenidos(pagina3) == ["n0"]


def test_paginacion_en_perfil_local_y_federada(red):
    alpha = red["alpha.local"]
    for i in range(3):
        alpha.publicar("ana", f"n{i}")
    for linea in (
        lambda **kw: alpha.linea_perfil("@ana@alpha.local", **kw),
        lambda **kw: alpha.linea_local(**kw),
        lambda **kw: alpha.linea_federada(**kw),
    ):
        primera = linea(limite=2)
        assert contenidos(linea(limite=2, antes=cursor_de(primera[-1]))) == ["n0"]


def test_cursor_invalido(red):
    with pytest.raises(ValueError):
        red["alpha.local"].linea_inicio("ana", antes="basura")
