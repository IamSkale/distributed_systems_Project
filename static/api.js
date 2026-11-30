// Cliente de la API web de Blue Jay (docs/api.md). Sin datos de prueba: cada función
// llama a `/api/...` tal cual responde `bluejay.web.app`, sobre `BackendLocal` o
// `BackendRay` según `BLUEJAY_BACKEND` (la respuesta es idéntica en ambos casos).
//
// URL absoluta a propósito: CORS está abierto (docs/api.md) justamente para poder
// servir `templates/index.html` desde otro servidor de desarrollo (p. ej. Live Server,
// en otro puerto) apuntando siempre a `uv run python -m bluejay.web`.

const BASE = "http://127.0.0.1:8000/api";

function construirQuery(parametros = {}) {
  const entradas = Object.entries(parametros).filter(
    ([, valor]) => valor !== undefined && valor !== null && valor !== ""
  );

  return entradas.length ? `?${new URLSearchParams(entradas)}` : "";
}

async function peticion(metodo, ruta, cuerpo) {
  const opciones = { method: metodo, headers: {} };

  if (cuerpo !== undefined) {
    opciones.headers["Content-Type"] = "application/json";
    opciones.body = JSON.stringify(cuerpo);
  }

  const respuesta = await fetch(`${BASE}${ruta}`, opciones);

  if (respuesta.status === 204) {
    return null;
  }

  const datos = await respuesta.json().catch(() => null);

  if (!respuesta.ok) {
    throw new Error(datos?.detail || `Error ${respuesta.status} al conectar con el servidor.`);
  }

  return datos;
}

export const api = {
  // --- Servidores (docs/api.md, sección "Servidores") ---------------------------

  servidores() {
    return peticion("GET", "/servidores");
  },

  servidor(dominio) {
    return peticion("GET", `/servidores/${dominio}`);
  },

  setConexion(dominio, online) {
    return peticion("PUT", `/servidores/${dominio}/conexion`, { online });
  },

  // --- Usuarios y perfiles ---------------------------------------------------------

  usuarios(dominio, vistoPor) {
    return peticion("GET", `/${dominio}/usuarios${construirQuery({ visto_por: vistoPor })}`);
  },

  crearUsuario(dominio, { username, nombre, protegida = false }) {
    return peticion("POST", `/${dominio}/usuarios`, { username, nombre, protegida });
  },

  perfil(dominio, handle, vistoPor) {
    return peticion(
      "GET",
      `/${dominio}/perfiles/${encodeURIComponent(handle)}${construirQuery({ visto_por: vistoPor })}`
    );
  },

  publicacionesDePerfil(dominio, handle, vistoPor, limite) {
    return peticion(
      "GET",
      `/${dominio}/perfiles/${encodeURIComponent(handle)}/publicaciones` +
        construirQuery({ visto_por: vistoPor, limite })
    );
  },

  // --- Líneas de tiempo y publicaciones --------------------------------------------

  lineaInicio(dominio, username, limite) {
    return peticion(
      "GET",
      `/${dominio}/usuarios/${username}/inicio${construirQuery({ limite })}`
    );
  },

  publicar(dominio, username, texto, visibilidad = "public") {
    return peticion("POST", `/${dominio}/usuarios/${username}/publicaciones`, {
      texto,
      visibilidad,
    });
  },

  eliminar(dominio, username, uri) {
    return peticion("POST", `/${dominio}/usuarios/${username}/eliminar`, { uri });
  },

  darMeGusta(dominio, username, uri) {
    return peticion("POST", `/${dominio}/usuarios/${username}/me-gusta`, { uri });
  },

  republicar(dominio, username, uri) {
    return peticion("POST", `/${dominio}/usuarios/${username}/republicar`, { uri });
  },

  deshacerRepublicacion(dominio, username, uri) {
    return peticion("POST", `/${dominio}/usuarios/${username}/deshacer-republicacion`, { uri });
  },

  // --- Seguimiento -------------------------------------------------------------------

  seguir(dominio, username, handle) {
    return peticion("POST", `/${dominio}/usuarios/${username}/seguir`, { handle });
  },

  dejarDeSeguir(dominio, username, handle) {
    return peticion("POST", `/${dominio}/usuarios/${username}/dejar-de-seguir`, { handle });
  },

  solicitudes(dominio, username) {
    return peticion("GET", `/${dominio}/usuarios/${username}/solicitudes`);
  },

  aceptar(dominio, username, handle) {
    return peticion("POST", `/${dominio}/usuarios/${username}/aceptar`, { handle });
  },

  rechazar(dominio, username, handle) {
    return peticion("POST", `/${dominio}/usuarios/${username}/rechazar`, { handle });
  },

  seguidores(dominio, username) {
    return peticion("GET", `/${dominio}/usuarios/${username}/seguidores`);
  },

  siguiendo(dominio, username) {
    return peticion("GET", `/${dominio}/usuarios/${username}/siguiendo`);
  },
};
