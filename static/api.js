// Cliente de la API web de Blue Jay.

const ORIGEN_API = new URLSearchParams(location.search).get("api") ?? "";
const BASE = `${ORIGEN_API.replace(/\/+$/, "")}/api`;

function construirQuery(parametros = {}) {
  const entradas = Object.entries(parametros).filter(
    ([, valor]) => valor !== undefined && valor !== null && valor !== ""
  );

  return entradas.length ? `?${new URLSearchParams(entradas)}` : "";
}

// Error de la API con su código HTTP.
export class ErrorApi extends Error {
  constructor(mensaje, estado) {
    super(mensaje);
    this.estado = estado;
  }
}

async function peticion(metodo, ruta, cuerpo) {
  const opciones = { method: metodo, headers: {}, credentials: "same-origin" };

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
    throw new ErrorApi(
      datos?.detail || `Error ${respuesta.status} al conectar con el servidor.`,
      respuesta.status
    );
  }

  return datos;
}

export const api = {
  // --- Sesión -------------------------------------------------------------------------

  sesion() {
    return peticion("GET", "/sesion");
  },

  entrar(dominio, username, clave) {
    return peticion("POST", `/${dominio}/sesion`, { username, clave });
  },

  registrarse(dominio, { username, nombre, clave, protegida = false }) {
    return peticion("POST", `/${dominio}/registro`, { username, nombre, clave, protegida });
  },

  salir() {
    return peticion("DELETE", "/sesion");
  },

  // --- Servidores ---------------------------------------------------------------------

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

  publicacionesDePerfil(dominio, handle, vistoPor, limite, antes) {
    return peticion(
      "GET",
      `/${dominio}/perfiles/${encodeURIComponent(handle)}/publicaciones` +
        construirQuery({ visto_por: vistoPor, limite, antes })
    );
  },

  cambiarPerfil(dominio, username, cambios) {
    return peticion("PATCH", `/${dominio}/usuarios/${username}/perfil`, cambios);
  },

  // --- Líneas de tiempo y publicaciones --------------------------------------------

  lineaInicio(dominio, username, limite, antes) {
    return peticion(
      "GET",
      `/${dominio}/usuarios/${username}/inicio${construirQuery({ limite, antes })}`
    );
  },

  lineaPublica(dominio, cual, vistoPor, limite, antes) {
    return peticion(
      "GET",
      `/${dominio}/lineas/${cual}${construirQuery({ visto_por: vistoPor, limite, antes })}`
    );
  },

  editar(dominio, username, uri, texto) {
    return peticion("POST", `/${dominio}/usuarios/${username}/editar`, { uri, texto });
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

  // --- Bloqueos ----------------------------------------------------------------------

  bloquear(dominio, username, handle) {
    return peticion("POST", `/${dominio}/usuarios/${username}/bloquear`, { handle });
  },

  desbloquear(dominio, username, handle) {
    return peticion("POST", `/${dominio}/usuarios/${username}/desbloquear`, { handle });
  },

  bloqueados(dominio, username) {
    return peticion("GET", `/${dominio}/usuarios/${username}/bloqueados`);
  },
};
