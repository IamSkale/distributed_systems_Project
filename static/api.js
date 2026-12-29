// Cliente de la API web de Blue Jay (docs/api.md). Sin datos de prueba: cada función
// llama a `/api/...` tal cual responde `bluejay.web.app`, sobre `BackendLocal` o
// `BackendRay` según `BLUEJAY_BACKEND` (la respuesta es idéntica en ambos casos).
//
// Mismo origen que sirvió la página (Entrega 2, G.4): en otro dispositivo de la red,
// `http://127.0.0.1:8000` sería el propio navegador, no el servidor. Así la web de cada
// dispositivo (`bluejay.nodo`) habla con su propio servidor.
//
// Para servir `templates/index.html` desde otro servidor de desarrollo (p. ej. Live
// Server, en otro puerto), se indica la API con `?api=`:
//   http://127.0.0.1:5500/templates/index.html?api=http://127.0.0.1:8000
// (CORS está abierto justamente para eso, docs/api.md).

const ORIGEN_API = new URLSearchParams(location.search).get("api") ?? "";
const BASE = `${ORIGEN_API.replace(/\/+$/, "")}/api`;

function construirQuery(parametros = {}) {
  const entradas = Object.entries(parametros).filter(
    ([, valor]) => valor !== undefined && valor !== null && valor !== ""
  );

  return entradas.length ? `?${new URLSearchParams(entradas)}` : "";
}

// Error de la API con su código HTTP: el frontend distingue 401 (hay que entrar) del resto.
export class ErrorApi extends Error {
  constructor(mensaje, estado) {
    super(mensaje);
    this.estado = estado;
  }
}

async function peticion(metodo, ruta, cuerpo) {
  // La cookie de sesión (D29) viaja sola: es del mismo origen.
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
  // --- Sesión (D29) -------------------------------------------------------------------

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

  // `antes`: el `cursor` del último elemento ya mostrado ("Cargar más", D28).
  lineaInicio(dominio, username, limite, antes) {
    return peticion(
      "GET",
      `/${dominio}/usuarios/${username}/inicio${construirQuery({ limite, antes })}`
    );
  },

  // `cual`: "local" (lo público de este servidor) o "federada" (lo público que conoce).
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

  // --- Bloqueos (D26) ----------------------------------------------------------------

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
