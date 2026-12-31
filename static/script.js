import { api } from "./api.js?v=6";

const $ = (selector) =>
  document.querySelector(selector);

const view = $("#view-content");
const composer = $("#composer");
const form = $("#post-form");
const textarea = $("#post-content");
const sidebar = $("#sidebar");
const mobileToggle = $("#mobileToggle");
const selectDominio = $("#select-dominio");
const selectUsuario = $("#select-usuario");
const nuevoUsuarioBtn = $("#nuevo-usuario-btn");

const CLAVE_SESION = "bluejay.sesion";
const TAMANO_PAGINA = 20;

// Modo "abierto": se elige servidor y usuario. Modo "sesion": se entra con contraseña.
let modo = "abierto";
let sesion = { dominio: null, username: null };
let perfilPropio = null; // perfil del usuario de la sesión
let activeSection = "inicio";
let intervaloActualizacion = null;
let ultimoDibujo = 0;
let ultimoMostrado = 0;
let ultimoHTML = null;
let actualizando = false;
let explorarCual = "local";
let perfilAbierto = null;
// Lista de personas abierta: de quién es y si son "seguidores" o "siguiendo".
let conexiones = null;
// Página siguiente de la lista en pantalla.
let paginacion = null;

// Pantallas que se actualizan solas.
const SECCIONES_ACTUALIZABLES = ["inicio", "explorar", "profile", "persona", "conexiones", "requests", "settings"];

const VISIBILIDADES = {
  public: null,
  unlisted: { icono: "fa-eye-slash", titulo: "No listada" },
  followers: { icono: "fa-lock", titulo: "Solo seguidores" },
  direct: { icono: "fa-envelope", titulo: "Directa: solo los mencionados" },
};

const escapeHTML = (value = "") =>
  String(value).replace(/[&<>"']/g, c => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;"
  }[c]));

function handleDe(dominio, username) {
  return `@${username}@${dominio}`;
}

function miHandle() {
  return handleDe(sesion.dominio, sesion.username);
}

function hayUsuario() {
  return Boolean(sesion.dominio && sesion.username);
}

function inicialDe(texto = "?") {
  return escapeHTML((texto || "?").charAt(0).toUpperCase());
}

function formatearFecha(iso) {
  if (!iso) return "";

  const fecha = new Date(iso);
  const segundos = Math.round((Date.now() - fecha.getTime()) / 1000);

  if (segundos < 5) return "ahora";
  if (segundos < 60) return `hace ${segundos} s`;
  if (segundos < 3600) return `hace ${Math.round(segundos / 60)} min`;
  if (segundos < 86400) return `hace ${Math.round(segundos / 3600)} h`;
  return fecha.toLocaleDateString("es", { day: "numeric", month: "short" });
}

function notify(message, type = "info") {
  const item = document.createElement("div");

  item.className = `notification notification-${type}`;

  item.innerHTML = `
    <i class="fas ${
      type === "success"
        ? "fa-check-circle"
        : "fa-info-circle"
    }"></i>
    <span>${escapeHTML(message)}</span>
  `;

  $("#notifications").append(item);

  setTimeout(() => item.remove(), 3200);
}

// Evita mostrar respuestas viejas si cambió la pantalla o el usuario.
function empezarDibujo() {
  const seccion = activeSection;
  const quien = sesion;
  const turno = ++ultimoDibujo;

  return () => {
    if (seccion !== activeSection || quien !== sesion || turno < ultimoMostrado) return false;
    ultimoMostrado = turno;
    return true;
  };
}

// Dibuja la pantalla. Al actualizar, no toca nada si no hubo cambios.
function pintar(html) {
  if (html === ultimoHTML) return false;
  view.classList.toggle("sin-animar", actualizando);
  view.innerHTML = html;
  ultimoHTML = html;
  return true;
}

function setHeader(title, subtitle) {
  $("#page-title").textContent = title;
  $("#page-subtitle").textContent = subtitle;
}

// --- Sesión ----------------------------------------------------------------------------

async function cargarServidores() {
  const servidores = await api.servidores();

  selectDominio.innerHTML = servidores
    .map(s => `
      <option value="${escapeHTML(s.dominio)}">
        ${escapeHTML(s.dominio)}${s.online ? "" : " (desconectado)"}
      </option>
    `)
    .join("");

  // Con un solo servidor no hay nada que elegir.
  const unSolo = servidores.length === 1;
  selectDominio.hidden = unSolo;
  $('label[for="select-dominio"]').hidden = unSolo;
  $("#sidebar-dominio").hidden = !unSolo;
  $("#sidebar-dominio").textContent = unSolo ? servidores[0].dominio : "";

  return servidores;
}

async function cargarUsuarios(dominio) {
  const usuarios = await api.usuarios(dominio);

  selectUsuario.innerHTML = usuarios
    .map(u => `
      <option value="${escapeHTML(u.handle.split("@")[1])}">
        ${escapeHTML(u.nombre || u.handle)}
      </option>
    `)
    .join("");

  return usuarios;
}

function guardarSesion() {
  localStorage.setItem(CLAVE_SESION, JSON.stringify(sesion));
}

function leerSesionGuardada() {
  try {
    return JSON.parse(localStorage.getItem(CLAVE_SESION) || "null");
  } catch {
    return null;
  }
}

function mostrarControlesDeModo() {
  $("#session-bar").hidden = modo === "sesion";
  $("#session-user").hidden = modo !== "sesion" || !hayUsuario();
  $("#session-user-name").textContent = hayUsuario() ? miHandle() : "";
}

// Modo abierto: elegir servidor y usuario.
async function iniciarModoAbierto() {
  const servidores = await cargarServidores();

  if (!servidores.length) {
    throw new Error("No hay servidores disponibles.");
  }

  const guardada = leerSesionGuardada();

  const dominio =
    guardada && servidores.some(s => s.dominio === guardada.dominio)
      ? guardada.dominio
      : servidores[0].dominio;

  selectDominio.value = dominio;

  const usuarios = await cargarUsuarios(dominio);

  if (!usuarios.length) {
    sesion = { dominio, username: null };
    throw new Error(
      `${dominio} todavía no tiene usuarios. Crea uno con "Nuevo usuario".`
    );
  }

  const username =
    guardada &&
    guardada.dominio === dominio &&
    usuarios.some(u => u.handle === handleDe(dominio, guardada.username))
      ? guardada.username
      : usuarios[0].handle.split("@")[1];

  selectUsuario.value = username;

  sesion = { dominio, username };
  guardarSesion();

  await actualizarPerfilPropio();
}

async function actualizarPerfilPropio() {
  perfilPropio = await api.perfil(sesion.dominio, miHandle(), sesion.username);
}

async function cambiarDominio() {
  const dominio = selectDominio.value;
  const usuarios = await cargarUsuarios(dominio);

  if (!usuarios.length) {
    notify(`${dominio} todavía no tiene usuarios. Crea el primero.`);
    sesion = { dominio, username: null };
    guardarSesion();
    await navigate("nuevo-usuario");
    return;
  }

  const username = usuarios[0].handle.split("@")[1];
  selectUsuario.value = username;

  sesion = { dominio, username };
  guardarSesion();

  await actualizarPerfilPropio();
  await navigate(activeSection);
}

async function cambiarUsuario() {
  sesion = { dominio: sesion.dominio, username: selectUsuario.value };
  guardarSesion();

  await actualizarPerfilPropio();
  await navigate(activeSection);
}

// Modo abierto: formulario para crear un usuario en el servidor elegido.
function renderNuevoUsuario() {
  composer.hidden = true;
  paginacion = null;

  const { dominio } = sesion;
  setHeader("Nuevo usuario", `Crea una cuenta en ${dominio}`);

  view.innerHTML = `
    <section class="card search-card login-card">
      <form id="nuevo-usuario-form" autocomplete="off">
        <div>
          <label for="nuevo-username">Usuario</label>
          <input id="nuevo-username" placeholder="Ej. maria" required>
        </div>

        <div>
          <label for="nuevo-nombre">Nombre visible</label>
          <input id="nuevo-nombre" placeholder="Ej. María Pérez" required>
        </div>

        <label class="checkbox">
          <input id="nuevo-protegida" type="checkbox">
          Cuenta protegida (apruebo a mis seguidores)
        </label>

        <p class="muted">
          Su identidad será <strong id="nuevo-handle"></strong>.
          Para crearlo en otro servidor, cámbialo en el selector del menú.
        </p>

        <div class="form-actions">
          <button class="primary-btn" type="submit">Crear usuario</button>
          ${hayUsuario() ? '<button class="action-btn" type="button" id="nuevo-cancelar">Cancelar</button>' : ""}
        </div>
      </form>
    </section>
  `;

  const campo = $("#nuevo-username");
  const leerUsername = () => campo.value.trim().toLowerCase();
  const mostrarHandle = () => {
    $("#nuevo-handle").textContent = handleDe(dominio, leerUsername() || "usuario");
  };
  campo.addEventListener("input", mostrarHandle);
  mostrarHandle();
  campo.focus();

  $("#nuevo-cancelar")?.addEventListener("click", () => navigate("inicio"));

  $("#nuevo-usuario-form").addEventListener("submit", async event => {
    event.preventDefault();
    const boton = event.submitter ?? $("#nuevo-usuario-form .primary-btn");
    const username = leerUsername();
    boton.disabled = true;

    try {
      await api.crearUsuario(dominio, {
        username,
        nombre: $("#nuevo-nombre").value.trim(),
        protegida: $("#nuevo-protegida").checked,
      });
      notify(`Usuario ${handleDe(dominio, username)} creado.`, "success");

      await cargarUsuarios(dominio);
      selectUsuario.value = username;
      activeSection = "inicio";
      await cambiarUsuario();
      if (!intervaloActualizacion) iniciarActualizacionPeriodica();

    } catch (error) {
      boton.disabled = false;
      notify(error.message);
    }
  });
}

// Modo con sesión: pantalla de entrada o de registro.
function renderLogin(registrar = false) {
  composer.hidden = true;
  paginacion = null;
  mostrarControlesDeModo();

  setHeader(
    "Bienvenido a Blue Jay",
    `Entra en ${sesion.dominio} o crea una cuenta`
  );

  view.innerHTML = `
    <section class="card login-card">
      <div class="tabs">
        <button class="tab-btn ${registrar ? "" : "active"}" data-login-tab="entrar">Entrar</button>
        <button class="tab-btn ${registrar ? "active" : ""}" data-login-tab="registrar">Crear cuenta</button>
      </div>

      <form id="login-form" autocomplete="on">
        <input id="login-username" placeholder="usuario (sin @ ni servidor)" required autocomplete="username">
        ${registrar ? '<input id="login-nombre" placeholder="Nombre visible" required>' : ""}
        <input id="login-clave" type="password" placeholder="contraseña (6 o más caracteres)" required
          autocomplete="${registrar ? "new-password" : "current-password"}">
        ${registrar ? '<label class="checkbox"><input id="login-protegida" type="checkbox"> Cuenta protegida (apruebo a mis seguidores)</label>' : ""}
        <button class="primary-btn" type="submit">${registrar ? "Crear cuenta" : "Entrar"}</button>
      </form>

      <p class="muted">Servidor: <strong>${escapeHTML(sesion.dominio)}</strong>.
        Tu identidad es <em>@usuario@${escapeHTML(sesion.dominio)}</em>.</p>
    </section>
  `;

  $("#login-form").addEventListener("submit", async event => {
    event.preventDefault();
    const username = $("#login-username").value.trim().toLowerCase();
    const clave = $("#login-clave").value;

    try {
      if (registrar) {
        await api.registrarse(sesion.dominio, {
          username,
          clave,
          nombre: $("#login-nombre").value.trim(),
          protegida: $("#login-protegida").checked,
        });
        notify("Cuenta creada.", "success");
      } else {
        await api.entrar(sesion.dominio, username, clave);
      }
      sesion = { dominio: sesion.dominio, username };
      await empezarConUsuario();
    } catch (error) {
      notify(error.message);
    }
  });
}

async function iniciarModoSesion(usuario) {
  const servidores = await cargarServidores();
  const dominio = usuario?.dominio ?? servidores[0]?.dominio;
  if (!dominio) throw new Error("No hay servidores disponibles.");

  sesion = { dominio, username: usuario?.username ?? null };
  mostrarControlesDeModo();
}

async function empezarConUsuario() {
  mostrarControlesDeModo();
  await actualizarPerfilPropio();
  await navigate("inicio");
  iniciarActualizacionPeriodica();
}

async function salir() {
  if (modo !== "sesion") {
    activeSection = "inicio";
    await navigate("inicio");
    notify("Elige un servidor y un usuario arriba para seguir.", "success");
    return;
  }
  await api.salir();
  sesion = { dominio: sesion.dominio, username: null };
  perfilPropio = null;
  renderLogin();
}

// --- Publicaciones -------------------------------------------------------------------

function iconoVisibilidad(visibilidad) {
  const v = VISIBILIDADES[visibilidad];
  return v ? `<i class="fas ${v.icono} visibility-icon" title="${v.titulo}"></i> ` : "";
}

function elementoATarjeta(elemento) {
  const esPropia = elemento.autor.handle === miHandle();

  const republico = elemento.republicacion;
  const republicoYo = elemento.republicada_por_mi;

  return `
    <article
      class="card post-card fade-in"
      data-uri="${escapeHTML(elemento.uri)}"
      data-contenido="${escapeHTML(elemento.contenido)}"
    >
      ${
        republico
          ? `
            <p class="repost-banner">
              <i class="fas fa-retweet"></i>
              ${escapeHTML(republico.actor.nombre || republico.actor.handle)} republicó
            </p>
          `
          : ""
      }

      <div class="card-header">
        <div class="author" data-abrir-perfil="${escapeHTML(elemento.autor.handle)}">
          <div class="avatar">
            ${inicialDe(elemento.autor.nombre || elemento.autor.handle.slice(1))}
          </div>

          <div>
            <h3>${escapeHTML(elemento.autor.nombre || elemento.autor.handle)}</h3>
            <span class="handle">${escapeHTML(elemento.autor.handle)}</span>
          </div>
        </div>

        <span class="card-date">
          ${iconoVisibilidad(elemento.visibilidad)}
          ${escapeHTML(formatearFecha(elemento.publicada))}
          ${elemento.editada ? `<span class="edited-mark" title="Editada ${escapeHTML(formatearFecha(elemento.editada))}">(editada)</span>` : ""}
        </span>
      </div>

      <p class="post-content">
        ${escapeHTML(elemento.contenido)}
      </p>

      <div class="card-actions">
        <button
          class="action-btn like-btn ${elemento.likes.le_gusta ? "active" : ""}"
          data-action="like"
          aria-label="Me gusta"
        >
          <i class="${elemento.likes.le_gusta ? "fas" : "far"} fa-heart"></i>
          <span class="count">${elemento.likes.cantidad}</span>
        </button>

        <button
          class="action-btn repost-btn ${republicoYo ? "active" : ""}"
          data-action="${republicoYo ? "deshacer-repost" : "repost"}"
          aria-label="Republicar"
          ${!elemento.republicable && !republicoYo ? "disabled" : ""}
        >
          <i class="fas fa-retweet"></i>
          <span>${republicoYo ? "Deshacer" : "Republicar"}</span>
        </button>

        ${
          esPropia
            ? `
              <button class="action-btn" data-action="edit">
                <i class="fas fa-pen"></i>
                <span>Editar</span>
              </button>

              <button class="action-btn delete-btn" data-action="delete">
                <i class="fas fa-trash"></i>
                <span>Eliminar</span>
              </button>
            `
            : ""
        }
      </div>
    </article>
  `;
}

function botonCargarMas(hayMas) {
  return hayMas
    ? '<button class="action-btn load-more" data-cargar-mas="1"><i class="fas fa-chevron-down"></i> Cargar más</button>'
    : "";
}

// Dibuja una lista con paginación.
function listaPaginada(elementos, vacioMensaje, cargar) {
  paginacion = {
    cargar,
    cursor: elementos.at(-1)?.cursor ?? null,
    extra: 0,
  };

  return `
    <section class="posts-list" id="lista-paginada">
      ${
        elementos.length
          ? elementos.map(elementoATarjeta).join("")
          : `<p class="empty-state">${escapeHTML(vacioMensaje)}</p>`
      }
    </section>
    <div id="cargar-mas">${botonCargarMas(elementos.length >= TAMANO_PAGINA)}</div>
  `;
}

async function cargarMas() {
  if (!paginacion?.cursor) return;
  const actual = paginacion;
  const elementos = await actual.cargar(actual.cursor);
  if (paginacion !== actual) return;

  $("#lista-paginada").insertAdjacentHTML("beforeend", elementos.map(elementoATarjeta).join(""));
  actual.cursor = elementos.at(-1)?.cursor ?? actual.cursor;
  actual.extra += 1;
  ultimoHTML = null;
  $("#cargar-mas").innerHTML = botonCargarMas(elementos.length >= TAMANO_PAGINA);
}

async function renderFeed() {
  const vigente = empezarDibujo();
  composer.hidden = false;

  setHeader(
    "Bienvenido a Blue Jay",
    `${sesion.dominio} · conectado como ${miHandle()}`
  );

  const { dominio, username } = sesion;
  const cargar = antes => api.lineaInicio(dominio, username, TAMANO_PAGINA, antes);
  const elementos = await cargar();
  if (!vigente()) return;

  pintar(listaPaginada(
    elementos,
    "Todavía no hay publicaciones. Aquí verás lo que publiques y lo que publiquen quienes sigas desde que los sigues, no lo anterior.",
    cargar
  ));
}

// Líneas local y federada.
async function renderExplorar() {
  const vigente = empezarDibujo();
  composer.hidden = true;

  setHeader(
    "Explorar",
    explorarCual === "local"
      ? `Lo público de ${sesion.dominio}`
      : `Lo público que ${sesion.dominio} conoce de toda la red`
  );

  const { dominio, username } = sesion;
  const cual = explorarCual;
  const cargar = antes => api.lineaPublica(dominio, cual, username, TAMANO_PAGINA, antes);
  const elementos = await cargar();
  if (!vigente()) return;

  pintar(`
    <div class="tabs">
      <button class="tab-btn ${cual === "local" ? "active" : ""}" data-explorar="local">
        <i class="fas fa-server"></i> Local
      </button>
      <button class="tab-btn ${cual === "federada" ? "active" : ""}" data-explorar="federada">
        <i class="fas fa-globe"></i> Federada
      </button>
    </div>
    ${listaPaginada(
      elementos,
      cual === "local"
        ? "Nadie publicó nada público en este servidor todavía."
        : "Este servidor todavía no conoce publicaciones públicas.",
      cargar
    )}
  `);
}

async function renderProfile() {
  const vigente = empezarDibujo();
  composer.hidden = true;

  setHeader("Mi Perfil", "Tu espacio personal en Blue Jay");

  const { dominio, username } = sesion;
  const handle = miHandle();
  const cargar = antes =>
    api.publicacionesDePerfil(dominio, handle, username, TAMANO_PAGINA, antes);
  const [perfil, elementos] = await Promise.all([api.perfil(dominio, handle, username), cargar()]);
  if (!vigente()) return;

  perfilPropio = perfil;

  const cambio = pintar(`
    <section class="card profile-card">
      <div class="profile-avatar">
        ${inicialDe(perfil.nombre || sesion.username)}
      </div>

      <h2>${escapeHTML(perfil.nombre || sesion.username)}</h2>
      <p class="handle">${escapeHTML(perfil.handle)}</p>

      <p class="muted">
        ${perfil.protegida ? "Cuenta protegida" : "Cuenta pública"}
      </p>
      ${contadoresDePerfil(perfil)}

      <button class="action-btn" id="editar-perfil-btn">
        <i class="fas fa-user-edit"></i> Editar perfil
      </button>
    </section>

    <h2 class="section-heading">Mis publicaciones</h2>

    ${listaPaginada(elementos, "Aún no has publicado nada.", cargar)}
  `);

  if (cambio) $("#editar-perfil-btn").addEventListener("click", () => editarPerfil(perfil));
}

// Contadores que abren la lista. Los de usuarios remotos no se conocen.
function contadoresDePerfil(perfil) {
  if (perfil.seguidores == null || perfil.siguiendo == null) return "";
  const contador = (cual, cantidad, texto) => `
    <button class="count-btn" data-conexiones="${cual}" data-de="${escapeHTML(perfil.handle)}">
      <strong>${cantidad}</strong> ${texto}
    </button>`;

  return `
    <div class="profile-counts">
      ${contador("seguidores", perfil.seguidores, perfil.seguidores === 1 ? "seguidor" : "seguidores")}
      ${contador("siguiendo", perfil.siguiendo, "siguiendo")}
    </div>
  `;
}

async function renderConexiones() {
  const vigente = empezarDibujo();
  composer.hidden = true;
  paginacion = null;

  const { cual, handle } = conexiones;
  const username = handle.split("@")[1];
  const sonSeguidores = cual === "seguidores";
  const esMio = handle === miHandle();

  const personas = await (sonSeguidores
    ? api.seguidores(sesion.dominio, username)
    : api.siguiendo(sesion.dominio, username));
  if (!vigente()) return;

  setHeader(sonSeguidores ? "Seguidores" : "Siguiendo", handle);

  const vacio = sonSeguidores
    ? (esMio ? "Todavía no te sigue nadie." : "Todavía no tiene seguidores.")
    : (esMio ? "Todavía no sigues a nadie." : "Todavía no sigue a nadie.");

  pintar(`
    <div class="tabs">
      <button class="tab-btn" data-abrir-perfil="${escapeHTML(handle)}">
        <i class="fas fa-arrow-left"></i> Perfil
      </button>
      <button class="tab-btn ${sonSeguidores ? "active" : ""}" data-conexiones="seguidores" data-de="${escapeHTML(handle)}">Seguidores</button>
      <button class="tab-btn ${sonSeguidores ? "" : "active"}" data-conexiones="siguiendo" data-de="${escapeHTML(handle)}">Siguiendo</button>
    </div>

    <section class="card">
      ${
        personas.length
          ? `<div class="people-list">${personas.map(actor => `
              <div class="person-row">
                <div class="avatar">${inicialDe(actor.nombre || actor.handle.slice(1))}</div>
                <div class="person-info">
                  <strong>${escapeHTML(actor.nombre || actor.handle)}</strong>
                  <span>${escapeHTML(actor.handle)}</span>
                </div>
                <button class="action-btn" data-abrir-perfil="${escapeHTML(actor.handle)}">Ver perfil</button>
              </div>`).join("")}</div>`
          : `<p class="empty-state">${vacio}</p>`
      }
    </section>
  `);
}

async function editarPerfil(perfil) {
  const nombre = prompt("Nombre visible:", perfil.nombre || "");
  if (nombre === null) return;
  const protegida = confirm(
    "¿Cuenta protegida? (Aceptar: apruebo a mano a quien me sigue · Cancelar: cualquiera puede seguirme)"
  );

  try {
    await api.cambiarPerfil(sesion.dominio, sesion.username, { nombre, protegida });
    notify("Perfil actualizado. Los servidores que te conocen se enteran solos.", "success");
    await actualizarPantalla();
  } catch (error) {
    notify(error.message);
  }
}

// --- Personas: buscar y ver el perfil de otro ----------------------------------------

async function renderSearch() {
  composer.hidden = true;
  paginacion = null;

  setHeader("Buscar personas", "Escribe un handle para abrir su perfil");

  view.innerHTML = `
    <section class="card search-card">
      <label for="search-input">Handle (@usuario@servidor)</label>

      <form id="search-form">
        <input
          id="search-input"
          type="search"
          placeholder="Ej. @beto@beta.local"
        >
        <button class="primary-btn" type="submit">Buscar</button>
      </form>

      <div id="search-results" class="people-list">
        <p class="muted">Escribe un handle completo para buscar a alguien.</p>
      </div>
    </section>
  `;

  $("#search-form").addEventListener("submit", async event => {
    event.preventDefault();

    const handle = $("#search-input").value.trim();
    if (!handle) return;

    $("#search-results").innerHTML = '<p class="muted">Buscando…</p>';
    await mostrarResultado(handle);
  });
}

async function mostrarResultado(handle) {
  const contenedor = $("#search-results");
  try {
    const perfil = await api.perfil(sesion.dominio, handle, sesion.username);
    contenedor.innerHTML = tarjetaDePersona(perfil) + avisoDeSeguimiento(perfil);
  } catch (error) {
    contenedor.innerHTML = `<p class="muted">${escapeHTML(error.message)}</p>`;
  }
}

// Al seguir a alguien no se trae lo que publicó antes.
function avisoDeSeguimiento(perfil) {
  if (perfil.relacion === "accepted") {
    return '<p class="notice notice-info">En tu inicio aparece lo que publique desde que la sigues, no lo anterior.</p>';
  }
  if (perfil.relacion === "pending") {
    return '<p class="notice notice-info">Cuando tu solicitud quede aceptada, en tu inicio aparecerá lo que publique desde ese momento, no lo anterior.</p>';
  }
  return "";
}

// Vuelve a dibujar a la persona tras seguirla o dejar de seguirla.
async function refrescarPersona(handle) {
  if (activeSection === "search") await mostrarResultado(handle);
  else await actualizarPantalla();
}

function botonesDePersona(perfil) {
  if (perfil.handle === miHandle()) return "";

  let seguir;
  if (perfil.bloqueado || perfil.te_bloquea) {
    seguir = "";
  } else if (perfil.relacion === "accepted") {
    seguir = `<button class="follow-btn following" data-dejar-de-seguir="${escapeHTML(perfil.handle)}">Siguiendo</button>`;
  } else if (perfil.relacion === "pending") {
    seguir = `<button class="follow-btn following" data-dejar-de-seguir="${escapeHTML(perfil.handle)}">Solicitud enviada</button>`;
  } else {
    seguir = `<button class="follow-btn" data-seguir="${escapeHTML(perfil.handle)}">Seguir</button>`;
  }

  const bloquear = perfil.bloqueado
    ? `<button class="block-btn" data-desbloquear="${escapeHTML(perfil.handle)}">Desbloquear</button>`
    : `<button class="block-btn" data-bloquear="${escapeHTML(perfil.handle)}">Bloquear</button>`;

  return seguir + bloquear;
}

function tarjetaDePersona(perfil) {
  return `
    <div class="person-row">
      <div class="avatar">${inicialDe(perfil.nombre || perfil.handle.slice(1))}</div>

      <div class="person-info" data-abrir-perfil="${escapeHTML(perfil.handle)}">
        <strong>${escapeHTML(perfil.nombre || perfil.handle)}</strong>
        <span>${escapeHTML(perfil.handle)}${perfil.local ? "" : " (remoto)"}</span>
      </div>

      ${botonesDePersona(perfil)}
    </div>
  `;
}

// Perfil de otra persona.
async function renderPersona() {
  const vigente = empezarDibujo();
  composer.hidden = true;

  const { dominio, username } = sesion;
  const handle = perfilAbierto;
  const cargar = antes =>
    api.publicacionesDePerfil(dominio, handle, username, TAMANO_PAGINA, antes);
  const [perfil, elementos] = await Promise.all([api.perfil(dominio, handle, username), cargar()]);
  if (!vigente()) return;

  setHeader(perfil.nombre || perfil.handle, perfil.handle);

  const aviso = perfil.te_bloquea
    ? '<p class="notice">Esta persona te bloqueó: no puedes ver lo que publica.</p>'
    : perfil.bloqueado
      ? '<p class="notice">La bloqueaste: no ves lo que publica ni ella lo tuyo.</p>'
      : "";

  pintar(`
    <section class="card">
      <div class="people-list">${tarjetaDePersona(perfil)}</div>
      ${perfil.bloqueado || perfil.te_bloquea ? "" : contadoresDePerfil(perfil)}
      ${aviso || avisoDeSeguimiento(perfil)}
      ${perfil.local ? "" : '<p class="muted">Usuario de otro servidor: aquí solo aparece lo que este servidor recibió.</p>'}
    </section>

    ${listaPaginada(elementos, "No hay publicaciones visibles.", cargar)}
  `);
}

async function abrirPerfil(handle) {
  if (handle === miHandle()) {
    await navigate("profile");
    return;
  }
  perfilAbierto = handle;
  await navigate("persona");
}

// --- Solicitudes de seguimiento (cuentas protegidas) --------------------------------

async function renderRequests() {
  const vigente = empezarDibujo();
  composer.hidden = true;
  paginacion = null;

  setHeader("Solicitudes", "Gestiona quién pide seguirte");

  const solicitudes = await api.solicitudes(sesion.dominio, sesion.username);
  if (!vigente()) return;

  pintar(`
    <section class="card">
      ${
        solicitudes.length
          ? `
            <div class="people-list">
              ${solicitudes.map(actor => `
                <div class="person-row" data-handle="${escapeHTML(actor.handle)}">
                  <div class="avatar">
                    ${inicialDe(actor.nombre || actor.handle.slice(1))}
                  </div>

                  <div class="person-info">
                    <strong>${escapeHTML(actor.nombre || actor.handle)}</strong>
                    <span>${escapeHTML(actor.handle)}</span>
                  </div>

                  <button class="primary-btn accept-btn" data-accept="${escapeHTML(actor.handle)}">
                    <i class="fas fa-check"></i> Aceptar
                  </button>

                  <button class="action-btn delete-btn" data-reject="${escapeHTML(actor.handle)}">
                    <i class="fas fa-times"></i> Rechazar
                  </button>
                </div>
              `).join("")}
            </div>
          `
          : '<p class="empty-state">No tienes solicitudes pendientes.</p>'
      }
    </section>
  `);
}

// --- Configuración: sesión, bloqueos y estado de los servidores ----

async function renderSettings() {
  const vigente = empezarDibujo();
  composer.hidden = true;
  paginacion = null;

  setHeader("Configuración", "Tu sesión, tus bloqueos y el estado de los servidores");

  const bloqueados = await api.bloqueados(sesion.dominio, sesion.username);
  if (!vigente()) return;

  const cambio = pintar(`
    <section class="card settings-card">
      <h2>Sesión</h2>
      <p>Conectado como <strong>${escapeHTML(miHandle())}</strong> en <strong>${escapeHTML(sesion.dominio)}</strong>.</p>
      <button class="action-btn" id="logout-button">
        <i class="fas fa-sign-out-alt"></i>
        ${modo === "sesion" ? "Cerrar sesión" : "Cambiar de usuario"}
      </button>
    </section>

    <h2 class="section-heading">Bloqueados</h2>
    <section class="card">
      ${
        bloqueados.length
          ? `<div class="people-list">${bloqueados.map(actor => `
              <div class="person-row">
                <div class="avatar">${inicialDe(actor.nombre || actor.handle.slice(1))}</div>
                <div class="person-info">
                  <strong>${escapeHTML(actor.nombre || actor.handle)}</strong>
                  <span>${escapeHTML(actor.handle)}</span>
                </div>
                <button class="block-btn" data-desbloquear="${escapeHTML(actor.handle)}">Desbloquear</button>
              </div>`).join("")}</div>`
          : '<p class="empty-state">No bloqueaste a nadie.</p>'
      }
    </section>

    <h2 class="section-heading">Servidores</h2>
    <section class="card" id="servers-panel">
      <p class="muted">Cargando…</p>
    </section>
  `);

  if (cambio) $("#logout-button").addEventListener("click", () => navigate("logout"));

  await renderServersPanel();
}

function porDestino(lista) {
  const cuentas = {};
  for (const item of lista) cuentas[item.destino] = (cuentas[item.destino] ?? 0) + 1;
  return Object.entries(cuentas)
    .map(([destino, n]) => `${escapeHTML(destino)}: ${n}`)
    .join(" · ");
}

function tablaDePares(pares) {
  if (!pares?.length) return "";
  return `
    <table class="peer-table">
      <thead><tr><th>Par</th><th>Estado</th><th>Encarnación</th><th>Fallos seguidos</th></tr></thead>
      <tbody>
        ${pares.map(p => `
          <tr>
            <td>${escapeHTML(p.dominio)}</td>
            <td><span class="server-badge ${escapeHTML(p.estado)}">${escapeHTML(p.estado === "caido" ? "caído" : p.estado)}</span></td>
            <td>${p.encarnacion ?? "—"}</td>
            <td>${p.fallos}</td>
          </tr>`).join("")}
      </tbody>
    </table>
  `;
}

async function renderServersPanel() {
  const panel = $("#servers-panel");
  if (!panel) return;

  const servidores = await api.servidores();
  const detalles = await Promise.all(
    servidores.map(s => api.servidor(s.dominio))
  );
  if (!$("#servers-panel")) return;

  const html = `
    <div class="server-list">
      ${detalles.map(d => `
        <div class="server-row">
          <div class="server-info">
            <strong>${escapeHTML(d.dominio)}</strong>
            <span class="server-badge ${d.online ? "online" : "offline"}">
              ${d.online ? "En línea" : "Desconectado"}
            </span>
          </div>

          <div class="server-stats">
            ${d.pendientes.length} pendientes · ${d.total_dead_letters ?? d.dead_letters.length} dead letters
            · encarnación ${d.encarnacion ?? 1}
          </div>

          <button class="action-btn" data-toggle-conexion="${escapeHTML(d.dominio)}" data-online="${d.online}">
            ${d.online ? "Desconectar" : "Reconectar"}
          </button>

          <div class="server-details">
            ${d.pendientes.length ? `<span>Pendientes por destino: ${porDestino(d.pendientes)}</span>` : ""}
            ${d.dead_letters.length ? `<span>Dead letters por destino: ${porDestino(d.dead_letters)}</span>` : ""}
            ${
              d.reconciliacion
                ? `<span>Reconciliación: ${
                    d.reconciliacion.con_hueco.length
                      ? `esperando lo que falta de ${d.reconciliacion.con_hueco.map(escapeHTML).join(", ")}`
                      : "al día"
                  }${d.reconciliacion.perdidas ? ` · ${d.reconciliacion.perdidas} perdidas fuera de la ventana` : ""}</span>`
                : ""
            }
            ${tablaDePares(d.pares)}
          </div>
        </div>
      `).join("")}
    </div>
  `;
  if (html !== panel.dataset.html) {
    panel.innerHTML = html;
    panel.dataset.html = html;
  }
}

// --- Navegación ------------------------------------------------------------------------

async function navigate(section, { actualizar = false } = {}) {
  actualizando = actualizar;
  if (!actualizar) ultimoHTML = null;

  if (section === "logout") {
    await salir();
    return;
  }

  if (modo === "sesion" && !hayUsuario()) {
    renderLogin();
    return;
  }

  activeSection = section;

  document.querySelectorAll(".nav-link").forEach(link => {
    link.classList.toggle(
      "active",
      link.dataset.section === section
    );
  });

  if (!actualizar) {
    sidebar.classList.remove("open");
    mobileToggle.querySelector("i").className = "fas fa-bars";
  }

  try {
    if (section === "inicio") {
      await renderFeed();

    } else if (section === "explorar") {
      await renderExplorar();

    } else if (section === "profile") {
      await renderProfile();

    } else if (section === "persona") {
      await renderPersona();

    } else if (section === "conexiones") {
      await renderConexiones();

    } else if (section === "nuevo-usuario") {
      renderNuevoUsuario();

    } else if (section === "search") {
      await renderSearch();

    } else if (section === "requests") {
      await renderRequests();

    } else if (section === "settings") {
      await renderSettings();
    }

  } catch (error) {
    if (error.estado === 401 && modo === "sesion") {
      // La sesión venció.
      sesion = { dominio: sesion.dominio, username: null };
      renderLogin();
      return;
    }
    notify(error.message || "Ocurrió un error.");
  }
}

// Actualiza la pantalla abierta.
async function actualizarPantalla() {
  if (SECCIONES_ACTUALIZABLES.includes(activeSection)) {
    await navigate(activeSection, { actualizar: true });
  }
}

// Crear una publicación.
form.addEventListener("submit", async event => {
  event.preventDefault();

  const visibilidad = $("#post-visibility")?.value || "public";

  try {
    await api.publicar(sesion.dominio, sesion.username, textarea.value, visibilidad);

    textarea.value = "";
    $("#char-count").textContent = "0/500";

    notify(
      visibilidad === "direct"
        ? "Enviada solo a las personas mencionadas."
        : "¡Publicación creada!",
      "success"
    );

    await actualizarPantalla();

  } catch (error) {
    notify(error.message);
  }
});

// Contador de caracteres.
textarea.addEventListener("input", () => {
  $("#char-count").textContent =
    `${textarea.value.length}/500`;
});

// Selector de servidor y usuario.
selectDominio.addEventListener("change", () => {
  cambiarDominio().catch(error => notify(error.message));
});

selectUsuario.addEventListener("change", () => {
  cambiarUsuario().catch(error => notify(error.message));
});

nuevoUsuarioBtn.addEventListener("click", () => {
  navigate("nuevo-usuario");
});

// Ejecuta una acción y actualiza la pantalla.
async function accion(promesa, mensaje) {
  try {
    await promesa;
    if (mensaje) notify(mensaje, "success");
    await actualizarPantalla();
  } catch (error) {
    notify(error.message);
  }
}

// Acciones de publicaciones, navegación, seguimiento, bloqueos y servidores.
document.addEventListener("click", async event => {

  const nav = event.target.closest(".nav-link");

  if (nav) {
    event.preventDefault();
    navigate(nav.dataset.section);
    return;
  }

  const tabLogin = event.target.closest("[data-login-tab]");
  if (tabLogin) {
    renderLogin(tabLogin.dataset.loginTab === "registrar");
    return;
  }

  const tabExplorar = event.target.closest("[data-explorar]");
  if (tabExplorar) {
    explorarCual = tabExplorar.dataset.explorar;
    navigate("explorar");
    return;
  }

  if (event.target.closest("[data-cargar-mas]")) {
    cargarMas().catch(error => notify(error.message));
    return;
  }

  const lista = event.target.closest("[data-conexiones]");
  if (lista) {
    conexiones = { cual: lista.dataset.conexiones, handle: lista.dataset.de };
    navigate("conexiones");
    return;
  }

  const perfil = event.target.closest("[data-abrir-perfil]");
  if (perfil) {
    abrirPerfil(perfil.dataset.abrirPerfil);
    return;
  }

  const actionButton = event.target.closest("[data-action]");

  if (actionButton) {
    const card = actionButton.closest("[data-uri]");
    const uri = card?.dataset.uri;
    const { dominio, username } = sesion;
    const tipo = actionButton.dataset.action;

    if (tipo === "like") {
      await accion(api.darMeGusta(dominio, username, uri));
    } else if (tipo === "repost") {
      await accion(api.republicar(dominio, username, uri), "Republicado.");
    } else if (tipo === "deshacer-repost") {
      await accion(api.deshacerRepublicacion(dominio, username, uri), "Se deshizo la republicación.");
    } else if (tipo === "edit") {
      const texto = prompt("Editar publicación:", card.dataset.contenido);
      if (texto === null || texto === card.dataset.contenido) return;
      await accion(api.editar(dominio, username, uri, texto), "Publicación editada.");
    } else if (tipo === "delete") {
      if (!confirm("¿Eliminar esta publicación?")) return;
      await accion(api.eliminar(dominio, username, uri), "Publicación eliminada.");
    }
    return;
  }

  const seguir = event.target.closest("[data-seguir]");

  if (seguir) {
    try {
      const resultado = await api.seguir(sesion.dominio, sesion.username, seguir.dataset.seguir);

      notify(
        resultado.estado === "accepted"
          ? "Ahora sigues a esta persona: verás lo que publique desde ahora."
          : "Solicitud enviada: espera a que la acepten.",
        "success"
      );

      await refrescarPersona(seguir.dataset.seguir);

    } catch (error) {
      notify(error.message);
    }

    return;
  }

  const dejarDeSeguir = event.target.closest("[data-dejar-de-seguir]");

  if (dejarDeSeguir) {
    try {
      await api.dejarDeSeguir(sesion.dominio, sesion.username, dejarDeSeguir.dataset.dejarDeSeguir);

      notify("Dejaste de seguir.", "success");

      await refrescarPersona(dejarDeSeguir.dataset.dejarDeSeguir);

    } catch (error) {
      notify(error.message);
    }

    return;
  }

  const bloquear = event.target.closest("[data-bloquear]");
  if (bloquear) {
    const handle = bloquear.dataset.bloquear;
    if (!confirm(`¿Bloquear a ${handle}? Se cortan los seguimientos en los dos sentidos.`)) return;
    await accion(api.bloquear(sesion.dominio, sesion.username, handle), `Bloqueaste a ${handle}.`);
    if (activeSection === "search") renderSearch();
    return;
  }

  const desbloquear = event.target.closest("[data-desbloquear]");
  if (desbloquear) {
    const handle = desbloquear.dataset.desbloquear;
    await accion(api.desbloquear(sesion.dominio, sesion.username, handle), `Desbloqueaste a ${handle}.`);
    if (activeSection === "search") renderSearch();
    return;
  }

  const accept = event.target.closest("[data-accept]");

  if (accept) {
    await accion(api.aceptar(sesion.dominio, sesion.username, accept.dataset.accept), "Solicitud aceptada.");
    return;
  }

  const reject = event.target.closest("[data-reject]");

  if (reject) {
    await accion(api.rechazar(sesion.dominio, sesion.username, reject.dataset.reject), "Solicitud rechazada.");
    return;
  }

  const toggleConexion = event.target.closest("[data-toggle-conexion]");

  if (toggleConexion) {
    const dominio = toggleConexion.dataset.toggleConexion;
    const estaOnline = toggleConexion.dataset.online === "true";

    try {
      await api.setConexion(dominio, !estaOnline);

      notify(
        estaOnline ? `${dominio} desconectado.` : `${dominio} reconectado.`,
        "success"
      );

      await renderServersPanel();

    } catch (error) {
      notify(error.message);
    }
  }
});

// Menú lateral en dispositivos móviles.
mobileToggle.addEventListener("click", () => {
  sidebar.classList.toggle("open");

  mobileToggle.querySelector("i").className =
    sidebar.classList.contains("open")
      ? "fas fa-times"
      : "fas fa-bars";
});

window.addEventListener("resize", () => {
  if (window.innerWidth > 768) {
    sidebar.classList.remove("open");
  }
});

document.addEventListener("keydown", event => {
  if (event.key === "Escape") {
    sidebar.classList.remove("open");
  }
});

// Actualiza la pantalla cada pocos segundos.
function iniciarActualizacionPeriodica() {
  if (intervaloActualizacion) clearInterval(intervaloActualizacion);

  intervaloActualizacion = setInterval(() => {
    if (document.hidden || !hayUsuario()) return;
    if (paginacion?.extra) return;
    actualizarPantalla();
  }, 4000);
}

window.addEventListener("focus", () => {
  if (hayUsuario() && !paginacion?.extra) actualizarPantalla();
});

// Inicialización.
try {
  const info = await api.sesion();
  modo = info.modo;

  if (modo === "sesion") {
    await iniciarModoSesion(info.usuario);
    if (hayUsuario()) {
      await empezarConUsuario();
      notify("¡Bienvenido de vuelta!", "success");
    } else {
      renderLogin();
    }
  } else {
    mostrarControlesDeModo();
    await iniciarModoAbierto();
    await renderFeed();
    iniciarActualizacionPeriodica();
    notify("¡Bienvenido a Blue Jay!", "success");
  }

} catch (error) {
  notify(error.message || "No se pudo conectar con el servidor.");
}
