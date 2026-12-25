import { api } from "./api.js?v=4";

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

// `sesion` es el reemplazo del inicio de sesión en la Entrega 1 (docs/api.md,
// "Conceptos"): el frontend elige servidor y usuario y los manda en cada ruta.
let sesion = { dominio: null, username: null };
let perfilPropio = null; // Perfil (docs/api.md) del usuario de la sesión.
let activeSection = "inicio";
let intervaloActualizacion = null;
let ultimoDibujo = 0; // último dibujo empezado
let ultimoMostrado = 0; // último dibujo que llegó a la pantalla

// Pantallas que se vuelven a pedir solas. "search" no: se perdería lo que se escribió.
const SECCIONES_ACTUALIZABLES = ["inicio", "profile", "requests", "settings"];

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

// Las pantallas que esperan datos llaman a esto al empezar a dibujarse y, al recibirlos,
// preguntan si todavía hay que mostrarlos. No, si mientras tanto se cambió de pantalla o de
// usuario, o si ya se mostró una respuesta más nueva. Un refresco de la misma pantalla no
// anula al anterior: con un servidor lento, nunca llegaría a verse ninguno.
function empezarDibujo() {
  const seccion = activeSection;
  const quien = sesion; // se reemplaza entera al cambiar de servidor o de usuario
  const turno = ++ultimoDibujo;

  return () => {
    if (seccion !== activeSection || quien !== sesion || turno < ultimoMostrado) return false;
    ultimoMostrado = turno;
    return true;
  };
}

function setHeader(title, subtitle) {
  $("#page-title").textContent = title;
  $("#page-subtitle").textContent = subtitle;
}

// --- Sesión: elegir servidor y usuario (sin inicio de sesión, docs/api.md) ----------

async function cargarServidores() {
  const servidores = await api.servidores();

  selectDominio.innerHTML = servidores
    .map(s => `
      <option value="${escapeHTML(s.dominio)}">
        ${escapeHTML(s.dominio)}${s.online ? "" : " (desconectado)"}
      </option>
    `)
    .join("");

  // Con un solo servidor (la web de un dispositivo, `bluejay.nodo`) no hay nada que
  // elegir: los demás dominios se alcanzan por federación (búsqueda de @usuario@dominio).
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

async function iniciarSesion() {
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
    // Un servidor recién creado (sin semilla) no tiene usuarios: se recuerda el dominio
    // para que "Nuevo usuario" sepa dónde crearlo.
    sesion = { dominio, username: null };
    throw new Error(
      `${dominio} todavía no tiene usuarios. Creá uno con "Nuevo usuario".`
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
    notify(`${dominio} todavía no tiene usuarios.`);
    sesion = { dominio, username: null };
    guardarSesion();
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

async function crearUsuarioNuevo() {
  const username = prompt("Nombre de usuario (sin @ ni dominio):");
  if (!username) return;

  const nombre = prompt("¿Cómo se llama?", username) ?? username;
  const protegida = confirm("¿La cuenta es protegida (aprueba a sus seguidores a mano)?");

  try {
    await api.crearUsuario(sesion.dominio, { username, nombre, protegida });
    notify(`Usuario ${username} creado en ${sesion.dominio}.`, "success");

    await cargarUsuarios(sesion.dominio);
    selectUsuario.value = username;
    await cambiarUsuario();
    // Si la página arrancó sin usuarios, la actualización periódica todavía no corre.
    if (!intervaloActualizacion) iniciarActualizacionPeriodica();

  } catch (error) {
    notify(error.message);
  }
}

// --- Publicaciones -------------------------------------------------------------------

function elementoATarjeta(elemento) {
  const esPropia = elemento.autor.handle === miHandle();
  const esFollowers = elemento.visibilidad === "followers";

  const republico = elemento.republicacion;
  const republicoYo = republico && republico.actor.handle === miHandle();

  return `
    <article
      class="card post-card fade-in"
      data-uri="${escapeHTML(elemento.uri)}"
      data-republicable="${elemento.republicable}"
      data-ya-republicada="${Boolean(republicoYo)}"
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
        <div class="author">
          <div class="avatar">
            ${inicialDe(elemento.autor.nombre || elemento.autor.handle.slice(1))}
          </div>

          <div>
            <h3>${escapeHTML(elemento.autor.nombre || elemento.autor.handle)}</h3>
            <span class="handle">${escapeHTML(elemento.autor.handle)}</span>
          </div>
        </div>

        <span class="card-date">
          ${esFollowers ? '<i class="fas fa-lock" title="Solo seguidores"></i> ' : ""}
          ${escapeHTML(formatearFecha(elemento.publicada))}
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

function listaDePublicaciones(elementos, vacioMensaje) {
  return `
    <section class="posts-list">
      ${
        elementos.length
          ? elementos.map(elementoATarjeta).join("")
          : `<p class="empty-state">${escapeHTML(vacioMensaje)}</p>`
      }
    </section>
  `;
}

async function renderFeed() {
  const vigente = empezarDibujo();
  composer.hidden = false;

  setHeader(
    "Bienvenido a Blue Jay",
    `${sesion.dominio} · conectado como ${miHandle()}`
  );

  const elementos = await api.lineaInicio(sesion.dominio, sesion.username);
  if (!vigente()) return;

  view.innerHTML = listaDePublicaciones(
    elementos,
    "Todavía no hay publicaciones. ¡Sé el primero en compartir algo!"
  );
}

async function renderProfile() {
  const vigente = empezarDibujo();
  composer.hidden = true;

  setHeader("Mi Perfil", "Tu espacio personal en Blue Jay");

  const [perfil, elementos] = await Promise.all([
    api.perfil(sesion.dominio, miHandle(), sesion.username),
    api.publicacionesDePerfil(sesion.dominio, miHandle(), sesion.username)
  ]);
  if (!vigente()) return;

  perfilPropio = perfil;

  view.innerHTML = `
    <section class="card profile-card">
      <div class="profile-avatar">
        ${inicialDe(perfil.nombre || sesion.username)}
      </div>

      <h2>${escapeHTML(perfil.nombre || sesion.username)}</h2>
      <p class="handle">${escapeHTML(perfil.handle)}</p>

      <p class="muted">
        ${perfil.protegida ? "Cuenta protegida" : "Cuenta pública"}
        · ${perfil.seguidores ?? 0} seguidores · ${perfil.siguiendo ?? 0} siguiendo
      </p>
    </section>

    <h2 class="section-heading">Mis publicaciones</h2>

    ${listaDePublicaciones(elementos, "Aún no has publicado nada.")}
  `;
}

// --- Buscar: no hay búsqueda por texto, se abre un perfil por handle (docs/api.md) ---

async function renderSearch() {
  composer.hidden = true;

  setHeader("Buscar personas", "Escribí un handle para abrir su perfil");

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
        <p class="muted">Escribí un handle completo para buscar a alguien.</p>
      </div>
    </section>
  `;

  $("#search-form").addEventListener("submit", async event => {
    event.preventDefault();

    const handle = $("#search-input").value.trim();
    if (!handle) return;

    const contenedor = $("#search-results");
    contenedor.innerHTML = '<p class="muted">Buscando…</p>';

    try {
      const perfil = await api.perfil(sesion.dominio, handle, sesion.username);
      contenedor.innerHTML = tarjetaDePersona(perfil);

    } catch (error) {
      contenedor.innerHTML = `<p class="muted">${escapeHTML(error.message)}</p>`;
    }
  });
}

function tarjetaDePersona(perfil) {
  const esUnoMismo = perfil.handle === miHandle();

  let boton = "";

  if (!esUnoMismo) {
    if (perfil.relacion === "accepted") {
      boton = `<button class="follow-btn following" data-dejar-de-seguir="${escapeHTML(perfil.handle)}">Siguiendo</button>`;
    } else if (perfil.relacion === "pending") {
      boton = `<button class="follow-btn following" data-dejar-de-seguir="${escapeHTML(perfil.handle)}">Solicitud enviada</button>`;
    } else {
      boton = `<button class="follow-btn" data-seguir="${escapeHTML(perfil.handle)}">Seguir</button>`;
    }
  }

  return `
    <div class="person-row">
      <div class="avatar">${inicialDe(perfil.nombre || perfil.handle.slice(1))}</div>

      <div class="person-info">
        <strong>${escapeHTML(perfil.nombre || perfil.handle)}</strong>
        <span>${escapeHTML(perfil.handle)}${perfil.local ? "" : " (remoto)"}</span>
      </div>

      ${boton}
    </div>
  `;
}

// --- Solicitudes de seguimiento (cuentas protegidas) --------------------------------

async function renderRequests() {
  const vigente = empezarDibujo();
  composer.hidden = true;

  setHeader("Solicitudes", "Gestiona quién pide seguirte");

  const solicitudes = await api.solicitudes(sesion.dominio, sesion.username);
  if (!vigente()) return;

  view.innerHTML = `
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
          : '<p class="empty-state">No tenés solicitudes pendientes.</p>'
      }
    </section>
  `;
}

// --- Configuración: sesión actual y panel de servidores (D14) ----------------------

async function renderSettings() {
  composer.hidden = true;

  setHeader("Configuración", "Tu sesión y el estado de los servidores");

  view.innerHTML = `
    <section class="card settings-card">
      <h2>Sesión</h2>
      <p>Conectado como <strong>${escapeHTML(miHandle())}</strong> en <strong>${escapeHTML(sesion.dominio)}</strong>.</p>
      <button class="action-btn" id="logout-button">
        <i class="fas fa-sign-out-alt"></i>
        Cambiar de usuario
      </button>
    </section>

    <h2 class="section-heading">Servidores</h2>
    <section class="card" id="servers-panel">
      <p class="muted">Cargando…</p>
    </section>
  `;

  $("#logout-button").addEventListener("click", () => navigate("logout"));

  await renderServersPanel();
}

async function renderServersPanel() {
  const panel = $("#servers-panel");
  if (!panel) return;

  const servidores = await api.servidores();
  const detalles = await Promise.all(
    servidores.map(s => api.servidor(s.dominio))
  );

  panel.innerHTML = `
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
            ${d.pendientes.length} pendientes · ${d.dead_letters.length} dead letters
          </div>

          <button class="action-btn" data-toggle-conexion="${escapeHTML(d.dominio)}" data-online="${d.online}">
            ${d.online ? "Desconectar" : "Reconectar"}
          </button>
        </div>
      `).join("")}
    </div>
  `;
}

async function navigate(section) {
  activeSection = section;

  document.querySelectorAll(".nav-link").forEach(link => {
    link.classList.toggle(
      "active",
      link.dataset.section === section
    );
  });

  sidebar.classList.remove("open");

  mobileToggle.querySelector("i").className =
    "fas fa-bars";

  try {
    if (section === "inicio") {
      await renderFeed();

    } else if (section === "profile") {
      await renderProfile();

    } else if (section === "search") {
      await renderSearch();

    } else if (section === "requests") {
      await renderRequests();

    } else if (section === "settings") {
      await renderSettings();

    } else if (section === "logout") {
      activeSection = "inicio";

      document.querySelectorAll(".nav-link").forEach(link => {
        link.classList.toggle("active", link.dataset.section === "inicio");
      });

      await renderFeed();
      notify("Elegí un servidor y un usuario arriba para seguir.", "success");
    }

  } catch (error) {
    notify(error.message || "Ocurrió un error.");
  }
}

// Vuelve a pedir los datos de la pantalla abierta, sea cual sea en este momento.
async function actualizarPantalla() {
  if (SECCIONES_ACTUALIZABLES.includes(activeSection)) {
    await navigate(activeSection);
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

    notify("¡Publicación creada!", "success");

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
  crearUsuarioNuevo().catch(error => notify(error.message));
});

// Acciones de publicaciones, navegación, seguimiento y servidores.
document.addEventListener("click", async event => {

  const nav = event.target.closest(".nav-link");

  if (nav) {
    event.preventDefault();
    navigate(nav.dataset.section);
    return;
  }

  const actionButton = event.target.closest("[data-action]");

  if (actionButton) {
    const card = actionButton.closest("[data-uri]");
    const uri = card?.dataset.uri;

    try {
      if (actionButton.dataset.action === "like") {
        await api.darMeGusta(sesion.dominio, sesion.username, uri);
      }

      if (actionButton.dataset.action === "repost") {
        await api.republicar(sesion.dominio, sesion.username, uri);
        notify("Republicado.", "success");
      }

      if (actionButton.dataset.action === "deshacer-repost") {
        await api.deshacerRepublicacion(sesion.dominio, sesion.username, uri);
        notify("Se deshizo la republicación.", "success");
      }

      if (actionButton.dataset.action === "delete") {
        if (!confirm("¿Eliminar esta publicación?")) return;

        await api.eliminar(sesion.dominio, sesion.username, uri);
        notify("Publicación eliminada.", "success");
      }

      await actualizarPantalla();

    } catch (error) {
      notify(error.message);
    }

    return;
  }

  const seguir = event.target.closest("[data-seguir]");

  if (seguir) {
    try {
      const resultado = await api.seguir(sesion.dominio, sesion.username, seguir.dataset.seguir);

      notify(
        resultado.estado === "accepted"
          ? "Ahora lo seguís."
          : "Solicitud enviada: espera a que la acepten.",
        "success"
      );

      seguir.outerHTML = `<button class="follow-btn following" data-dejar-de-seguir="${escapeHTML(seguir.dataset.seguir)}">${resultado.estado === "accepted" ? "Siguiendo" : "Solicitud enviada"}</button>`;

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

      dejarDeSeguir.outerHTML = `<button class="follow-btn" data-seguir="${escapeHTML(dejarDeSeguir.dataset.dejarDeSeguir)}">Seguir</button>`;

    } catch (error) {
      notify(error.message);
    }

    return;
  }

  const accept = event.target.closest("[data-accept]");

  if (accept) {
    try {
      await api.aceptar(sesion.dominio, sesion.username, accept.dataset.accept);

      notify("Solicitud aceptada.", "success");

      await actualizarPantalla();

    } catch (error) {
      notify(error.message);
    }

    return;
  }

  const reject = event.target.closest("[data-reject]");

  if (reject) {
    try {
      await api.rechazar(sesion.dominio, sesion.username, reject.dataset.reject);

      notify("Solicitud rechazada.", "success");

      await actualizarPantalla();

    } catch (error) {
      notify(error.message);
    }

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

// La propagación entre servidores es asíncrona de verdad con Ray (docs/api.md,
// "Conceptos"): hay que volver a pedir la línea en vez de suponer que ya está al día.
function iniciarActualizacionPeriodica() {
  if (intervaloActualizacion) clearInterval(intervaloActualizacion);

  intervaloActualizacion = setInterval(() => {
    if (!document.hidden) actualizarPantalla();
  }, 4000);
}

window.addEventListener("focus", actualizarPantalla);

// Inicialización.
try {
  await iniciarSesion();
  await renderFeed();
  iniciarActualizacionPeriodica();
  notify("¡Bienvenido a Blue Jay!", "success");

} catch (error) {
  notify(error.message || "No se pudo conectar con el servidor.");
}
