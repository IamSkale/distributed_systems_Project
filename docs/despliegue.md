# Despliegue en varios dispositivos

Cómo levantar Blue Jay en un **clúster de Ray con un dispositivo por servidor federado** (Entrega 2, Etapa G; decisión D19 en `plan_entrega_2.md`). Al terminar, cada dispositivo aloja un servidor (`alpha.local`, `beta.local`, `gamma.local`) con su propia web, y cualquier navegador de la red, incluido un celular, puede abrir la de cualquiera.

Lo que justifica esta forma de desplegar está en `arquitectura.md` y `decisiones.md`. En resumen:

- Cada servidor vive en su propio dispositivo, así que **cada uno es un dominio de fallo distinto** (Conf. 3). En la Entrega 1 los tres compartían una sola máquina.
- El clúster de Ray es el andamiaje del curso (Conf. 1, 2): el **GCS** del nodo cabeza hace de directorio de servidores (D16), y **Ray ubica cada actor en el nodo que ofrece su recurso**.
- Los servidores no comparten estado (*shared-nothing*, Conf. 3): se comunican solo con actividades federadas, como en la Entrega 1.

```
                red local (router o hotspot propio)
┌────────────────────────┐  ┌────────────────────────┐  ┌────────────────────────┐
│ Dispositivo 1          │  │ Dispositivo 2          │  │ Dispositivo 3          │
│ nodo CABEZA de Ray     │  │ nodo trabajador        │  │ nodo trabajador        │
│ recurso bluejay_alpha  │  │ recurso bluejay_beta   │  │ recurso bluejay_gamma  │
│ · GCS (directorio)     │  │                        │  │                        │
│ · servidor alpha       │  │ · servidor beta        │  │ · servidor gamma       │
│ · web :8000            │  │ · web :8000            │  │ · web :8000            │
└────────────────────────┘  └────────────────────────┘  └────────────────────────┘
```

---

## 1. Requisitos

| Requisito | Por qué | Cómo se verifica |
|---|---|---|
| **Linux** en todos los dispositivos | Ray 2.60 desactiva los clústeres de varios nodos en macOS y Windows (`ENABLE_RAY_CLUSTER` en `ray/_private/ray_constants.py`). Se pueden forzar con `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=1`, pero Ray no los soporta oficialmente. Alternativas: una máquina virtual con red **en puente** (*bridged*; con NAT los otros nodos no la alcanzan) o un *live USB* | `uname -s` → `Linux` |
| **La misma versión de Python, hasta el parche** | Por defecto, Ray rechaza que se una al clúster un nodo o *driver* cuya versión de Python no coincide **exactamente** con la del clúster (`RAY_DEFAULT_PYTHON_VERSION_MATCH_LEVEL=patch`). `.python-version` fija `3.12.16`; `uv` la descarga si falta | `uv run python -V` → `Python 3.12.16` |
| **La misma versión de Ray** | Ray también compara su propia versión. `uv.lock` fija la `2.60.0` | `uv run ray --version` |
| **El mismo *commit*** en todos | El código de los actores tiene que ser idéntico: todos importan `bluejay` de su propia copia | `git rev-parse --short HEAD` |
| **La misma red local, sin aislamiento de clientes** | Los nodos se conectan directamente entre sí. Muchas redes de la facultad, de hoteles o de invitados aíslan a los clientes: para la demo conviene un router o un *hotspot* propio | `ping <ip-de-otro-dispositivo>` |
| **Sin VPN activa** | Ray elige solo la IP del nodo y puede tomar la de la VPN (o la de una interfaz de Docker). Igual, conviene pasarla siempre con `--node-ip-address` | `ip -4 addr` |

### Puertos

- **Nodo cabeza:** el GCS escucha en el **6379** (`--port`), que es la dirección a la que se unen los trabajadores.
- **Todos los nodos:** Ray abre además varios puertos elegidos al azar entre los nodos: *raylet*, *object manager*, un puerto por proceso trabajador (cada actor es uno), agentes y métricas.
- **Web de cada dispositivo:** el **8000** (`bluejay.nodo --port`).

Lo más simple en la red de la demo es **permitir todo el tráfico entre los dispositivos de esa red**, solo mientras dure la demo. Por ejemplo, con la red `192.168.1.0/24`:

```bash
sudo ufw allow from 192.168.1.0/24                               # Ubuntu / Debian con ufw
sudo firewall-cmd --zone=trusted --add-source=192.168.1.0/24     # Fedora con firewalld (se revierte con `firewall-cmd --reload`)
```

Si el *firewall* tiene que quedar cerrado, `ray start` acepta puertos fijos para cada componente (`--node-manager-port`, `--object-manager-port`, `--min-worker-port`/`--max-worker-port`, `--runtime-env-agent-port`, `--dashboard-agent-grpc-port`, `--dashboard-agent-listen-port`, `--metrics-export-port`), y basta con abrir esos. **Esta variante no la probamos.**

> **Seguridad.** La web de cada dispositivo exige iniciar sesión (D29), pero funciona sobre HTTP sin cifrar: quien pueda observar el tráfico de la red puede ver las contraseñas. Además, el inicio de sesión no protege el clúster: cualquiera que alcance el puerto 6379 puede unirse a él y ejecutar código. Por eso hay que usarlo solo en una red propia (la red no es segura: falacia 4, Conf. 1).

---

## 2. Preparar cada dispositivo

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh          # si no tiene uv
git clone <url-del-repositorio> bluejay && cd bluejay
git checkout <commit-o-etiqueta-de-la-demo>               # el mismo en todos
uv sync                                                   # instala Python 3.12.16, Ray y el resto
uv run python -V && uv run ray --version                  # 3.12.16 y 2.60.0
hostname -I                                               # anotar la IP en la red de la demo
```

Asignar un dominio a cada dispositivo. El **nodo cabeza** va en el dispositivo más estable: si se cae, se cae todo el clúster (sección 6).

| Dispositivo | Rol en Ray | Dominio | Recurso propio |
|---|---|---|---|
| 1 | cabeza | `alpha.local` | `bluejay_alpha` |
| 2 | trabajador | `beta.local` | `bluejay_beta` |
| 3 | trabajador | `gamma.local` | `bluejay_gamma` |

El recurso es `bluejay_` seguido de la primera etiqueta del dominio (`recurso_de` en `bluejay/ray_app/servidor_actor.py`). Los dos actores de un dominio (servidor y entregador) piden una unidad cada uno; se ofrecen 10 para tener margen.

---

## 3. Formar el clúster

**Dispositivo 1 (cabeza):**

```bash
uv run ray start --head --port=6379 --node-ip-address=<ip-1> \
    --resources='{"bluejay_alpha": 10}' --disable-usage-stats
```

**Dispositivos 2 y 3 (trabajadores)**, cada uno con su IP y su recurso:

```bash
uv run ray start --address=<ip-1>:6379 --node-ip-address=<ip-2> \
    --resources='{"bluejay_beta": 10}'
uv run ray start --address=<ip-1>:6379 --node-ip-address=<ip-3> \
    --resources='{"bluejay_gamma": 10}'
```

**Verificar** desde cualquier dispositivo:

```bash
uv run ray status
```

Tienen que figurar **3 nodos activos** y, en los recursos, `0.0/10.0 bluejay_alpha`, `0.0/10.0 bluejay_beta` y `0.0/10.0 bluejay_gamma`.

El *dashboard* de Ray (que muestra en qué nodo vive cada actor) necesita `ray[default]`, que hoy **no** está entre las dependencias. Para saber dónde quedó cada servidor basta con `ray status` y con lo que imprime `bluejay.nodo` (sección 4).

---

## 4. Arrancar el servidor y la web de cada dispositivo

En **cada** dispositivo, con su propio dominio:

```bash
uv run python -m bluejay.nodo --dominio alpha.local            # en el 1
uv run python -m bluejay.nodo --dominio beta.local             # en el 2
uv run python -m bluejay.nodo --dominio gamma.local            # en el 3
```

Opciones:

| Opción | Por defecto | Para qué |
|---|---|---|
| `--semilla` | no | Si el servidor está vacío, carga los datos de ejemplo **de su dominio**: alpha → Ana y Dani (Dani sigue a Ana) y una publicación de Ana; beta → Beto (cuenta protegida) con una publicación pública y una "solo seguidores"; gamma → Caro. No crea relaciones entre dominios: esas se hacen en vivo en la demo. Si el servidor ya tiene usuarios, no hace nada |
| `--host` | `0.0.0.0` | Dónde escucha la web. Con `0.0.0.0` la alcanza toda la red; `127.0.0.1` la deja solo para este dispositivo |
| `--port` | `8000` | Puerto de la web |
| `--datos` | `data/` del proyecto | Directorio de la base SQLite del servidor. Tiene que estar en el disco de **este** dispositivo |
| `--address` | `auto` | Clúster al que conectarse (`auto` es el que se unió con `ray start` en este dispositivo) |
| `--timeout-arranque` | `30` | Segundos que espera a que el servidor arranque antes de rendirse (D17) |

Si todo va bien, imprime algo así:

```
Servidor beta.local listo en el nodo 85cd841d (192.168.1.12).
Web: http://192.168.1.12:8000/
```

La IP entre paréntesis es la del **nodo donde vive el servidor**: tiene que ser la del propio dispositivo. Si este dispositivo no ofrece el recurso de su dominio, `bluejay.nodo` lo avisa antes de crear el servidor.

**Qué hace `bluejay.nodo`** (`plan_entrega_2.md` §2.3):

1. Se conecta al clúster como un *driver* más (Conf. 2).
2. Crea el `ServidorActor` y el `EntregadorActor` de su dominio, o los recupera si ya existen. Son `detached` y piden el recurso del dominio, así que Ray solo puede ubicarlos en este dispositivo.
3. Levanta una web que atiende **solo a ese dominio**: no hay selector de servidor. Los usuarios de otros dominios se buscan como `@usuario@otro.dominio` y llegan por federación.
4. La web **exige iniciar sesión** (D29): cada persona crea su cuenta con contraseña desde "Crear cuenta". Los usuarios de ejemplo de `--semilla` tienen la contraseña **`bluejay`**.

**Cerrar la web (Ctrl+C) no detiene el servidor**: sigue en el clúster recibiendo actividades de los demás, y al volver a ejecutar `bluejay.nodo` se recupera el mismo, con su estado.

---

## 5. Prueba de humo entre dispositivos

Con los tres nodos arrancados con `--semilla`:

1. En un celular conectado a la misma red, abrir `http://<ip-3>:8000/`: aparece la pantalla de entrada de `gamma.local`. Entrar como `caro` con la contraseña `bluejay`.
2. En la web de **alpha**, entrar como `ana` (`bluejay`). En **Buscar**, escribir `@beto@beta.local` y pulsar "Seguir". Queda **pendiente**, porque la cuenta de Beto es protegida.
3. En la web de **beta**, entrar como `beto` (`bluejay`) y, en **Solicitudes**, aceptar a Ana.
4. Beto publica algo nuevo. A los pocos segundos aparece en el inicio de Ana, en alpha. Las publicaciones anteriores al seguimiento no se reenvían, igual que en Mastodon.
5. Ana republica esa publicación. Caro (en el celular) busca `@ana@alpha.local`, la sigue y ve las próximas republicaciones de Ana.

Si los cinco pasos funcionan, el clúster, la ubicación de los servidores y la federación entre dispositivos funcionan. El guion completo de la demo está en `plan_entrega_2.md` §5.

En **Configuración** de cada web se ve el estado de los demás servidores según el detector de fallos (vivo, sospechoso o caído), su encarnación y si quedó algo por reconciliar (D22, D23).

### Respaldo por terminal y mediciones

Desde cualquier dispositivo ya unido al clúster:

```bash
uv run python -m bluejay.demo --cluster [--pausa]    # guion de la demo, con servidores propios (alpha.demo, ...)
uv run python -m bluejay.medir --cluster             # escribe docs/mediciones_cluster.md
uv run python -m bluejay.medir --cluster --manual    # además, el corte real guiado de un dispositivo
```

Los dos crean servidores **aparte** (`alpha.demo`, `alpha.medicion`, ...) que piden el mismo recurso que los de la demo, así que cada uno vive en el dispositivo de su nombre sin tocar los datos de la web. Guardan su base en `~/.local/share/bluejay-demo/` o `~/.local/share/bluejay-medicion/` de cada dispositivo, que se puede borrar al terminar. Los tiempos se toman con el reloj de un solo proceso (D31). Con `--manual`, el script pide apagar o desconectar el dispositivo del último nodo y volver a unirlo, y mide cuánto tarda su servidor en responder y en recibir lo que se publicó mientras tanto.

---

## 6. Detener, reiniciar y qué pasa si algo se cae

| Acción | Comando | Efecto |
|---|---|---|
| Cerrar la web de un dispositivo | Ctrl+C en `bluejay.nodo` | El servidor sigue vivo. Se vuelve a abrir con el mismo comando |
| Sacar un trabajador del clúster | `uv run ray stop` en ese dispositivo | Su servidor se detiene, pero su estado queda en `data/<dominio>.db`. Los demás siguen funcionando: a los ~3 s lo ven **caído** y lo que le envían espera sin gastar intentos (D22) |
| Volver a unirlo | `ray start --address=...` con el mismo recurso | Ray reinicia **el mismo servidor con todo su estado**, con una encarnación nueva; los demás lo ven vivo, le entregan lo encolado y reconcilian lo que se haya perdido (D21–D23). `bluejay.nodo` vuelve a abrir la web |
| Empezar de cero | Con Ray detenido en ese dispositivo, borrar `data/<dominio>.db`, `.db-wal` y `.db-shm` | La próxima vez arranca vacío. No borrarlos con el servidor vivo |
| Apagar todo | `uv run ray stop` en cada dispositivo: primero los trabajadores y al final la cabeza | El estado queda en disco. Al volver a formar el clúster hay que ejecutar `bluejay.nodo` en cada dispositivo, porque un GCS nuevo no conoce a los actores |

**Límites** (`fallos.md`, 12, 13 y 18; `compromisos.md`, 1):

- **Un apagado de más de 7 días** (o de más de 1000 actividades de un mismo origen) pierde lo que salió de la ventana de retención del origen (D30). Lo anterior se recupera por reconciliación (D23).
- **El nodo cabeza es un punto único de falla.** Si se cae el dispositivo 1, se pierde el GCS y deja de funcionar **todo** el clúster, no solo `alpha.local`. Un clúster de Ray tiene un plano de control central (Conf. 2). Por eso en la demo los fallos se provocan en los trabajadores.
- **Una partición deja sin servicio al lado aislado.** Si un trabajador pierde la red, el GCS lo da por muerto y su servidor también deja de atender a sus propios usuarios. En una federación real, sobre HTTP, cada servidor seguiría atendiendo a los suyos durante la partición. Es el compromiso entre consistencia y disponibilidad de CAP (Conf. 1), que se analiza en `compromisos.md`.

---

## 7. Problemas frecuentes

| Síntoma | Causa probable | Solución |
|---|---|---|
| `No hay un clúster de Ray en 'auto'` al arrancar `bluejay.nodo` | Este dispositivo no se unió al clúster | `uv run ray start ...` (sección 3) antes de `bluejay.nodo` |
| `No arrancaron en 30 s: beta.local. ¿algún nodo del clúster ofrece su recurso?` | Ningún nodo ofrece `bluejay_beta`: falta `--resources` o tiene un error de escritura | `uv run ray status`; volver a unir el dispositivo con `ray stop` y `ray start ... --resources='{"bluejay_beta": 10}'` |
| `Aviso: este dispositivo no ofrece 'bluejay_beta'; el servidor beta.local vivirá en <ip>` | Se ejecutó `bluejay.nodo` con el dominio de **otro** dispositivo | Usar el dominio que corresponde a este dispositivo |
| `The cluster was started with: Ray ... Python ...` al unirse | Versiones distintas de Python o de Ray entre dispositivos | Mismo *commit* y `uv sync` en todos; comprobar `uv run python -V` |
| Un trabajador no logra unirse, o se une y a los segundos aparece como muerto | *Firewall*, aislamiento de clientes en el wifi, o una IP equivocada (VPN, Docker) | Abrir el tráfico entre los dispositivos (sección 1); pasar `--node-ip-address` con la IP de la red de la demo; usar un *hotspot* propio |
| El celular no abre la web | La web escucha solo en `127.0.0.1`, el puerto 8000 está bloqueado, o el celular está en otra red | Arrancar `bluejay.nodo` sin `--host` (o con `--host 0.0.0.0`); abrir el 8000; usar la URL que imprime `bluejay.nodo` |
| `bluejay.nodo --semilla` termina con `No hay datos de ejemplo para 'delta.local'` | Solo hay datos de ejemplo para `alpha.local`, `beta.local` y `gamma.local` | Arrancar sin `--semilla` y crear los usuarios desde la web con "Nuevo usuario" |
| Un usuario remoto aparece sin nombre, solo con su *handle* | Su servidor no respondió a tiempo cuando se pidió el perfil (2 s, D17) | Se resuelve solo en la próxima actualización de la página |
| La web pide entrar todo el tiempo, o "Usuario o contraseña incorrectos" con un usuario de ejemplo | Las sesiones viven en la memoria de la web: se pierden al reiniciar `bluejay.nodo`. Los usuarios creados antes de la Entrega 2 no tienen contraseña | Volver a entrar. Los de `--semilla` usan `bluejay`; un servidor viejo sin contraseñas se puede empezar de cero (sección 6) |
| En Configuración, un par figura "caído" aunque su dispositivo funciona | El detector no recibe respuesta a tiempo: red lenta o partición (D22) | Comprobar la red; si la web de ese dispositivo tampoco responde, es una partición (`fallos.md`, 12) |
| `ActividadInvalida: Firma inválida` en las *dead letters* | Un servidor rotó su clave y la entrega salió con la vieja, o alguien intentó suplantarlo (D24) | Si fue una rotación, la reconciliación la reenvía con la firma nueva |
