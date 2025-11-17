# Server Central con Replicas

- Introduccion.

Este documento describe la arquitectura y los flujos de operación del clúster de Servidor Central con réplicas (múltiples procesos "central_server") y sus clientes (Coordinadores Regionales, Estaciones y Admins). Se detalla el algoritmo de elección de líder (Bully), los mecanismos de replicación de estado, redirección y broadcast de liderazgo, así como las reconexiones automáticas de los clientes ante cambios de líder.

Objetivos principales:
- Tener un único líder que atiende mutaciones y replica estado a followers/replicas.
- Detectar caídas y elegir un nuevo líder sin intervención externa.
- Redirigir clientes automáticamente hacia el líder.
- Difundir (broadcast) el nuevo liderazgo a todos los interesados.
- Reintentar/reconectar automática y consistentemente desde clientes.

---

## Flujo detallado de como funciona para los siguientes casos:

### Inicio del sistema: Quienes participan, que sucede, quien se entera de que.

Participantes:
- Servidores Centrales (réplicas): conforman un clúster con elección Bully.
- Coordinadores Regionales: se conectan al Central (idealmente al líder) para consultas/actualizaciones.
- Estaciones: se conectan a su Coordinador Regional.
- Admins: se conectan al Central para administración.

Secuencia típica:
1. Cada Central arranca su servidor unificado (acepta conexiones) y sus conectores P2P hacia otros Centrales. Se anuncia por handshake y se mantiene un ping/pong de liveness.
2. Si no hay líder conocido, al conectar el primer peer o tras un pequeño delay de arranque, se dispara una elección Bully: el de mayor ID gana y se proclama líder.
3. Al convertirse en líder, el Central:
   - Difunde Coordinator a los peers (followers/replica).
   - Realiza un broadcast de estado inicial (FullSnapshot) a los followers.
   - Programa chequeos periódicos de liderazgo/liveness como red de seguridad.
4. Coordinadores Regionales:
   - Intentan conectarse al Central usando la dirección del map. Si aterrizan en un follower, éste responde `NotLeader { leader_id, leader_addr }`.
   - Al recibir `NotLeader` o `NewLeader` (broadcast), fuerzan reconexión al líder (ver `central_override_addr`).
5. Admins siguen una lógica similar a los Coordinadores: se redirigen o reconectan al líder informado.

Resultado: todos los clientes terminan conectados al líder y los followers listos para replicar.

### Caida de un lider: Quienes lo detectan, que sucede, como se actualizan sus valores.

Detección:
- Los peers detectan la caída del líder por cierre de socket o timeout de pong en el loop P2P.
- El Central que detecta desconexión del líder (si lo rastreaba como tal) inicia `start_election` (Bully).

Elección y transición:
1. Los nodos envían `Election` a IDs más altos. Si nadie responde `Ok`, se proclama líder (`become_leader`).
2. El nuevo líder difunde `Coordinator` a los peers, y hace broadcast de `FullSnapshot` para sincronizar estado.
3. Clientes:
   - Followers responden `NotLeader` a Coordenadores/Admins aún conectados a ellos.
   - El líder (o followers) envían `NewLeader` por broadcast.
   - Coordinadores y Admins reciben `NotLeader`/`NewLeader`, actualizan `central_override_addr` y fuerzan reconexión al líder.
4. El Coordinador Regional mantiene viva (si existe) una conexión previa a algún follower, lo que le permite enterarse de `NewLeader` aunque su conexión al líder caiga. Esto evita quedar reintentando una dirección obsoleta.

Actualizaciones de valores internos (resumen):
- Centrales:
  - `is_leader`/`leader_id` se actualizan al elegir/proclamar.
  - Followers reciben `Coordinator` y fijan `leader_id` al nuevo líder.
- Coordinadores:
  - `central_override_addr` se ajusta al `leader_addr` más reciente difundido.
  - Se re-crea el conector al Central usando esa dirección y se reemplaza `central_conn_tx`.
- Admins: análogo al Coordinador (redirigir/forzar reconexión).

### Otros flujos

- Redirección desde followers:
  - Cuando un cliente envía una operación a un follower, éste responde `NotLeader { leader_id, leader_addr }`. El cliente usa esa dirección para reconectarse al líder.

- Broadcast de nuevo líder:
  - Tras Bully, el líder (y/o followers) envían `NewLeader { id, addr }` a clientes conectados. Esto permite a clientes actualizar `central_override_addr` sin necesidad de polling.

- Replicación de estado:
  - Solo el líder procesa mutaciones. Cada mutación genera una replicación incremental versionada hacia followers.
  - En la asunción de liderazgo, se envía un `FullSnapshot` para restablecer consistencia.

- Verificación periódica de liderazgo (safety net):
  - Un temporizador revalida periodicamente la situación de liderazgo para evitar estados atascados si ningún evento explícito disparó elección.

- Coordinador → Estaciones: notificación de nuevo líder de Coordinador
  - Cuando un Coordinador se convierte en líder entre subservidores, intenta notificar activamente a todas las Estaciones del mapa con `NewLeader` (del Coordinador), con política de reintentos (backoff) ante fallos.

- Reporte en lote (bulk) desde Coordinador al Central:
  - Los gastos acumulados se envían cuando superan un mínimo o por timeout programado. Si no hay conexión al Central, se retienen localmente y se reintenta.

---

## Funciones nuevas

A continuación, las funciones y handlers agregados o destacados para soportar los flujos anteriores. Los nombres están agrupados por módulo principal.

### Central Server
- `start_election` / `ActMsgElectionTimeout`: inicia Bully y maneja timeout si no llegan OKs.
- `become_leader`: fija estado de líder, difunde `Coordinator` y dispara `broadcast_full_snapshot`.
- `replicate_if_leader`: aplica write-through y replica mutaciones solo si es líder.
- `apply_replication`: aplica en followers las mutaciones entrantes, manteniendo versiones.
- `broadcast_full_snapshot`: envía un snapshot completo del estado al asumir liderazgo.
- `next_version`: gestiona el contador de versiones de estado.
- `launch_peer_connector` / `run_peer_connection_loop`: conexiones P2P entre Centrales con ping/pong y reintentos.
- `launch_unified_server` / `handle_incoming_connection`: aceptar conexiones entrantes de peers/clients y despacharlas.
- Handlers de clientes (Admin/Subserver) con redirección:
  - En `!is_leader`, responder `NotLeader { leader_id, leader_addr }`.
- Mensaje `ActMsgBroadcastReplication`: definido en `utils/messages.rs` como punto de extensión para forzar un broadcast de replicación; actualmente no hay handler registrado en el Central.

### Coordinador Regional (`src/regional_coord/coordinator.rs`)
- Campo `central_override_addr: Option<SocketAddr>`: dirección del líder actual conocida por redirección/broadcast.
- `get_central_server_addr`: prioriza `central_override_addr` sobre el mapa estático.
- `ActMsgCentralForceReconnect(SocketAddr)`: mensaje interno para fijar `central_override_addr`, recrear el conector y redirigir tráfico al líder.
- `launch_central_connector`: gestiona la conexión al Central (handshake, bucles de lectura/escritura, reintentos).
- `handle_incoming`/`handle_outgoing`: serialización y ruteo de mensajes con el Central.
- `ActMsgCentralMessage`: maneja `NotLeader`, `NewLeader`, `GlobalCacheUpdate`, `BalanceCheckResponse`.
- Bully P2P entre subservidores: `start_election`, `become_leader`, `ActMsgPeerMessage` (Election/Ok/Coordinator), `ActMsgPeerDisconnected` (dispara elección si cae el líder), `ActMsgElectionTimeout`.
- P2P infra: `launch_peer_connector` y `run_peer_connection_loop` con ping/pong y timeouts.
- Notificación a Estaciones al ser líder: `notify_stations_new_leader` y helper `notify_station_new_leader(...)` (TCP + handshake + `SubserverToStationMsg::NewLeader`).
- Reintentos de notificación: `StationNotificationRetry` + `ActMsgRegisterFailedNotifications` + `ActMsgRetryNotifyStations` + `ActMsgAddRetries` (backoff escalonado, limpieza si deja de ser líder).
- Reporte en lote: `send_bulk_if_needed(force: bool)`, `schedule_bulk_timeout_check`, `ActMsgBulkTimeout`.
- Otros handlers: `ActMsgRegisterStation`, `ActMsgRegisterPeer`, `ActMsgStationDisconnected`, `ActMsgSendToCentral`, `ActMsgCentralConnected`, `ActMsgCentralDisconnected`.

### Admin (resumen)
- `ActMsgAdminForceReconnect` (análogo al Coordinador): fuerza reconexión al líder cuando recibe `NotLeader`/broadcast.

---

## Notas de diseño y consideraciones
- Conexiones concurrentes: no se cierran explícitamente conexiones previas al recibir redirecciones; esto permite enterarse de `NewLeader` aunque se haya caído la conexión al líder. Puede afinarse si se desea reducir sockets abiertos.
- Liveness: ping/pong con timeouts cortos acelera la detección de fallos; ajustar timers según entorno.
- Replicación: snapshot al asumir liderazgo y mutaciones incrementales versionadas mantienen consistencia eventual entre followers.
- Seguridad: los handlers ignoran envíos cuando los canales están llenos y reintentan; considerar métricas/alertas si fuese necesario.

---

## Pruebas

- Central Server (unit/actix):
  - `apply_replication_full_and_incrementals`: aplica `FullSnapshot` + incrementales y valida estado/locks.
  - `bully_election_highest_id_becomes_leader`: el mayor ID se convierte en líder tras Bully.
  - `redirect_notleader_admin_and_subserver`: un follower responde `NotLeader` a Admin y Subservidor.
  - `broadcast_leader_change_to_clients`: `LeaderChanged`/`NewLeader` llegan a clientes en líder y followers.

- Coordinador Regional (unit/actix):
  - `new_requires_central_in_map`: valida que exista una entrada `central_server` en el mapa.
  - `send_bulk_if_needed_forced_sends_and_clears`: fuerza envío de bulk y limpia acumulado.
  - `register_station_adds_active_station`: registra estación y refleja conteo activo.
  - `retry_policy_next_delay_and_should_retry`: tiempos de backoff y elegibilidad de reintento.

- Integración (`tests/integration_reconnect.rs`):
  - `admin_auto_reconnects_to_new_leader`: el Admin se reconecta automáticamente al nuevo líder.
  - `coordinator_auto_reconnects_to_new_leader`: el Coordinador se reconecta automáticamente al nuevo líder.

---
