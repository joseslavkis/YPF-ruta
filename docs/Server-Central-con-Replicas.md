# Server Central con Replicas

## Introducción

Este documento describe la arquitectura y los flujos de operación del clúster de Servidor Central con réplicas (múltiples procesos "central_server") y sus clientes (Coordinadores Regionales, Estaciones y Admins). Se detalla el algoritmo de elección de líder (Bully), los mecanismos de replicación de estado, redirección y broadcast de liderazgo, así como las reconexiones automáticas de los clientes ante cambios de líder.

### **Puntos más importantes**
- Tener un único líder que atiende mutaciones y replica estado a followers/replicas.
- Detectar caídas y elegir un nuevo líder sin intervención externa.
- Redirigir clientes automáticamente hacia el líder.
- Difundir (broadcast) el nuevo liderazgo a todos los interesados.
- Reintentar/reconectar automática y consistentemente desde clientes.
---

## Flujo detallado de caso feliz

### Inicio del sistema: Quienes participan, que sucede, quien se entera de que.

**Participantes:**
- Servidores Centrales (réplicas): conforman un clúster con elección Bully.
- Coordinadores Regionales: se conectan al Central (idealmente al líder) para consultas/actualizaciones.
- Estaciones: se conectan a su Coordinador Regional.
- Admins: se conectan al Central (líder o no) para administración.

**Secuencia típica vista desde un servidor central:**
1. Cada Central arranca su servidor unificado (acepta conexiones) y sus conectores P2P hacia otros Centrales. Se anuncia por handshake y se mantiene un ping/pong de liveness.
2. Si no hay líder conocido, al conectar el primer peer o tras un pequeño delay de arranque, se dispara una elección Bully: el de mayor ID gana y se proclama líder.
3. Al convertirse en líder, el Central:
   - Difunde Coordinator a los peers (followers/replica).
   - Realiza un broadcast de estado inicial (FullSnapshot) a los followers, solo si su versión no es vacía 
   --> Para evitar el ascenso de subservers de ID alto pero sin información previa. En caso de ser este el caso,
   se solicita una snapshot a las réplicas existentes para no poseer una versión vacía.
   - Programa chequeos periódicos de liderazgo/liveness como red de seguridad.

**Secuencia vista desde un coordinador regional y admin**

1. Los coordinadores regionales y admins arrancan y leen el mapa estático de servidores centrales. Lanzan una tarea para manejar la conexión con cada Central (tantas tareas como servers centrales haya).

2. Ambos detectan quién es el líder de 2 posibles formas:
   - No muy típica: Si envían un mensaje a una réplica, ésta responde NotLeader { leader_id, leader_addr }.
   - La más común: Al recibir NewLeader, mensaje análogo al de NotLeader proveniente del central server líder.
   En ambos casos, se mantiene la conexión con todos los servers centrales, incluyendo el caído (reintento exponencial).
3. El current_leader_id del coordinador regional o admin se actualiza y ahora la única tarea de conexión que maneja realmente tráfico relevante es la que conecta al líder actual.

Resultado: todos los clientes terminan conectados al líder y los followers listos para replicar (con los subservers activos ya conectados).

### Otros flujos

**Redirección desde followers**
  - Cuando un cliente envía una operación a un follower, este responde `NotLeader { leader_id, ... }`. El cliente tiene en cuenta
  ese ID para saber cual tarea de conexión tomar como Conexión con el líder.

**Pérdida de mensajes**

Aquí se plantean los casos en el que el subserver por error envíe un mensaje **Crítico** a
una réplica/follower que no es el líder (por ejemplo, levantamos el server central con ID
más alto último).
  - Mensajes desde el admin: el follower responde `NotLeader`, el admin actualiza su `current_leader_id` y reintenta.

    ¿El admin va a tener que escribir el comando de nuevo? No, este se guarda en `pending_command` y se reenvía
    después de un tiempo.
  - Mensajes desde el coordinador regional: similar al admin, el follower responde `NotLeader`, el coordinador
    actualiza su `current_leader_id` y reintenta más tarde cuando tiene la nueva conexión.
    Tanto con `MsgBalanceCheckQuery` como con `MsgReportBulk`, ambos mensajes criticos.

    En ambos casos los mensajes se vuelven a enviar automáticamente sin necesidad explícita
    de un mensaje `NotLeader` (aunque obviamente se necesitará líder ID actualizado).

**Broadcast de nuevo líder**
    
El broadcast de nuevo líder en el sistema es enviado por ambos el servidor central recién elegido como líder y sus servidores seguidores (Followers) conectados.

Anuncio de Nuevo Líder:

- Líder Asumido: Envía el anuncio (NewLeader o LeaderChanged) a todos los Subservidores y Administradores conectados directamente a él.

- Seguidores (Followers): Tras recibir el anuncio del liderazgo a través del protocolo Bully, los seguidores retransmiten la información (NewLeader o LeaderChanged) a los Subservidores y Administradores que están conectados a ellos.

Este enfoque garantiza que cada cliente sea notificado rápidamente por el servidor al que está conectado, minimizando la latencia de actualización.

**Replicación de estado**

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
- Manejo de `MsgReportBulk` con `ACK`: Procesa el reporte y responde con BulkAck para confirmar durabilidad.
- `launch_unified_server` / `handle_incoming_connection`: aceptar conexiones entrantes de peers/clients y despacharlas.
- Handlers de clientes (Admin/Subserver) con redirección:
  - En `!is_leader`, responder `NotLeader { leader_id, leader_addr }`.
  - 
### Coordinador Regional

- `launch_dedicated_central_connector`: Reemplaza la conexión única simple. Ahora maneja la conexión a un ID específico.
- `ActMsgCentralMessage`: maneja `NotLeader`, `NewLeader`, `GlobalCacheUpdate`, `GlobalCacheBulkUpdate`, `BalanceCheckResponse` y `BulkAck`.
- `schedule_bulk_ack_check`/`ActMsgBulkRetry`: Mecanismo de fiabilidad que reinyecta gastos si no llega el ACK..
- Bully P2P entre subservidores: `start_election`, `become_leader`, `ActMsgPeerMessage` (Election/Ok/Coordinator), `ActMsgPeerDisconnected` (dispara elección si cae el líder), `ActMsgElectionTimeout`.
- P2P infra: `launch_peer_connector` y `run_peer_connection_loop` con ping/pong y timeouts.
- `ensure_connection_to_leader`: para gestionar el cambio inmediato de IP/Puerto del líder.
- Notificación a Estaciones al ser líder: `notify_stations_new_leader` y helper `notify_station_new_leader(...)` (TCP + handshake + `SubserverToStationMsg::NewLeader`).
- Reintentos de notificación: `StationNotificationRetry` + `ActMsgRegisterFailedNotifications` + `ActMsgRetryNotifyStations` + `ActMsgAddRetries` (backoff escalonado, limpieza si deja de ser líder).
- Reporte en lote: `send_bulk_if_needed(force: bool)`, `schedule_bulk_timeout_check`, `ActMsgBulkTimeout`.
- Otros handlers: `ActMsgRegisterStation`, `ActMsgRegisterPeer`, `ActMsgStationDisconnected`, `ActMsgSendToCentral`, `ActMsgCentralConnected`, `ActMsgCentralDisconnected`.

### Admin (resumen)
- `launch_dedicated_admin_connector`: Nueva infraestructura para conectar a un ID específico (similar al coordinador).

- `ensure_connection_to_leader`: Gestiona el cambio de dirección IP/Puerto cuando llega un NotLeader o LeaderChanged.

- `schedule_command_timeout` / `ActMsgAdminCommandTimeout`: Mecanismo de fiabilidad. Si se envía un comando y no hay respuesta en N segundos, se reintenta automáticamente.

- `send_to_leader`: Ahora guarda el estado (pending_command, command_sent_at) para permitir los reintentos.

## Notas de diseño y consideraciones
- Conexiones concurrentes: Se mantienen conexiones abiertas con múltiples servidores centrales para minimizar el tiempo de descubrimiento del nuevo líder (NotLeader/NewLeader). 
Trade-off: Mayor consumo de sockets/file descriptors a cambio de menor latencia en la reconvergencia.
- Liveness: ping/pong con timeouts cortos acelera la detección de fallos; ajustar timers según entorno.
- Replicación: snapshot al asumir liderazgo y mutaciones incrementales versionadas mantienen consistencia eventual entre followers.
- Control de Flujo y Saturación: Los actores protegen su buzón de mensajes descartando envíos cuando los canales
internos (mpsc) están llenos, evitando el desbordamiento de memoria en cascada bajo alta carga
- Estado en Clientes: A diferencia de clientes 'stateless' puros, 
tanto el Administrador como el Coordinador mantienen estado volátil de las 
operaciones en curso (pending_command, pending_risk_checks). 
Esto permite enmascarar fallos transitorios (cambios de líder) reintentando la operación automáticamente sin que el usuario o la estación deban intervenir.
- Fiabilidad de Datos: El sistema implementa un mecanismo de confirmación explícita (ACK) para reportes críticos (Bulks de gastos).
El Coordinador retiene los datos en memoria (pending_bulks) y los reinyecta para reenvío si no recibe confirmación del Líder en un tiempo determinado o si la conexión cae. 
Esto garantiza que no se pierda facturación ante fallos de red o del servidor.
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
