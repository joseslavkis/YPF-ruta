# Mecanismos de Resiliencia y Consistencia Implementados

Este documento detalla los mecanismos de tolerancia a fallos, consistencia eventual y optimización de red implementados en la arquitectura distribuida del sistema (Estación <-> Subservidor <-> Central <-> Admin).

## 1. Resiliencia en la Comunicación (Subservidor ↔ Central)

### Reintento de Reportes Bulk (Timer Loop)

Para garantizar que la facturación no se pierda ante fallos de red o del servidor central:

- **No bloqueante**: El Subservidor no detiene su ejecución esperando el ACK del Central.
- **Almacenamiento temporal**: Los reportes enviados se guardan en una estructura `pending_bulks`.
- **Timeout y Reenvío**: Un temporizador periódico (`ActMsgBulkRetry`) verifica la antigüedad de los envíos pendientes.
  - Si un reporte excede el tiempo `BULK_ACK_TIMEOUT_SECS`, se asume perdido.
  - El dinero se reintegra a `unreported_spent` y se re-empaqueta en un nuevo mensaje para su reenvío inmediato.

### Timeout de Consultas de Riesgo

Para evitar que un vehículo quede bloqueado indefinidamente esperando autorización:

- Si el Subservidor consulta al Central y este no responde (caída o congestión), se activa un `ActMsgRiskCheckTimeout`.
- Al expirar el tiempo, el Subservidor limpia la solicitud de su memoria y responde a la Estación con un error explícito, permitiendo liberar el surtidor.

## 2. Resiliencia y Persistencia (Estación ↔ Subservidor)

### Protocolo de Doble Buffer con ACK (Garantía de Entrega)

Asegura la propiedad *at-least-once delivery* para las ventas offline:

- **Envío**: La estación mueve los datos de `offline_buffer` a `pending_ack_buffer`.
- **Confirmación**: Los datos solo se borran de memoria y disco cuando llega el `MsgOfflineAck` con el `batch_id` correcto.
- **Recuperación**: Si la conexión cae antes de recibir el ACK, los datos en `pending` se devuelven al buffer principal para ser reintentados en la próxima conexión.

### Timeouts de Aplicación (Detección de "Zombies")

Dado que TCP no siempre notifica inmediatamente sobre conexiones colgadas:

- **Lotes Offline**: Se programa un `ActMsgBatchAckTimeout` al enviar.
  - Si expira sin ACK, se reintenta hasta `MAX_BATCH_RETRIES` veces.
  - Si persiste el fallo, se asume conexión muerta ("Zombie"), se fuerza un `MsgConnectionLost` y se reinicia el socket.
- **Ventas Online**: Se programa un `ActMsgPaymentTimeout`.
  - Si el Subservidor no responde en tiempo útil, la estación libera el surtidor localmente para no bloquear la operación física.

### Deduplicación (Idempotencia)

Como el protocolo de reintentos puede generar envíos duplicados:

- El Subservidor mantiene un mapa `last_processed_batch_per_station`.
- Si recibe un lote con ID menor o igual al último procesado, descarta los datos (evitando doble cobro) pero reenvía el ACK para que la estación pueda limpiar su buffer.   

### Lógica de Ventas Offline y Persistencia en Disco

Para garantizar que no se pierdan ventas ante caídas del proceso de la estación ("Crashes" o apagones):

- **Almacenamiento Append-Only (JSONL)**: Cada venta offline se escribe inmediatamente en disco usando un formato de líneas JSON. Esto permite una escritura eficiente O(1) y minimiza el riesgo de corrupción de datos previos.
- **Validación Local (Soft Limit)**: En modo offline, la estación consulta su caché local (`card_cache`) para aprobar ventas. Si el gasto estimado supera el `soft_limit`, la venta se rechaza localmente para prevenir excesos. Si la tarjeta no está en caché, se aprueba por disponibilidad ("Blind Approval").
- **Actualización Inmediata**: Al aprobar una venta offline, la estación actualiza su caché local inmediatamente para tener en cuenta ese gasto en la siguiente validación, incluso antes de sincronizar con el servidor.
- **Recuperación al Inicio**: Al arrancar, la estación carga las ventas persistidas del disco una sola vez (`MsgLoadAll`) y las suma a su buffer en memoria.
- **Limpieza Segura**: El archivo en disco solo se actualiza (eliminando las ventas viejas) cuando se recibe el ACK del Subservidor (`MsgUpdateStorage`), garantizando que los datos estén en el servidor antes de borrarse localmente.

## 3. Consistencia de Datos y Optimización de Red

### Cadena de Amortiguación (Damping)

Para evitar saturar la red con actualizaciones constantes de saldo:

- **Central**: Acumula cambios de gastos y límites. Solo envía `GlobalCacheBulkUpdate` al Subservidor si el cambio acumulado supera el umbral `CENTRAL_BROADCAST_THRESHOLD` (2000).
- **Subservidor**: Al recibir la actualización, calcula la diferencia real respecto a su estado anterior (considerando gastos y límites). Solo propaga a las Estaciones si el cambio supera el umbral `STATION_BROADCAST_THRESHOLD` (5000).

### Merge Seguro en Estación

Para evitar condiciones de carrera donde una actualización del servidor sobrescriba ventas recientes:

- Al recibir un `GlobalCacheBulkUpdate`, la estación toma el dato del servidor y le re-aplica (suma) sus ventas locales pendientes (`pending_ack_buffer` + `offline_buffer`).
- Esto garantiza que la estación nunca "olvide" dinero que ya gastó pero que el servidor aún no ha procesado, previniendo *overdrafts*.

## 4. Resiliencia y Control en el Administrador

El cliente administrativo implementa mecanismos para garantizar que las órdenes (creación de tarjetas, bloqueos, etc.) se ejecuten incluso ante inestabilidad del clúster central.

### Reintento Automático de Comandos (Stateful Retry)

A diferencia de una terminal normal que se quedaría esperando indefinidamente si el servidor no responde:

- **Estado Pendiente**: Al enviar un comando, el Administrador guarda una copia local en `pending_command` y registra el instante de envío (`command_sent_at`).
- **Timeout de Aplicación**: Se programa un temporizador de seguridad (`ActMsgAdminCommandTimeout`). Si expira el tiempo `COMMAND_TIMEOUT_SECS` (10s) sin recibir respuesta (`ActMsgAdminResponse`), el sistema asume que la solicitud se perdió.
- **Acción**: El comando se reenvía automáticamente al líder conocido, reiniciando el temporizador. Esto se repite hasta obtener éxito o un error explícito del servidor.