# TP 2 - PROGRAMACION CONCURRENTE
```
TP grupal: Arrustrados | Cátedra Deymonnaz | 2c2025
```
# Datos de los alumnos
- **Nombre**: Joaquin Embon
- **Padrón**: 111292
- **Nombre**: Benjamin Castellano Bogdan
- **Padrón**: 111519
- **Nombre**: Jose Slavkis
- **Padrón**: 111365
- **Nombre**: Tobias Serpa
- **Padrón**: 108266
---

# Introducción y objetivos
**YPFruta** es un sistema distribuido diseñado para centralizar y administrar el consumo de combustible de las flotas de una empresa. Cada **conductor** de la empresa tiene asociada una **tarjeta de carga** de combustible con posibles **límites** de gasto, y todas las compras realizadas con esas tarjetas se consolidan en una **única cuenta corporativa** que luego se factura de manera unificada a fin de mes. Esto permite a la empresa ver, en todo momento, tanto el gasto individual de cada vehículo o chofer como el gasto total acumulado de toda la flota, y también **configurar límites** de consumo globales o por tarjeta.

El sistema debe operar a escala nacional: existen aproximadamente **1600 estaciones** de servicio distribuidas por el país, y cada estación puede tener múltiples **surtidores** que aceptan tarjetas de la empresa. Algunas estaciones pueden quedarse **temporalmente sin conexión** a la red, pero aun así deben poder **autorizar** cargas de combustible y **registrar** las operaciones de manera local. Cuando la conectividad vuelve, esas ventas tienen que **sincronizarse** contra el resto del sistema para que entren en la cuenta de la empresa y en la facturación mensual. El diseño debe además **minimizar la cantidad de mensajes** que circulan por la red: las estaciones no hablan todo el tiempo con un servidor central único, sino que reportan a un **nodo regional** cercano que consolida información, aplica controles de límite y luego reenvía en bloque sólo lo necesario. Esto reduce tráfico y a la vez mejora la latencia percibida por las estaciones.

La solución se implementa en **Rust** y sigue el **modelo de actores** presentado en la materia: cada componente principal (por ejemplo, un surtidor, una estación o un coordinador regional) se modela como un actor con estado privado y una casilla de mensajes. Los actores no comparten memoria mutable entre sí; en cambio se comunican exclusivamente mediante el envío de mensajes, que son procesados de a uno. Esto simplifica la **concurrencia**, **evita condiciones de carrera** y nos permite razonar mejor sobre **consistencia** y **fallas**.

A **nivel distribuido**, el sistema tiene que **tolerar redes inestables y particiones**: puede haber estaciones aisladas, subservidores regionales caídos o cambios de liderazgo en una región. Nuestra decisión de diseño es priorizar **disponibilidad** y **tolerancia a particiones** (arquitectura AP): incluso si una estación queda aislada, debe poder seguir operando y vendiendo combustible con ciertas restricciones locales. Aceptamos, entonces, **consistencia eventual**: puede existir un desfasaje temporal entre lo que realmente gastó una tarjeta a nivel país y lo que ven los administradores “en vivo”, especialmente si hay nodos offline. Este compromiso entre disponibilidad inmediata en el borde y consistencia global diferida es intencional y está alineado con los requisitos funcionales del enunciado.

---

# Arquitectura general del sistema
El sistema **YPFruta** adopta una arquitectura **distribuida AP (Disponibilidad y Tolerancia a Particiones)**, priorizando la continuidad de operación de las estaciones ante caídas de red, incluso a costa de la consistencia inmediata. Este enfoque es coherente con los requerimientos del trabajo práctico y con el escenario de 1600 estaciones distribuidas geográficamente: es preferible que una estación pueda seguir vendiendo combustible aunque esté desconectada, y que los datos se sincronicen luego de manera eventual, en lugar de detener completamente la operación.

La implementación se realiza íntegramente en **Rust**, utilizando el **modelo de actores (Actix)**. Cada proceso se compone de uno o varios actores concurrentes, donde cada actor mantiene su propio estado interno y se comunica con otros mediante el intercambio de mensajes asincrónicos.
La arquitectura adopta de forma general el patrón **Oreja/Cerebro** (o Conector/Cerebro para el cliente):
- **El Cerebro** es el actor principal que contiene el estado y la lógica de negocio (Station, SubServer, CentralServer, Administrator), recibiendo los mensajes de la **Oreja** y procesándolos dentro del modelo Actix.
  Este patrón se repite en todas las entidades que interactúan por red, separando la lógica de red de la de aplicación y evitando bloqueos o condiciones de carrera.
- **La Oreja** es el componente encargado de escuchar conexiones de red mediante sockets TCP, es un task asíncrono (ej. tokio::spawn). Su única función es ser un "pasamanos":
    1. **Escuchar (Red -> Cerebro)**: Lee datos del TcpStream, los deserializa y los envía al Cerebro (su Addr<Actor>) como un mensaje Actix.
    2. **Hablar (Cerebro -> Red)**: Recibe mensajes Actix del Cerebro, los serializa y los escribe en el TcpStream.

## Estructura jerárquica del sistema
El sistema está compuesto por seis niveles jerárquicos principales, cada uno representado por una entidad o conjunto de actores:
1. **Vehículo (Vehicle)**: Es la entidad encargada de simular las ventas.
   Representa al cliente final que utiliza la tarjeta para cargar combustible en un surtidor.
   No forma parte del sistema distribuido per se, pero es esencial para probar y validar el flujo completo de transacciones.
2. **Surtidor (Pump)**: Es el punto de entrada de una transacción.
   Vive dentro del mismo proceso que su estación.
   Su única función es recibir los datos de la venta y consultar a la estación si el pago debe aprobarse o rechazarse.
   Se comunica exclusivamente mediante mensajes Actix con su estación de servicio.

3. **Estación de Servicio (Station)**: Es el nodo de borde y la interfaz entre los surtidores y el subservidor regional.
    - En **modo online**, reenvía las solicitudes de pago hacia su subservidor y devuelve las respuestas a los surtidores.
    - En **modo offline**, valida las transacciones localmente usando una **caché de límites de tarjetas** y guarda las ventas en un **buffer offline** hasta recuperar la conexión.
    - Al reconectarse, sincroniza las ventas pendientes para mantener la consistencia eventual.
    - Su diseño permite que cada estación pueda operar de forma autónoma durante cortes de conectividad.

4. **Subservidor (Coordinador Regional, SubServer)**: Actúa como intermediario entre un conjunto de estaciones cercanas (es el líder de su grupo de estaciones) y el servidor central.
    - Recibe solicitudes de pago y valida los montos según umbrales (**soft y hard limit**).
    - Mantiene una caché regional de los límites y saldos de cada tarjeta y empresa.
    - Consolida los reportes de sus estaciones y los envía periódicamente al servidor central mediante un **modelo híbrido de “bulk por umbral” y “bulk por tiempo”**, minimizando el tráfico de red.
    - Participa en el **algoritmo Bully** para elección de líder ante fallas del coordinador actual.
      Su arquitectura de red dual (servidor para estaciones, cliente del servidor central) permite balancear disponibilidad y eficiencia.

5. **Servidor Central (Central Server)**: Es la fuente de verdad del sistema y el coordinador global.
    - Mantiene el estado completo de límites, gastos y bloqueos.
    - Consolida la información recibida de los subservidores.
    - Gestiona la **exclusión mutua centralizada**, garantizando que solo un administrador a la vez pueda modificar los límites de una misma empresa o tarjeta.
    - Atiende consultas y solicitudes de los administradores, enviando actualizaciones hacia los subservidores cuando se modifican límites o saldos.
    - Utiliza un único puerto de entrada con un **listener unificado**, que identifica dinámicamente si la conexión proviene de un subservidor o un administrador.

6. **Administrador (Administrator)**: Representa al usuario humano del sistema.
    - Se comunica exclusivamente con el servidor central mediante TCP persistente.
    - Puede consultar el estado de las cuentas y modificar límites, previa obtención de un **lock** sobre el recurso correspondiente (empresa o tarjeta).
    - Utiliza el mismo patrón de Oreja/Cerebro (en este caso **Cerebro/Conector**) para separar la lógica de interfaz de usuario y la comunicación de red.

## Flujo general de comunicación
```
                                                 Vehículo (cliente) 
                                                     ↓
                                                 Surtidor
                                                     ↓
                                                 Estación
                                                     ↓
                                                 Subservidor Regional
                                                     ↓
                                                 Servidor Central
                                                     ↕
                                                 Administrador
```
1. El **cliente** pasa la tarjeta en el **surtidor**.
2. El **surtidor** envía un mensaje `MsgAskForSale` a su **estación**.
3. La **estación**, si está online, reenvía un `MsgPaymentRequest` al **subservidor** correspondiente.
4. El **subservidor** valida la transacción localmente o la reenvía al **servidor central** si el monto cae en la zona de riesgo.
5. La **respuesta** fluye de vuelta hasta el surtidor, que muestra la aprobación o rechazo.
6. Si la estación está offline, aprueba localmente y almacena la transacción en su buffer, sincronizándola luego cuando la conexión se restablece.

## Protocolos de comunicación y Serialización
Cada nivel de la arquitectura utiliza un protocolo de transporte y aplicación apropiado:
| Comunicación                     | Transporte        | Protocolo de aplicación                   |
| -------------------------------- | ----------------- | ----------------------------------------- |
| Surtidor ↔ Estación              | Actix (in-memory) | Mensajes internos Actix                   |
| Estación ↔ Subservidor           | TCP               | Mensajes serializados con `serde`         |
| Subservidor ↔ Servidor Central   | TCP               | Mensajes `serde` binarios                 |
| Subservidor ↔ Subservidor        | TCP               | Mensajes de elección (Bully) y heartbeats |
| Administrador ↔ Servidor Central | TCP               | Mensajes `serde` binarios                 |

- **Transporte**: **TCP**. Se elige sobre UDP por su fiabilidad. Es inaceptable perder un reporte de venta o una respuesta de pago.
- **Payload (Framing)**: Dado que TCP es un stream de bytes sin un concepto de "mensaje", no se puede enviar serde en crudo. Se utiliza un protocolo de encapsulado con prefijo de longitud (comúnmente len + payload). Cada mensaje binario enviado por el socket es precedido por un encabezado de tamaño fijo (ej. 4 u 8 bytes) que indica la longitud en bytes del mensaje que le sigue. Esto permite al receptor saber exactamente cuántos bytes leer del stream para deserializar un mensaje completo y único.
- La **serialización** de todos los mensajes de red se realiza mediante **Serde**, utilizando un formato binario eficiente (ej. bincode). Esto es una decisión de diseño clave para cumplir con el requisito de minimizar el tráfico en la red, siendo significativamente más compacto que formatos de texto como JSON.

## Herramientas de Concurrencia Distribuida
El diseño utiliza dos herramientas de concurrencia distribuida vistas en la cátedra para cumplir con los requisitos del TP:
1. **Elección de Líder (Algoritmo Bully)**: Utilizado por los **Subservidores** para asegurar la Alta Disponibilidad (HA). Si el líder regional (el `candidato_a_subservidor` con el ID más alto) se cae, se inicia una elección. El ganador se anuncia con un mensaje `MsgCoordinator`. Se asume el riesgo conocido de **Split-Brain**.
2. **Exclusión Mutua (Algoritmo Centralizado)**: Utilizado por el **Servidor Central** para proteger la modificación de límites. El Servidor Central actúa como el **único coordinador**. Los **Administradores** deben solicitarle un `MsgAdminRequestLock` sobre un `LockedResource` (tarjeta o compañía) antes de poder enviar un `MsgAdminUpdateLimit`.

## Justificación del diseño
Esta arquitectura distribuida cumple con los objetivos del enunciado:
- **Disponibilidad**: Cada estación puede operar aún sin conectividad, registrando las ventas localmente.
- **Tolerancia a particiones**: Las regiones pueden reorganizarse dinámicamente mediante el algoritmo Bully, sin intervención del servidor central.
- **Minimización del tráfico de red**: Los subservidores regionales agrupan y reportan ventas en lotes, reduciendo la cantidad de mensajes.
- **Consistencia eventual garantizada**: Los buffers offline, la lógica de sincronización y las actualizaciones periódicas de caché garantizan que el sistema converge al estado correcto una vez restablecidas las comunicaciones (con ciertos riesgos asumidos mas adelante).
- **Escalabilidad**: El modelo jerárquico permite soportar cientos de estaciones por subservidor sin saturar el servidor central.
  En conjunto, el diseño logra un equilibrio entre eficiencia, disponibilidad y robustez, aplicando principios de concurrencia y distribución consistentes con los vistos en la materia.

---

# Entidades del sistema
## Vehículo (Vehicle)

### Finalidad general
El Vehículo es una entidad simulada que representa al cliente final que utiliza la tarjeta de combustible para cargar en un surtidor. Su función principal es iniciar transacciones de venta, proporcionando los datos necesarios (ID de tarjeta, litros a cargar, tipo de combustible) al Surtidor correspondiente. Aunque no forma parte del sistema distribuido, es esencial para probar y validar el flujo completo de transacciones desde el cliente hasta el servidor central.
Cada vehículo tiene su propia `card_id` y opera en un ciclo de vida infinito.
Este actor vivirá dentro del mismo proceso que la **Estacion** y los **Surtidores** (es decir, en `bin/station.rs`),
pero es lógicamente independiente.
### Estado interno

```rust
struct Vehicle {
    id: u32,
    card_id: usize,
    pump_addrs: Vec<Addr<Pump>>,//los surtidores disponibles
    vec_fuel: Vec<Fuel>, //tipos de combustible disponibles
}
```
Detalles importantes del estado:
- `card_id`: Cada vehículo tiene una tarjeta. Para simular múltiples tarjetas, simplemente spawneas múltiples actores **Vehicle**, cada uno con un `card_id` diferente.

- `pump_addrs`: El **main** de la **estación** le da esta lista al crearlo, para que sepa a quién contactar.
- `vec_fuel`: Tipos de combustible disponibles. El vehículo elige uno al azar cada vez que carga.

### Mensajes que recibe
Origen: **Surtidor -> Vehículo**.
```rust
pub struct MsgCompletedCharged;
```
Este es el mensaje que el **Surtidor** envía de vuelta al **Vehículo** para decirle "ya terminé" (sea cual sea el resultado), para que el **Vehículo** pueda volver a su loop de "conducir".
### Mensajes que envía
Destino: **Vehículo -> Surtidor**.
```rust
pub struct MsgClientArrived {
    card_id: usize,
    liters: f64,
    fuel: Fuel,
    pub vehiculo_addr: Addr<Vehiculo>,
}
```
Este es el mensaje que inicia todo el flujo de pago.

### Protocolos de transporte y de aplicación
- **Transporte**: la comunicación Vehículo <-> Surtidor es toda interna al proceso, usando el runtime de Actix; no se abre ningún socket ni se usa TCP/UDP.

### Casos de interés
- Caso 1: Ciclo de vida del Vehículo (el loop de simulación):
1. El Vehículo "conduce" (simulado con un `sleep` aleatorio).
2. Cuando llega a una estación, elige un Surtidor al azar de `pump_addrs`.
3. Envía `MsgClientArrived` al Surtidor con su `card_id`, litros a cargar y tipo de combustible.
4. Espera a recibir `MsgCompletedCharged` del Surtidor.
5. Cuando lo recibe, vuelve al paso 1.
## Surtidor (Pump)
### Finalidad general
El Surtidor es un actor pasivo que gestiona una única transacción a la vez, pero mantiene una cola (Queue) para vehículos en espera.
Espera a que un Vehículo inicie una transacción (`MsgClientArrived`).

Si el surtidor está libre (Idle), atiende al Vehículo inmediatamente, pasa a estado Busy y consulta a la Estacion (MsgAskForSale).

Si el surtidor está ocupado (Busy), encola el mensaje MsgClientArrived del nuevo Vehículo en su `waiting_queue`.
Cuando la Estacion responde (MsgFinalDecision), el Surtidor notifica al Vehículo que estaba atendiendo (`MsgCompletedCharged`). Inmediatamente después, revisa su cola.
Si la cola tiene un Vehículo esperando, lo saca (pop_front) y lo atiende, manteniéndose en estado `Busy`.

Si la cola está vacía, pasa a estado Idle, quedando libre.
### Estado interno
```rust
struct Surtidor {
    id: u32,
    station_actor: Addr<Estacion>,
    state: SurtidorState,
    waiting_queue: VecDeque<MsgClientArrived>,
}
enum SurtidorState {
    Idle,
    Busy { current_vehicle: Addr<Vehicle> },
}

```
Este estado permite que el Surtidor maneje múltiples vehículos en espera, procesando uno a la vez y manteniendo el orden de llegada.


### Mensajes que recibe
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgClientArrived {
    card_id: usize,
    liters: f64,
    fuel: Fuel,
    pub vehiculo_addr: Addr<Vehiculo>,
}
```
Origen: **Vehículo -> Surtidor**.

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgFinalDecision {
    pub approved: bool,
    pub reason: Option<String>, // si fue rechazado, por qué
}
```
Origen: **Estación -> Surtidor**.

Comportamiento:
- Si `approved == true`, el surtidor procede con la carga y muestra “Venta aprobada”.
- Si `approved == false`, aborta la operación localmente y muestra “Venta rechazada” junto con `reason` si existe.
  El Surtidor no valida nada acá, solo actúa según la respuesta.
### Mensajes que envía
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgAskForSale {
    pub card_id: usize,
    pub liters: f64,
    pub fuel: Fuel,
    pub pump_addr: Addr<Pump>, // para que la Estación sepa a qué surtidor responder
}

#[derive(Debug, Clone)]
pub struct Fuel {
    pub fuel_type: String,
    pub price_per_liter: f64,
}
```
Destino: **Surtidor -> Estación**.

uándo se manda: cuando un cliente presenta la tarjeta e intenta iniciar una carga.

Propósito: pedir autorización de pago para `card_id` por `liters` litros del combustible `fuel`.

Fijate el detalle importante: el mensaje incluye `pump_addr`. Eso permite que la Estación responda a ese Surtidor en particular de manera asíncrona, incluso si hay varios surtidores pidiendo a la vez. Esto demuestra que estamos pensando concurrencia.
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgCompletedCharged;
```
Destino:**Surtidor -> Vehículo**.
### Protocolos de transporte y de aplicación
- **Transporte**: la comunicación Surtidor <-> Estación es toda interna al proceso, usando el runtime de Actix; no se abre ningún socket ni se usa TCP/UDP.
- **Protocolo de aplicación**: mensajes (`MsgAskForSale`, `MsgFinalDecision`) son structs de Rust que implementan `actix::Message`.
  Esto cumple con el modelo de actores de la materia: un actor procesa un mensaje a la vez, evitando condiciones de carrera dentro de su propio estado.
### Casos de interés
- Caso Feliz:
1. **Vehículo A** envía `MsgClientArrived` al **Surtidor 1**.
2. El `Handler<MsgClientArrived>` del **Surtidor 1** se activa y ve que el estado es `Idle`.
3. Cambia a estado `Busy { current_vehicle: Addr_A }`.
4. Envía `MsgAskForSale` (con datos de A) a la **Estación**.
5. La **Estación** procesa (por ejemplo, online) y responde `MsgFinalDecision { approved: true }`.
6. El `Handler<MsgFinalDecision>` del **Surtidor 1** se activa.
7. Printea **"Venta APROBADA"**.
8. Envía `MsgCompletedCharged` al `Addr_A` (guardado en su estado).
9. Revisa `self.waiting_queue`: está vacía.
10. Pasa a estado `Idle` y queda libre.

---

- Caso Triste:

1. **Vehículo A** envía `MsgClientArrived` al **Surtidor 1**.
    - El **Surtidor 1** pasa a `Busy { current_vehicle: Addr_A }`
    - Envía `MsgAskForSale` para A.
2. **Vehículo B** envía `MsgClientArrived` al mismo **Surtidor 1**.
3. El `Handler<MsgClientArrived>` del **Surtidor 1** se activa nuevamente.
4. Detecta que `self.state` es `Busy`.
5. Printea **"Surtidor ocupado. Encolando a Vehículo B..."**.
6. Guarda el `MsgClientArrived` (incluyendo `Addr_B`) en `self.waiting_queue`.
7. Mientras tanto, la **Estación** responde `MsgFinalDecision` para el **Vehículo A**.
8. El `Handler<MsgFinalDecision>` del **Surtidor 1** se activa.
9. Envía `MsgCompletedCharged` al **Vehículo A**.
10. Revisa la cola:
    - `self.waiting_queue.pop_front()` devuelve el `MsgClientArrived` del **Vehículo B**.
11. El **Surtidor 1** se mantiene en `Busy`, pero ahora con  
    `Busy { current_vehicle: Addr_B }`.
12. Printea **"Atendiendo al siguiente vehículo en cola (Card: B)..."**.
13. Envía un nuevo `MsgAskForSale` a la **Estación**, esta vez con los datos del **Vehículo B**.
14. El ciclo se repite hasta que la cola esté vacía.

## Estación
### Finalidad general
La Estación es el “cerebro local” y el nodo de borde entre los surtidores físicos y la red. Coordina todos los surtidores que tiene conectados localmente (que viven en el mismo proceso) y se comunica con el subservidor regional a través de la red. Su responsabilidad crítica es gestionar el estado **online/offline**:
- En modo **online**, actúa como un proxy: reenvía solicitudes de pago al subservidor y devuelve la respuesta al surtidor. Además, va actualizando su caché local con datos frescos enviados por el subservidor, para estar preparada ante una caída de conexión.
- En modo **offline**, actúa de forma autónoma: toma decisiones de aprobación basadas en una caché conservadora de límites y de gasto, guarda todas las ventas aprobadas en un **buffer local** y pospone la sincronización hasta que vuelve la conectividad. Esta es la base del **comportamiento AP** (alta disponibilidad aunque haya particiones de red).

También sigue el patrón “Oreja/Cerebro”:
- La **Oreja** es un thread/actor que maneja el socket TCP hacia el subservidor: envía solicitudes y recibe respuestas de red o notificaciones de estado (“me desconecté”, “volvimos”).
- El **Cerebro** es el actor principal de la Estación (en Actix) que mantiene el estado interno, decide qué aprobar y a qué surtidor responder.
### Estado interno
Primero definimos estructuras auxiliares que la estación mantiene para poder operar incluso estando aislada:
```rust
#[derive(Clone, Debug)]
pub struct StationCardCache {
    pub soft_limit_price: u64,
    pub hard_limit_price: u64,
    // gasto global más reciente que el servidor central reportó para esta tarjeta
    pub last_known_global_spent: u64,
}

#[derive(Clone, Debug)]
pub struct OfflineSale {
    pub card_id: usize,
    pub price_amount: u64,
    pub timestamp: u64,         // cuándo ocurrió la venta
    pub approval_reason: String // "BlindApproval", "LocalCacheOk", etc.
}
```
La estructura principal de la Estación:
```rust
struct Estacion {
    id: u32,
    // a qué subservidor estoy asociada
    subserver_addr: SocketAddr,
    // mapa de subservidores candidatos / réplicas (para failover regional)
    map: HashMap<u32, (String, SocketAddr)>,
    // ¿tengo conexión activa con el subservidor líder?
    is_online: bool,
    // ventas hechas mientras estoy offline y todavía no sincronizadas
    offline_buffer: Vec<OfflineSale>,
    // gasto acumulado OFFLINE en esta sesión por tarjeta
    current_offline_session_spent: HashMap<usize, u64>,
    // caché local de info de cada tarjeta para poder decidir sin preguntar a la red
    card_cache: HashMap<usize, StationCardCache>,
    // contador interno para generar transaction_id únicos
    transaction_counter: u64,
    // correlación entre transaction_id -> surtidor que hizo el pedido
    pending_requests: HashMap<u64, Addr<Pump>>,
}
```
Detalles importantes del estado:
- `is_online` la setea la Oreja. Si la conexión con el subservidor cae, pasa a *false*. Cuando vuelve, vuelve a *true*.
- `card_cache` se alimenta con datos que llegan desde el subservidor (límites y gasto conocido más reciente). Esto permite que la estación no “invente” límites cuando está offline, sino que use la última foto confiable.
- `current_offline_session_spent` trackea cuánto se gastó localmente en esta desconexión por cada tarjeta, para no pasarse del límite blando.
- `offline_buffer` guarda todas las ventas aprobadas estando offline. Cuando la conexión vuelve, ese buffer se drena y se reporta venta por venta al subservidor, con ACK por cada una, para no perder ventas aunque nos volvamos a caer en el medio.

## Mensajes que recibe

1. Desde un **Surtidor -> Estación** (Actix interno)
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgAskForSale {
    pub card_id: usize,
    pub liters: f64,
    pub fuel: Fuel,
    pub pump_addr: Addr<Pump>, // a qué surtidor hay que contestarle
}
```
Al recibir este mensaje:
- Calcula `price_amount = liters * fuel.price_per_liter`.
- Si `is_online == true`: le pide a la Oreja que mande un `MsgPaymentRequest` (vía TCP) al subservidor.
    - Se genera un `transaction_id` único (`transaction_counter += 1`)
    - Se guarda `pending_requests[tid] = pump_addr` para poder matchear la respuesta más tarde.
- Si `is_online == false`: entra en modo offline (ver Casos de interés más abajo).

2. Desde el **Subservidor -> Estación** (respuesta a una venta online)
```rust
pub struct MsgPaymentResponse {
    transaction_id: u64,
    card_id: usize,
    approved: bool,
    reason: Option<String>,
    cache_data: Option<StationCardCache>,
}
```
Acciones al recibirlo:
- Busca el `transaction_id` en `pending_requests` para recuperar a qué surtidor hay que contestar.
- Le reenvía a ese surtidor un `MsgFinalDecision { approved, reason }`.
- Si `cache_data` viene con información nueva de la tarjeta, actualiza `card_cache[card_id]` con esos límites/gasto. Eso refresca el conocimiento local de la estación en caliente.

3. Desde el **Subservidor -> Estación** (sync de ventas offline ya procesadas)
```rust
pub struct MsgSyncAck {
    card_id: usize,
    cache_data: Option<StationCardCache>,
}
```
Esto llega cuando la estación, después de volver online, le reporta ventas atrasadas al subservidor.

Acciones:
- Borra la venta correspondiente del `offline_buffer` una vez que recibió el ACK.
- Si viene `cache_data`, vuelve a actualizar la caché local de esa tarjeta.

4. Desde la **Oreja -> Estación** (cambios de conectividad)
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgConnectionLost;

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgConnectionRestored;
```
- `MsgConnectionLost`: marca `is_online = false`.
- `MsgConnectionRestored`: marca `is_online = true`, resetea `current_offline_session_spent`, y dispara el vaciado del `offline_buffer` reportando venta por venta al subservidor (con espera de ACK por cada una).
### Mensajes que envía
1. **Estación -> Surtidor** (Actix interno)
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgFinalDecision {
    pub approved: bool,
    pub reason: Option<String>,
}
```
Se lo envía al surtidor dueño del pedido original, para decirle “Aprobado” o “Rechazado” y opcionalmente por qué.

2. **Estación -> Subservidor** (venta online normal)
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgPaymentRequest {
    pub station_id: u32,
    pub card_id: usize,
    pub amount_price: u64,
    pub transaction_id: u64,
}
```
Esto viaja por TCP. Representa “esta estación está intentando cobrarle este monto a esta tarjeta en esta transacción concreta”.
El `transaction_id` permite correlacionar luego la respuesta `MsgPaymentResponse` con el surtidor correcto.

3. **Estación -> Subservidor** (venta offline acumulada que se está subiendo al volver online)
```rust
pub struct MsgReportOfflineSalesBulk {
    pub station_id: u32,
    pub batch_id: OfflineBatchId,
    pub sales: Vec<OfflineSale>,
}
```
Se usa al salir del modo aislado. La estación empaqueta todas las ventas pendientes del offline_buffer en un único mensaje (Bulk) y lo envía al coordinador. Se espera un ACK (MsgOfflineAck) que confirma el lote completo por su ID antes de borrar las ventas del disco.
### Protocolos de transporte y de aplicación
- **Estación <-> Surtidor**: comunicación interna a proceso usando Actix. No hay sockets; son mensajes entre actores. Esto garantiza exclusión de acceso al estado interno porque cada actor procesa de a un mensaje a la vez.
- **Estación <-> Subservidor**: comunicación por **TCP** usando mensajes serializados (`serde`).
    - TCP se elige sobre UDP porque no podemos darnos el lujo de perder una autorización de venta ni perder una venta del `offline_buffer`.
    - El framing es del estilo “largo + payload serializado”, para poder parsear mensajes individuales.
      La Estación también recibe eventos de conectividad desde la Oreja, que es quien mantiene el socket. Ese es el patrón Oreja/Cerebro aplicado localmente.

### Casos de interés (felices y fallas)
### Caso 1: ONLINE con múltiples surtidores al mismo tiempo (concurrencia + correlación)
1. Dos surtidores distintos envían `MsgAskForSale` casi en simultáneo.
2. La Estación genera `tid=1` y `tid=2`, los guarda en `pending_requests` junto con la Addr de cada surtidor.
3. Envía dos `MsgPaymentRequest` por TCP al subservidor.
4. El subservidor puede responder primero al `tid=2` y después al `tid=1` (no necesariamente en orden).
5. Cuando llega `MsgPaymentResponse { transaction_id: 2, approved: true }`, la Estación mira `pending_requests[2]` y le manda `MsgFinalDecision(approved: true)` al surtidor correcto.
6. Luego hace lo mismo con `tid=1`.
   Esto demuestra que la Estación soporta concurrencia real y puede distinguir respuestas cruzadas.

### Caso 2: OFFLINE (tarjeta desconocida)
1. `is_online == false`.
2. Llega `MsgAskForSale`. La tarjeta NO está en `card_cache`.
3. El TP asume que el riesgo en este caso es “despreciable”, así que aprobamos a ciegas.
4. Creamos un `OfflineSale { approval_reason: "BlindApproval", ... }`.
5. Guardamos esa venta en `offline_buffer`.
6. Respondemos al surtidor con `MsgFinalDecision(approved: true)`.
   Acá damos disponibilidad máxima aunque no tengamos confirmación central.

### Caso 3: OFFLINE (tarjeta conocida, aprobada con “airbag local”)
1. La tarjeta sí está en `card_cache` con `soft_limit_price`, `hard_limit_price` y `last_known_global_spent`.
2. Calculamos el “gasto estimado” sumando:
    - lo que sabemos que llevaba gastado (`last_known_global_spent`),
    - lo gastado en esta desconexión (`current_offline_session_spent`),
    - más el monto actual (`price_amount`).
3. Si ese estimado sigue debajo del `soft_limit_price`, aprobamos.
4. Guardamos la venta en `offline_buffer` con `approval_reason: "LocalCacheOk"`.
5. Actualizamos `current_offline_session_spent` para esa tarjeta.
6. Respondemos `MsgFinalDecision(approved: true)` al surtidor.
   Esto actúa como un “airbag”: permitimos gastar hasta cierto margen sin conexión, pero no ilimitado.

### Caso 4: OFFLINE (tarjeta conocida, rechazo por límite local)
1. Igual que el caso anterior, pero el monto actual hace que el estimado supere el `soft_limit_price`.
2. Rechazamos localmente.
3. Respondemos `MsgFinalDecision(approved: false, reason: "Límite local excedido")`.
   Así evitamos que una tarjeta queme gasto infinito aprovechando la desconexión.

### Caso 5: Recuperación cuando vuelve la conexión (vuelta a ONLINE)
1. La Oreja detecta reconexión y le manda `MsgConnectionRestored` al actor Estación.
2. La Estación pone `is_online = true`, limpia `current_offline_session_spent` (empieza una nueva sesión).
3. Empieza a drenar `offline_buffer`: por cada venta manda `MsgReportOfflineSale` al subservidor y espera un ACK (`MsgSyncAck`) antes de borrar esa venta del buffer local.
4. Al mismo tiempo, puede recibir `cache_data` nuevos para las tarjetas afectadas, refrescando la `card_cache`.
   Esto garantiza consistencia eventual sin perder ventas aunque la conexión vuelva y se vuelva a caer durante la sincronización.


## Subservidor (Coordinador Regional)
### Finalidad general
El **Subservidor** o **Coordinador Regional** representa un nodo intermedio entre un grupo de estaciones cercanas y el servidor central.
Su principal función es **agrupar** y **consolidar** la información de ventas de las estaciones que coordina, validando límites y reportando datos al servidor central de forma periódica o por umbral.

También **reduce el tráfico de red**, actuando como un filtro local: sólo reenvía información consolidada o ventas de alto riesgo, en lugar de cada transacción individual.
Además, cada subservidor implementa un mecanismo de **elección de líder (algoritmo Bully)**, de modo que si el líder actual de una región cae, otro nodo candidato (tendrá dos réplicas) pueda asumir automáticamente la coordinación, manteniendo disponibilidad y continuidad del servicio.

En su funcionamiento cotidiano, cumple múltiples tareas:
- **Atiende estaciones online**, procesando en tiempo real las solicitudes de carga (`MsgPaymentRequest`).
- **Gestiona riesgo** mediante los valores `soft_limit` y `hard_limit`:
    - Las ventas dentro de la “Zona Segura” (por debajo del `soft_limit`) se aprueban localmente.
    - Las ventas en la “Zona de Riesgo” (entre `soft_limit` y `hard_limit`) requieren confirmación sincrónica del servidor central.
    - Las que superan el `hard_limit` son rechazadas directamente.
- **Minimiza mensajes** implementando un sistema de **bulk híbrido**:
    - **Bulk por umbral de gasto**: si el total no reportado de una tarjeta supera un valor umbral (por ejemplo, $500), se envía un `MsgReportBulk` inmediato al servidor central para cerrar la ventana de riesgo.
    - **Bulk por timeout**: cada cierto intervalo (por ejemplo, 1 minuto), se envía otro `MsgReportBulk` con los gastos restantes no reportados, garantizando la **consistencia eventual** del sistema.
- **Sincroniza ventas offline**, procesando `MsgReportOfflineSale` de las estaciones, verificando mediante `timestamp` e `id` que no existan duplicados (idempotencia).

La arquitectura del subservidor implementa el patrón Oreja/Cerebro en un modelo de puerto unificado, además de su rol como cliente:

Rol de Servidor Unificado (Oreja de Clasificación): Escucha en un único puerto TCP (ej. 7000). Este puerto acepta conexiones entrantes tanto de Estaciones como de otros Subservidores (pares para HA).

Task de Clasificación por Handshake: Por cada TcpStream aceptado, la "Oreja" lee un SubservidorHandshakeMsg inicial para identificar al cliente (Estacion o PeerSubservidor).
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub enum SubserverClientType {
    Station,
    PeerSubserver,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgHandshakeSubserver {
    pub client_type: SubserverClientType,
    pub id: u32,
}
```


Handlers por Conexión: Basado en el handshake, spawnea el actor Handler apropiado (un StationConnection para una estación, o un PeerConnection para un par) que gestionará el resto de la comunicación.

Rol de Cliente (para Servidor Central): Mantiene una conexión TCP persistente saliente hacia el puerto unificado del Servidor Central (ej. 8000). Apenas se conecta, envía un HandshakeMsg (el del Servidor Central) identificándose como ClientType::Subserver. La gestión de esta conexión se realiza por medio de un actor independiente (CentralConnection), que maneja el tráfico sin bloquear el RegionalCoordinator.

### Estado interno
```rust
#[derive(Clone, Debug)]
pub struct FullCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub company_global_limit_price: u64,
    pub soft_limit_price: u64,
    pub hard_limit_price: u64,
    pub last_known_global_spent: u64,
}

struct Subservidor {
    id: u32,
    central_server_addr: SocketAddr,
    map: HashMap<u32, (String, SocketAddr)>,
    card_cache: HashMap<usize, FullCardData>,
    unreported_spent: HashMap<usize, u64>, // gasto no reportado por tarjeta
    last_station_sale_timestamp: HashMap<u32, u64>, // idempotencia de sync offline
    is_leader: bool,
    pending_risk_checks: HashMap<(u32, u64), MsgPaymentRequest>, // (station_id, tid)
    leader_id: u32,
    active_stations: HashMap<u32, Addr<StationConnection>>, // orejas activas
    active_peers: HashMap<u32, Addr<PeerConnection>>,// orejas activas a otros subservidores
}
```
La estructura mantiene:
- Caché local de tarjetas (`card_cache`) con límites y consumos conocidos.
- Registro de gastos aún no reportados (`unreported_spent`) para enviar en bulk.
- Mapa de timestamps de ventas offline (`last_station_sale_timestamp`) para evitar duplicaciones.
- Seguimiento del líder actual y candidatos (`leader_id`, `is_leader`).
- Conjunto de estaciones conectadas (`active_stations`), gestionadas por actores `StationConnection`.

### Mensajes que recibe
**Desde Estación -> Subservidor**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgPaymentRequest {
    pub station_id: u32,
    pub card_id: usize,
    pub amount_price: u64,
    pub transaction_id: u64,
}
```
Cuando una estación solicita una venta:
1. Busca la tarjeta en la caché (`card_cache`).
2. Calcula el gasto estimado (suma del gasto global, el no reportado y el actual).
3. Si está por debajo del `soft_limit`, aprueba y acumula el monto en unreported_spent.
4. Si cae entre `soft_limit` y `hard_limit`, guarda la solicitud en `pending_risk_checks` y envía un `MsgBalanceCheckQuery` al servidor central.
5. Si excede el `hard_limit`, rechaza la venta.

```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgReportOfflineSale {
    pub station_id: u32,
    pub sale: OfflineSale,
}
```
Cuando una estación se reconecta y reporta ventas offline:
1. Compara el `timestamp` del reporte con `last_station_sale_timestamp` para garantizar idempotencia.
2. Si la venta es nueva, actualiza el timestamp, la suma a `unreported_spent` y responde con un `MsgSyncAck` (confirmando recepción y actualización de caché).

**Desde Servidor Central -> Subservidor**
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgGlobalCacheUpdate {
    pub card_id: usize,
    pub data: FullCardData,
}
```
Actualiza la caché local de la tarjeta (`card_cache`), refrescando límites y saldos.
```rust
#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct MsgBalanceCheckResponse {
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub approved: bool,
    pub reason: Option<String>,
    pub updated_cache_data: Option<FullCardData>,
}
```
Responde a consultas de riesgo.
El Subservidor busca la venta pendiente en `pending_risk_checks`, la elimina y notifica a la estación correspondiente con un `MsgPaymentResponse`.

**Desde otros Subservidores (coordinación de alta disponibilidad)**
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgElection(u32);

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgOk(u32);

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgCoordinator {
    pub leader_id: u32,
}
```
Mensajes internos del **algoritmo Bully**:
- Si el subservidor detecta la caída del líder, envía `MsgElection` a todos con ID mayor.
- Si no recibe respuesta, se autoproclama líder y envía `MsgCoordinator` a los demás y al servidor central.

**Heartbeats**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgPing { pub sender_id: u32 }

#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgPong { pub sender_id: u32 }
```
Los subservidores envían `Ping` periódicos y esperan `Pong` para detectar caídas de líderes o réplicas.

### Mensajes que envía
**A Estaciones**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgPaymentResponse {
    pub transaction_id: u64,
    pub card_id: usize,
    pub approved: bool,
    pub reason: Option<String>,
    pub cache_data: Option<StationCardCache>,
}
```
Devuelve la aprobación o rechazo de la venta, junto con la caché actualizada si hubo cambios.
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgSyncAck {
    pub card_id: usize,
    pub cache_data: Option<StationCardCache>,
}
```
Confirma la sincronización de ventas offline y permite a la estación vaciar su buffer local.

**Al Servidor Central**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgReportBulk {
    pub bulks: HashMap<usize, u64>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgBalanceCheckQuery {
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub amount_price: u64,
}
```
Envía reportes acumulados (`MsgReportBulk`) o consultas de validación (`MsgBalanceCheckQuery`) en zona de riesgo.

**A otros Subservidores**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgCoordinator { pub leader_id: u32 }
```
Informa la nueva elección de líder.

### Protocolos de transporte y de aplicación
- **Interno (Orejas <-> Cerebro)**: `actix` (mensajes internos entre `StationConnection` y `RegionalCoordinator`).
- **Estación <-> Subservidor**: TCP (mensajes serializados con `serde`), manejados por la Oreja de estación.
- **Subservidor <-> Servidor Central**: TCP persistente, canal único para reportes y consultas.
- **Subservidor <-> Subservidor**: TCP (mensajes de Bully y heartbeats).

En todos los casos se usa un framing binario (`len + payload`) y serialización `serde`.

### Casos de interés
### Caso 1 – Feliz (ONLINE, Zona Segura + Bulk por Umbral)
1. Recibe `MsgPaymentRequest(card=123, amount=1000, tid=1)`.
2. Calcula: `estimado = 2000 (last_known) + 400 (unreported) + 1000 (actual) = 3400`.
3. `soft_limit = 10000`. -> (3400 < 10000) -> aprueba.
4. Envía `MsgPaymentResponse(approved=true)` a la estación.
5. Actualiza `unreported_spent[123]=1400`.
6. Como `1400 >= THRESHOLD_REPORTE (1000)`, envía `MsgReportBulk({123:1400})` y resetea.

### Caso 2 – Feliz (ONLINE, Zona Segura + Bulk por Timeout)
1. Recibe un pago pequeño (100). `unreported_spent = 500 < 1000`.
2. No se dispara envío inmediato.
3. Tras 1 minuto, el timer de Actix (`ActMsgBulkTimeout`) dispara el envío.
4. Se envía `MsgReportBulk({123:500})` y se resetea el acumulado.

### Caso 3 – ONLINE (Zona de Riesgo)
1. Recibe `MsgPaymentRequest(card=123, amount=9000, tid=2, station=55)`.
2. Cae entre `soft_limit = 10000` y `hard_limit = 12000.`
3. Guarda `(55,2)` en `pending_risk_checks`, no responde aún.
4. Envía `MsgBalanceCheckQuery(card=123, tid=2)` al Central.
5. Cuando llega `MsgBalanceCheckResponse(approved=true)`, responde a la estación con `MsgPaymentResponse(approved=true)` y elimina el pendiente.

### Caso 4 – Sincronización Offline (Idempotencia)
1. Recibe `MsgReportOfflineSale(station=55, ts=12345)`.
2. `last_station_sale_timestamp[55] = 12300`.
3. `12345 > 12300` **->** venta nueva.
4. Actualiza timestamp, agrega al bulk y envía `MsgSyncAck`.

### Caso 5 – Alta Disponibilidad (Caída de Líder, Algoritmo Bully)
1. Subservidor (ID=99) deja de recibir pings del líder (ID=100).
2. El actor `PeerConnection` que gestiona la conexión hacia el líder detecta el fallo del `TcpStream` (ej. el `MsgPing` falla) y envía un mensaje `ActMsgLeaderFailed` al Cerebro.
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgLeaderFailed {
    pub leader_id: u32,
}
```
3. El Cerebro inicia elección: envía `MsgElection` a los subservidores con ID > 99.
4. No hay respuestas **->** se autoproclama líder (`is_leader = true`, `leader_id = 99`).
5. Envía `MsgCoordinator(leader_id = 99)` a los demás y al servidor central.
6. Las estaciones actualizan `subserver_addr` y se reconectan al nuevo líder.

Se elige el algoritmo bully para la elección **->** asumiendo el riesgo de **split-brain**.
El mensaje coordinator se enviará también al servidor central así sabe donde enviar mensajes.


## Servidor Central
### Finalidad general
El **Servidor Central** es el **cerebro** y la **fuente de verdad** del sistema. Mantiene los límites “oficiales” y la contabilidad global lo más actualizada posible.
Funciones clave:
- **Consolidación** de gastos: aplica los `MsgReportBulk` provenientes de subservidores.
- **Punto de control de riesgo**: decide ventas en **zona de riesgo** (responde `MsgBalanceCheckQuery`).
- **Interfaz de administración**: atiende consultas y **modificaciones de límites**.
- **Coordinador de exclusión mutua**: administra **locks** sobre recursos (empresa o tarjeta) para garantizar que solo un admin modifique cada recurso a la vez.
- **Topología**: recibe `MsgCoordinator` para enterarse de cambios de liderazgo regional y actualizar rutas.

**Arquitectura de Red (Oreja de identificación unificada):**
- **Oreja Unificada (único puerto, ej. :8000)**: un `TcpListener` acepta conexiones de **Admins** y **Subservidores** por el mismo puerto.
- **Task de identificación por conexión**: tras `accept()`, lee un `HandshakeMsg { client_type, id }` para clasificar el cliente.
- **Handlers por tipo**: según el handshake, crea un actor **AdminConnection** o **SubserverConnection**, y les cede el `TcpStream`.
- **Cerebro (ServidorCentral)**: actor principal con estado/lógica. Solo habla con los Handlers (no maneja sockets directamente).

### Estado interno
```rust
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;

#[derive(Clone, Debug)]
pub struct CentralCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub current_spent: u64,
    pub soft_limit: u64,
    pub hard_limit: u64,
}

#[derive(Clone, Debug)]
pub struct CentralCompanyData {
    pub global_limit_price: u64,
    pub current_global_spent: u64,
    pub cards_in_company: HashSet<usize>,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub enum LockedResource {
    Company(usize),
    Card(usize),
}

#[derive(Clone, Debug)]
pub struct LockRequest {
    pub admin_id: u32,
}

struct CentralServer {
    // Identidad y topología
    id: u32,
    map: HashMap<u32, (String, SocketAddr)>, // subservers/admins conocidos

    // Estado “oficial”
    all_companies: HashMap<usize, CentralCompanyData>,
    all_cards: HashMap<usize, CentralCardData>,

    // Conexiones activas
    active_subservers: HashMap<u32, Addr<SubserverConnection>>,
    active_admins: HashMap<u32, Addr<AdminConnection>>,

    // Exclusión mutua (locks a nivel aplicación)
    locked_resources: HashMap<LockedResource, u32>,          // recurso -> admin_id
    lock_wait_queue: HashMap<LockedResource, VecDeque<LockRequest>>, // cola FIFO
}
```
Notas de diseño:
- `all_cards` y `all_companies` son la **fuente de verdad**; los subservidores mantienen **cachés** derivadas.
- `locked_resources` + `lock_wait_queue` implementan una **sección crítica coordinada** y **justa (FIFO)** por recurso.
- `active_*` guardan las direcciones Actix de cada handler, para enviarles respuestas/eventos.

### Mensajes que recibe
**Subservidor -> Central**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgReportBulk {
    pub bulks: HashMap<usize, u64>, // card_id -> monto_a_sumar
}
```
Reacción: por cada `(card_id, delta)`:
1. `all_cards[card_id].current_spent += delta`;
2. `all_companies[company_id].current_global_spent += delta`;

```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgBalanceCheckQuery {
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub amount_price: u64,
}
```
**Reacción**: calcula si `current_spent + amount_price` viola `soft/hard`. Devuelve `MsgBalanceCheckResponse` con `approved` y, si cambió algo, `updated_cache_data`.

```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgCoordinator {
    pub leader_id: u32,
    pub region_nodes: Vec<u32>,
}
```
**Reacción**: actualiza la topología (quién es el líder regional) para futuras notificaciones o broadcasts.

**Admin -> Central (consulta y exclusión mutua)**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminRequestData {
    pub admin_id: u32,
    pub company_id: usize,
}
```
**Reacción**: arma y devuelve `MsgAdminDataResponse` (estado oficial de la compañía y sus tarjetas).

```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminRequestLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}
```
**Reacción**:
- Si `resource` no está bloqueado **->** **otorga lock** a `admin_id`, envía `MsgAdminLockGranted`.
- Si está bloqueado **->** encola `LockRequest{admin_id}` en `lock_wait_queue[resource]` y **responde denegado** o silencio (según política). Recomendación: enviar `MsgAdminLockDenied` con una razón amigable.

```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminUpdateLimit {
    pub admin_id: u32,
    pub resource: LockedResource,
    pub new_limit: u64,
}
```
**Reacción (sección crítica)**:
- Verifica que `locked_resources[resource] == admin_id`.
- Si **sí**: actualiza el límite en `all_cards` o `all_companies` según el recurso; **propaga** a subservidores con `MsgGlobalCacheUpdate` (las tarjetas afectadas) y responde `MsgAdminUpdateResponse { success: true }`.
- Si **no**: responde `MsgAdminUpdateResponse { success: false, reason: Some("Lock no otorgado") }`.

```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminReleaseLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}
```
**Reacción (liberación & próxima espera)**:
- Si el lock es del `admin_id`, libera `locked_resources[resource]`.
- Si hay espera en `lock_wait_queue[resource]`, **asigna lock** al **primer** admin de la cola (FIFO) y le envía `MsgAdminLockGranted`.

**Handshake (común a Admin/Subserver)**
```rust
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum CentralClientType {
    Admin,
    Subserver,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct CentralServerHandshakeMsg {
    pub client_type: CentralClientType,
    pub id: u32,
}
```
**Reacción**: el **Task de identificación** crea el handler correspondiente y registra la sesión en `active_admins` o `active_subservers`.


### Mensajes que envía
**Central -> Subservidor**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgBalanceCheckResponse {
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub approved: bool,
    pub reason: Option<String>,
    pub updated_cache_data: Option<FullCardData>,
}
```
Resuelve **zona de riesgo**. Puede adjuntar `updated_cache_data` para refrescar la caché regional.
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgGlobalCacheUpdate {
    pub card_id: usize,
    pub data: FullCardData,
}
```
Notifica cambios de límites/saldo **oficial** para que los subservidores mantengan su caché al día.

**Central -> Admin**
```rust
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminLockGranted {
    pub resource: LockedResource,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}
```
Respuestas para **consulta, locks** y **actualizaciones** de límites.


### Protocolos de transporte y de aplicación
- **Interno (Oreja <-> Cerebro): Actix** (mensajes internos). La oreja nunca toca la lógica; el Cerebro nunca toca sockets.
- **Central <-> Subservidor: TCP** persistente (bidireccional) con serialización `serde` y framing **binario** (`len + payload`).
- **Central <-> Admin: TCP** (mismo puerto que Subservidor, discriminado por Handshake).


### Casos de interés
### Caso 1 — Bulk aplicado con éxito (feliz)
1. Llega `MsgReportBulk({ card_42: 1400, card_7: 300 })`.
2. Actualiza `all_cards[*].current_spent` y `all_companies[*].current_global_spent`.
3. Si alguna tarjeta queda cerca de `soft/hard`, opcionalmente envía `MsgGlobalCacheUpdate` a subservidores de esa región.

### Caso 2 — Zona de riesgo aprobada (feliz)
1. Llega `MsgBalanceCheckQuery(card=123, amount=9_000, tid=2, station=55)`.
2. Calcula con estado **oficial**: no supera `hard_limit`.
3. Envía `MsgBalanceCheckResponse(approved=true, updated_cache_data=Some(...))`.
4. El subservidor responde a la estación; la venta queda luego consolidada por bulk.

### Caso 3 — Exclusión mutua correcta (feliz)
1. Admin A pide `MsgAdminRequestLock{ resource=Company(77) }`: concedido.
2. Admin B pide lock sobre **el mismo** recurso: se encola.
3. Admin A hace `MsgAdminUpdateLimit` **->** `success=true`.
4. Admin A hace `MsgAdminReleaseLock` **->** se asigna automáticamente a B y se envía `MsgAdminLockGranted` a B.

### Caso 4 — Intento de modificación sin lock (error controlado)
1. Admin C envía `MsgAdminUpdateLimit` sobre `Card(123)` sin tener lock.
2. Respuesta: `MsgAdminUpdateResponse { success: false, reason: Some("Lock no otorgado") }`.

### Caso 5 — Reconexión/rotación de líder regional (robustez)
1. Llega `MsgCoordinator { leader_id=99, region_nodes=[...] }`.
2. El Central actualiza su mapa de rutas: futuros `MsgGlobalCacheUpdate` a esa región se envían al nuevo líder.
3. Si llegaran bulks desde el líder viejo en “cola de red”, el Central puede aceptarlos (idempotencia basada en tiempos/ids) o marcarlos para revisión según política.

### Caso 6 — Caída de Admin o Subservidor (resiliencia)
- Si un **Admin** se desconecta con locks activos: liberar lock y **desencolar** al siguiente (para no deadlockear la administración).
- Si un **Subservidor** se desconecta: se sigue consolidando con los restantes; cuando vuelva, puede recibir `MsgGlobalCacheUpdate` para alinearse y retomar bulks.


## Administrador
### Finalidad general
El **Administrador** representa al usuario humano que interactúa con el sistema para **consultar información de empresas, visualizar límites y gastos, y modificar límites de consumo** de una empresa o tarjeta en particular.
Es la **única entidad cliente de usuario final** del sistema, y su comunicación es exclusivamente con el **Servidor Central**, que actúa como fuente de verdad y coordinador de exclusión mutua.
El Administrador no interactúa directamente con estaciones ni subservidores: todas sus operaciones -> consultas, bloqueos, actualizaciones se canalizan a través del Servidor Central, que valida y distribuye los cambios a los nodos correspondientes.

El Administrador aplica el patrón **“Oreja/Cerebro”** (también llamado **“Cerebro/Conector”** desde el punto de vista del cliente):
- **Cerebro (Actor Administrador)**: el actor principal de Actix, que mantiene el estado local (qué compañía está viendo, si posee un lock activo, etc.). Este actor también procesa los comandos del usuario (por ejemplo: “ver empresa 77”, “set-limit tarjeta 123 **->** 50000”).
- **Conector (Actor ConnectionHandler)**: actor secundario que mantiene el **TcpStream persistente** con el Servidor Central. Su tarea es únicamente de red:
    - Enviar mensajes Actix del Cerebro hacia el servidor (ej. `MsgSendUpdateLimit`).
    - Escuchar el stream TCP, deserializar mensajes del servidor (ej. `MsgAdminLockGranted`), y reenviarlos como mensajes Actix al Cerebro.

### Estado interno
```rust
#[derive(Debug, Clone, PartialEq)]
pub enum AdminLockState {
    Idle,
    WaitingForLock(LockedResource), // esperando respuesta
    HasLock(LockedResource),        // lock obtenido
}

struct Administrador {
    id: u32,
    company_id: usize,                          // empresa actual en visualización
    server_connection: Addr<ConnectionHandler>, // enlace TCP persistente
    lock_state: AdminLockState,                 // estado de bloqueo actual
    display_data: Option<MsgAdminDataResponse>, // datos mostrados en UI
}

struct ConnectionHandler {
    cerebro_addr: Addr<Administrador>, // referencia al actor principal
}
```
**Descripción de los campos principales:**
- `id`: identificador único del administrador.
- `company_id`: identifica la empresa que está gestionando.
- `server_connection`: dirección Actix del actor que maneja la conexión TCP (el conector).
- `lock_state`: representa si el admin no tiene lock (`Idle`), está esperando (WaitingForLock) o lo posee (HasLock).
- `display_data`: guarda los datos de la última consulta (`MsgAdminDataResponse`) para mostrar información en tiempo real.
- `ConnectionHandler`: actúa como “oreja” de red, enlazado al `Administrador`.


### Mensajes que recibe
**Mensajes del Conector -> Cerebro (red -> lógica/UI):**

Estos mensajes se originan cuando el `ConnectionHandler` recibe datos del Servidor Central por TCP, los deserializa y los transforma en mensajes Actix internos.
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedLockGranted {
    pub resource: LockedResource,
}
```
- **Reacción**: cambia el estado a `HasLock(resource)` y notifica visualmente al usuario que puede modificar límites.

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}
```
- **Reacción**: vuelve a `Idle` y muestra el motivo del rechazo (por ejemplo: “recurso ocupado por otro administrador”).

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}
```
- **Reacción**: si `success` es `true`, confirma la actualización y vuelve a `Idle` (liberando el lock). Si falla, muestra el motivo.

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
}
```
- **Reacción**: guarda los datos recibidos en `display_data` y actualiza la interfaz o la consola con la información de la empresa y tarjetas.

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgServerDisconnected;
```
- **Reacción**: indica que se perdió la conexión TCP. El actor pasa a un estado de “desconectado” y podría intentar reconectar o finalizar la sesión.


### Mensajes que envía
**Mensajes del Cerebro -> Conector (UI -> red)**:

Estos mensajes se envían cuando el usuario ejecuta un comando en la interfaz o consola del administrador.
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendRequestData;
```
- **Acción**: solicita al Servidor Central los datos de la empresa actual (`MsgAdminRequestData`).

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendRequestLock {
    pub resource: LockedResource,
}
```
- **Acción**: pide al servidor un lock sobre un recurso (empresa o tarjeta).
- **Estado**: pasa a `WaitingForLock(resource)` hasta recibir `MsgReceivedLockGranted` o `MsgReceivedLockDenied`.

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendUpdateLimit {
    pub resource: LockedResource,
    pub new_limit: u64,
}
```
- **Acción**: envía la actualización de límite de gasto.
- **Condición**: solo puede hacerlo si `lock_state == HasLock(resource)`.

```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendReleaseLock {
    pub resource: LockedResource,
}
```
- **Acción**: libera un lock activo y vuelve a `Idle`.


### Protocolos de transporte y de aplicación
- **Administrador <-> Servidor Central**: conexión **TCP persistente** (cliente–servidor) en el puerto unificado (ej. 8000).
    - Serialización binaria mediante `serde`.
    - Comunicación full-duplex: el conector escribe y lee del mismo socket.
- **Interno (Cerebro <-> Conector)**: mensajes **Actix** (no red, sino paso de mensajes dentro del mismo proceso).

### Casos de interés
### Caso 1 — Feliz (consulta y visualización)
1. El usuario ejecuta `ver empresa 77`.
2. El Cerebro envía `MsgSendRequestData` al Conector.
3. El Conector envía `MsgAdminRequestData` por TCP.
4. El Servidor Central responde con `MsgAdminDataResponse`.
5. El Conector lo transforma en `MsgReceivedDataResponse` y se lo pasa al Cerebro.
6. El Administrador actualiza `display_data` y muestra los límites actuales.

### Caso 2 — Feliz (bloqueo y actualización exitosa)
1. El usuario pide modificar un límite de tarjeta: `lock tarjeta 123`.
2. El Cerebro envía `MsgSendRequestLock(Card(123))` **->** cambia a `WaitingForLock`.
3. Llega `MsgReceivedLockGranted` **->** estado pasa a `HasLock(Card(123))`.
4. El usuario ejecuta `set-limit tarjeta 123 50000`.
5. Se envía `MsgSendUpdateLimit(Card(123), 50000)` al Conector **->** TCP al Servidor Central.
6. El Servidor Central valida, actualiza, y devuelve `MsgAdminUpdateResponse(success=true)`.
7. Llega `MsgReceivedUpdateResponse(success=true)` **->** confirma en consola y libera el lock.

### Caso 3 — Error (intento de update sin lock)
1. El usuario intenta cambiar un límite sin haber bloqueado previamente.
2. El Servidor Central responde con `MsgAdminUpdateResponse(success=false, reason="Lock no otorgado")`.
3. El Cerebro muestra el mensaje de error y mantiene el estado `Idle`.

### Caso 4 — Competencia entre administradores (espera por lock)
1. Admin A solicita lock sobre `Company(77)` **->** concedido.
2. Admin B solicita el mismo lock **->** recibe `MsgReceivedLockDenied("recurso en uso")`.
3. Admin B queda libre (`Idle`) hasta que A libere.
4. Cuando A libera el lock, el Servidor Central notifica a B con `MsgAdminLockGranted`.

```mermaid
sequenceDiagram
  participant Admin as Administrador
  participant Central as Servidor Central

  Admin->>Central: MsgAdminRequestLock(Card(123))
  alt recurso libre
    Central-->>Admin: MsgAdminLockGranted(Card(123))
    Admin->>Central: MsgAdminUpdateLimit(Card(123), new_limit)
    Central-->>Admin: MsgAdminUpdateResponse(success=true)
    Admin->>Central: MsgAdminReleaseLock(Card(123))
  else recurso ocupado
    Central-->>Admin: MsgAdminLockDenied(reason="en uso")
  end
```

---

# Diagramas de procesos y threads
*Suponiendo puertos arbitrarios*
![Texto alternativo](diagrama1.png)

## Elección de líder (Bully)
```mermaid
sequenceDiagram
  participant SS_old as Subserver (Líder viejo)
  participant SS99 as Subserver ID 99 (Réplica)
  participant SS98 as Subserver ID 98 (Réplica)
  participant Central as Servidor Central

  Note over SS_old: Falla líder (no responde PONG)
  SS99->>SS_old: Ping (timeout)
  SS99->>SS98: MsgElection(99)
  Note over SS99: No hay IDs mayores vivos → se proclama
  SS99->>SS98: MsgCoordinator(leader_id=99)
  SS99->>Central: MsgCoordinator(leader_id=99, region_nodes=[...])
  Note over SS98: Actualiza leader_id y reencamina estaciones

```

---

# Cambios desde la Primera Entrega

Esta sección documenta las modificaciones, mejoras y adiciones realizadas al sistema YPFruta entre la primera entrega (diseño inicial) y la segunda entrega (implementación completa).

## 1. Arquitectura del Servidor Central: De Nodo Único a Clúster con Alta Disponibilidad

### Cambio Principal
En el diseño inicial, se contemplaba un **servidor central único** como fuente de verdad. En la implementación final, se evolucionó hacia un **clúster de servidores centrales con replicación y elección de líder mediante el algoritmo Bully**.

### Justificación
- **Punto único de falla eliminado**: El servidor central original representaba un SPOF (Single Point of Failure) crítico. Si caía, todo el sistema quedaba sin capacidad de procesar pagos en zona de riesgo ni actualizaciones administrativas.
- **Alta disponibilidad (HA)**: Con el clúster, si el líder actual falla, otro nodo asume automáticamente sin intervención manual.
- **Consistencia de diseño**: Los coordinadores regionales ya implementaban Bully para HA. Aplicar el mismo patrón al servidor central mantiene coherencia arquitectónica.

### Implementación
- **Topología**: 3 nodos de servidor central (IDs configurables, ej. 1, 2, 3) en `central_server_mapa.json`.
- **Algoritmo Bully entre Centrales**: Conexiones P2P entre todos los nodos con heartbeats (ping/pong cada 10s, timeout 15s).
- **Replicación de Estado**:
  - Al asumir liderazgo, el nuevo líder envía un `FullSnapshot` con todo el estado (empresas, tarjetas, locks) a los followers.
  - Cada mutación (creación de tarjeta/empresa, actualización de límites, concesión/liberación de locks) se replica incrementalmente con mensajes versionados (`ApplyBulkSpend`, `ApplyCardCreate`, etc.).
  - Los followers aplican las mutaciones en orden, manteniendo consistencia eventual.
- **Redirección de Clientes**:
  - Si un admin o coordinador envía un mensaje a un follower (no-líder), este responde `NotLeader { leader_id, leader_addr }`.
  - Los clientes mantienen **conexiones dedicadas a todos los centrales** (no solo al líder), permitiendo failover instantáneo al recibir `NewLeader` o `NotLeader`.
- **Broadcast de Liderazgo**: Al elegirse un nuevo líder, este envía `NewLeader` o `LeaderChanged` a todos los coordinadores y admins conectados (tanto a él como a los followers).

---

## 2. Coordinadores Regionales: Conexiones Múltiples al Clúster Central

### Cambio Principal
En el diseño inicial, cada coordinador regional mantenía **una única conexión TCP** hacia un servidor central conocido. En la implementación final, cada coordinador mantiene **conexiones dedicadas hacia todos los nodos del clúster central**, identificando dinámicamente cuál es el líder actual.

### Justificación
- **Reducción de latencia en failover**: Al mantener conexiones pre-establecidas con todos los centrales, el coordinador puede cambiar de líder sin necesidad de establecer un nuevo TcpStream (solo actualiza `current_leader_id`).
- **Resiliencia**: Si la conexión al líder cae pero el líder sigue vivo, el coordinador puede detectarlo rápidamente por timeout y consultar a otro nodo.

### Implementación
- **Launch Dedicated Connector**: Por cada servidor central en el mapa, se lanza un task `launch_dedicated_central_connector(coord_id, central_id, addr, cerebro_addr, rx)` que mantiene un canal `mpsc` exclusivo.
- **Enrutamiento por Líder**: El cerebro del coordinador (`RegionalCoordinator`) tiene un campo `current_leader_id: Option<usize>`. Todos los mensajes críticos (bulk, balance check) se envían al canal del líder actual.
- **Actualización Dinámica**: Al recibir `NotLeader` o `NewLeader`, se actualiza `current_leader_id` y los mensajes subsiguientes se enrutan al nuevo líder.
- **Retry Automático**: Si falla el envío (canal lleno o cerrado), se reintenta automáticamente con el mecanismo de timeout/reintentos.

---

## 3. Administrador: Sistema de Reintentos Automáticos y Timeout

### Cambio Principal
El diseño inicial contemplaba que el administrador enviara comandos y esperara respuesta sincrónica. En la implementación final, se agregó un **sistema de timeout con reintentos automáticos** para comandos pendientes.

### Justificación
- **Transparencia ante cambios de líder**: Si el admin envía un comando justo cuando el líder central cae, el comando puede perderse en tránsito. El sistema de reintentos garantiza que el comando se reenvíe al nuevo líder automáticamente.
- **Mejor experiencia de usuario**: El administrador no necesita reescribir el comando si hubo una desconexión temporal o cambio de líder.

### Implementación
- **Estado Pendiente**: Campos `pending_command: Option<AdminToCentralMsg>` y `command_sent_at: Option<Instant>` en el actor `Administrator`.
- **Timeout Programado**: Al enviar un comando, se programa un `ActMsgAdminCommandTimeout` con `schedule_command_timeout(ctx)` (ej. 10 segundos).
- **Lógica de Reintentos**: Si el timeout se dispara y no se recibió respuesta, se vuelve a llamar a `send_to_leader(pending_command)`, que ahora puede usar el `current_leader_id` actualizado.
- **Limpieza**: Cuando llega la respuesta (`MsgReceivedUpdateResponse`, `MsgReceivedLockGranted`, etc.), se limpia `pending_command` y `command_sent_at`.

---

## 4. Estación: Persistencia Offline con Actor OfflineStorage

### Cambio Principal
En el diseño inicial, se mencionaba un "buffer offline" genérico. En la implementación final, se creó un **actor dedicado `OfflineStorage`** que maneja toda la persistencia en disco de ventas offline mediante archivos JSON.

### Justificación
- **Separación de responsabilidades**: La lógica de red y aprobación de ventas (Station) se separa de la persistencia (OfflineStorage), siguiendo el modelo de actores.
- **Durabilidad garantizada**: Las ventas se escriben en disco inmediatamente (append-only JSON lines) antes de responder al surtidor, evitando pérdida de datos ante crashes del proceso.
- **Idempotencia en sincronización**: Se mantiene un `batch_id` incremental en un archivo de estado separado (`station_state_{id}.json`), permitiendo detectar reenvíos duplicados.

### Implementación
- **Actor OfflineStorage**: Mensajes `MsgAppendSale`, `MsgLoadAll`, `MsgLoadBatchId`, `MsgSaveBatchId`, `MsgUpdateStorage`.
- **Archivos Persistidos**:
  - `offline_sales_station_{id}.json`: Una línea JSON por venta (append-only).
  - `station_state_{id}.json`: Contiene el último `batch_id` sincronizado.
- **Sincronización Post-Reconexión**:
  - Al volver online, la estación carga todas las ventas pendientes (`MsgLoadAll`) y las envía todas juntas en un único lote al coordinador con `MsgReportOfflineSalesBulk`.
  - Espera un único `MsgOfflineAck` para el lote completo (`batch_id`) antes de actualizar el estado en disco y eliminar las ventas procesadas.
  - Si la conexión se vuelve a caer a mitad de sincronización, las ventas no confirmadas permanecen en disco para el siguiente intento.

---

## 5. Coordinador Regional: Retry con Backoff para Notificación de Estaciones

### Cambio Principal
En el diseño inicial, cuando un coordinador se convertía en líder, simplemente "notificaba a las estaciones". En la implementación final, se agregó un **sistema robusto de reintentos con backoff exponencial** para estaciones que no responden.

### Justificación
- **Estaciones transitorias**: Una estación puede estar temporalmente caída o en proceso de reinicio cuando el coordinador asume liderazgo. Sin reintentos, esa estación nunca se enteraría del nuevo líder.
- **Fairness en reconexión**: Con backoff (5s, 10s, 20s, 30s, 60s máximo), se evita saturar la red con reintentos agresivos mientras se permite reconexión eventual.

### Implementación
- **Estructura `StationNotificationRetry`**: Campos `station_id`, `station_addr`, `retry_count`, `last_attempt`.
- **Función `next_delay()`**: Calcula el delay según `retry_count` (5s → 10s → 20s → 30s → 60s).
- **Función `should_retry()`**: Verifica si ya pasó el tiempo suficiente desde el último intento.
- **Actor Messages**:
  - `ActMsgRegisterFailedNotifications`: Agrega estaciones fallidas a la cola `pending_station_notifications`.
  - `ActMsgRetryNotifyStations`: Cada segundo, revisa la cola, intenta notificar a las que cumplan `should_retry()`.
  - `ActMsgAddRetries`: Vuelve a encolar estaciones que fallaron en el intento actual.
- **Heartbeat Periódico**: Un mensaje `ActMsgPeriodicStationCheck` (cada 10s) detecta estaciones que se desconectaron después de la elección y las agrega a la cola de reintentos.

---

## 6. Servidor Central: Persistencia con Event Sourcing

### Cambio Principal
El diseño inicial mencionaba "base de datos simulada". En la implementación final, se creó un **actor `CentralDatabase`** con event sourcing completo usando JSONL (JSON Lines) append-only.

### Justificación
- **Auditoría completa**: Cada evento (creación de empresa/tarjeta, actualización de límites, actualización de saldos) queda registrado en orden cronológico.
- **Recuperación ante crashes**: Al iniciar, el servidor central reconstruye su estado completo aplicando todos los eventos del archivo.
- **Simplicidad**: JSONL es fácil de debuggear (cada línea es un JSON legible), no requiere dependencias externas (no SQLite, no Postgres), y soporta escrituras concurrentes atómicas (cada `writeln!` es una operación del sistema operativo).

### Implementación
- **Actor CentralDatabase**: Mensajes `MsgPersistEvent`, `MsgLoadDbState`, `MsgOverwriteDb`.
- **Archivo**: `central_db_{server_id}.jsonl` (ej. `central_db_1.jsonl`, `central_db_2.jsonl`, `central_db_3.jsonl` para clúster de 3 nodos).
- **Eventos Soportados**:
  - `CompanyCreated { id, limit }`
  - `CardCreated { id, company_id, limit }`
  - `CompanyLimitUpdated { id, new_limit }`
  - `CardLimitUpdated { id, new_limit }`
  - `BalanceUpdated { card_id, amount }`
  - `BalanceReverted { card_id, amount }` (para rollbacks, aunque no se usa actualmente)
- **Startup Sequence**:
  1. El `CentralServer::started()` envía `MsgLoadDbState` al `CentralDatabase`.
  2. La database lee el archivo línea por línea, aplicando eventos en orden (`apply_event_in_memory`).
  3. Retorna el estado reconstruido (`(companies, cards)`).
  4. El servidor asigna ese estado a `self.all_companies` y `self.all_cards`.
  5. **Solo después** de cargar datos, se lanzan los servicios de red (`launch_network_services`).

### Compactación (Opcional)
- La función `overwrite_db` permite reescribir el archivo desde cero con el estado actual en memoria, útil para compactar el log tras muchas operaciones.

---

## 7. Tests de Integración: Reconexión Automática

### Cambio Principal
Se agregó un archivo completo de tests de integración (`tests/integration_reconnect.rs`) para verificar comportamiento ante cambios de líder.

### Pruebas Implementadas
1. **`admin_auto_reconnects_to_new_leader`**:
   - Lanza un clúster de 2 centrales (IDs 4 y 12).
   - Lanza un admin que se conecta a ambos.
   - Espera elección Bully (7s).
   - Verifica que el admin se registró en el líder (polling con `ActMsgQueryHasAdmin`).

2. **`coordinator_auto_reconnects_to_new_leader`**:
   - Similar, pero con un coordinador regional (ID 301).
   - Verifica que se registró como subservidor en el líder con `ActMsgQueryHasSubserver`.

### Justificación
- **Validación de HA**: Estas pruebas demuestran que el mecanismo de reconexión funciona en un entorno real con múltiples nodos.
- **Regression testing**: Si se rompe la lógica de `ensure_connection_to_leader` o el broadcast de `NewLeader`, estos tests fallarán.

---

## 8. Mejoras Menores y Ajustes de Implementación

### 8.1. Umbral de Broadcast en Coordinador
- **Diseño inicial**: Se mencionaba bulk por umbral sin especificar un valor.
- **Implementación final**: `BULK_MIN_AMOUNT = 2000` (pesos) y broadcast de caché a estaciones cuando el acumulador supera `STATION_BROADCAST_THRESHOLD = 5000`.
- **Justificación**: Balance entre frescura de datos y tráfico de red.

### 8.2. Timeout de ACK para Bulks
- **Implementación**: `BULK_ACK_TIMEOUT_SECS = 30`. Si no llega ACK del central, el bulk se reinyecta en `unreported_spent` para reintento.
- **Justificación**: Garantiza durabilidad de reportes ante fallas transitorias de red o caídas del líder durante el procesamiento.

### 8.3. Métricas de Cambio para Broadcast Selectivo
- En lugar de broadcastear siempre todas las tarjetas, el coordinador y el central usan un "acumulador de cambios" (suma de deltas de límites y gastos).
- Solo cuando el acumulador supera un umbral (`STATION_BROADCAST_THRESHOLD` o `CENTRAL_BROADCAST_THRESHOLD`), se envía un `GlobalCacheBulkUpdate`.
- **Beneficio**: Reduce broadcasts innecesarios cuando los cambios son pequeños.

### 8.4. Reconexión Notify en Estación
- **Campo**: `reconnect_notify: Arc<Notify>` (de Tokio).
- **Uso**: Cuando la estación recibe `MsgUpdateSubserverAddr` (nuevo líder regional), llama `reconnect_notify.notify_one()`, lo que despierta al task `launch_station_ear` para reconectarse inmediatamente.
- **Beneficio**: Reconexión instantánea ante cambio de líder, sin esperar timeout de ping/pong.

---

## 9. Decisiones de Diseño No Implementadas o Modificadas

### 9.1. Vehículo como Actor Separado
- **Diseño inicial**: Se describió un actor `Vehicle` que vivía en el mismo proceso que la estación y ciclaba indefinidamente enviando `MsgClientArrived` a surtidores.
- **Implementación final**: Se simplificó a un **binario `vehicle_simulator`** que es un cliente TCP one-shot (conecta, envía una solicitud, recibe respuesta, termina).
- **Justificación**: Para pruebas es más práctico lanzar múltiples instancias de `vehicle_simulator` con diferentes parámetros (card_id, litros) desde scripts. El actor Vehicle descrito en el README queda como concepto teórico ilustrativo.

### 9.2. Split-Brain en Coordinadores Regionales
- **Riesgo asumido**: Si dos coordinadores se declaran líderes simultáneamente (partición de red), ambos podrían notificar al central y a estaciones.
- **Mitigación no implementada**: No se implementó resolución automática (ej. quorum, epoch numbers).
- **Estado actual**: Se asume que la topología de red local (estaciones–coordinadores) es suficientemente estable. En caso de split-brain, el operador humano debe intervenir reiniciando nodos.

### 9.3. Replicación Total de Locks en Clúster Central
- **Decisión**: Los locks (`locked_resources`) se replican en followers mediante `GrantLock` y `ReleaseLock`.
- **Limitación**: Si el líder cae con locks activos y el follower asume liderazgo, los locks se mantienen (están en el snapshot). Sin embargo, no hay timeouts automáticos de locks por inactividad del admin.
- **Estado actual**: Se espera que los admins liberen locks explícitamente. Si un admin se desconecta (detectado por cierre de TcpStream), se liberan automáticamente sus locks en `ActMsgAdminDisconnected`.

---

# Instrucciones de Ejecución

Esta sección proporciona los pasos necesarios para compilar, ejecutar y probar el sistema YPFruta en un entorno local.

## Compilación del Proyecto

### 1. Compilación en Modo Debug (desarrollo)
```bash
cargo build
```
Esto genera los binarios en `target/debug/`:
- `central_server`
- `regional_coord`
- `station`
- `admin`
- `vehicle_simulator`

### 2. Compilación en Modo Release (optimizado)
```bash
cargo build --release
```
Esto genera los binarios en `target/release/` con optimizaciones completas (recomendado para pruebas de performance o simulaciones grandes).

### 3. Verificación de Código
```bash
# Linting (recomendado antes de commit)
cargo clippy

# Formateo automático
cargo fmt

# Ejecución de tests unitarios
cargo test

# Ejecución de tests de integración
cargo test --test integration_reconnect
```

---

## Configuración del Sistema

El sistema utiliza archivos JSON para configurar la topología de nodos. Los archivos principales están en la raíz del proyecto:

### Archivos de Configuración Disponibles

1. **`central_server_mapa.json`**: Define el clúster de servidores centrales.
   ```json
   [
     { "id": 1, "role": "central_server", "ip": "127.0.0.1", "port": 8001 },
     { "id": 2, "role": "central_server", "ip": "127.0.0.1", "port": 8002 },
     { "id": 3, "role": "central_server", "ip": "127.0.0.1", "port": 8003 }
   ]
   ```

2. **`subserver_region{1,2,3}.json`**: Configuran coordinadores regionales y estaciones por región.

3. **`station_region{1,2,3}.json`**: Configuran estaciones y sus coordinadores asociados.

4. **`mapa.json`**: Configuración genérica (puede usarse para pruebas simples).

### Personalización
Para agregar más nodos o cambiar puertos:
1. Edita el archivo JSON correspondiente.
2. Asegúrate de que los IDs sean únicos.
3. Usa puertos libres (verifica con `netstat -tuln | grep <puerto>`).

---

## Ejecución Manual (Paso a Paso)

### 1. Lanzar el Clúster de Servidores Centrales

Abre **3 terminales** diferentes y ejecuta:

```bash
# Terminal 1: Servidor Central ID 1
cargo run --release --bin central_server 1

# Terminal 2: Servidor Central ID 2
cargo run --release --bin central_server 2

# Terminal 3: Servidor Central ID 3
cargo run --release --bin central_server 3
```

**Salida esperada:**
```
[Central 1]: Iniciando...
[Central 1] Recuperando estado de disco...
[DB 1] Iniciando con base de datos vacía.
[Central 1] Estado cargado: 0 Comps, 0 Cards.
[Central 1] Lanzando servidor unificado en 127.0.0.1:8001...
[Central 1] Iniciando tarea de conexión P2P a central peer 2
...
[Central 3] Me convierto en LÍDER del cluster.
```

El nodo con el **ID más alto** (3) se elegirá como líder inicial mediante Bully.

---

### 2. Lanzar Coordinadores Regionales (Región 1 como Ejemplo)

Abre **3 terminales** adicionales:

```bash
# Terminal 4: Coordinador Regional ID 11
cargo run --release --bin regional_coord 11 subserver_region1.json

# Terminal 5: Coordinador Regional ID 12
cargo run --release --bin regional_coord 12 subserver_region1.json

# Terminal 6: Coordinador Regional ID 13
cargo run --release --bin regional_coord 13 subserver_region1.json
```

**Salida esperada:**
```
[Coord. 11]: Iniciando...
[Coord. 11] (Cerebro): Creado
[Coordinador Regional 11] (Cerebro): Iniciado.
[Coord. 11] Escuchando en 127.0.0.1:7011
[Coord. 11] Conectando a Central 1 en 127.0.0.1:8001...
...
[Coord. 13] ¡Me convierto en LÍDER! Anunciando...
[Coord. 13] Notificando al Servidor Central...
```

El coordinador con **ID más alto** (13) se proclamará líder regional.

---

### 3. Lanzar Estaciones

```bash
# Terminal 7: Estación ID 101
cargo run --release --bin station 101 station_region1.json
```

**Salida esperada:**
```
[Estación 101]: Iniciando...
[Estación 101]: Escuchará vehículos en 127.0.0.1:9101 y conectará al líder en 127.0.0.1:7013
[Estación 101]: Actor de Estación arrancado.
[Station 101] → Conectado a Subservidor en 127.0.0.1:7013
[Station 101] Handshake enviado como estación.
```

La estación se conecta automáticamente al coordinador líder (ID 13 en este ejemplo).

---

### 4. Lanzar Administrador

```bash
# Terminal 8: Admin ID 1 para compañía 1
cargo run --release --bin administrator 1 1
```

**Salida esperada:**
```
[Admin 1]: Iniciando para compañía 1...
[Admin 1]: Iniciando sistema...
[Admin 1]: Actor Cerebro (Administrator) iniciado.

--- Comandos disponibles ---
  create_company <company_id> <global_limit>
  create_card <card_id> <company_id> <limit>
  see
  lock_card <card_id>
  set_card <card_id> <new_limit>
  release_card <card_id>
  lock_company <company_id>
  set_company <company_id> <new_limit>
  release_company <company_id>
  exit
--------------------------------

>
```

#### Comandos de Ejemplo en el Admin

```bash
# Crear una compañía
> create_company 1 100000
ÉXITO: Compañía 1 creada con límite 100000.

# Crear tarjetas para esa compañía
> create_card 10 1 20000
ÉXITO: Tarjeta 10 creada para Compañía 1.

> create_card 11 1 15000
ÉXITO: Tarjeta 11 creada para Compañía 1.

# Ver datos de la compañía
> see
Datos de Compañía 1:
MsgAdminDataResponse {
    company_data: CentralCompanyData { global_limit_price: 100000, current_global_spent: 0, ... },
    cards_data: { 10: CentralCardData { ... }, 11: CentralCardData { ... } },
    warning: None
}

# Bloquear y modificar límite de una tarjeta
> lock_card 10
Lock OBTENIDO para: Card(10)

> set_card 10 25000
Límite actualizado EXITOSAMENTE para Card(10)

> release_card 10
```

---

### 5. Simular Vehículos (Clientes)

```bash
# Terminal 9: Vehículo con tarjeta 10, carga 50 litros en estación 101
cargo run --release --bin vehicle_simulator 101 10 50.0 station_region1.json
```

**Salida esperada:**
```
[Vehículo Tarj. 10] Conectando a Estación 101 en 127.0.0.1:9101...
[Vehículo Tarj. 10] Conectado.
[Vehículo Tarj. 10] Solicitud enviada, esperando respuesta...
[Vehículo Tarj. 10] Carga APROBADA.
```

**En el log de la estación (Terminal 7):**
```
[Station 101] Vehículo conectado.
[Station 101] Solicitud de venta: tarjeta 10, 50 litros @ 900.0 = $45000
[Station 101] ONLINE: Enviando solicitud al subservidor...
```

**En el log del coordinador (Terminal 6):**
```
[Coord. 13] Pago recibido de Estación 101: tarjeta 10, monto 45000
[Coord. 13] Evaluando pago localmente: total estimado 45000
[Coord. 13] Aprobado localmente (soft_limit: 16000 vs 45000 < hard_limit: 20000)
```

---

## Ejecución Automatizada con Script

Para facilitar pruebas, se incluye un script bash que lanza todo el sistema:

```bash
chmod +x run_simulation.sh
./run_simulation.sh
```

**Este script:**
1. Compila el proyecto en modo release.
2. Lanza los 3 servidores centrales en background.
3. Lanza los coordinadores regionales de las 3 regiones (9 nodos total).
4. Lanza estaciones de ejemplo.
5. Simula algunos vehículos.

---

## Pruebas y Validación

### 1. Tests Unitarios
```bash
cargo test --lib
```
Ejecuta todos los tests en los módulos:
- `src/station/pump.rs` (4 tests)
- `src/station/station.rs` (5 tests)
- `src/station/offline_storage.rs` (2 tests)
- `src/regional_coord/coordinator.rs` (3 tests)
- `src/central_server/server.rs` (4 tests)

### 2. Tests de Integración
```bash
cargo test --test integration_reconnect
```
Ejecuta:
- `admin_auto_reconnects_to_new_leader`
- `coordinator_auto_reconnects_to_new_leader`

### 3. Verificación Manual de Alta Disponibilidad

#### Prueba de Caída de Líder Central
1. Lanza el clúster completo (3 centrales, coordinadores, estaciones).
2. Identifica el líder central (busca "Me convierto en LÍDER" en los logs).
3. Mata ese proceso (`Ctrl+C` en su terminal o `kill -9 <PID>`).
4. **Observa:** Los otros 2 centrales detectan la caída (timeout de ping), inician elección Bully, el de mayor ID asume liderazgo.
5. **Verifica:** Los coordinadores y admins reciben `NewLeader` y redirigen automáticamente sus mensajes.

#### Prueba de Caída de Líder Regional
1. Lanza una región completa (3 coordinadores, estaciones).
2. Identifica el líder regional (busca "Me convierto en LÍDER" en los logs del coordinador con mayor ID).
3. Mata ese proceso.
4. **Observa:** Los otros 2 coordinadores detectan la caída, inician Bully, el de mayor ID restante asume liderazgo.
5. **Verifica:** Las estaciones reciben `MsgNewLeader` (puede requerir reintentos con backoff) y se reconectan al nuevo líder.

#### Prueba de Modo Offline en Estación
1. Con una estación funcionando normalmente, mata su coordinador regional líder (todos los coordinadores de esa región).
2. Simula un vehículo enviando una solicitud a esa estación.
3. **Observa:** La estación detecta pérdida de conexión (`MsgConnectionLost`), pasa a modo offline.
4. **Verifica:** La venta se aprueba localmente (según caché) y se guarda en `offline_sales_station_{id}.json`.
5. Reinicia el coordinador.
6. **Observa:** La estación se reconecta (`MsgConnectionRestored`), sincroniza ventas pendientes con `MsgReportOfflineSalesBulk`.

---

## Logs y Debugging

### Ubicación de Logs
- **Stdout**: Todos los actores imprimen a consola por defecto.
- **Archivos de Persistencia**:
  - `central_db_{id}.jsonl`: Event log del servidor central.
  - `offline_sales_station_{id}.json`: Ventas offline de estaciones.
  - `station_state_{id}.json`: Batch ID de estaciones.

### Nivel de Verbosidad
Los logs incluyen:
- **Eventos de red**: `"[Central 1] Nueva conexión entrante desde ..."`.
- **Decisiones de negocio**: `"[Coord. 13] Aprobado localmente"`.
- **Cambios de estado**: `"[Station 101] Modo OFFLINE activado"`.
- **Algoritmo Bully**: `"[Coord. 12] Iniciando elección Bully..."`, `"[Central 3] Me convierto en LÍDER"`.

---































