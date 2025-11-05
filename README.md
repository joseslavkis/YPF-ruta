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
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgReportOfflineSale {
    pub station_id: u32,
    pub sale: OfflineSale,
}
```
Se usa al salir del modo aislado. Se envía cada venta atrasada del `offline_buffer`, una por una, y se espera un ACK (`MsgSyncAck`) antes de borrar esa venta del buffer local para no perderla si la conexión se corta de nuevo a mitad de la sincronización.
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

```mermaid
flowchart LR
  subgraph StationProc["Estación (proceso)"]
    Pump1["Surtidor #1 (actor)"]
    Pump2["Surtidor #2 (actor)"]
    StationCore["Estación::Cerebro (actor)"]
    StationConn["Estación::Oreja (TCP→SS) (task)"]
    Pump1 --- StationCore
    Pump2 --- StationCore
    StationCore --- StationConn
  end

  subgraph SubserverProc["Subservidor (proceso)"]
    SSListener["Subserver::Listener 7000 (task)"]
    SSCore["RegionalCoordinator::Cerebro (actor)"]
    StationConnH["StationConnection (actor, N)"]
    PeerConnH["PeerConnection (actor, M)"]
    CentralConn["CentralConnection (actor, TCP→:8000)"]
    SSListener --> StationConnH
    SSListener --> PeerConnH
    SSCore --- StationConnH
    SSCore --- PeerConnH
    SSCore --- CentralConn
  end

  subgraph CentralProc["Servidor Central (proceso)"]
    CentralListener["Central::Listener 8000 (task)"]
    CentralCore["Central::Cerebro (actor)"]
    AdminH["AdminConnection (actor, N)"]
    SubserverH["SubserverConnection (actor, M)"]
    CentralListener --> AdminH
    CentralListener --> SubserverH
    CentralCore --- AdminH
    CentralCore --- SubserverH
  end

  subgraph AdminProc["Administrador (proceso)"]
    AdminCore["Admin::Cerebro (actor)"]
    AdminConn["ConnectionHandler (actor, TCP→:8000)"]
    AdminCore --- AdminConn
  end

  StationConn -- "TCP:7000" --> SSListener
  CentralConn -- "TCP:8000" --> CentralListener
  AdminConn -- "TCP:8000" --> CentralListener
```

---

























