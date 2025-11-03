# TP 2 - PROGRAMACION CONCURRENTE
```
TP grupal: Arrustrados | Catedra Deymonnaz | 2c2025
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
- **La Oreja** es el componente encargado de escuchar conexiones de red mediante sockets TCP o UDP, es un task asíncrono (ej. tokio::spawn). Su única función es ser un "pasamanos":
  1. **Escuchar (Red -> Cerebro)**: Lee datos del TcpStream, los deserializa (JSON) y los envía al Cerebro (su Addr<Actor>) como un mensaje Actix.
  2. **Hablar (Cerebro -> Red)**: Recibe mensajes Actix del Cerebro, los serializa (JSON) y los escribe en el TcpStream.
 
## Estructura jerárquica del sistema
El sistema está compuesto por cinco niveles jerárquicos principales, cada uno representado por una entidad o conjunto de actores:
1. **Surtidor (Pump)**: Es el punto de entrada de una transacción.
  Vive dentro del mismo proceso que su estación.
  Su única función es recibir los datos de la venta y consultar a la estación si el pago debe aprobarse o rechazarse.
  Se comunica exclusivamente mediante mensajes Actix con su estación de servicio.

2. **Estación de Servicio (Station)**: Es el nodo de borde y la interfaz entre los surtidores y el subservidor regional.
  - En **modo online**, reenvía las solicitudes de pago hacia su subservidor y devuelve las respuestas a los surtidores.
  - En **modo offline**, valida las transacciones localmente usando una **caché de límites de tarjetas** y guarda las ventas en un **buffer offline** hasta recuperar la conexión.
  - Al reconectarse, sincroniza las ventas pendientes para mantener la consistencia eventual.
  - Su diseño permite que cada estación pueda operar de forma autónoma durante cortes de conectividad.

3. **Subservidor (Coordinador Regional, SubServer)**: Actúa como intermediario entre un conjunto de estaciones cercanas (es el líder de su grupo de estaciones) y el servidor central.
  - Recibe solicitudes de pago y valida los montos según umbrales (**soft y hard limit**).
  - Mantiene una caché regional de los límites y saldos de cada tarjeta y empresa.
  - Consolida los reportes de sus estaciones y los envía periódicamente al servidor central mediante un **modelo híbrido de “bulk por umbral” y “bulk por tiempo”**, minimizando el tráfico de red.
  - Participa en el **algoritmo Bully** para elección de líder ante fallas del coordinador actual.
  Su arquitectura de red dual (servidor para estaciones, cliente del servidor central) permite balancear disponibilidad y eficiencia.

4. **Servidor Central (Central Server)**: Es la fuente de verdad del sistema y el coordinador global.
  - Mantiene el estado completo de límites, gastos y bloqueos.
  - Consolida la información recibida de los subservidores.
  - Gestiona la **exclusión mutua centralizada**, garantizando que solo un administrador a la vez pueda modificar los límites de una misma empresa o tarjeta.
  - Atiende consultas y solicitudes de los administradores, enviando actualizaciones hacia los subservidores cuando se modifican límites o saldos.
  - Utiliza un único puerto de entrada con un **listener unificado**, que identifica dinámicamente si la conexión proviene de un subservidor o un administrador.

5. **Administrador (Administrator)**: Representa al usuario humano del sistema.
  - Se comunica exclusivamente con el servidor central mediante TCP persistente.
  - Puede consultar el estado de las cuentas y modificar límites, previa obtención de un **lock** sobre el recurso correspondiente (empresa o tarjeta).
  - Utiliza el mismo patrón de Oreja/Cerebro (en este caso **Cerebro/Conector**) para separar la lógica de interfaz de usuario y la comunicación de red.

## Flujo general de comunicación
```
                                                 Cliente (tarjeta) 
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
- **Payload (Framing)**: NDJSON (Newline Delimited JSON). Cada mensaje JSON se envía como una sola línea, terminado en un carácter **\n**.
- La **serialización** de los mensajes se realiza mediante **Serde**, utilizando un formato binario eficiente para minimizar el tráfico.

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

## Surtidor (Pump)
### Finalidad general
El Surtidor es el punto de entrada de una transacción de combustible. Representa físicamente la manguera/terminal donde un conductor pasa la tarjeta y pide cargar combustible. Su responsabilidad es tomar los datos de la venta (tarjeta, tipo de combustible, litros) y consultar a la Estación si la operación puede aprobarse o debe ser rechazada. No toma decisiones de límite ni de saldo: delega esa lógica en la Estación. Vive en el mismo proceso que la Estación y se comunica con ella mediante mensajes Actix.
### Estado interno
```rust
struct Surtidor {
    id: u32, 
    station_actor: Addr<Estacion>,// Dirección actix para comunicarse con la Estación
}
```
Este estado mínimo es suficiente: el surtidor sabe quién es (`id`) y sabe a qué Estación reporta (`station_actor`).
### Mensajes que recibe
```rust
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgFinalDecision {
    pub approved: bool,
    pub reason: Option<String>, // si fue rechazado, por qué
}
```
Origen: Estación -> Surtidor.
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
Destino: Surtidor -> Estación.
Cuándo se manda: cuando un cliente presenta la tarjeta e intenta iniciar una carga.
Propósito: pedir autorización de pago para `card_id` por `liters` litros del combustible `fuel`.

Fijate el detalle importante: el mensaje incluye `pump_addr`. Eso permite que la Estación responda a ese Surtidor en particular de manera asíncrona, incluso si hay varios surtidores pidiendo a la vez. Esto demuestra que estamos pensando concurrencia.
### Protocolos de transporte y de aplicación
- **Transporte**: la comunicación Surtidor <-> Estación es toda interna al proceso, usando el runtime de Actix; no se abre ningún socket ni se usa TCP/UDP.
- **Protocolo de aplicación**: mensajes (`MsgAskForSale`, `MsgFinalDecision`) son structs de Rust que implementan `actix::Message`.
Esto cumple con el modelo de actores de la materia: un actor procesa un mensaje a la vez, evitando condiciones de carrera dentro de su propio estado.
###Casos de interés
- Caso feliz:
  1. Cliente pasa la tarjeta.
  2. Surtidor envía `MsgAskForSale` a la Estación.
  3. La Estación consulta/decide.
  4. El Surtidor recibe `MsgFinalDecision { approved: true }`.
  5. Muestra “Venta aprobada” y libera el combustible.

- Caso rechazado:
  1. Cliente pasa la tarjeta.
  2. Surtidor envía `MsgAskForSale`.
  3. La Estación determina que la tarjeta no puede pagar (límite excedido, tarjeta inválida, etc.).
  4. El Surtidor recibe `MsgFinalDecision { approved: false, reason: Some("Límite superado") }`.
  5. Muestra “Venta rechazada” y no despacha combustible.

- Concurrencia / simultaneidad:
Si dos clientes distintos están usando dos surtidores distintos al mismo tiempo, cada Surtidor manda su propio `MsgAskForSale` con su propia `pump_addr`. Entonces la Estación puede manejar múltiples pedidos concurrentes y responder a cada uno sin mezclar aprobaciones. Esto es clave para el TP porque demuestra que el diseño contempla concurrencia real entre actores.

--
## Estación

---

# Comunicación y protocolos


---

# Herramientas de concurrencia distribuida


---

# Casos de interés globales (escenarios)


---

# Diagramas de procesos y threads


---

# Implementación mínima (PoC)


---

# Riesgos y trabajos futuros


---









