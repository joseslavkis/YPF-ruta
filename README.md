# TP 2 - PROGRAMACION CONCURRENTE
```
TP grupal | Catedra Deymonnaz | 2c2025
```
# Datos de los alumnos
- **Nombre**: Joaquin Embon
- **Padrón**: 111292
- **Nombre**: Benjamin Castellano Bogdan
- **Padrón**: 111519
- **Nombre**: Jose Slavkis
- **Padrón**: 111365
- **Nombre**: Tobias Serpa
- **Padrón**: ???
---

# Introducción y objetivos
**YPFruta** es un sistema distribuido diseñado para centralizar y administrar el consumo de combustible de las flotas de una empresa. Cada **conductor** de la empresa tiene asociada una **tarjeta de carga** de combustible con posibles **límites** de gasto, y todas las compras realizadas con esas tarjetas se consolidan en una **única cuenta corporativa** que luego se factura de manera unificada a fin de mes. Esto permite a la empresa ver, en todo momento, tanto el gasto individual de cada vehículo o chofer como el gasto total acumulado de toda la flota, y también **configurar límites** de consumo globales o por tarjeta.

El sistema debe operar a escala nacional: existen aproximadamente **1600 estaciones** de servicio distribuidas por el país, y cada estación puede tener múltiples **surtidores** que aceptan tarjetas de la empresa. Algunas estaciones pueden quedarse **temporalmente sin conexión** a la red, pero aun así deben poder **autorizar** cargas de combustible y **registrar** las operaciones de manera local. Cuando la conectividad vuelve, esas ventas tienen que **sincronizarse** contra el resto del sistema para que entren en la cuenta de la empresa y en la facturación mensual. El diseño debe además **minimizar la cantidad de mensajes** que circulan por la red: las estaciones no hablan todo el tiempo con un servidor central único, sino que reportan a un **nodo regional** cercano que consolida información, aplica controles de límite y luego reenvía en bloque sólo lo necesario. Esto reduce tráfico y a la vez mejora la latencia percibida por las estaciones. 

La solución se implementa en **Rust** y sigue el **modelo de actores** presentado en la materia: cada componente principal (por ejemplo, un surtidor, una estación o un coordinador regional) se modela como un actor con estado privado y una casilla de mensajes. Los actores no comparten memoria mutable entre sí; en cambio se comunican exclusivamente mediante el envío de mensajes, que son procesados de a uno. Esto simplifica la **concurrencia**, **evita condiciones de carrera** y nos permite razonar mejor sobre **consistencia** y **fallas**.

A **nivel distribuido**, el sistema tiene que **tolerar redes inestables y particiones**: puede haber estaciones aisladas, subservidores regionales caídos o cambios de liderazgo en una región. Nuestra decisión de diseño es priorizar **disponibilidad** y **tolerancia a particiones** (arquitectura AP): incluso si una estación queda aislada, debe poder seguir operando y vendiendo combustible con ciertas restricciones locales. Aceptamos, entonces, **consistencia eventual**: puede existir un desfasaje temporal entre lo que realmente gastó una tarjeta a nivel país y lo que ven los administradores “en vivo”, especialmente si hay nodos offline. Este compromiso entre disponibilidad inmediata en el borde y consistencia global diferida es intencional y está alineado con los requisitos funcionales del enunciado. 

---
