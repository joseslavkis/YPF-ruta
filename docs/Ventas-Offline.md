# Sistema de Ventas Offline

## Lógica del Sistema

### ¿Qué pasa cuando una estación pierde conexión?

1. **La "Oreja" detecta desconexión TCP** con el servidor regional
2. Envía `MsgConnectionLost` al actor Station
3. Station actualiza: `is_online = false`
4. A partir de ese momento, **todas las ventas se aprueban localmente**

### ¿Cómo se aprueba una venta offline?

Cuando llega un `MsgAskForSale` (solicitud de venta) y `is_online == false`:

```rust
// 1. Consulta caché local de tarjetas
if card_cache.contains(card_id) {
    estimated_spent = cache.last_known_spent + amount
    
    if estimated_spent > soft_limit {
        ❌ RECHAZAR  // Protege contra exceso de gasto
    } else {
        ✅ APROBAR
    }
} else {
    ✅ APROBAR (Blind Approval)  // Priorizamos disponibilidad
}

// 2. Si aprueba, registra la venta en DOS lugares:
offline_buffer.push(sale)              // Memoria (rápido, volátil)
offline_storage.do_send(MsgAppendSale) // JSON (lento, persistente)

// 3. Actualiza caché local para próximas ventas
cache.last_known_spent += amount
```

### Estructura de datos

**En memoria (Station):**
```rust
offline_buffer: Vec<OfflineSale>  // Buffer volátil
pending_ack_buffer: Option<(BatchId, Vec<OfflineSale>)>  // Ventas en tránsito
```

**En disco (OfflineStorage):**
```json
// offline_sales_station_1.json
{
  "sales": [
    {
      "card_id": 1234567890,
      "price_amount": 5000,
      "timestamp": 1732195200,
      "approval_reason": "OfflineCache"
    }
  ]
}
```

### ¿Por qué dos lugares (memoria + disco)?

- **Memoria (`offline_buffer`)**: Para envío rápido cuando se recupera conexión
- **Disco (JSON)**: Para sobrevivir crashes del proceso

---

## Recuperación de Conexión

### Timeline completa de lo que pasa:

```
Estado inicial:
  is_online = false
  offline_buffer = []  (vacío en memoria, pero JSON tiene ventas previas)
  JSON = [sale1, sale2, sale3]  (ventas de sesión offline anterior)

┌─────────────────────────────────────────────────────────────┐
│ 1. Oreja conecta TCP con servidor regional                  │
└─────────────────────────────────────────────────────────────┘
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 2. Oreja envía MsgConnectionRestored a Station              │
└─────────────────────────────────────────────────────────────┘
   ↓
   is_online = true
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 3. Station pide al OfflineStorage: MsgGetAllAndClear        │
│    "Dame todas las ventas del JSON y borrá el archivo"      │
└─────────────────────────────────────────────────────────────┘
   ↓
   OfflineStorage retorna: [sale1, sale2, sale3]
   OfflineStorage escribe: {"sales": []}  (limpia JSON)
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 4. Station carga las ventas del JSON a memoria:             │
│    offline_buffer.extend([sale1, sale2, sale3])             │
└─────────────────────────────────────────────────────────────┘
   ↓
   offline_buffer = [sale1, sale2, sale3]
   JSON = []
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 5. try_send_pending_batch() - PRIMERA TANDA                 │
│    Envía BULK con [sale1, sale2, sale3]                     │
└─────────────────────────────────────────────────────────────┘
   ↓
   offline_buffer = []  (vaciado con std::mem::take)
   pending_ack_buffer = Some((batch_id=1, [sale1, sale2, sale3]))
   ↓
   ... esperando ACK del servidor ...
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 6. Mientras espera ACK, llegan NUEVAS ventas                │
│    (porque is_online=true, las procesa online normalmente)  │
└─────────────────────────────────────────────────────────────┘
   ↓
   Nueva venta llega → Se procesa ONLINE (no va a offline_buffer)
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 7. Servidor regional procesa el BULK y envía ACK            │
└─────────────────────────────────────────────────────────────┘
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 8. Station recibe ActMsgOfflineAck                          │
│    pending_ack_buffer = None (confirmado)                   │
└─────────────────────────────────────────────────────────────┘
   ↓
┌─────────────────────────────────────────────────────────────┐
│ 9. try_send_pending_batch() - SEGUNDA TANDA (si hay)        │
│    Si durante el proceso llegaron más ventas offline,       │
│    las envía ahora                                           │
└─────────────────────────────────────────────────────────────┘
```

### Código relevante:

```rust
impl Handler<MsgConnectionRestored> for Station {
    fn handle(&mut self, _msg: MsgConnectionRestored, _ctx: &mut Context<Self>) {
        if !self.is_online {
            self.is_online = true;  // ← PRIMERO marca como online
            
            // LUEGO carga ventas persistidas
            let stored_sales = self.offline_storage.send(MsgGetAllAndClear).await?;
            self.offline_buffer.extend(stored_sales);  // ← Merge JSON → memoria
            
            self.try_send_pending_batch();  // ← Envía inmediatamente
        }
    }
}

fn try_send_pending_batch(&mut self) {
    // Solo envía si:
    // 1. Hay ventas en el buffer
    // 2. No hay un lote anterior esperando ACK
    if !self.offline_buffer.is_empty() && self.pending_ack_buffer.is_none() {
        let sales = std::mem::take(&mut self.offline_buffer);  // Vacía el buffer
        
        // Envía BULK al servidor regional
        send(MsgReportOfflineSalesBulk { batch_id, sales });
        
        // Guarda copia en pending (por si hay que reintentar)
        self.pending_ack_buffer = Some((batch_id, sales));
    }
}
```

## Sobre el "Append" al JSON (LO DEJO PORQUE TENEMOS QUE TOMAR UNA DECISION ACA)


```rust
impl Handler<MsgAppendSale> for OfflineStorage {
    fn handle(&mut self, msg: MsgAppendSale, _ctx: &mut Context<Self>) {
        let mut sales = self.load_sales();  // ← Lee TODO el archivo
        sales.push(msg.sale);                // ← Agrega la nueva
        self.save_sales(&sales)?;            // ← Reescribe TODO el archivo
        Ok(())
    }
}
```

**ES INEFICIENTE**
- Cada venta nueva requiere: leer JSON completo → modificar → reescribir completo
- Para 1000 ventas, hace 1000 lecturas/escrituras completas del archivo

- Lógicamente es un "append" (agrega al final)
- Físicamente es un "overwrite" (reescribe todo)

- JSON no soporta "append" nativo (hay que parsear todo)
- Para volúmenes bajos de ventas offline, el overhead es aceptable

**Alternativas más eficientes POR LO QUE INVESTIGUE**
```rust
// Opción 1: JSONL (una línea por venta, append real)
{"card_id": 123, "price_amount": 500}
{"card_id": 456, "price_amount": 800}  // ← Solo escribe esta línea nueva. HAY QUE BUSCAR MAS OPCIONES SINO.

---

## Casos Borde

### 1. **Crash entre aprobación y escritura JSON**

```
Timeline:
1. Venta aprobada → offline_buffer.push(sale) ✅
2. do_send(MsgAppendSale) → mensaje en cola del actor
3. [CRASH] ❌ antes de que OfflineStorage escriba el JSON
4. Reinicio → offline_buffer vacío, JSON no tiene esa venta

Consecuencia:
- ❌ Venta perdida (no está ni en memoria ni en disco)
- ✅ Vehículo YA recibió respuesta "aprobada"
- ⚠️ Inconsistencia: cliente cree que cargó, pero no hay registro
```

---

### 2. **JSON corrupto (crash durante escritura)**

```
Timeline:
1. save_sales() escribe: {"sales": [{"card_id": 123, "price...
2. [CRASH] ❌ en medio de fs::write()
3. Archivo queda: {"sales": [{"card_id": 123, "pri
4. Reinicio → load_sales() intenta parsear JSON inválido

Comportamiento:
match serde_json::from_str(&content) {
    Err(e) => {
        eprintln!("Error al parsear JSON, inicializando vacío");
        Vec::new()  // ← Retorna vacío, las ventas se pierden
    }
}

Consecuencia:
- ❌ Todas las ventas en el JSON corrupto se pierden
- ✅ El sistema se recupera y continúa operando
```
### 3. **Duplicación de ventas (ACK perdido)**

```
Timeline:
1. Station envía BULK (batch_id=5) con [sale1, sale2]
2. Servidor regional lo procesa ✅ y actualiza saldos
3. Servidor envía ACK por la red
4. [ACK SE PIERDE] ❌ (paquete TCP dropped, timeout, etc.)
5. Station no recibe ACK → pending_ack_buffer sigue lleno
6. Station reenvía el MISMO bulk (batch_id=5)
7. Servidor lo procesa DE NUEVO ❌❌

Consecuencia:
- ❌ Las ventas se cargan DOS veces
- ❌ Saldos de tarjetas se duplican


### 4. **Ventas online en tránsito durante desconexión**

```
Timeline:
1. Station está ONLINE
2. Pump solicita venta → Station envía MsgPaymentRequest al servidor
3. pending_requests.insert(transaction_id, pump_addr)
4. [CONEXIÓN SE CAE] ❌ antes de recibir respuesta
5. MsgConnectionLost → is_online = false
6. ¿Qué pasa con esa venta en tránsito?

Consecuencia:
- ❌ pending_requests se queda con la transacción indefinidamente
- ❌ El Pump nunca recibe MsgFinalDecision
- ❌ El vehículo experimenta timeout
```

---

### 5.**Múltiples instancias de Station con mismo ID**

```
Escenario:
1. Station (PID 1000) corriendo, station_id=1
2. Administrador inicia segunda instancia (PID 2000), station_id=1
3. Ambas escriben a offline_sales_station_1.json

Race condition:
PID 1000: load_sales() → [sale1]
PID 2000: load_sales() → [sale1]
PID 1000: push(sale2) → save_sales([sale1, sale2])
PID 2000: push(sale3) → save_sales([sale1, sale3])  ← Sobrescribe

Consecuencia:
- ❌ sale2 se pierde
- ❌ Posible corrupción de datos
```
