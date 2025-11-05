# ****Trabajo Práctico 2 - Programación Concurrente - YPF Ruta FIUBA – 2° Cuatrimestre 2025****


| Alumno                       | Padrón |
|------------------------------|------|
| Tania Friedenberger          | 108823|
| Gerónimo Paulozzi            | 102340|
| Josefina Marianelli Keichian | 106791|
| Marcos García Neira          | 110363|

---

## Introducción
El sistema YPF Ruta permite a empresas centralizar el pago y control del gasto de combustible de su flota de vehículos.
Cada vehículo posee una tarjeta asociada a la cuenta principal de la empresa, con la cual puede cargar combustible en cualquiera de las más de 1600 estaciones distribuidas en el país.
El sistema factura mensualmente los consumos registrados por las tarjetas, y debe permitir que los administradores consulten los gastos y límites en tiempo real.

# Objetivo

Diseñar e implementar un conjunto de aplicaciones concurrentes y distribuidas en Rust, modelando el sistema YPF Ruta de forma segura y eficiente, garantizando:

- Consistencia en los saldos de las empresas y vehículos.
- Capacidad de operar con estaciones desconectadas temporalmente.
- Comunicación descentralizada entre actores.
- Minimización de tráfico en la red mediante proximidad geográfica.
- Uso de herramientas de concurrencia distribuida para coordinar actualizaciones de datos críticos.
---
## Arquitectura General

El sistema está dividido en **tres grandes componentes**:

1. **Gateway**: punto único de entrada para empresas y estaciones.
2. **Shards regionales**: unidades de procesamiento por región.
3. **Estaciones de servicio**: terminales ligeras que pueden operar online/offline.
4. **Empresas/clientes/tarjetas**: entidades referenciales que agrupan flotas y tarjetas; sirven como clave de enrutamiento al shard y delegan saldos/límites al shard.

Cada **shard** es **único por región** y mantiene **dos espacios de datos**:

- **Espacio Regional (Tarjetas/Estaciones):**
  - Contiene **tarjetas/vehículos** y **estaciones** **de esa región**.
  - Mantiene **saldos/límites por tarjeta** y **semáforo de tarjetas**.

- **Espacio Global Particionado (Empresas):**
  - Cada shard aloja **una partición de empresas** (determinada por un particionador por `empresa_id`, p. ej. *consistent hashing* o `hash(empresa_id) % N`).
  - Esas **empresas NO están ligadas** a la región del shard; se distribuyen según la función de partición para balancear carga.
  - Mantiene **saldos/límites agregados de empresa** y **semáforo de empresas**.

Todos los shards implementan:
- **Exclusión mutua distribuida por clave** (`tarjeta_id` y `empresa_id`) para lecturas/escrituras críticas.
- **Commit distribuido (2PC)** ejecutado durante el **proceso de facturación**, no en cada transacción individual.  
  El Gateway coordina el 2PC entre los shards **solo** cuando se requiere consolidar o reconciliar información que involucra **múltiples shards** (por ejemplo, aplicar los lotes de ventas de tarjetas regionales sobre los saldos globales de empresas que residen en otros shards).  
  Este enfoque reduce la latencia en tiempo real y asegura **consistencia global eventual** al cierre del período contable.

El **Gateway**:
- Resuelve el shard **regional** por `tarjeta_id`.
- Resuelve el **owner de empresa** por `empresa_id` usando el **particionador global**.
- Coordina **locks distribuidos** y **2PC** si la operación involucra múltiples shards.


Cada **shard** es **único por región** y mantiene **dos espacios de datos**:

- **Espacio Regional (Tarjetas/Estaciones):**
  - Contiene **tarjetas/vehículos** y **estaciones** **de esa región**.
  - Mantiene **saldos/límites por tarjeta** y **semáforo de tarjetas**.

- **Espacio Global Particionado (Empresas):**
  - Cada shard aloja **una partición de empresas** (determinada por un particionador por `empresa_id`, p. ej. *consistent hashing* o `hash(empresa_id) % N`).
  - Esas **empresas NO están ligadas** a la región del shard; se distribuyen según la función de partición para balancear carga.
  - Mantiene **saldos/límites agregados de empresa** y **semáforo de empresas**.

Todos los shards implementan:
- **Exclusión mutua distribuida por clave** (`tarjeta_id` y `empresa_id`) para lecturas/escrituras críticas.
- **Commit distribuido (2PC)** ejecutado durante el **proceso de facturación**, no en cada transacción individual.  
  El Gateway coordina el 2PC entre los shards **solo** cuando se requiere consolidar o reconciliar información que involucra **múltiples shards** (por ejemplo, aplicar los lotes de ventas de tarjetas regionales sobre los saldos globales de empresas que residen en otros shards).  
  Este enfoque reduce la latencia en tiempo real y asegura **consistencia global eventual** al cierre del período contable.

El **Gateway**:
- Resuelve el shard **regional** por `tarjeta_id`.
- Resuelve el **owner de empresa** por `empresa_id` usando el **particionador global**.
- Coordina **locks distribuidos** y **2PC** si la operación involucra múltiples shards.



### Diseño
![alt text](images/diseño_general.png)

| Actor                             | Descripción general                                                       |
|-----------------------------------| ------------------------------------------------------------------------- |
| **Vehículo**                      | Representa un vehículo con una tarjeta YPF Ruta asociada.                 |
| **Estación**                      | Administra múltiples surtidores y registra las ventas locales.            |
| **Surtidor**                      | Actor interno de la estación que procesa una carga de combustible.        |
| **Gateway** | Punto de entrada/salida. Autentica, enruta por `tarjeta_id` al shard **regional** y por `empresa_id` al shard **owner** (particionador global). Gestiona **locks distribuidos** y coordina el **2PC** durante **facturación**. |
| **Shard regional** | Nodo único por región que mantiene (a) **tarjetas/estaciones regionales** y (b) una **partición global de empresas** (por `empresa_id`, no ligada a la región). Aplica **locks por clave** y participa en **2PC** si la facturación cruza shards. |
| **Gateway** | Punto de entrada/salida. Autentica, enruta por `tarjeta_id` al shard **regional** y por `empresa_id` al shard **owner** (particionador global). Gestiona **locks distribuidos** y coordina el **2PC** durante **facturación**. |
| **Shard regional** | Nodo único por región que mantiene (a) **tarjetas/estaciones regionales** y (b) una **partición global de empresas** (por `empresa_id`, no ligada a la región). Aplica **locks por clave** y participa en **2PC** si la facturación cruza shards. |

---
## Empresas/Clientes

### Descripción
Entidad que representa la cuenta corporativa. Agrupa tarjetas. No guarda saldos operativos por sí misma; los saldos, límites y semáforos los administra el shard regional. La Empresa contiene metadata y políticas que el Gateway y los Shards usan para enrutar, auditar y aplicar reglas de autorización.
Entidad que representa la cuenta corporativa. Agrupa tarjetas. No guarda saldos operativos por sí misma; los saldos, límites y semáforos los administra el shard regional. La Empresa contiene metadata y políticas que el Gateway y los Shards usan para enrutar, auditar y aplicar reglas de autorización.

### Estado Interno (pseudocódigo)
```rust
struct Empresa {
    id: EmpresaId,
    tarjetas: Vec<TarjetaId>,
}
```

### Campos (explicación)
- id: identificador único de la empresa (clave para enrutar a shard).
- tarjetas: lista de identificadores de tarjetas pertenecientes a la empresa.

### Mensajes recibidos
| Mensaje            | Payload                            | Acción / propósito                                    |
| ------------------ | ---------------------------------- | ----------------------------------------------------- |
| ConsultaTarjetas   | { empresa_id }                     | Devuelve lista de tarjetas asociadas (estado/metadata).|
| CambioLimite       | { empresa_id, nuevo_limite }       | Solicita al shard actualización de límites globales; genera evento de auditoría. |

### Mensajes enviados
| Destino  | Mensaje       | Descripción                                     |
| -------- | ------------- | ----------------------------------------------- |
| Gateway  | InfoEmpresa   | Envía datos básicos de la empresa (tarjetas, estaciones, estado). |
| Tarjeta  | Notificación  | Notifica cambios relevantes que afecten operación (p. ej. bloqueo). |

### Comportamiento y reglas clave
- La Empresa actúa como entidad referencial: no ejecuta validaciones de saldo en sitio; esas las realiza el Shard.
- Cambios administrativos (p. ej. CambioLimite, Suspensión) se propagan vía Gateway al Shard correspondiente y deben registrarse en auditoría antes de aplicarse.
- Identificador de empresa determina shard objetivo (region_preferida o hashing por empresa_id). Si el shard preferido está caído, el Gateway aplica fallback seguro.

---

## Tarjetas

### Descripción
Medio de pago individual asociado a una empresa. La Tarjeta es la unidad operativa para autorizaciones de carga: contiene identificador y pertenencia. La lógica de autorización (online/offline), límites y cambios de estado la aplican el Gateway y los Shards; la tarjeta mantiene información referencial y estado operativo local en estaciones (semaforos).

### Estado Interno (pseudocódigo)
```rust
struct Tarjeta {
    id: TarjetaId,
    empresa_id: EmpresaId,
}
```

### Campos (explicación)
- id: identificador único de la tarjeta (clave en transacciones).
- empresa_id: referencia a la Empresa propietaria → usado para enrutar y aplicar políticas de límites.

### Mensajes recibidos
| Mensaje         | Payload                                   | Acción                                           |
| --------------- | ----------------------------------------- | ------------------------------------------------ |
| SolicitudCarga  | { tarjeta_id, monto, estacion_id }        | Inicia autorización: si estación online → Gateway → Shard; si offline → evaluar semáforo local y límites offline. |
| Confirmación    | { resultado, detalle }                    | Resultado de la autorización (autorizada/rechazada) con motivo y txn_id cuando aplique. |
| ActualizarLimite| { tarjeta_id, nuevo_limite }              | Aplicar límite a tarjeta (replicado por shard).  |
| ActualizarSemaforo | { tarjeta_id, color, versión }          | Actualiza semáforo local y marca último sync.    |

### Mensajes enviados
| Destino   | Mensaje            | Descripción                                      |
| --------- | ------------------ | ------------------------------------------------ |
| Estación  | SolicitudCarga     | Solicitud de inicio de carga desde el vehículo.  |
| Gateway   | ValidaciónTarjeta  | Petición para validar y reservar saldo en shard. |

### Comportamiento y reglas clave
- Autorización online: Gateway enruta a shard; el shard verifica saldo/limites y usa 2PC con réplicas para decrementar saldo y emitir evento de confirmación.
- Autorización offline: la estación usa semáforo_local (verde/rojo/amarillo) recibido desde el shard vía Gateway; si semáforo = Verde y monto cumple límites offline → autoriza localmente y encola VentaOffline para sincronizar posteriormente.
- Semáforos y límites offline deben llevar versión/timestamp para resolución de conflictos al sincronizar.
- Seguridad: cada SolicitudCarga debe incluir metadatos (surtidor_id, timestamp) para evitar replay y pruebas inválidas.

### Casos de borde manejados
- tarjeta sin sincronización reciente: aplicar límites conservadores hasta recibir semáforo actualizado.
- tarjeta bloqueada o empresa suspendida: denegar y propagar evento de seguridad.
- ventas offline exceden límites al sincronizar: shard aplica reconciliación y puede generar ajustes/controversias (eventos a empresa).
  
---
## Estacion
La **Estación** representa una sucursal física donde múltiples surtidores registran cargas de combustible.
Actúa como servidor local que coordina a los surtidores y se comunica con el Gateway para validar operaciones.

Su función principal es garantizar que cada carga sea válida según el saldo y límites del vehículo o empresa, pudiendo operar incluso en modo offline cuando pierde conectividad.

Cuando está online, consulta al Gateway en tiempo real.
Cuando está offline, utiliza semaforización local (verde/rojo) para decidir si autoriza una venta.

Además, mantiene un buffer de ventas pendientes que se sincroniza automáticamente al reconectarse.

### Estado Interno (pseudocódigo)
```rust
struct Estacion {
    id: EstacionId,
    surtidores: Vec<Addr<Surtidor>>,
    conexion_gateway: Option<Addr<Gateway>>,
    semaforos: HashMap<TarjetaId, Color>, // Verde/Rojo local
    buffer_offline: Vec<VentaPendiente>,
    estado_conexion: Conexion, // Online / Offline
}
```
### Mensajes Recibidos
| Mensaje                  | Payload                                    | Acción                                                                   |
| ------------------------ | ------------------------------------------ | ------------------------------------------------------------------------ |
| `AutoEnCola`             | `{ surtidor_id, tarjeta_id }`              | Asigna el vehiculo a un surtidor y encola el pedido.                             |
| `CargaCompleta`          | `{ surtidor_id, venta: Venta }`            | Si online, envía `VentaOnline` al Gateway. Si offline, guarda en buffer. |
| `HeartbeatGateway`       | `{ estado: Conexion }`                     | Actualiza estado de conexión (online/offline).                           |
| `ActualizaciónSemáforos` | `{ semaforos: HashMap<TarjetaId, Color> }` | Reemplaza tabla local de semáforos.                                      |
| `SincronizarVentas`      | `{}`                                       | Envia `VentaOfflineBatch` al Gateway con el contenido del buffer.        |

### Mensajes Enviados
| Destino  | Mensaje             | Descripción                                               |
| -------- | ------------------- | --------------------------------------------------------- |
| Surtidor | `IniciarCarga`      | Indica al surtidor que puede despachar combustible.       |
| Gateway  | `VentaOnline`       | Reporta una venta con datos de tarjeta, monto y surtidor. |
| Gateway  | `VentaOfflineBatch` | Envía las ventas pendientes al restablecer conexión.      |
| tarjeta  | `CargaRechazada`    | Indica que la tarjeta o empresa está en rojo.             |
| surtidor | `DenegarCarga`      | Retira el vehiculo del surtidor.                          |
  
## Logica de autorización

| Estado conexión | Acción de la estación                                             |
| --------------- | ----------------------------------------------------------------- |
| **Online**      | Consulta saldo y límite al Gateway. Si hay saldo, autoriza carga. |
| **Offline**     | Usa semáforo local. Si verde → autoriza; si rojo → deniega.       |

## Casos de Interés

**Corte de conexión:** cambia estado a Offline y comienza a almacenar ventas localmente.

**Reconexión:** ejecuta SincronizarVentas, enviando batch al Gateway.

**Actualización de límites:** al recibir nuevos semáforos del Gateway, actualiza su tabla local.

---
## Surtidor
El **Surtidor** es un actor interno dentro de la estación encargado de gestionar una cola de vehículos y procesar las cargas de combustible.
Cada surtidor es independiente y se comunica únicamente con la estación, informando cambios de estado.

Su comportamiento es reactivo: atiende vehículos en orden de llegada y notifica a la estación cuando una carga termina o cuando hay un nuevo vehículo esperando.

### Estado Interno (pseudocódigo)
```rust
struct Surtidor {
    id: SurtidorId,
    cola_espera: Vec<TarjetaId>,
    cola_terminados: Vec<Venta>,
    ocupado: bool,
    estacion: Addr<Estacion>,
}
```
### Mensajes Recibidos

| Mensaje         | Payload                 | Acción                                                            |
| --------------- | ----------------------- | ----------------------------------------------------------------- |
| `NuevoVehiculo` | `{ tarjeta_id }`        | Encola el vehículo y notifica a la estación (`AutoEnCola`).       |
| `IniciarCarga`  | `{ tarjeta_id, monto }` | Simula la carga, la marca como completa, y envía `CargaCompleta`. |
| `DenegarCarga`  | `{ tarjeta_id }`        | Retira el vehículo y notifica rechazo a la estación.              |


### Mensajes Enviados

| Destino  | Mensaje         | Descripción                                   |
| -------- | --------------- | --------------------------------------------- |
| Estación | `AutoEnCola`    | Notifica que hay un vehículo esperando.       |
| Estación | `CargaCompleta` | Informa que una carga finalizó correctamente. |

## Flujo de Trabajo

1- Llega un vehículo → La estación valida la carga (según conexión y límites).
2- Si se autoriza, se encola en un surtidor.
3- El surtidor notifica a la estación (AutoEnCola).
4- La estación envía IniciarCarga.
5- El surtidor procesa la carga (bloqueo simulado) y responde con CargaCompleta.
6- Si se deniega, la estación envía DenegarCarga.

---

## Gateway

### Finalidad General
El **Gateway** es el **punto único de entrada** al servidor:
- Recibe peticiones de **empresas** (consultas, modificación de límites, saldos).
- Recibe y enruta **ventas registradas por estaciones**.
- Gestiona colas de ventas offline.
- Determina el **shard responsable** según el identificador de empresa/tarjeta.
- Actúa como **coordinador** en operaciones que requieren consenso.
- **Resolución de destinos**: `tarjeta_id` → shard **regional**; `empresa_id` → shard **owner** según `particionador_empresas`.
- **Coordinador de facturación**: inicia y coordina **2PC** al cierre del período para consolidar lotes entre shards.
- **Lock Manager**: concede y libera **locks distribuidos** (lectura/escritura) por clave (`tarjeta_id` / `empresa_id`).


### Estado Interno (pseudocódigo)
```rust
struct Gateway {
    tabla_shards: HashMap<Region, Addr<Shard>>,   // un shard por región
    autenticaciones: HashMap<Id, Clave>,
    buffer_offline: Vec<VentaPendiente>,
}

```
### Mensajes Recibidos

|Origen| Mensaje             | Payload                                  | Acción                                                         | 
|-------| ------------------- |-----------------------------------------------| -------------------------------------------------------------- | 
| ss| `VentaOnline`       | `{ tarjeta_id, monto, estación_id }`          | Reenvía al shard correspondiente                               | 
| ss| `VentaOfflineBatch` | `{ estación_id, ventas: Vec<VentaPendiente> }` | Encola ventas y las reenvía cuando el shard confirma reconexión | 
| ss| `ConsultaSaldo`     | `{ empresa_id,tarjeta_id }`                   | Solicita al shard el saldo actualizado |
|ss | `CambioLimite`      | `{ empresa_id, nuevo_limite }`                | Actualiza en el shard y fuerza recalculo de semáforos          | 
| sss| `HeartbeatShard`    | `{ region, estado }`                          | Actualiza estado de shard                                      |

### Mensajes Enviados

| Destino  | Mensaje                              | Descripción                          |
| -------- | ------------------------------------ | ------------------------------------ |
| Shard    | `VentaAutorizada / VentaRechazada`   | En función del saldo o límite        |
| Estación | `ConfirmaciónVenta`                  | Indica aceptación o rechazo          |
| Empresa  | `RespuestaSaldo / LímiteActualizado` | Devuelve información de consulta     |
| Estación | `ActualizaciónSemáforos`             | Cambia estados verde/rojo en offline |
---

## Shards Regionales/Empresas
## Shards Regionales/Empresas
### Finalidad General

Cada shard es **único por región** y mantiene dos espacios de datos:

- **Espacio Regional (Tarjetas/Estaciones):** tarjetas/vehículos y estaciones de la región; saldos/límites por tarjeta y semáforo de tarjetas.
- **Espacio Global Particionado (Empresas):** una **partición** de empresas (según particionador por `empresa_id`, no ligada a la región); saldos/límites agregados y semáforo de empresas.



```rust
struct Shard {
    // Identidad regional del shard
    region: String,

    // Espacio Regional: tarjetas/estaciones de esta región
    estaciones_region: Vec<EstacionId>,
    tarjetas:   HashMap<Tarjeta, Addr<Tarjeta_info>>,
    buffer_pendiente: Vec<VentaPendiente>, // ventas pendientes de facturar

    // Espacio Global Particionado: empresas "owner" de este shard
    empresas:      HashMap<Empresa, Addr<Empresa_info>>,

}


```

```rust
struct Tarjeta_info {
    saldo: u64,
    limites: u64,
    semaforos:Color
}


```
```rust
struct Empresa_info {
    saldo: u64,
    limites: u64,
    semaforos:Color
}


```
### Mensajes Recibidos

| Mensaje                    | Payload                                | Acción                                                                                           |
|----------------------------|-----------------------------------------|--------------------------------------------------------------------------------------------------|
| `ProcesarVenta`            | `{ tarjeta_id, empresa_id, monto }`     | Lock **exclusivo** por `tarjeta_id`; registra venta como **pendiente**. Si el owner de `empresa_id` es local, actualiza agregado; si es otro shard, ese ajuste se consolida luego en **facturación (2PC)**. |
| `ActualizarLimiteTarjeta`  | `{ tarjeta_id, nuevo_limite }`          | Lock exclusivo por `tarjeta_id`; actualiza límite y semáforo de tarjeta.                         |
| `ActualizarLimiteEmpresa`  | `{ empresa_id, nuevo_limite }`          | Si el shard es **owner** de `empresa_id`, lock exclusivo y aplica; si impacta tarjetas en otras regiones, la propagación se consolida en **facturación (2PC)**. |
| `VentaOffline`             | `{ ventas: Vec<VentaPendiente> }`       | Procesa batch; locks por `tarjeta_id`; quedan **pendientes** hasta facturación.                  |
| `2PC_Prepare`              | `{ op_id, lote }`                       | Durante **facturación**: valida y **pre-aplica** lote con locks; responde READY/ABORT.           |
| `2PC_Commit`               | `{ op_id }`                             | Consolida lote preparado.                                                                         |
| `2PC_Rollback`             | `{ op_id }`                             | Revierte lote preparado.                                                                          |
       |



### Coordinación y Consistencia

- **Locks distribuidos por clave**:
  - Lecturas críticas (saldo/límite para autorizar) → lock **compartido (R)**.
  - Actualizaciones (débitos, cambios de límite, cierres de lote) → lock **exclusivo (W)**.

- **2PC ejecutado en Facturación**:
  - Las ventas individuales se registran localmente como **pendientes**.
  - En **facturación**, el Gateway coordina **2PC** entre shards cuando la consolidación involucra **múltiples owners** (tarjetas regionales + empresa en otro shard).
  - Flujo: `Prepare` (locks y validación de lote) → `Commit` (consolidación) o `Rollback`.

- **Degradación sin réplicas**:
  - Si un shard está caído, no se conceden locks para sus claves; operaciones online se **rechazan de forma segura**. Estaciones operan **offline** y sincronizan al volver.


---

## Venta Online vs Offline
### Venta Online
- La estación envía `VentaOnline` al Gateway.
- El Gateway resuelve shard **regional** por `tarjeta_id` y **owner** de `empresa_id` (solo para referencia).
- El shard regional toma **lock exclusivo** por `tarjeta_id`, verifica saldo/límite y registra la venta como **pendiente de facturación**.
- **No** se ejecuta 2PC en tiempo real. La consolidación con el agregado de empresa (si el owner está en otro shard) se hace en el **ciclo de facturación** mediante **2PC**.
- Se libera el lock y el Gateway responde `VentaAutorizada` / `VentaRechazada`. Si cambian semáforos locales, el shard emite eventos que el Gateway propaga.


### Venta Offline

- La estación opera con copias locales de los semáforos por tarjeta y empresa.
- Si la tarjeta o empresa está en verde, permite la venta localmente.
- Cuando se reconecta, envía VentaOfflineBatch al Gateway.
- El Gateway reenvía el batch al shard correspondiente.
- El shard procesa las ventas pendientes, actualiza saldos, recalcula límites y envía los nuevos semáforos.
- El Gateway confirma la sincronización a la estación.
- Este diseño cumple la propiedad de Liveness, ya que las ventas offline son eventualmente procesadas al restablecer conexión.

## Backup y Actualización de Semáforos

- El Gateway secundario recibe mensajes event-driven desde cada shard:
- No realiza polling ni snapshots periódicos.
- Recibe eventos solo cuando hay un cambio de estado (por ejemplo, de verde a rojo).
- Reenvía esta información a las estaciones correspondientes de la región.
  Esto reduce el tráfico de red, cumpliendo con el requerimiento de “minimizar mensajes”.

---




---
