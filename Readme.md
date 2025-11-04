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

Cada **shard** representa una **región geográfica** e incluye:
- Un **nodo líder**.
- Dos **réplicas** sincronizadas con el líder.
- La **lista de estaciones** asociadas a la región.
- Las **empresas y tarjetas** correspondientes.

El **gateway** actúa como **router inteligente y actor supervisor**: recibe mensajes, valida autenticaciones y los distribuye hacia el shard correcto.

### Diseño
![alt text](images/diseño_general.png)

| Actor                             | Descripción general                                                       | Tipo de proceso  |
|-----------------------------------| ------------------------------------------------------------------------- | ---------------- |
| **Vehículo**                      | Representa un vehículo con una tarjeta YPF Ruta asociada.                 | Cliente          |
| **Estación**                      | Administra múltiples surtidores y registra las ventas locales.            | Servidor         |
| **Surtidor**                      | Actor interno de la estación que procesa una carga de combustible.        | Subproceso       |
| **Gateway**                       | Punto de entrada y salida de mensajes externos.                           | Intermediario    |
| **Microservicio de Concurrencia** | Gestiona transacciones y exclusiones mutuas para actualización de saldos. | Servidor crítico |
| **Shard regional**                | Servidor persistente que mantiene el estado de cuenta de cada empresa.    | Nodo de datos    |

---
## Empresas/Clientes

### Descripción
Entidad que representa la cuenta corporativa. Agrupa tarjetas y referencia estaciones. No guarda saldos operativos por sí misma; los saldos, límites y semáforos los administra el shard regional. La Empresa contiene metadata y políticas que el Gateway y los Shards usan para enrutar, auditar y aplicar reglas de autorización.

### Estado Interno (pseudocódigo)
```rust
struct Empresa {
    id: EmpresaId,
    tarjetas: Vec<TarjetaId>,
    estaciones: Vec<EstacionId>,
}
```

### Campos (explicación)
- id: identificador único de la empresa (clave para enrutar a shard).
- tarjetas: lista de identificadores de tarjetas pertenecientes a la empresa.
- estaciones: lista de estaciones autorizadas o vinculadas para facturación/reportes.

### Mensajes recibidos
| Mensaje            | Payload                            | Acción / propósito                                    |
| ------------------ | ---------------------------------- | ----------------------------------------------------- |
| ConsultaTarjetas   | { empresa_id }                     | Devuelve lista de tarjetas asociadas (estado/metadata).|
| ConsultaEstaciones | { empresa_id }                     | Devuelve estaciones vinculadas y permisos.            |
| CambioLimite       | { empresa_id, nuevo_limite }       | Solicita al shard actualización de límites globales; genera evento de auditoría. |

### Mensajes enviados
| Destino  | Mensaje       | Descripción                                     |
| -------- | ------------- | ----------------------------------------------- |
| Gateway  | InfoEmpresa   | Envía datos básicos de la empresa (tarjetas, estaciones, estado). |
| Tarjeta  | Notificación  | Notifica cambios relevantes que afecten operación (p. ej. bloqueo). |

### Comportamiento y reglas clave
- La Empresa actúa como entidad referencial: no ejecuta validaciones de saldo en sitio; esas las realiza el Shard.
- Cambios administrativos (p. ej. CambioLimite, Suspensión) se propagan vía Gateway al Shard correspondiente y deben registrarse en auditoría antes de aplicarse.
- La empresa define políticas que el Shard puede traducir a límites por tarjeta (ej. límite mensual por empresa → límites por tarjeta).
- Identificador de empresa determina shard objetivo (region_preferida o hashing por empresa_id). Si el shard preferido está caído, el Gateway aplica fallback seguro.

---

## Tarjetas

### Descripción
Medio de pago individual asociado a una empresa y opcionalmente a un vehículo. La Tarjeta es la unidad operativa para autorizaciones de carga: contiene identificador y pertenencia. La lógica de autorización (online/offline), límites y cambios de estado la aplican el Gateway y los Shards; la tarjeta mantiene información referencial y estado operativo local en estaciones (semaforos).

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
| Auditor   | TransaccionEvent   | Emite registro para trazabilidad de la transacción. |

### Comportamiento y reglas clave
- Autorización online: Gateway enruta a shard; el shard verifica saldo/limites y usa 2PC con réplicas para decrementar saldo y emitir evento de confirmación.
- Autorización offline: la estación usa semáforo_local (verde/rojo/amarillo) recibido desde el shard vía Gateway; si semáforo = Verde y monto cumple límites offline → autoriza localmente y encola VentaOffline para sincronizar posteriormente.
- Semáforos y límites offline deben llevar versión/timestamp para resolución de conflictos al sincronizar.
- Seguridad: cada SolicitudCarga debe incluir metadatos (surtidor_id, timestamp, HMAC) para evitar replay y pruebas inválidas.
- Auditoría: cada transacción genera evento con txn_id, tarjeta_id, empresa_id, monto, estado; estos eventos son consumidos por componentes de facturación y auditoría.

### Casos de borde manejados
- tarjeta sin sincronización reciente: aplicar límites conservadores hasta recibir semáforo actualizado.
- tarjeta bloqueada o empresa suspendida: denegar y propagar evento de seguridad.
- ventas offline exceden límites al sincronizar: shard aplica reconciliación y puede generar ajustes/controversias (eventos a empresa y auditoría).
  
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
El **Gateway** es el **punto único de entrada** para todas las comunicaciones:
- Recibe peticiones de **empresas** (consultas, modificación de límites, saldos).
- Recibe y enruta **ventas registradas por estaciones**.
- Gestiona colas de ventas offline.
- Determina el **shard responsable** según el identificador de empresa/tarjeta.
- Actúa como **coordinador** en operaciones que requieren consenso.

### Estado Interno (pseudocódigo)
```rust
struct Gateway {
    tabla_shards: HashMap<Region, Addr<Shard>>,
    tabla_empresas: HashMap<EmpresaId, Vec<Region>>,
    autenticaciones: HashMap<Id, Clave>,
    buffer_offline: Vec<VentaPendiente>,
}
```
### Mensajes Recibidos

| Mensaje             | Payload                                       | Acción                                                         | 
| ------------------- |-----------------------------------------------| -------------------------------------------------------------- | 
| `VentaOnline`       | `{ tarjeta_id, monto, estación_id }`          | Reenvía al shard correspondiente                               | 
| `VentaOfflineBatch` | `{ estación_id, ventas: Vec<VentaPendiente> }` | Encola ventas y las reenvía cuando el shard confirma reconexión | 
| `ConsultaSaldo`     | `{ empresa_id,tarjeta_id }`                   | Solicita al shard el saldo actualizado |
| `CambioLimite`      | `{ empresa_id, nuevo_limite }`                | Actualiza en el shard y fuerza recalculo de semáforos          | 
| `HeartbeatShard`    | `{ region, estado }`                          | Actualiza estado de shard                                      |

### Mensajes Enviados

| Destino  | Mensaje                              | Descripción                          |
| -------- | ------------------------------------ | ------------------------------------ |
| Shard    | `VentaAutorizada / VentaRechazada`   | En función del saldo o límite        |
| Estación | `ConfirmaciónVenta`                  | Indica aceptación o rechazo          |
| Empresa  | `RespuestaSaldo / LímiteActualizado` | Devuelve información de consulta     |
| Estación | `ActualizaciónSemáforos`             | Cambia estados verde/rojo en offline |
---

## Shards Regionales
### Finalidad General

Cada shard representa la lógica de negocio regional:

- Almacena empresas, tarjetas y estaciones locales.
- Evalúa ventas, límites y saldos.
- Mantiene un sistema de semáforos para tarjetas y empresas.
- Sincroniza su estado con sus réplicas mediante commit de dos fases.
- Comunica cambios de estado al gateway backup (emisivo por eventos).

```rust
struct Shard {
    region: String,
    lider: bool,
    saldo_empresas: HashMap<EmpresaId, u64>,
    saldo_tarjetas: HashMap<TarjetaId, u64>,
    limites_empresas: HashMap<EmpresaId, u64>,
    limites_tarjetas: HashMap<TarjetaId, u64>,
    semaforos: HashMap<Id, Color>,
    replicas: Vec<Addr<ShardReplica>>,
    buffer_pendiente: Vec<VentaPendiente>,
}
```
### Mensajes Recibidos

| Mensaje            | Payload                           | Acción                                                   |
| ------------------ | --------------------------------- | -------------------------------------------------------- |
| `ProcesarVenta`    | `{ tarjeta_id, monto }`           | Verifica saldo y aplica commit de dos fases con réplicas |
| `ActualizarLimite` | `{ empresa_id, nuevo_limite }`    | Cambia el límite, recalcula semáforos                    |
| `ReplicaSync`      | `{ ventas, límites, saldos }`     | Replica estado desde el líder                            |
| `VentaOffline`     | `{ ventas: Vec<VentaPendiente> }` | Procesa y actualiza los saldos correspondientes          |
| `HeartbeatLider`   | `{ nodo_id }`                     | Permite detectar fallas del líder actual                 |


### Mecanismo de Elección de Líder

Se utiliza el algoritmo Bully:
- Cada nodo del shard tiene un identificador único.
- Al detectar la caída del líder, el nodo con ID mayor inicia la elección.
- Envía mensajes ELECTION a los de ID superior.
- Si no recibe respuesta, se autoproclama líder y anuncia con COORDINATOR.

### Replicación y Consistencia

El líder aplica un commit de dos fases para sincronizar con sus réplicas:

- Prepare: el líder envía el intento de actualización.

- Commit: si todas las réplicas responden READY, el líder confirma y replica los cambios.

Esto garantiza consistencia fuerte en cada shard. En caso de pérdida del líder, el nuevo líder replica el estado más reciente disponible.

---

## Venta Online vs Offline
### Venta Online
- La estación envía VentaOnline al Gateway (TCP).
- El Gateway verifica la validez HMAC y determina el shard.
- El shard líder verifica el saldo y realiza commit distribuido con sus réplicas.
- El Gateway responde con VentaAutorizada o VentaRechazada.
- Si la venta impacta el saldo total o límites, el shard recalcula semáforos y emite actualizaciones event-driven.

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

## Casos de Interés
### Estación desconectada

- El sistema local usa semáforos (verde/rojo) para permitir o denegar ventas.
- Al reconectarse, reenvía ventas pendientes al Gateway, que las aplica al shard correspondiente.

### Caída del líder de shard

- Réplicas detectan ausencia de HeartbeatLider.
- Se ejecuta el algoritmo Bully para elegir un nuevo líder.
- El nuevo líder recupera estado y reanuda la replicación.

### Cambio de límites por empresa

- El Gateway recibe el cambio y lo reenvía al shard correspondiente.
- El shard actualiza límites y recalcula semáforos.
- Si hay cambios de color, emite evento al Gateway backup, que notifica a las estaciones.

---
