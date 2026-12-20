# Distributed fuel payment system (Rust)

A distributed system for fleet fuel cards, based on a fuel company case study. Gas stations validate each sale against the spending limits of the company that owns the card. The data is sharded by region and replicated, so the system keeps working when nodes fail.

**Course:** Programación Concurrente, FIUBA (University of Buenos Aires), 2025. **Team of 4:** Josefina Marianelli Keichian, Tania Friedenberger, Marcos García Neira, and Gerónimo Paulozzi.

## Highlights
- **Actor model:** built with Actix, with async networking on Tokio over a custom TCP protocol.
- **Sharding:** regional shards with master/replica roles. Requests for a company in another region are forwarded to the right master.
- **Leader election:** the bully algorithm elects a new master when the current one fails.
- **Offline buffer:** stations keep selling while their shard is unreachable, and sync when it comes back.
- **Admin process:** registers companies and updates card limits.

## My part
- Design and process diagrams.
- Leader election (bully algorithm) and leader notification.
- Shard replication.
- Shard–station connections and request redirection between shards.
- Company registration in the admin process.

---

*Original documentation (Spanish) below.*

## Trabajo práctico 2 (2C2025)

## Integrantes del grupo: Mientras (True)

| Nombre y Apellido | Padrón |
| :--- | :--- |
| Josefina, Marianelli Keichian | 106791 |
| Tania, Friedenberger | 108823 |
| Gerónimo, Paulozzi | 102340 |
| Marcos, García Neira  | 110363 |


## Arquitectura:

El sistema utiliza una arquitectura distribuida y escalable basada en la coordinación de múltiples actores Actix que se comunican exclusivamente mediante el protocolo TCP (usando el módulo `ypf_tcp`).

### Diagrama:

<img width="1033" height="801" alt="image" src="https://github.com/user-attachments/assets/7e22c2a5-1c3b-44a4-b52d-59a5ee85d5cb" />


### Componentes y Roles:

| Actor | Rol en la Arquitectura | Comunicación |
| :--- | :--- | :--- |
| **`Cliente`** | **Iniciador de Ventas / Cliente TCP.** Simula la interacción del usuario final. Mantiene conexiones persistentes (`TcpClient`) con las **Estaciones** para iniciar las cargas de combustible. | Cliente → Estación |
| **`Estacion`** | **Punto de Venta / Coordinador Local.** Actúa como servidor TCP para el Cliente y como Cliente TCP para el Shard Líder. Valida ventas y gestiona el **Buffer Offline**. | Cliente ↔ Estación / Estación ↔ Shard |
| **`Shard`** | **Datastore Distribuido / Sharding.** Almacena la data crítica (gastos/límites) de una región (Cluster). Mantiene la consistencia mediante roles **Master**/**Replica** y realiza **Forwarding** a otras regiones. | Servidor para Estación, Admin, Empresa. Cliente para otros Shards (Masters). |
| **`Admin`** | **Gestor de Configuración Central.** Carga la configuración de Shards y Empresas, e inicia procesos de cambio de límites. | Cliente → Shard (Envío de comandos). |

### Flujo de Datos Principal (Venta de Combustible)

1.  **Inicio:** El `Cliente` envía un comando `CARGAR_VEHICULO` a la `Estacion` vía TCP.
2.  **Validación:** La `Estacion` se comunica con el `Shard` (Master de su región) a través de su `cliente_shard` (`TcpClient`) para validar el límite de la tarjeta.
3.  **Forwarding (Opcional):** Si la empresa no pertenece a la región del `Shard`, este enruta la solicitud al `Shard Master` correcto (utilizando `masters_por_cluster`).
4.  **Actualización:** Una vez validada, la `Estacion` envía una confirmación al `Shard` para actualizar el gasto.
5.  **Offline:** Si el `Shard` no responde, la `Estacion` guarda la venta en `buffer_offline` para su posterior sincronización.

---

## Protocolo seleccionado: `TCP` 

Seleccionamos el protocolo TCP. Implementamos las funciones de bajo nivel para establecer y gestionar las comunicaciones TCP del sistema, utilizando el runtime `tokio` para manejar operaciones asíncronas de red. Proporciona una interfaz simple para que los actores Actix puedan enviar y recibir mensajes a través de la red.

### Estructuras y Tipos:

| Estructura / Tipo | Archivo  | Descripción                                                                                                                                       |
| :---------------- | :------- | :------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TcpClient`       | `tcp.rs` | **Cliente TCP persistente.** Mantiene una conexión `TcpStream` abierta (split en lector/escritor) para múltiples operaciones de request/response. |
| `TcpLine`         | `tcp.rs` | **Mensaje Actix.** Encapsula una línea de texto (`String`) recibida por el listener TCP para entregarla a un actor.                               |
| `LineHandler`     | `tcp.rs` | Alias de función para callbacks de líneas entrantes (`Arc<dyn Fn(String) + Send + Sync>`).                                                        |

### Detalles de `TcpClient`

```rust
pub struct TcpClient {
    addr: String,
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}
```

* **`reader` / `writer`**: Mitades separadas del `TcpStream` para lectura y escritura concurrente.
* **`BufReader`**: Optimiza la lectura de líneas.

### Funcionalidades:

#### 1. Servidor / Listener TCP (`spawn_listener`)

* Abre un `TcpListener` en la dirección indicada.
* Acepta conexiones entrantes en un bucle asíncrono con `tokio::spawn`.
* Cada línea recibida se convierte en `TcpLine` y se envía al actor destino (`Recipient<TcpLine>`).

#### 2. Cliente Persistente (`TcpClient`)

| Método                            | Propósito         | Descripción                                                      |
| :-------------------------------- | :---------------- | :--------------------------------------------------------------- |
| `connect(addr: &str)`             | Inicialización    | Conecta al servidor, divide el stream y devuelve un `TcpClient`. |
| `send_line(&mut self, msg: &str)` | Envío / Respuesta | Envía `msg` con `\n` y espera la respuesta del servidor.         |

**Errores en `send_line`:** Si el servidor cierra la conexión, se retorna un `io::Error` para forzar reconexión por parte del actor llamador.

## Cliente

Implementamos el actor `Cliente` utilizando el framework Actix en Rust. El actor `Cliente` gestiona la conexión con múltiples estaciones y permite al usuario interactuar con ellas mediante comandos en la terminal.

### Estructura (structs):

Las siguientes estructuras de datos son utilizadas para definir la configuración del cliente y su estado interno:

| Estructura     |  Descripción                                                                                                                 |
| :------------- | :-------------------------------------------------------------------------------------------------------------------------- |
| `ClienteJson`  | Estructura utilizada para deserializar la configuración del cliente desde un archivo JSON.                                  |
| `EstacionJson` | Estructura auxiliar dentro de `ClienteJson` para la configuración de una estación.                                          |
| `Cliente`      | **El actor** Contiene el ID, nombre del cliente, y un mapa de estaciones con su host y la conexión TCP asociada. |

### Struct Cliente:

```rust
pub struct Cliente {
    pub cliente_id: u64,
    pub nombre: String,
    pub estaciones: HashMap<EstacionId, (String, Option<TcpClient>)>,
}
```

* **`cliente_id`**: Identificador único del cliente.
* **`nombre`**: Nombre del cliente.
* **`estaciones`**: Un mapa donde la clave es el `EstacionId` y el valor es una tupla: `(host, Option<TcpClient>)`.

  * `host`: La dirección del host de la estación (e.g., `"127.0.0.1:8080"`).
  * `Option<TcpClient>`: La conexión TCP activa con la estación, si existe. `None` si está desconectado.

### Mensajes:

El actor `Cliente` se comunica y maneja la lógica mediante los siguientes mensajes (implementados con el trait `Message` de Actix):

| Mensaje            | Archivo      | Propósito                                                                                                                     | Campos Relevantes                                                              |
| :----------------- | :----------- | :---------------------------------------------------------------------------------------------------------------------------- | :----------------------------------------------------------------------------- |
| `SendTcp`          | `cliente.rs` | Envía una línea de texto a una estación específica a través de TCP.                                                           | `estacion_id: EstacionId`, `line: String`                                      |
| `PrintState`       | `cliente.rs` | Imprime el estado actual del cliente y sus conexiones con las estaciones.                                                     | N/A                                                                            |
| `CargarVehiculo`   | `cliente.rs` | Simula la carga de combustible en una estación específica. Es generado a partir de un comando de terminal.                    | `estacion_id: EstacionId`, `surtidor_id: u32`, `tarjeta_id: u64`, `monto: u64` |
| `EstacionesOnline` | `cliente.rs` | Envía el comando "ONLINE" a todas las estaciones configuradas para verificar su estado.                                       | N/A                                                                            |
| `TcpLine`          | `ypf_tcp`    | Mensaje utilizado internamente por `ypf_tcp` para entregar líneas de texto recibidas por el listener TCP o desde la terminal. | `0: String`                                                                    |

### Comandos de Terminal (mensajes por terminal):

El actor `Cliente` implementa un lector de terminal (`spawn_terminal_reader`) que convierte ciertas entradas del usuario en mensajes para el propio actor (`Handler<TcpLine>`).

| Comando           | Formato de Entrada                                    | Mensaje Interno    | Descripción                                                                      |
| :---------------- | :---------------------------------------------------- | :----------------- | :------------------------------------------------------------------------------- |
| `PRINT`           | `PRINT`                                               | `PrintState`       | Muestra el estado actual del cliente y sus conexiones.                           |
| `CARGAR_VEHICULO` | `CARGAR_VEHICULO <est_id> <sur_id> <tarj_id> <monto>` | `CargarVehiculo`   | Simula una carga de combustible enviando `NUEVO_VEHICULO` a la estación vía TCP. |
| `ONLINE`          | `ONLINE`                                              | `EstacionesOnline` | Envía `ONLINE` a todas las estaciones configuradas.                              |

#### Ejemplo de uso:

```bash
CARGAR_VEHICULO 1 2 10001 5000
```

*(Carga de $5000 en el surtidor 2 de la estación 1, con tarjeta 101)*

### Flujo de Estados y Conexión

El estado de conexión de cada estación se gestiona en el `HashMap` `estaciones` del actor `Cliente`:

* **Estado inicial:** Todas las estaciones comienzan como **No conectadas** (`None`).

* **Comando de Terminal / Mensaje `SendTcp`:**

  1. Se recibe un comando que requiere comunicación (ej. `CARGAR_VEHICULO`, `ONLINE`).
  2. Se envía un mensaje `SendTcp` al propio actor.
  3. El `Handler<SendTcp>` toma la conexión actual (`conn_slot.take()`).
  4. Se ejecuta la tarea asíncrona `enviar_linea`.
  5. Si no había conexión, se intenta establecer una nueva (`TcpClient::connect(&host)`).
  6. Si la conexión es exitosa, se envía la línea (`cli.send_line(&line)`).
  7. La conexión vuelve al *slot* (`*slot = nuevo_conn`). Si falla, queda en `None`.

Este mecanismo reutiliza conexiones ya establecidas y reconecta automáticamente cuando es necesario.

### Inicialización:

1. Lee la ruta de un archivo JSON de configuración (por defecto `cliente.json`).
2. Instancia el actor con `Cliente::start_from_json(path)`.
3. Inicia el actor (`cliente.start()`), lo que dispara:
   * El lector de terminal.
   * Un listener TCP en `127.0.0.1:4500 + cliente_id`.
4. Mantiene el sistema Actix en ejecución indefinidamente esperando comandos y conexiones TCP.
5. Espera la señal Ctrl+C para terminar la ejecución.

## Admin

Implementamos el actor `Admin` utilizando el framework Actix en Rust. El actor `Admin` actúa como el punto de control centralizado, gestionando la configuración de la infraestructura, la carga de datos de empresas y la distribución de la información de tarjetas en diferentes regiones (shards).

### Estructuras (Structs)

| Estructura      | Archivo    | Descripción                                                                                                        |
| :-------------- | :--------- | :----------------------------------------------------------------------------------------------------------------- |
| `AdminJson`     | `admin.rs` | Estructura principal para deserializar la configuración inicial, conteniendo la lista de `regiones` a administrar. |
| `TarjetaConfig` | `admin.rs` | Configuración de límites y saldo local de una tarjeta dentro del JSON de la Empresa.                               |
| `TarjetaShard`  | `admin.rs` | Representación de la información de una tarjeta que se almacena y se envía al Shard.                               |
| `EmpresaJson`   | `admin.rs` | Datos de la empresa registrada, su región asignada y sus tarjetas.                                                 |
| `Admin`         | `admin.rs` | Estado principal del actor Admin: regiones, empresas y conexiones TCP.                                             |

### Detalles de `Admin`

```rust
pub struct Admin {
    pub shards: HashMap<RegionId, (Option<String>, Option<TcpClient>)>,
    pub empresas: HashMap<u64, EmpresaJson>,
    pub conexiones: HashMap<String, Option<TcpClient>>,
}
```

* **`shards`**: Mapa `RegionId -> (Option<host>, Option<TcpClient>)`.

  * `Option<String>`: dirección (host) del Shard Master actual.
  * `Option<TcpClient>`: conexión persistente, si está activa.
* **`empresas`**: Empresas cargadas desde JSON.
* **`conexiones`**: Conexiones TCP temporales para comandos directos.

### Mensajes:

| Mensaje            | Archivo    | Propósito                                                                       |
| :----------------- | :--------- | :------------------------------------------------------------------------------ |
| `PrintAdmin`       | `admin.rs` | Muestra el estado actual del Admin.                                             |
| `SendTcp`          | `admin.rs` | Envía un mensaje TCP a un host específico.                                      |
| `TcpLine`          | `ypf_tcp`  | Mensajes entrantes por TCP o terminal.                                          |

### Comandos de Terminal

| Comando                  | Formato                             | Acción                                         |
| :----------------------- | :---------------------------------- | :--------------------------------------------- |
| `PRINT`                  | `PRINT`                             | Muestra el estado del Admin.                   |
| `REGISTRAR_EMPRESA`      | `REGISTRAR_EMPRESA <path_json>`     | Registra empresa y le envía tarjetas al shard. |
| `CAMBIAR_LIMITE_TARJETA` | `CAMBIAR_LIMITE_TARJETA <id> <lim>` | Broadcast a todos los shards.                  |
| `CONSULTAR_SALDO_TARJETA`| `CONSULTAR_SALDO_TARJETA <tarjeta_id>` | Consulta saldo tarjeta por su id.          |
| `CONSULTAR_SALDO_EMPRESA`| `CONSULTAR_SALDO_EMPRESA <empresa_id>` | Consulta saldo tarjeta por su id.          |
| `TCP`                    | `TCP <host> <msg>`                  | Envío TCP directo.                             |

### Lógica de Distribución

#### 1. Registrar Empresa

1. Se carga el JSON.
2. Se guardan los datos en `self.empresas`.
3. Se arma la lista de `TarjetaShard`.
4. Se obtiene el host del Shard Master según `region

### Inicialización:

1. Define la ruta de configuración (`config/admin.json`).
2. Instancia el actor `Admin` llamando a `Admin::start_from_json(path)`.
3. Inicia el actor (`_addr = Admin::start()`).
4. Mantiene el sistema Actix en ejecución indefinidamente esperando comandos y conexiones TCP.

## Estación + Surtidor

Implementa los actores `Estacion` y `Surtidor` utilizando el framework Actix en Rust. La **Estación** actúa como el punto de venta y coordinador local, interactuando con los surtidores y comunicándose con el Shard Líder para validar y sincronizar las ventas.

### Estructuras (Structs):

| Estructura      | Archivo       | Descripción                                                                   |
| :-------------- | :------------ | :---------------------------------------------------------------------------- |
| `Venta`         | `surtidor.rs` | Representa una transacción de combustible.                                    |
| `EstacionState` | `estacion.rs` | Estado persistente de la estación, incluyendo `id` y `buffer_offline`.        |
| `Estacion`      | `estacion.rs` | Actor principal que contiene el estado, surtidores y conexión al shard líder. |
| `Surtidor`      | `surtidor.rs` | Actor auxiliar que simula un surtidor físico.                                 |

### Struct Estacion:

```rust
pub struct Estacion {
    pub id: EstacionId,
    pub surtidores: HashMap<SurtidorId, Addr<Surtidor>>,
    pub shard_addr: Option<String>,
    pub cliente_shard: Option<TcpClient>,
    pub buffer_offline: Vec<Venta>,
}
```

### Struct Surtidor:

```rust
pub struct Surtidor {
    pub id: SurtidorId,
    pub estacion_addr: Addr<Estacion>,
    pub cola_espera: VecDeque<(TarjetaId, u64)>,
    pub cola_terminados: Vec<Venta>,
    pub ocupado: bool,
}
```

### Mensajes:

| Mensaje             | Archivo                      | Origen   | Destino           | Propósito                         |
| :------------------ | :--------------------------- | :------- | :---------------- | :-------------------------------- |
| `NuevoVehiculo`     | `surtidor.rs`, `estacion.rs` | Cliente  | Estacion/Surtidor | Inicio de carga.                  |
| `CargaCompleta`     | `surtidor.rs`                | Surtidor | Estacion          | Notifica venta finalizada.        |
| `EnviarUpdateShard` | `estacion.rs`                | Interno  | Estacion          | Intento de enviar buffer offline. |

### Flujo de Venta y Sincronización:

#### 1. Inicio de la Carga

1. Estacion recibe `NuevoVehiculo`.
2. Delegación al surtidor.
3. Si el surtidor está libre, inicia carga; si no, encola.

#### 2. Finalización

1. Simulación temporal.
2. Crea `Venta`.
3. Notifica a Estacion.
4. Atiende siguiente en cola.

#### 3. Sincronización con Shard Líder

* Si envío exitoso: finaliza.
* Si falla: guarda en `buffer_offline`.
* Persiste en disco.

#### 4. Reconciliación Offline

La estación reintenta enviar el buffer al reconectarse.

### Inicialización:

1. Lee ID de estación.
2. Instancia `Estacion`.
3. Inicia actor.
4. Espera Ctrl+C.
5. Mantiene el sistema Actix en ejecución indefinidamente esperando comandos y conexiones TCP.

#### ejemplo inicio estación con id 5:
```Rust
cargo run -p ypf_estacion 5
```

## Shard

Implementamos el actor **Shard** utilizando Actix. El Shard es un componente fundamental para la distribución horizontal de datos (Sharding).

## Funciones principales

### **Sharding (Regionalización)**

Almacena los límites y gastos de un subconjunto de empresas (una región o "cluster"), identificado por un `RegionName` (ej. `"NORTE"`, `"SUR"`).

### **Replicación**

Mantiene la alta disponibilidad dentro de su cluster actuando como **Master** o **Replica**, y utiliza replicación de datos.

### **Enrutamiento (Forwarding)**

Dirige las peticiones que no le pertenecen al Shard Master correcto de otra región.

---

### Estructuras (Structs):

| **Estructura** | **Archivo** | **Descripción**                                                                                                                       |
| -------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| **RegionName** | `shard.rs`  | Alias para `String` que identifica la región o cluster.                                                                               |
| **Role**       | `shard.rs`  | Enum que define el rol del Shard: `Master` o `Replica`.                                                                               |
| **PeerInfo**   | `shard.rs`  | Información de un Shard par, incluye `id` y `addr`.                                                                                   |
| **ShardState** | `shard.rs`  | Estado persistente del Shard: gastos y límites almacenados en JSON.                                                                   |
| **Shard**      | `shard.rs`  | Actor principal. Contiene rol, topología, estado, conexiones TCP y un buffer de transacciones en preparación (`empresas_preparadas`). |

---

### Struct Shard:

```rust
pub struct Shard {
    pub id: ShardId,
    pub addr: String,
    pub peers: Vec<PeerInfo>,
    pub role: Role,
    pub estaciones: Vec<String>,
    pub cluster_id: RegionName,
    pub masters: Vec<PeerInfo>,
    masters_por_cluster: HashMap<RegionName, (ShardId, String)>,
    gastos: HashMap<EmpresaId, HashMap<TarjetaId, u64>>,
    limites_empresas: HashMap<EmpresaId, u64>,
    limites_tarjetas: HashMap<TarjetaId, u64>,
    leader_id: Option<ShardId>,
    en_eleccion: bool,
    recibio_ok: bool,
    last_heartbeat: Option<Instant>,
    cluster_conns: HashMap<String, TcpClient>,
    empresas_por_region: HashMap<EmpresaId, RegionName>,
    pub admin_addr: Option<String>,
    empresas_preparadas: HashMap<EmpresaId, PrepareEmpresa>,
}
```

---

### Topología y Conexiones

#### **peers**

Réplicas dentro del mismo cluster. Se usan para replicación y para el algoritmo Bully.

#### **masters**

Lista de Shards Master de otros clusters. Usados como destino inicial del forwarding inter-región.

#### **masters_por_cluster**

Mapa dinámico de qué Shard es el Master actual por región.

---

### Estado de Consistencia y Bully

| Campo            | Propósito                                               |
| ---------------- | ------------------------------------------------------- |
| `role`           | Indica si este shard es Master o Replica.               |
| `leader_id`      | ID del Master actual del cluster.                       |
| `last_heartbeat` | Usado para detectar caída del Master.                   |
| `en_eleccion`    | Flag interno del algoritmo Bully.                       |
| `recibio_ok`     | Indica si un par con mayor ID respondió en la elección. |

---

### Mensajes:

| Mensaje                                     | Origen   | Propósito                                       |
| ------------------------------------------- | -------- | ----------------------------------------------- |
| **ValidarVenta**                            | Estación | Verifica saldo, límite y disponibilidad.        |
| **UpdateSpending**                          | Estación | Actualiza los gastos tras una venta confirmada. |
| **QueryEmpresa**                            | Empresa  | Devuelve límites y gastos acumulados.           |
| **REGISTRAR_TARJETAS**                      | Admin    | Persiste tarjetas de una nueva empresa.         |
| **CAMBIAR_LIMITE_TARJETA**                  | Admin    | Modifica límite de una tarjeta.                 |
| **ELECTION / OK / COORDINATOR / HEARTBEAT** | Shards   | Mensajería del algoritmo Bully.                 |

---

### Flujo de Datos y Forwarding

La función central del Shard es **forward_or_handle_local**, que implementa:

#### 1. **Determinación de Dueño**

Usa `empresas_por_region` para saber qué Shard Master maneja la empresa.
Si la empresa no existe → `EMPRESA_DESCONOCIDA`.

#### 2. **Manejo Local**

Si el Shard actual es el dueño → procesa validación o actualización.

#### 3. **Forwarding (Inter-Cluster)**

Si el dueño está en otro cluster:

* la solicitud se envía al Master correspondiente (`owner_addr`)
* usando el pool persistente de conexiones TCP (`cluster_conns`).

Este pool se gestiona con estructuras thread-safe (`Arc<Mutex<…>>`) para permitir uso concurrente.

## Flujo de Replicación de Estado

El Master es el único autorizado a modificar el estado del cluster. El sistema utiliza dos modelos de consistencia dependiendo de la criticidad de la operación:

### 1. Consistencia Eventual (Operaciones Frecuentes)

Para operaciones de alta frecuencia como `UpdateSpending`, se utiliza un modelo *Master-Réplica Asíncrono*, que proporciona consistencia eventual.

* El Master aplica la operación y responde inmediatamente al cliente.
* La actualización se replica asincrónicamente a todas las réplicas del cluster, garantizando que converjan al estado del Master.

### 2. Consistencia Transaccional (Operaciones Críticas)

Para operaciones críticas que involucran múltiples Shards o la integridad de datos fundamentales, como el registro inicial de una empresa (`REGISTRAR_TARJETAS`), se implementa el protocolo **Two-Phase Commit (2PC)** para asegurar Atomicidad y Consistencia Fuerte (ver sección `2PC`).

### Inicialización

1. Lee el `ShardId` desde la terminal.
2. Carga `cluster_config.json`.
3. Instancia `Shard::new(...)`.
4. Inicia el actor (`.start()`) y el listener TCP.
5. Espera `Ctrl+C`.
6. Mantiene el sistema Actix en ejecución indefinidamente esperando comandos y conexiones TCP.

#### Ejemplo:

```bash
cargo run -p ypf_shard 3
```

## Consistencia Transaccional: Implementación de 2PC

Para garantizar que el registro de una nueva empresa y sus tarjetas —una operación crítica que afecta potencialmente a múltiples réplicas y debe ser atómica— se realice completamente o no se realice en absoluto, se utiliza el protocolo **Two-Phase Commit (2PC)**.

El protocolo 2PC requiere:

* **Coordinador**: el Admin o el Shard que recibe la petición `REGISTRAR_TARJETAS`.
* **Participantes**: los Shards involucrados.

### Mensajes Clave (Actix)

| Mensaje               | Propósito                                                         | Fase 2PC         |
| --------------------- | ----------------------------------------------------------------- | ---------------- |
| **PrepareEmpresaMsg** | El Coordinador envía los datos para que el Shard los reserve.     | Fase 1: Voto     |
| **CommitEmpresaMsg**  | El Coordinador ordena aplicar la transacción de forma permanente. | Fase 2: Decisión |
| **AbortEmpresaMsg**   | El Coordinador ordena descartar los datos reservados.             | Fase 2: Decisión |

### Fases del Protocolo

#### **Fase 1: Voto / Preparación**

1. Recepción de `PrepareEmpresaMsg`: el Shard recibe un `PrepareEmpresa` con la información completa de la empresa a registrar.
2. **Voto Positivo (VOTE_YES)**:

   * El Shard está disponible y no hay conflictos.
   * Reserva el estado temporal en `self.empresas_preparadas`.
   * Responde afirmativamente al Coordinador.
3. **Voto Negativo (VOTE_NO)**:

   * El Shard no puede garantizar el Commit.
   * Responde negativamente.

#### **Fase 2: Decisión / Commit**

1. El Coordinador espera todas las respuestas.
2. **Si todos votan SÍ**:

   * Envía `CommitEmpresaMsg`.
   * El Shard mueve los datos desde `empresas_preparadas` al estado persistente (`gastos`, `limites_empresas`, `empresas_por_region`, `limites_tarjetas`).
   * Elimina la entrada del buffer temporal.
3. **Si algún Shard vota NO o hay Timeout**:

   * Envía `AbortEmpresaMsg`.
   * El Shard descarta los datos temporales en `empresas_preparadas`.

Este mecanismo asegura atomicidad total y consistencia fuerte en todas las réplicas participantes durante el registro de nuevas empresas y sus tarjetas.


## Algoritmo Bully (Elección de Líder)

La alta disponibilidad y la consistencia de datos dentro de cada región (Cluster) se implementan mediante el **Algoritmo de Bully**. Este algoritmo asegura que, ante la caída del *Shard Master*, un nuevo líder sea elegido automáticamente entre las réplicas disponibles.

### 1. Detección de Fallo del Líder

#### Heartbeats  
El *Shard Master* envía periódicamente mensajes de **heartbeat** a todas sus réplicas (*peers*).

#### Timeout  
Cada Replica ejecuta un *periodic check* (usando `ctx.run_later` de Actix) para monitorear el `last_heartbeat` del líder actual.  
Si no se recibe un heartbeat dentro de un tiempo predefinido, la réplica **asume que el líder cayó** e inicia una elección.

---

### 2. Inicio de la Elección

#### Mensaje `ELECTION`  
El Shard que detecta el fallo (**P**) comienza una elección.  
Envía un mensaje `ELECTION` a **todos los peers de su mismo cluster que tengan un ID numérico mayor** que el suyo.

---

### 3. Proceso de Votación

#### Respuesta `OK`
Si un Shard (**Q**) con ID mayor recibe un `ELECTION`, debe responder con un mensaje `OK`.

- La respuesta `OK` indica al iniciador (**P**) que hay un nodo con ID superior disponible para liderar.
- Luego, **Q inicia su propia elección**, enviando `ELECTION` a IDs mayores que el suyo.

#### Ausencia de Respuesta (Timeout)
Si **P** no recibe ningún `OK` después de un timeout, interpreta que **es el ID más alto disponible**.

---

### 4. Declaración del Nuevo Líder

#### Mensaje `COORDINATOR`  
El Shard que gana la elección (el que no recibe `OK` de nadie superior) **se proclama como nuevo Master**.  
Envía un mensaje `COORDINATOR` a todos los otros peers de su cluster.

#### Actualización de Roles  
Al recibir `COORDINATOR`, los demás Shards:

- Actualizan su `role` a **Replica**.  
- Actualizan su `leader_id` al ID del nuevo Master.

---

### Resumen

Este mecanismo garantiza que **el Shard disponible con el identificador numérico más alto** se convierta en el Master de la región, manteniendo la **alta disponibilidad** y la **consistencia** de las operaciones del cluster.

---

## Flujo de Replicación de Estado y Consistencia

El Master es el único autorizado a modificar el estado del cluster. Una vez aplicada una operación de escritura en el Master, esta se replica asincrónicamente a todas las réplicas.

### Flujo Operacional

1. **Aplicación Local:** El Master recibe una operación crítica (ValidarVenta, ActualizarLimiteEmpresa, etc.) y la aplica inmediatamente.
2. **Respuesta al Cliente:** La respuesta se devuelve apenas se actualiza el estado local.
3. **Replicación Asíncrona:** El Master envía la actualización a sus réplicas usando `tokio::spawn` y reutilizando conexiones TCP. Este proceso no bloquea al Shard.

### Modelo de Consistencia

El sistema sigue un modelo **Master-Réplica Asíncrono**, proporcionando **consistencia eventual**. Las réplicas pueden estar levemente atrasadas, pero convergen al estado del Master.

### Operaciones con Replicación

| Mensaje Actix                     | Función de Replicación      | Destino  | Formato TCP                                      |
| --------------------------------- | --------------------------- | -------- | ------------------------------------------------ |
| `UpdateSpending` / `ValidarVenta` | `replicar_update_gastos`    | Réplicas | `UPDATE <empresa_id> <tarjeta_id> <monto>`       |
| `ActualizarLimiteEmpresa`         | `replicar_limite_empresa`   | Réplicas | `CAMBIAR_LIMITE_EMPRESA <emp_id> <nuevo_limite>` |
| `ActualizarLimiteTarjeta`         | `replicar_limite_tarjeta`   | Réplicas | `CAMBIAR_LIMITE_TARJETA <tar_id> <nuevo_limite>` |
| `RegistrarEmpresa`                | `replicar_registro_empresa` | Réplicas | JSON original de `RegistrarEmpresa`              |

---

### EJECUCION

Se proporcionan dos scripts para facilitar la ejecucion de todo el programa. run_all.sh y run_shard.rs.

Estando parado en ypf_ruta:
```bash
./run_all.sh
```
y luego Estando parado en ypf_ruta/ypf_shard/src:
```bash
./run_shard.sh
```
---