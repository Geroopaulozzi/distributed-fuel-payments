# YPF Ruta – Shard con elección de líder (Bully)

Este componente (`ypf_shard`) implementa un shard del sistema YPF Ruta con:

- almacenamiento de gastos por empresa/tarjeta,
- cluster de shards,
- elección automática de líder usando el algoritmo de **Bully**,
- detección de falla del líder mediante **heartbeats**.

---

## Cómo ejecutar el cluster

### 1. Configurar los nodos

En la raíz de `ypf_ruta`, crear `cluster_config.json`:

```json
{
  "shards": [
    { "id": 1, "addr": "127.0.0.1:4001" },
    { "id": 2, "addr": "127.0.0.1:4002" },
    { "id": 3, "addr": "127.0.0.1:4003" }
  ]
}
```
### 2. Levantar los tres shards (demo rápida)

Desde ypf_ruta/:
```bash
  run_shard.sh
```
### 3. Cómo funciona el algoritmo de Bully (versión resumida)

- Cada shard tiene un ID numérico (1, 2, 3, …) y conoce a los demás (ID + dirección).

- Al arrancar, todos inician una elección:
  - Cada shard envía ELECTION <mi_id> a los shards con ID mayor.

  - Si un shard recibe ELECTION desde un ID menor, responde ELECTION_OK y, si corresponde, arranca su propia elección.

  - Si un shard no recibe ningún ELECTION_OK de IDs mayores, se proclama líder y manda COORDINATOR <mi_id> al resto.

  - Los demás se marcan como réplicas, guardan quién es el líder y terminan la elección.

#### Heartbeats y fallas

- El líder envía periódicamente mensajes HEARTBEAT <id_lider> a todos.

- Cada réplica guarda la hora del último heartbeat recibido.

- Si una réplica pasa demasiado tiempo sin heartbeat del líder asume que el líder cayó, borra leader_id e inicia una nueva elección Bully.

- El shard con ID más alto que siga vivo se convierte en el nuevo líder.

- Con esto el cluster garantiza que siempre haya a lo sumo un líder, ante la caída del líder, las réplicas se reorganizan automáticamente y eligen otro.