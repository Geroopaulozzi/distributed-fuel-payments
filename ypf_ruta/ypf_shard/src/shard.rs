use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use std::{fs, path::Path};
use std::sync::Arc;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio::sync::Mutex;
use ypf_tcp::{TcpClient, TcpLine};



// ===============================
//           Tipos
// ===============================

pub type TarjetaId = u64;
pub type EmpresaId = u64;
pub type ShardId = u64;

pub type RegionName = String;

#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub id: ShardId,
    pub addr: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Role {
    Master,
    Replica,
}


// ===============================
//       Persistencia
// ===============================

#[derive(Serialize, Deserialize)]
struct ShardState {
    role: Role,
    gastos: HashMap<EmpresaId, HashMap<TarjetaId, u64>>,
    limites_empresas: HashMap<EmpresaId, u64>,
    limites_tarjetas: HashMap<TarjetaId, u64>,
    #[serde(default)]
    empresas_por_region: HashMap<EmpresaId, RegionName>,
}

// impl ShardState {
//     const FILE: &'static str = "data/shard_state.json";
// }

// ===============================
//       Mensajes Actix
// ===============================

#[derive(Message)]
#[rtype(result = "RespuestaUpdate")]
pub struct UpdateSpending {
    pub empresa_id: EmpresaId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
}

#[derive(Debug, Clone)]
pub struct RespuestaUpdate {
    pub ok: bool,
    pub empresa_total: u64,
    pub tarjeta_total: u64,
}

#[derive(Message)]
#[rtype(result = "RespuestaQuery")]
pub struct QueryEmpresa {
    pub empresa_id: EmpresaId,
}

#[derive(Debug, Clone)]
pub struct RespuestaQuery {
    pub saldos_tarjetas: HashMap<TarjetaId, u64>,
    pub empresa_total: u64,
}

#[derive(Message)]
#[rtype(result = "RespuestaQueryTarjeta")]
pub struct QueryTarjeta {
    pub tarjeta_id: TarjetaId,
}

#[derive(Debug, Clone)]
pub struct RespuestaQueryTarjeta {
    pub saldo: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarLimiteEmpresa {
    pub empresa_id: EmpresaId,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarLimiteTarjeta {
    pub tarjeta_id: TarjetaId,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "RespuestaValidarVenta")]
pub struct ValidarVenta {
    pub empresa_id: EmpresaId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
}

#[derive(Debug, Clone)]
pub struct RespuestaValidarVenta {
    pub autorizada: bool,
    pub razon: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Election {
    pub from_id: ShardId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ElectionOk {
    pub from_id: ShardId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CoordinatorMsg {
    pub leader_id: ShardId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct HeartbeatMsg {
    pub leader_id: ShardId,
}


#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[rtype(result = "()")]
pub struct RegistrarEmpresa {
    pub region_id: RegionName,
    pub empresa_id: u64,
    pub nombre: String,
    pub limite_empresa: u64,
    pub tarjetas: Vec<Tarjeta>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Tarjeta {
    pub tarjeta_id: u64,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PrepareEmpresa {
    pub empresa_id: u64,
    pub nombre: String,
    pub region_id: RegionName,
    pub limite_empresa: u64,
    pub tarjetas: Vec<Tarjeta>,
}


#[derive(Message)]
#[rtype(result = "Option<(ShardId, String)>")]
pub struct MasterParaEmpresa {
    pub empresa_id: EmpresaId,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct GlobalMasterMsg {
    pub cluster_id: RegionName,
    pub master_id: ShardId,
    pub master_addr: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PrepareEmpresaMsg {
    pub empresa: PrepareEmpresa,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CommitEmpresaMsg {
    pub empresa_id: EmpresaId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortEmpresaMsg {
    pub empresa_id: EmpresaId,
}

// ===============================
//             SHARD
// ===============================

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

impl Shard {
    pub fn new(
        id: ShardId,
        cluster_id: RegionName,
        role: Role,
        addr: String,
        peers: Vec<PeerInfo>,
        estaciones: Vec<String>,
        masters: Vec<PeerInfo>,
        admin_addr: Option<String>,
    ) -> Self {
        let mut shard = Self {
            id,
            addr,
            peers,
            role,
            estaciones,
            cluster_id,
            masters,
            masters_por_cluster: HashMap::new(),
            gastos: HashMap::new(),
            limites_empresas: HashMap::new(),
            limites_tarjetas: HashMap::new(),
            leader_id: None,
            en_eleccion: false,
            recibio_ok: false,
            last_heartbeat: None,
            cluster_conns: HashMap::new(),
            empresas_por_region: HashMap::new(),
            admin_addr,
            empresas_preparadas: HashMap::new(),
        };

        shard.load_from_disk();
        shard
    }

    fn state_file(&self) -> String {
        format!("data/shard_{}.json", self.id)
    }

    fn to_state(&self) -> ShardState {
        ShardState {
            role: self.role,
            gastos: self.gastos.clone(),
            limites_empresas: self.limites_empresas.clone(),
            limites_tarjetas: self.limites_tarjetas.clone(),
            empresas_por_region: self.empresas_por_region.clone(),
        }
    }

    fn apply_state(&mut self, st: ShardState) {
        self.role = st.role;
        self.gastos = st.gastos;
        self.limites_empresas = st.limites_empresas;
        self.limites_tarjetas = st.limites_tarjetas;
        self.empresas_por_region = st.empresas_por_region;
    }

    fn replicar_update_gastos(
        &mut self,
        ctx: &mut Context<Self>,
        empresa_id: EmpresaId,
        tarjeta_id: TarjetaId,
        monto: u64,
    ) {
        if self.leader_id != Some(self.id) {
            return;
        }

        // Paso 1: clonar destinos
        let destinos: Vec<String> = self
            .peers
            .iter()
            .filter(|p| p.id != self.id)
            .map(|p| p.addr.clone())
            .collect();

        // Paso 2: enviar usando &mut self
        for addr in destinos {
            let linea = format!("UPDATE {} {} {}", empresa_id, tarjeta_id, monto);
            self.enviar_a_peer(ctx, addr, linea);
        }
    }

    fn replicar_limite_empresa(
        &mut self,
        ctx: &mut Context<Self>,
        empresa_id: EmpresaId,
        nuevo_limite: u64,
    ) {
        if self.leader_id != Some(self.id) {
            return;
        }

        let destinos: Vec<String> = self
            .peers
            .iter()
            .filter(|p| p.id != self.id)
            .map(|p| p.addr.clone())
            .collect();

        for addr in destinos {
            let linea = format!("CAMBIAR_LIMITE_EMPRESA {} {}", empresa_id, nuevo_limite);
            self.enviar_a_peer(ctx, addr, linea);
        }
    }

    fn replicar_limite_tarjeta(
        &mut self,
        ctx: &mut Context<Self>,
        tarjeta_id: TarjetaId,
        nuevo_limite: u64,
    ) {
        if self.leader_id != Some(self.id) {
            return;
        }

        let destinos: Vec<String> = self
            .peers
            .iter()
            .filter(|p| p.id != self.id)
            .map(|p| p.addr.clone())
            .collect();

        for addr in destinos {
            let linea = format!("CAMBIAR_LIMITE_TARJETA {} {}", tarjeta_id, nuevo_limite);
            self.enviar_a_peer(ctx, addr, linea);
        }
    }

    fn replicar_registro_empresa(
        &mut self,
        ctx: &mut Context<Self>,
        msg: &RegistrarEmpresa,
    ) {
        // Solo el líder replica
        if self.leader_id != Some(self.id) {
            return;
        }

        // Destinos = peers de este cluster (excepto yo)
        let destinos: Vec<String> = self
            .peers
            .iter()
            .filter(|p| p.id != self.id)
            .map(|p| p.addr.clone())
            .collect();

        // Serializamos el mismo JSON que manda el Admin
        let linea = match serde_json::to_string(msg) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[Shard {}] Error serializando RegistrarEmpresa para replicar: {:?}", self.id, e);
                return;
            }
        };

        for addr in destinos {
            // cada peer recibe exactamente el mismo JSON
            self.enviar_a_peer(ctx, addr, linea.clone());
        }
    }



    pub fn save_to_disk(&self) {
        let path = self.state_file();

        if let Some(parent) = Path::new(&path).parent() {
            let _ = fs::create_dir_all(parent);
        }

        match serde_json::to_string_pretty(&self.to_state()) {
            Ok(json) => {
                if let Err(e) = fs::write(&path, json) {
                    eprintln!("[Shard {}] Error guardando estado en {}: {:?}", self.id, path, e);
                } else {
                     // println!("[Shard {}] Estado guardado en {}", self.id, path);
                }
            }
            Err(e) => eprintln!("[Shard {}] Error serializando estado: {:?}", self.id, e),
        }
    }

    pub fn load_from_disk(&mut self) {
        let path = self.state_file();

        match fs::read_to_string(&path) {
            Ok(data) => match serde_json::from_str::<ShardState>(&data) {
                Ok(st) => {
                    self.apply_state(st);
                    println!("[Shard {}] Estado cargado desde {}", self.id, path);
                }
                Err(e) => eprintln!("[Shard {}] Error parseando estado {}: {:?}", self.id, path, e),
            },
            Err(_) => {
                println!("[Shard {}] No existe estado previo ({}) — iniciando Shard limpio", self.id, path);
            }
        }
    }

    fn apply_update(
        &mut self,
        empresa_id: &EmpresaId,
        tarjeta_id: &TarjetaId,
        monto: u64,
    ) -> (u64, u64) {
        let empresa = self.gastos.entry(*empresa_id).or_insert_with(HashMap::new);
        let tarjeta_total_ref = empresa.entry(*tarjeta_id).or_insert(0);

        *tarjeta_total_ref = tarjeta_total_ref.saturating_add(monto);

        let empresa_total = empresa.values().copied().sum();
        let tarjeta_total = *empresa.get(tarjeta_id).unwrap_or(&0);

        (empresa_total, tarjeta_total)
    }

    fn chequear_timeout_lider(&mut self, ctx: &mut Context<Self>) {
        // Solo me interesa si conozco un líder y NO soy yo
        if let Some(leader_id) = self.leader_id {
            if leader_id != self.id {
                let timeout = Duration::from_secs(6);

                match self.last_heartbeat {
                    Some(ts) if ts.elapsed() > timeout => {
                        println!(
                            "[Shard {}] Timeout de heartbeat del líder {} → inicio nueva elección",
                            self.id, leader_id
                        );
                        self.leader_id = None;
                        self.iniciar_eleccion(ctx);
                    }
                    None => {
                        println!(
                            "[Shard {}] Nunca recibí heartbeat del líder {} → inicio elección",
                            self.id, leader_id
                        );
                        self.leader_id = None;
                        self.iniciar_eleccion(ctx);
                    }
                    _ => {}
                }
            }
        }
    }

    fn enviar_heartbeat_a_peers(&mut self, ctx: &mut Context<Self>) {
        let my_id = self.id;

        // Conjunto de direcciones que corresponden a SHARDS (no estaciones)
        use std::collections::HashSet;
        let peer_addrs: HashSet<&str> = self.peers.iter().map(|p| p.addr.as_str()).collect();

        // Tomamos solo las conexiones vivas que son hacia peers
        let destinos: Vec<String> = self
            .cluster_conns
            .keys()
            .filter(|addr| peer_addrs.contains(addr.as_str()))
            .cloned()
            .collect();

        for addr in destinos {
            let linea = format!("HEARTBEAT {my_id}");
            // println!(
            //     "[Shard {}] Enviando HEARTBEAT a shard ({})",
            //     self.id, addr
            // );
            self.enviar_a_peer(ctx, addr, linea);
        }
    }

    fn enviar_election_ok(&mut self, ctx: &mut Context<Self>, to_id: ShardId) {
        if let Some(peer) = self.peers.iter().find(|p| p.id == to_id) {
            let linea = format!("ELECTION_OK {}", self.id);
            println!(
                "[Shard {}] Enviando ELECTION_OK a shard {to_id} ({})",
                self.id, peer.addr
            );
            self.enviar_a_peer(ctx, peer.addr.clone(), linea);
        } else {
            println!(
                "[Shard {}] No conozco peer {to_id} para ELECTION_OK",
                self.id
            );
        }
    }

    fn anunciar_coordinator(&mut self, ctx: &mut Context<Self>) {
        let my_id = self.id;

        let destinos: Vec<(ShardId, String)> =
            self.peers.iter().map(|p| (p.id, p.addr.clone())).collect();

        for (peer_id, addr) in destinos {
            let linea = format!("COORDINATOR {my_id}");
            println!(
                "[Shard {}] Anunciando COORDINATOR a shard {} ({})",
                self.id, peer_id, addr
            );
            self.enviar_a_peer(ctx, addr, linea);
        }
    }
    fn enviar_election_a_peers_mayores(&mut self, ctx: &mut Context<Self>) {
        let my_id = self.id;
        let peers_mayores: Vec<_> = self
            .peers
            .iter()
            .filter(|p| p.id > my_id)
            .cloned()
            .collect();

        for peer in peers_mayores {
            let linea = format!("ELECTION {my_id}");
            println!(
                "[Shard {}] Enviando ELECTION a shard {} ({})",
                self.id, peer.id, peer.addr
            );
            self.enviar_a_peer(ctx, peer.addr.clone(), linea);
        }
    }

    fn convertirse_en_lider(&mut self, ctx: &mut Context<Self>) {
        println!("[Shard {}] Me proclamo LÍDER (Master)", self.id);

        self.role = Role::Master;
        self.leader_id = Some(self.id);
        self.en_eleccion = false;
        self.recibio_ok = false;
        self.anunciar_coordinator(ctx);
        self.notificar_nuevo_lider(ctx);
        self.anunciar_master_global(ctx);
    }

    pub fn iniciar_eleccion(&mut self, ctx: &mut Context<Self>) {
        if self.en_eleccion {
            println!("[Shard {}] Ya está en elección, la ignoro", self.id);
            return;
        }

        println!("[Shard {}] Iniciando elección Bully...", self.id);

        self.en_eleccion = true;
        self.recibio_ok = false;

        let my_id = self.id;
        let tiene_mayores = self.peers.iter().any(|p| p.id > my_id);

        if !tiene_mayores {
            self.convertirse_en_lider(ctx);
            return;
        }

        self.enviar_election_a_peers_mayores(ctx);

        ctx.run_later(Duration::from_secs(3), |act, ctx| {
            if act.en_eleccion && !act.recibio_ok {
                println!(
                    "[Shard {}] No recibió ELECTION_OK: se proclama líder",
                    act.id
                );
                act.convertirse_en_lider(ctx);
            } else if act.en_eleccion {
                println!(
                    "[Shard {}] Recibió al menos un ELECTION_OK, espera COORDINATOR",
                    act.id
                );
            }
        });
    }
    fn enviar_a_peer(&mut self, ctx: &mut Context<Self>, addr: String, linea: String) {
        let cliente_existente = self.cluster_conns.remove(&addr);

        ctx.spawn(
            enviar_linea_cluster(cliente_existente, addr.clone(), linea)
                .into_actor(self)
                .map(move |nuevo_cli, act, _ctx| {
                    if let Some(cli) = nuevo_cli {
                        act.cluster_conns.insert(addr.clone(), cli);
                    }
                }),
        );
    }
    fn enviar_linea_a_destino(
        &mut self,
        ctx: &mut Context<Self>,
        destino: String,
        linea: String,
    ) {
        let cliente_existente = self.cluster_conns.remove(&destino);

        ctx.spawn(
            enviar_linea_cluster(cliente_existente, destino.clone(), linea)
                .into_actor(self)
                .map(move |nuevo_cli, act, _ctx| {
                    if let Some(cli) = nuevo_cli {
                        act.cluster_conns.insert(destino.clone(), cli);
                    }
                }),
        );
    }

    fn notificar_nuevo_lider(&mut self, ctx: &mut Context<Self>) {
        // Mensaje simple: NUEVO_LIDER <shard_id> <ip:puerto_lider>
        let linea = format!("NUEVO_LIDER {} {}", self.id, self.addr);

        let destinos = self.estaciones.clone();

        for estacion_addr in destinos {
            // Reusamos la lógica de conexiones persistentes que ya tenés
            let cliente_existente = self.cluster_conns.remove(&estacion_addr);

            ctx.spawn(
                enviar_linea_cluster(cliente_existente, estacion_addr.clone(), linea.clone())
                    .into_actor(self)
                    .map(move |nuevo_cli, act, _ctx| {
                        if let Some(cli) = nuevo_cli {
                            act.cluster_conns.insert(estacion_addr.clone(), cli);
                        }
                    }),
            );
        }
        if let Some(ref admin_addr) = self.admin_addr {
            let admin_dest = admin_addr.clone();
            let linea_admin = format!("NUEVO_LIDER {} {}", self.cluster_id, self.addr);

            println!(
                "[Shard {}] Notificando NUEVO_LIDER al Admin ({})",
                self.id, admin_dest
            );

            let cliente_existente = self.cluster_conns.remove(&admin_dest);

            ctx.spawn(
                enviar_linea_cluster(cliente_existente, admin_dest.clone(), linea_admin)
                    .into_actor(self)
                    .map(move |nuevo_cli, act, _ctx| {
                        if let Some(cli) = nuevo_cli {
                            act.cluster_conns.insert(admin_dest.clone(), cli);
                        }
                    }),
            );
        } else {
            println!(
                "[Shard {}] NUEVO_LIDER: sin admin_addr configurado, no notifico a Admin",
                self.id
            );
        }
    }

    fn shard_ids(&self) -> Vec<ShardId> {
        let mut ids: Vec<ShardId> = self.masters.iter().map(|p| p.id).collect();

        if self.role == Role::Master && !ids.contains(&self.id) {
            ids.push(self.id);
        }

        ids.sort_unstable();
        ids.dedup();
        ids
    }



    fn shard_addr_by_id(&self, shard_id: ShardId) -> Option<String> {
        if shard_id == self.id && self.role == Role::Master {
            return Some(self.addr.clone());
        }

        // Si no, lo busco en la lista de masters
        self.masters
            .iter()
            .find(|p| p.id == shard_id)
            .map(|p| p.addr.clone())
    }


    fn shard_duenio_de_empresa(&self, empresa_id: EmpresaId) -> Option<ShardId> {
        let shards = self.shard_ids();
        if shards.is_empty() {
            return None;
        }
        let idx = (empresa_id as usize) % shards.len();
        Some(shards[idx])
    }
    fn anunciar_master_global(&mut self, ctx: &mut Context<Self>) {
        // GLOBAL_MASTER <cluster_id> <master_id> <addr>
        let linea = format!("GLOBAL_MASTER {} {} {}", self.cluster_id, self.id, self.addr);

        let destinos: Vec<String> = self.masters.iter().map(|p| p.addr.clone()).collect();

        for addr in destinos {
            self.enviar_a_peer(ctx, addr.clone(), linea.clone());
        }
    }

}

// ===============================
//           ACTOR
// ===============================

impl Actor for Shard {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Shard {}] Iniciado con rol: {:?}", self.id, self.role);

        // Autosave cada 5 segundos
        ctx.run_interval(Duration::from_secs(5), |act, _ctx| {
            act.save_to_disk();
        });

        // Heartbeats si soy líder
        ctx.run_interval(Duration::from_secs(2), |act, ctx| {
            if act.leader_id == Some(act.id) {
                act.enviar_heartbeat_a_peers(ctx);
            }
        });

        // Chequear timeout de líder
        ctx.run_interval(Duration::from_secs(2), |act, ctx| {
            act.chequear_timeout_lider(ctx);
        });
        ctx.run_interval(Duration::from_secs(15), |act, ctx| {
            if act.leader_id == Some(act.id) {
                act.anunciar_master_global(ctx);
                act.notificar_nuevo_lider(ctx);
            }
        });
        // Listener TCP
        let listen_addr = self.addr.clone();
        let addr = ctx.address();
        let my_id = self.id;

        // Pool de conexiones entre masters (routing global)
        let master_routing_conns = Arc::new(Mutex::new(HashMap::<String, TcpClient>::new()));

        tokio::spawn({
            let master_routing_conns = master_routing_conns.clone();
            async move {
                let listener = match TcpListener::bind(&listen_addr).await {
                    Ok(l) => {
                        println!("[Shard TCP] Listening on {}", listen_addr);
                        l
                    }
                    Err(e) => {
                        eprintln!("[Shard TCP] Bind error {}: {}", listen_addr, e);
                        return;
                    }
                };

                loop {
                    let (socket, peer) = match listener.accept().await {
                        Ok(x) => x,
                        Err(e) => {
                            eprintln!("[Shard TCP] Accept error: {}", e);
                            continue;
                        }
                    };

                    let addr_clone = addr.clone();
                    let master_conns_clone = master_routing_conns.clone();
                    let my_id_clone = my_id;

                    tokio::spawn(async move {
                        let (read_half, mut write_half) = socket.into_split();
                        let mut reader = BufReader::new(read_half);
                        let mut line = String::new();

                        loop {
                            line.clear();
                            match reader.read_line(&mut line).await {
                                Ok(0) => {
                                    println!("[Shard TCP] Connection closed: {}", peer);
                                    break;
                                }
                                Ok(_) => {
                                    let cmd = line.trim();

                                    // 1) Intentar parsear primero como JSON de RegistrarEmpresa
                                    if let Ok(empresa) = serde_json::from_str::<RegistrarEmpresa>(cmd) {
                                        addr_clone.do_send(empresa);
                                        let _ = write_half
                                            .write_all(b"OK_EMPRESA_REGISTRADA\n")
                                            .await;
                                        let _ = write_half.flush().await;

                                        continue;
                                    }

                                    // 2) Comandos de texto
                                    let parts: Vec<&str> = cmd.split_whitespace().collect();
                                    let cmd0 = parts.get(0).copied().unwrap_or("");

                                    match cmd0 {
                                        "SAVE" => {
                                            addr_clone.do_send(TcpLine("SAVE".into()));
                                            let _ = write_half.write_all(b"OK saved\n").await;
                                        }

                                        "QUERY" if parts.len() >= 2 => {
                                            if let Ok(emp_id) = parts[1].parse::<u64>() {
                                                match addr_clone
                                                    .send(QueryEmpresa { empresa_id: emp_id })
                                                    .await
                                                {
                                                    Ok(resp) => {
                                                        let body = serde_json::to_string(
                                                            &resp.saldos_tarjetas,
                                                        )
                                                            .unwrap();
                                                        let out = format!(
                                                            "OK {} {}\n",
                                                            resp.empresa_total, body
                                                        );
                                                        let _ = write_half
                                                            .write_all(out.as_bytes())
                                                            .await;
                                                    }
                                                    Err(e) => {
                                                        let _ = write_half
                                                            .write_all(
                                                                format!("ERR {}\n", e).as_bytes(),
                                                            )
                                                            .await;
                                                    }
                                                }
                                            } else {
                                                let _ = write_half
                                                    .write_all(
                                                        b"ERR invalid empresa_id for QUERY\n",
                                                    )
                                                    .await;
                                            }
                                        }

                                        "UPDATE" if parts.len() >= 4 => {
                                            if let (Ok(emp), Ok(tar), Ok(monto)) = (
                                                parts[1].parse::<u64>(),
                                                parts[2].parse::<u64>(),
                                                parts[3].parse::<u64>(),
                                            ) {
                                                match addr_clone
                                                    .send(UpdateSpending {
                                                        empresa_id: emp,
                                                        tarjeta_id: tar,
                                                        monto,
                                                    })
                                                    .await
                                                {
                                                    Ok(resp) => {
                                                        let out = format!(
                                                            "OK {} {}\n",
                                                            resp.empresa_total,
                                                            resp.tarjeta_total
                                                        );
                                                        let _ = write_half
                                                            .write_all(out.as_bytes())
                                                            .await;
                                                    }
                                                    Err(e) => {
                                                        let _ = write_half
                                                            .write_all(
                                                                format!("ERR {}\n", e).as_bytes(),
                                                            )
                                                            .await;
                                                    }
                                                }
                                            } else {
                                                let _ = write_half
                                                    .write_all(
                                                        b"ERR invalid arguments for UPDATE\n",
                                                    )
                                                    .await;
                                            }
                                        }

                                        // ===========================
                                        //  Bully cluster local
                                        // ===========================
                                        "ELECTION" if parts.len() >= 2 => {
                                            if let Ok(from_id) = parts[1].parse::<u64>() {
                                                addr_clone.do_send(Election { from_id });
                                                let _ = write_half
                                                    .write_all(b"OK ELECTION\n")
                                                    .await;
                                            } else {
                                                let _ = write_half
                                                    .write_all(
                                                        format!(
                                                            "ERR invalid_from_id {}\n",
                                                            parts[1]
                                                        )
                                                            .as_bytes(),
                                                    )
                                                    .await;
                                            }
                                        }

                                        "ELECTION_OK" if parts.len() >= 2 => {
                                            if let Ok(from_id) = parts[1].parse::<u64>() {
                                                addr_clone.do_send(ElectionOk { from_id });
                                                let _ = write_half
                                                    .write_all(b"OK ELECTION_OK\n")
                                                    .await;
                                            } else {
                                                let _ = write_half
                                                    .write_all(
                                                        format!(
                                                            "ERR invalid_from_id {}\n",
                                                            parts[1]
                                                        )
                                                            .as_bytes(),
                                                    )
                                                    .await;
                                            }
                                        }

                                        "COORDINATOR" if parts.len() >= 2 => {
                                            if let Ok(leader_id) = parts[1].parse::<u64>() {
                                                addr_clone
                                                    .do_send(CoordinatorMsg { leader_id });
                                                let _ = write_half
                                                    .write_all(b"OK COORDINATOR\n")
                                                    .await;
                                            } else {
                                                let _ = write_half
                                                    .write_all(
                                                        format!(
                                                            "ERR invalid_leader_id {}\n",
                                                            parts[1]
                                                        )
                                                            .as_bytes(),
                                                    )
                                                    .await;
                                            }
                                        }

                                        "HEARTBEAT" if parts.len() >= 2 => {
                                            if let Ok(leader_id) = parts[1].parse::<u64>() {
                                                addr_clone
                                                    .do_send(HeartbeatMsg { leader_id });
                                                let _ = write_half
                                                    .write_all(b"OK HEARTBEAT\n")
                                                    .await;
                                            } else {
                                                let _ = write_half
                                                    .write_all(
                                                        format!(
                                                            "ERR invalid_leader_id {}\n",
                                                            parts[1]
                                                        )
                                                            .as_bytes(),
                                                    )
                                                    .await;
                                            }
                                        }

                                        // ===========================
                                        //  VALIDAR_VENTA con routing
                                        // ===========================
                                        "VALIDAR_VENTA" if parts.len() >= 4 => {
                                            match (
                                                parts[1].parse::<EmpresaId>(),
                                                parts[2].parse::<TarjetaId>(),
                                                parts[3].parse::<u64>(),
                                            ) {
                                                (Ok(emp_id), Ok(tar_id), Ok(monto)) => {
                                                    let linea_forward = format!(
                                                        "VALIDAR_VENTA {} {} {}",
                                                        emp_id, tar_id, monto
                                                    );

                                                    match resolver_master_y_forward(
                                                        addr_clone.clone(),
                                                        my_id_clone,
                                                        emp_id,
                                                        linea_forward,
                                                        master_conns_clone.clone(),
                                                    )
                                                        .await
                                                    {
                                                        // 1) Dueño es OTRO shard → respondemos lo que venga
                                                        Ok(Some(resp_line)) => {
                                                            let out = format!("{resp_line}\n");
                                                            let _ = write_half.write_all(out.as_bytes()).await;
                                                        }
                                                        // 2) Dueño soy yo → lógica local
                                                        Ok(None) => {
                                                            match addr_clone
                                                                .send(ValidarVenta {
                                                                    empresa_id: emp_id,
                                                                    tarjeta_id: tar_id,
                                                                    monto,
                                                                })
                                                                .await
                                                            {
                                                                Ok(resp) => {
                                                                    let out = if resp.autorizada {
                                                                        "OK VENTA_AUTORIZADA\n".to_string()
                                                                    } else {
                                                                        format!("ERR {}\n", resp.razon)
                                                                    };
                                                                    let _ = write_half.write_all(out.as_bytes()).await;
                                                                }
                                                                Err(e) => {
                                                                    let _ = write_half
                                                                        .write_all(format!("ERR {}\n", e).as_bytes())
                                                                        .await;
                                                                }
                                                            }
                                                        }
                                                        // 3) Error resolviendo dueño
                                                        Err(err) => {
                                                            let _ = write_half
                                                                .write_all(format!("ERR {}\n", err).as_bytes())
                                                                .await;
                                                        }
                                                    }
                                                }
                                                _ => {
                                                    let _ = write_half
                                                        .write_all(b"ERR invalid arguments for VALIDAR_VENTA\n")
                                                        .await;
                                                }
                                            }
                                        }

                                        // ===========================
                                        //  cambiar límites
                                        // ===========================
                                        "CAMBIAR_LIMITE_EMPRESA" if parts.len() >= 3 => {
                                            match (
                                                parts[1].parse::<u64>(),
                                                parts[2].parse::<u64>(),
                                            ) {
                                                (Ok(emp_id), Ok(nuevo_limite)) => {
                                                    addr_clone
                                                        .do_send(ActualizarLimiteEmpresa {
                                                            empresa_id: emp_id,
                                                            nuevo_limite,
                                                        });
                                                    let _ = write_half
                                                        .write_all(
                                                            b"OK LIMITE_ACTUALIZADO\n",
                                                        )
                                                        .await;
                                                }
                                                _ => {
                                                    let _ = write_half.write_all(
                                                        b"ERR invalid_arguments CAMBIAR_LIMITE_EMPRESA\n",
                                                    )
                                                        .await;
                                                }
                                            }
                                        }
                                        "GLOBAL_MASTER" if parts.len() >= 4 => {
                                            let cluster_name = parts[1].to_string(); // "NORTE" / "SUR"
                                            match parts[2].parse::<u64>() {
                                                Ok(master_id) => {
                                                    let master_addr = parts[3].to_string();

                                                    addr_clone.do_send(GlobalMasterMsg {
                                                        cluster_id: cluster_name,
                                                        master_id,
                                                        master_addr,
                                                    });

                                                    let _ = write_half
                                                        .write_all(b"OK GLOBAL_MASTER\n")
                                                        .await;
                                                }
                                                _ => {
                                                    let _ = write_half
                                                        .write_all(b"ERR invalid_arguments GLOBAL_MASTER\n")
                                                        .await;
                                                }
                                            }
                                        }
                                        "PREPARE_EMPRESA" if parts.len() >= 2 => {
                                            // El JSON viene después de "PREPARE_EMPRESA "
                                            let json_str = &cmd["PREPARE_EMPRESA ".len()..];
                                            
                                            match serde_json::from_str::<PrepareEmpresa>(json_str) {
                                                Ok(empresa) => {
                                                    let empresa_id = empresa.empresa_id;
                                                    
                                                    println!(
                                                        "[Shard {}] PREPARE_EMPRESA recibido: empresa_id={} region={}",
                                                        my_id_clone, empresa_id, empresa.region_id
                                                    );
                                                    
                                                    // Guardar en memoria temporal (NO persistir todavía)
                                                    addr_clone.do_send(PrepareEmpresaMsg { empresa });
                                                    
                                                    let _ = write_half
                                                        .write_all(b"PREPARED\n")
                                                        .await;
                                                }
                                                Err(e) => {
                                                    eprintln!("[Shard] Error parseando PREPARE_EMPRESA: {}", e);
                                                    let _ = write_half
                                                        .write_all(format!("PREPARE_FAILED {}\n", e).as_bytes())
                                                        .await;
                                                }
                                            }
                                        }

                                        "COMMIT_EMPRESA" if parts.len() >= 2 => {
                                            match parts[1].parse::<u64>() {
                                                Ok(empresa_id) => {
                                                    println!(
                                                        "[Shard {}] COMMIT_EMPRESA recibido: empresa_id={}",
                                                        my_id_clone, empresa_id
                                                    );
                                                    
                                                    addr_clone.do_send(CommitEmpresaMsg { empresa_id });
                                                    
                                                    let _ = write_half
                                                        .write_all(b"COMMITTED\n")
                                                        .await;
                                                }
                                                Err(_) => {
                                                    let _ = write_half
                                                        .write_all(b"ERR invalid empresa_id for COMMIT_EMPRESA\n")
                                                        .await;
                                                }
                                            }
                                        }

                                        "ABORT_EMPRESA" if parts.len() >= 2 => {
                                            match parts[1].parse::<u64>() {
                                                Ok(empresa_id) => {
                                                    println!(
                                                        "[Shard {}] ABORT_EMPRESA recibido: empresa_id={}",
                                                        my_id_clone, empresa_id
                                                    );
                                                    
                                                    addr_clone.do_send(AbortEmpresaMsg { empresa_id });
                                                    
                                                    let _ = write_half
                                                        .write_all(b"ABORTED\n")
                                                        .await;
                                                }
                                                Err(_) => {
                                                    let _ = write_half
                                                        .write_all(b"ERR invalid empresa_id for ABORT_EMPRESA\n")
                                                        .await;
                                                }
                                            }
                                        }

                                        "CONSULTAR_SALDO_EMPRESA" if parts.len() >= 2 => {
                                            match parts[1].parse::<EmpresaId>() {
                                                Ok(emp_id) => {
                                                    match addr_clone.send(QueryEmpresa { empresa_id: emp_id }).await {
                                                        Ok(resp) => {
                                                            let json_saldos =
                                                                serde_json::to_string(&resp.saldos_tarjetas).unwrap_or("{}".into());

                                                            let out = format!(
                                                                "OK_SALDO_EMPRESA {} {} {}\n",
                                                                emp_id,
                                                                resp.empresa_total,
                                                                json_saldos
                                                            );

                                                            let _ = write_half.write_all(out.as_bytes()).await;
                                                        }
                                                        Err(e) => {
                                                            let _ = write_half
                                                                .write_all(format!("ERR shard_unreachable {}\n", e).as_bytes())
                                                                .await;
                                                        }
                                                    }
                                                }
                                                Err(_) => {
                                                    let _ = write_half
                                                        .write_all(b"ERR invalid empresa_id for CONSULTAR_SALDO_EMPRESA\n")
                                                        .await;
                                                }
                                            }
                                        }

                                        "CONSULTAR_SALDO_TARJETA" if parts.len() >= 2 => {
                                            match parts[1].parse::<TarjetaId>() {
                                                Ok(tar_id) => {
                                                    match addr_clone.send(QueryTarjeta { tarjeta_id: tar_id }).await {
                                                        Ok(resp) => {
                                                            let out = format!("OK_SALDO_TARJETA {} {}\n", tar_id, resp.saldo);
                                                            let _ = write_half.write_all(out.as_bytes()).await;
                                                        }
                                                        Err(e) => {
                                                            let _ = write_half
                                                                .write_all(format!("ERR shard_unreachable {}\n", e).as_bytes())
                                                                .await;
                                                        }
                                                    }
                                                }
                                                Err(_) => {
                                                    let _ = write_half
                                                        .write_all(b"ERR invalid tarjeta_id for CONSULTAR_SALDO_TARJETA\n")
                                                        .await;
                                                }
                                            }
                                        }


                                        "CAMBIAR_LIMITE_TARJETA" if parts.len() >= 3 => {
                                            match (
                                                parts[1].parse::<u64>(),
                                                parts[2].parse::<u64>(),
                                            ) {
                                                (Ok(tar_id), Ok(nuevo_limite)) => {
                                                    addr_clone
                                                        .do_send(ActualizarLimiteTarjeta {
                                                            tarjeta_id: tar_id,
                                                            nuevo_limite,
                                                        });
                                                    let _ = write_half
                                                        .write_all(
                                                            b"OK LIMITE_TARJETA_ACTUALIZADO\n",
                                                        )
                                                        .await;
                                                }
                                                _ => {
                                                    let _ = write_half.write_all(
                                                        b"ERR invalid_arguments CAMBIAR_LIMITE_TARJETA\n",
                                                    )
                                                        .await;
                                                }
                                            }
                                        }

                                        other => {
                                            let _ = write_half
                                                .write_all(
                                                    format!(
                                                        "ERR unknown {}\n",
                                                        other
                                                    )
                                                        .as_bytes(),
                                                )
                                                .await;
                                        }
                                    }

                                    let _ = write_half.flush().await;
                                }
                                Err(e) => {
                                    eprintln!("[Shard TCP] Read error {}: {}", peer, e);
                                    break;
                                }
                            }
                        }
                    });
                }
            }
        });

        // Iniciar elección cuando arranca el shard
        self.iniciar_eleccion(ctx);
    }
}


// ===============================
//        Handlers Actix
// ===============================

impl Handler<UpdateSpending> for Shard {
    type Result = MessageResult<UpdateSpending>;

    fn handle(&mut self, msg: UpdateSpending, _: &mut Context<Self>) -> Self::Result {
        let (empresa_total, tarjeta_total) =
            self.apply_update(&msg.empresa_id, &msg.tarjeta_id, msg.monto);

        MessageResult(RespuestaUpdate {
            ok: true,
            empresa_total,
            tarjeta_total,
        })
    }
}

impl Handler<QueryEmpresa> for Shard {
    type Result = MessageResult<QueryEmpresa>;

    fn handle(&mut self, msg: QueryEmpresa, _: &mut Context<Self>) -> Self::Result {
        let saldos = self
            .gastos
            .get(&msg.empresa_id)
            .cloned()
            .unwrap_or_default();
        let total = saldos.values().copied().sum();

        MessageResult(RespuestaQuery {
            saldos_tarjetas: saldos,
            empresa_total: total,
        })
    }
}

impl Handler<QueryTarjeta> for Shard {
    type Result = MessageResult<QueryTarjeta>;

    fn handle(&mut self, msg: QueryTarjeta, _: &mut Context<Self>) -> Self::Result {
        let saldo = self
            .gastos
            .values()
            .filter_map(|tarjetas| tarjetas.get(&msg.tarjeta_id))
            .copied()
            .next()              
            .unwrap_or(0);        

        MessageResult(RespuestaQueryTarjeta {
            saldo,
        })
    }
}


impl Handler<TcpLine> for Shard {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, _: &mut Context<Self>) -> Self::Result {
        match msg.0.trim() {
            "SAVE" => {
                self.save_to_disk();
                return Some("OK saved".to_string());
            }
            _ => {}
        }

        None
    }
}

impl Handler<ActualizarLimiteTarjeta> for Shard {
    type Result = ();

    fn handle(&mut self, msg: ActualizarLimiteTarjeta, ctx: &mut Context<Self>) -> Self::Result {
        self.limites_tarjetas.insert(msg.tarjeta_id, msg.nuevo_limite);

        // LÍDER → replicar
        self.replicar_limite_tarjeta(ctx, msg.tarjeta_id, msg.nuevo_limite);

        println!("[Shard {}] Actualizado límite tarjeta {} = {}",
                 self.id, msg.tarjeta_id, msg.nuevo_limite
        );
    }
}

impl Handler<ActualizarLimiteEmpresa> for Shard {
    type Result = ();

    fn handle(&mut self, msg: ActualizarLimiteEmpresa, ctx: &mut Context<Self>) -> Self::Result {
        self.limites_empresas.insert(msg.empresa_id, msg.nuevo_limite);

        // LÍDER → replicar a réplicas
        self.replicar_limite_empresa(ctx, msg.empresa_id, msg.nuevo_limite);

        println!("[Shard {}] Actualizado límite empresa {} = {}",
                 self.id, msg.empresa_id, msg.nuevo_limite
        );
    }
}

impl Handler<ValidarVenta> for Shard {
    type Result = MessageResult<ValidarVenta>;

    fn handle(&mut self, msg: ValidarVenta, ctx: &mut Context<Self>) -> Self::Result {
        // Obtener límites
        let limite_empresa = self
            .limites_empresas
            .get(&msg.empresa_id)
            .copied()
            .unwrap_or(0);
        let limite_tarjeta = self
            .limites_tarjetas
            .get(&msg.tarjeta_id)
            .copied()
            .unwrap_or(0);

        // Gastos actuales
        let gasto_empresa = self
            .gastos
            .get(&msg.empresa_id)
            .map(|m| m.values().sum::<u64>())
            .unwrap_or(0);
        let gasto_tarjeta = self
            .gastos
            .get(&msg.empresa_id)
            .and_then(|m| m.get(&msg.tarjeta_id).copied())
            .unwrap_or(0);

        // Validar contra límites
        if gasto_tarjeta + msg.monto > limite_tarjeta {
            return MessageResult(RespuestaValidarVenta {
                autorizada: false,
                razon: format!(
                    "Límite tarjeta {} excedido: {} + {} > {}",
                    msg.tarjeta_id, gasto_tarjeta, msg.monto, limite_tarjeta
                ),
            });
        }

        if gasto_empresa + msg.monto > limite_empresa {
            return MessageResult(RespuestaValidarVenta {
                autorizada: false,
                razon: format!(
                    "Límite empresa {} excedido: {} + {} > {}",
                    msg.empresa_id, gasto_empresa, msg.monto, limite_empresa
                ),
            });
        }

        // Si pasa validación, actualizar gastos localmente
        self.apply_update(&msg.empresa_id, &msg.tarjeta_id, msg.monto);

        // Replicar a réplicas si soy el líder
        self.replicar_update_gastos(
            ctx,
            msg.empresa_id,
            msg.tarjeta_id,
            msg.monto,
        );

        println!(
            "[Shard] Venta autorizada: empresa={} tarjeta={} monto={}",
            msg.empresa_id, msg.tarjeta_id, msg.monto
        );

        MessageResult(RespuestaValidarVenta {
            autorizada: true,
            razon: "OK".to_string(),
        })
    }
}


impl Handler<RegistrarEmpresa> for Shard {
    type Result = ();

    fn handle(&mut self, msg: RegistrarEmpresa, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Shard {}] RegistrarEmpresa: empresa_id={} region_id={} (mi cluster_id={})",
            self.id, msg.empresa_id, msg.region_id, self.cluster_id
        );

        let es_mi_region = msg.region_id == self.cluster_id;

        // Siempre: registrar en la tabla empresa -> región dueña
        self.empresas_por_region
            .insert(msg.empresa_id, msg.region_id.clone());

        // Solo si esta empresa pertenece a MI región, guardo los límites y saldos
        if es_mi_region {
            println!(
                "[Shard {}] Soy dueño regional de la empresa {}, guardo límites y saldos",
                self.id, msg.empresa_id
            );

            self.limites_empresas
                .insert(msg.empresa_id, msg.limite_empresa);

            let empresa_gastos = self
                .gastos
                .entry(msg.empresa_id)
                .or_insert_with(HashMap::new);

            for t in &msg.tarjetas {
                self.limites_tarjetas
                    .insert(t.tarjeta_id, t.limite_individual);
                empresa_gastos
                    .entry(t.tarjeta_id)
                    .or_insert(t.saldo_local);
            }
        } else {
            println!(
                "[Shard {}] NO soy la región dueña de la empresa {} (dueña region_id={}), guardo solo empresa->región",
                self.id, msg.empresa_id, msg.region_id
            );
        }

        self.save_to_disk();

        self.replicar_registro_empresa(ctx, &msg);
    }
}




impl Handler<Election> for Shard {
    type Result = ();

    fn handle(&mut self, msg: Election, ctx: &mut Context<Self>) {
        println!(
            "[Shard {}] Recibí ELECTION desde shard {}",
            self.id, msg.from_id
        );

        if msg.from_id == self.id {
            println!("[Shard {}] Ignoro ELECTION de mí mismo", self.id);
            return;
        }

        if msg.from_id < self.id {
            // El que me pidió tiene ID menor → yo tengo prioridad
            // 1) Le respondo ELECTION_OK
            self.enviar_election_ok(ctx, msg.from_id);

            // 2) Si no estoy en elección, inicio la mía
            if !self.en_eleccion {
                println!(
                    "[Shard {}] Inicia su propia elección porque es de mayor prioridad",
                    self.id
                );
                self.iniciar_eleccion(ctx);
            }
        } else {
            // msg.from_id > self.id: normalmente no pasa, porque solo mandamos a IDs mayores.
            println!(
                "[Shard {}] ELECTION desde shard {} (ID mayor), lo ignoro",
                self.id, msg.from_id
            );
        }
    }
}

impl Handler<ElectionOk> for Shard {
    type Result = ();

    fn handle(&mut self, msg: ElectionOk, _ctx: &mut Context<Self>) {
        println!(
            "[Shard {}] Recibí ELECTION_OK desde shard {}",
            self.id, msg.from_id
        );
        // Con que llegue uno, ya sabemos que hay alguien "más fuerte" vivo
        self.recibio_ok = true;
    }
}

impl Handler<CoordinatorMsg> for Shard {
    type Result = ();

    fn handle(&mut self, msg: CoordinatorMsg, _ctx: &mut Context<Self>) {
        println!(
            "[Shard {}] Recibí COORDINATOR: líder = {}",
            self.id, msg.leader_id
        );

        self.leader_id = Some(msg.leader_id);
        self.en_eleccion = false;
        self.recibio_ok = false;

        if self.id == msg.leader_id {
            println!("[Shard {}] Confirmado como LÍDER (Master)", self.id);
            self.role = Role::Master;
            self.last_heartbeat = None; // yo soy el líder, no espero heartbeats
        } else {
            println!("[Shard {}] Me convierto en Replica", self.id);
            self.role = Role::Replica;
            self.last_heartbeat = Some(Instant::now()); // empezamos a contar
        }
    }
}

impl Handler<HeartbeatMsg> for Shard {
    type Result = ();

    fn handle(&mut self, msg: HeartbeatMsg, _ctx: &mut Context<Self>) {
        println!(
            "[Shard {}] Recibí HEARTBEAT del líder {}",
            self.id, msg.leader_id
        );
        self.leader_id = Some(msg.leader_id);
        if self.id != msg.leader_id {
            self.role = Role::Replica;
            self.last_heartbeat = Some(Instant::now());
        } else {
            self.last_heartbeat = None;
        }
        self.en_eleccion = false;
        self.recibio_ok = false;
    }
}
impl Handler<MasterParaEmpresa> for Shard {
    type Result = Option<(ShardId, String)>;

    fn handle(&mut self, msg: MasterParaEmpresa, _ctx: &mut Context<Self>) -> Self::Result {
        let empresa_id = msg.empresa_id;

        let owner_cluster = self.empresas_por_region.get(&empresa_id)?.clone();

        if owner_cluster == self.cluster_id {
            return Some((self.id, self.addr.clone()));
        }

        if let Some((owner_shard_id, owner_addr)) =
            self.masters_por_cluster.get(&owner_cluster).cloned()
        {
            return Some((owner_shard_id, owner_addr));
        }

        println!(
            "[Shard {}] MasterParaEmpresa: empresa {} pertenece a region={} pero no tengo GLOBAL_MASTER de esa región",
            self.id, empresa_id, owner_cluster
        );
        None
    }
}
impl Handler<GlobalMasterMsg> for Shard {
    type Result = ();

    fn handle(&mut self, msg: GlobalMasterMsg, _ctx: &mut Context<Self>) -> Self::Result {
        // Ignoro anuncios de mi propio cluster: mi master ya lo decide Bully
        if msg.cluster_id == self.cluster_id {
            println!(
                "[Shard {}] GLOBAL_MASTER de mi propio cluster {}, lo ignoro",
                self.id, msg.cluster_id
            );
            return;
        }

        match self.masters_por_cluster.get(&msg.cluster_id) {
            Some((old_id, old_addr)) if *old_id == msg.master_id && *old_addr == msg.master_addr => {
                println!(
                    "[Shard {}] GLOBAL_MASTER repetido para cluster {}: {} @ {}",
                    self.id, msg.cluster_id, msg.master_id, msg.master_addr
                );
            }
            Some((old_id, old_addr)) => {
                println!(
                    "[Shard {}] Cambio de master en cluster {}: {}@{} -> {}@{}",
                    self.id, msg.cluster_id, old_id, old_addr, msg.master_id, msg.master_addr
                );
                self.masters_por_cluster
                    .insert(msg.cluster_id, (msg.master_id, msg.master_addr));
            }
            None => {
                println!(
                    "[Shard {}] Registro master para cluster {}: {} @ {}",
                    self.id, msg.cluster_id, msg.master_id, msg.master_addr
                );
                self.masters_por_cluster
                    .insert(msg.cluster_id, (msg.master_id, msg.master_addr));
            }
        }
    }
}

impl Handler<PrepareEmpresaMsg> for Shard {
    type Result = ();

    fn handle(&mut self, msg: PrepareEmpresaMsg, _ctx: &mut Context<Self>) -> Self::Result {
        let empresa = msg.empresa;
        let empresa_id = empresa.empresa_id;
        
        println!(
            "[Shard {}] Guardando empresa {} en estado PREPARADO (en memoria)",
            self.id, empresa_id
        );
        
        // Guardar en memoria temporal, NO persistir todavía
        self.empresas_preparadas.insert(empresa_id, empresa);
    }
}

impl Handler<CommitEmpresaMsg> for Shard {
    type Result = ();

    fn handle(&mut self, msg: CommitEmpresaMsg, _ctx: &mut Context<Self>) -> Self::Result {
        let empresa_id = msg.empresa_id;
        
        if let Some(empresa) = self.empresas_preparadas.remove(&empresa_id) {
            println!(
                "[Shard {}] COMMIT empresa {}: region_id={} (mi cluster_id={})",
                self.id, empresa.empresa_id, empresa.region_id, self.cluster_id
            );
            
            let es_mi_region = empresa.region_id == self.cluster_id;
            
            // Registrar en la tabla empresa -> región dueña
            self.empresas_por_region
                .insert(empresa.empresa_id, empresa.region_id.clone());
            
            // Solo si esta empresa pertenece a MI región, guardo los límites y saldos
            if es_mi_region {
                println!(
                    "[Shard {}] Soy dueño regional de la empresa {}, guardo límites y saldos",
                    self.id, empresa.empresa_id
                );
                
                self.limites_empresas
                    .insert(empresa.empresa_id, empresa.limite_empresa);
                
                let empresa_gastos = self
                    .gastos
                    .entry(empresa.empresa_id)
                    .or_insert_with(HashMap::new);
                
                for t in &empresa.tarjetas {
                    self.limites_tarjetas
                        .insert(t.tarjeta_id, t.limite_individual);
                    empresa_gastos
                        .entry(t.tarjeta_id)
                        .or_insert(t.saldo_local);
                }
            } else {
                println!(
                    "[Shard {}] NO soy la región dueña de la empresa {} (dueña region_id={}), guardo solo empresa->región",
                    self.id, empresa.empresa_id, empresa.region_id
                );
            }
            
            // AHORA SÍ persistir a disco
            self.save_to_disk();
            
            println!(
                "[Shard {}] Empresa {} COMMITTED y persistida",
                self.id, empresa_id
            );
        } else {
            eprintln!(
                "[Shard {}] COMMIT empresa {} pero no estaba en estado PREPARADO",
                self.id, empresa_id
            );
        }
    }
}

impl Handler<AbortEmpresaMsg> for Shard {
    type Result = ();

    fn handle(&mut self, msg: AbortEmpresaMsg, _ctx: &mut Context<Self>) -> Self::Result {
        let empresa_id = msg.empresa_id;
        
        if let Some(_empresa) = self.empresas_preparadas.remove(&empresa_id) {
            println!(
                "[Shard {}] ABORT empresa {}: descartando datos preparados",
                self.id, empresa_id
            );
        } else {
            println!(
                "[Shard {}] ABORT empresa {} pero no estaba en estado PREPARADO",
                self.id, empresa_id
            );
        }
    }
}




async fn enviar_linea_cluster(
    cliente: Option<TcpClient>,
    addr: String,
    line: String,
) -> Option<TcpClient> {
    // 1) Reusar cliente si existe, sino conectar
    let mut cli = match cliente {
        Some(c) => c,
        None => match TcpClient::connect(&addr).await {
            Ok(c) => {
                println!("[Shard cluster] Conectado a {addr}");
                c
            }
            Err(e) => {
                eprintln!("[Shard cluster] Error conectando a {addr}: {e}");
                return None;
            }
        },
    };

    // 2) Enviar línea y leer respuesta (la ignoramos, pero sirve como keep-alive)
    match cli.send_line(&line).await {
        Ok(resp) => {
            println!("[Shard cluster] Enviado a {addr}: '{line}' (resp: {resp})");
            Some(cli)
        }
        Err(e) => {
            eprintln!("[Shard cluster] Error enviando a {addr}: {e}");
            None
        }
    }
}
async fn resolver_master_y_forward(
    shard_addr: Addr<Shard>,
    my_id: ShardId,
    empresa_id: EmpresaId,
    linea_para_forward: String,
    master_conns: Arc<Mutex<HashMap<String, TcpClient>>>,
) -> Result<Option<String>, String> {
    // 1) Preguntar al actor quién es el dueño de esa empresa
    let destino = shard_addr
        .send(MasterParaEmpresa { empresa_id })
        .await
        .map_err(|e| format!("fallo MasterParaEmpresa: {e}"))?;

    let (owner_id, owner_addr) = destino.ok_or_else(|| {
        // acá antes decía "no hay shard dueño..."
        // lo cambiamos por algo que después puedas matchear fácil del lado de Estación / admin
        format!("EMPRESA_DESCONOCIDA {}", empresa_id)
    })?;

    // 2) Si soy yo, el caller tiene que manejarlo localmente
    if owner_id == my_id {
        return Ok(None);
    }

    // 3) Si es otro shard, usamos el pool de conexiones entre masters
    use std::collections::hash_map::Entry;

    let mut conns = master_conns.lock().await;

    let resp_line = match conns.entry(owner_addr.clone()) {
        Entry::Occupied(mut e) => {
            let cli = e.get_mut();
            cli.send_line(&linea_para_forward)
                .await
                .map_err(|e| format!("error enviando a shard {}: {}", owner_id, e))?
        }
        Entry::Vacant(e) => {
            let mut cli = TcpClient::connect(&owner_addr)
                .await
                .map_err(|e| format!("no puedo conectar con shard {}: {}", owner_id, e))?;
            let resp = cli
                .send_line(&linea_para_forward)
                .await
                .map_err(|e| format!("error enviando a shard {}: {}", owner_id, e))?;
            e.insert(cli);
            resp
        }
    };

    println!(
        "[Routing] empresa_id={} → owner_id={} owner_addr={}",
        empresa_id, owner_id, owner_addr
    );

    Ok(Some(resp_line))
}
