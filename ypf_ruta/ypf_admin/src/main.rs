use actix::prelude::*;
use ypf_admin::admin::Admin;

#[actix_rt::main]
async fn main() -> std::io::Result<()> {
    let path = "config/admin.json";
    let _addr = Admin::start_from_json(path)?.start();
    println!("[Admin] Ruta iniciado desde {}", path);
    futures::future::pending::<()>().await;
    Ok(())
}
