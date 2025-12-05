use actix::prelude::*;
use ypf_admin::admin::Admin;

#[actix_rt::main]
async fn main() -> std::io::Result<()> {
    let path = "config/admin.json";    // ajustá el path si hace falta
    let admin = Admin::start_from_json(path)?;
    let _addr = admin.start();

    println!("[Admin] Levantado desde {path}");
    futures::future::pending::<()>().await;
    Ok(())
}
