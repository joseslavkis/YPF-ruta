use actix_rt::test as actix_test;
use actix::prelude::*;
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};

use tp_grupal_arustrados::central_server::server::{
    ActMsgQueryHasAdmin, ActMsgQueryHasSubserver, CentralServer,
};
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::utils::messages::ActMsgQueryLeader;
use tp_grupal_arustrados::admin::admin::Administrator;
use tp_grupal_arustrados::regional_coord::coordinator::{
    ActMsgCentralForceReconnect, RegionalCoordinator,
};

fn mk_proc(id: usize, role: &str, port: u16) -> ProcesoInfo {
    ProcesoInfo {
        id,
        role: role.to_string(),
        ip: Ipv4Addr::new(127, 0, 0, 1),
        port,
    }
}

#[actix_test]
async fn admin_auto_reconnects_to_new_leader() {
    let mut base: HashMap<usize, ProcesoInfo> = HashMap::new();
    base.insert(4, mk_proc(4, "central_server", 18114));
    base.insert(12, mk_proc(12, "central_server", 18112));

    let cs4 = CentralServer::new(4, base.clone()).unwrap().start();
    let cs12 = CentralServer::new(12, base.clone()).unwrap().start();

    // Admin conecta inicialmente al follower 4
    let admin_addr: SocketAddr = "127.0.0.1:18114".parse().unwrap();
    let _admin = Administrator::new(1001, admin_addr, 1).start();

    // Esperar elección
    actix_rt::time::sleep(std::time::Duration::from_secs(7)).await;
    let l4 = cs4.send(ActMsgQueryLeader).await.unwrap();
    assert_eq!(l4, Some(12));

    // Poll hasta que el admin se registre en el líder
    let mut ok = false;
    for _ in 0..30 {
        let has = cs12.send(ActMsgQueryHasAdmin(1001)).await.unwrap();
        if has {
            ok = true;
            break;
        }
        actix_rt::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(ok, "Admin no se reconectó al líder");
}

#[actix_test]
async fn coordinator_auto_reconnects_to_new_leader() {
    let mut base: HashMap<usize, ProcesoInfo> = HashMap::new();
    base.insert(5, mk_proc(5, "central_server", 18115));
    base.insert(13, mk_proc(13, "central_server", 18113));
    base.insert(
        301,
        ProcesoInfo {
            id: 301,
            role: "subservidor".to_string(),
            ip: Ipv4Addr::new(127, 0, 0, 1),
            port: 19101,
        },
    );

    let cs5 = CentralServer::new(5, base.clone()).unwrap().start();
    let cs13 = CentralServer::new(13, base.clone()).unwrap().start();

    let coord = RegionalCoordinator::new(301, base.clone()).unwrap().start();

    // Forzar conexión inicial del coordinador al follower 5
    let follower_addr: SocketAddr = "127.0.0.1:18115".parse().unwrap();
    coord.do_send(ActMsgCentralForceReconnect(follower_addr));

    // Esperar elección
    actix_rt::time::sleep(std::time::Duration::from_secs(7)).await;
    let l5 = cs5.send(ActMsgQueryLeader).await.unwrap();
    assert_eq!(l5, Some(13));

    // Poll hasta que el coordinador se registre en el líder
    let mut ok = false;
    for _ in 0..40 {
        let has = cs13
            .send(ActMsgQueryHasSubserver(301))
            .await
            .unwrap();
        if has {
            ok = true;
            break;
        }
        actix_rt::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(ok, "Coordinador no se reconectó al líder");
}
