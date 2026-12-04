//! Phase 2 demo: zone subscriptions and incident dissemination between campus
//! users (docs/dissemination.md, "Demo").
//!
//! ```text
//! # directory: the 3-node cloud (Discovery Service) or the stand-in
//! peer directory --listen 0.0.0.0:7400
//! # one user per terminal / PC; --directory takes one address or the
//! # comma-separated cloud nodes
//! dissem --user alice --zone 2 --directory 192.168.1.5:7400
//! dissem --user bob   --zone 2 --directory 192.168.1.5:7400
//! dissem --user carol --zone 3 --subscribe 2,3 --directory 192.168.1.5:7400
//! ```
//! Then type at a user's prompt:
//! ```text
//! incident 4 smoke on floor 2 of lab B     publish to your zone
//! update 1 5 fire spreading to floor 3     new version of your incident #1
//! ack 1                                    acknowledge received incident #1
//! offer first-aid-kit 3                    publish a resource offer
//! subscribe 2 3                            replace your zone subscriptions
//! who                                      subscribers of your zones
//! stats                                    dissemination and P2P counters
//! ```
//! `--publish-count 100 --rate 5` publishes a scripted stream instead.

use clap::Parser;
use client::p2p::directory::Resolver;
use client::p2p::dissem::*;
use client::p2p::{Bind, P2pConfig};
use common::peer::PeerPayload;
use common::{Category, ZoneId};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    user: String,
    /// Where the user is (the zone incidents are reported in).
    #[arg(long, default_value_t = 1)]
    zone: ZoneId,
    /// Zones to receive updates for (default: --zone).
    #[arg(long, value_delimiter = ',')]
    subscribe: Vec<ZoneId>,
    #[arg(long, default_value = "0.0.0.0:0")]
    listen: String,
    /// Address other peers use; default: this machine's address towards the
    /// directory, with the listening port.
    #[arg(long)]
    advertise: Option<String>,
    /// The stand-in directory, or the cloud nodes (comma-separated).
    #[arg(long, value_delimiter = ',', required = true)]
    directory: Vec<String>,
    #[arg(long, value_enum, default_value_t = DissemConfig::default().forwarding)]
    forwarding: Forwarding,
    #[arg(long, value_enum, default_value_t = DissemConfig::default().suppression)]
    suppression: Suppression,
    #[arg(long, default_value_t = DissemConfig::default().fanout)]
    fanout: usize,
    /// 0 = from the zone's size.
    #[arg(long, default_value_t = 0)]
    hops: u8,
    #[arg(long, default_value_t = DissemConfig::default().forward_rate)]
    forward_rate: u32,
    /// Presence heartbeat period, seconds (the lease is three periods).
    #[arg(long, default_value_t = 5)]
    heartbeat: u64,
    /// Scripted mode: publish this many incident summaries, then exit.
    #[arg(long)]
    publish_count: Option<u32>,
    #[arg(long, default_value_t = 5.0)]
    rate: f64,
}

fn describe(p: &PeerPayload) -> String {
    match p {
        PeerPayload::IncidentSummary {
            severity,
            category,
            zone,
            summary,
            version,
            ..
        } => format!("INCIDENT {category:?} sev {severity} zone {zone} v{version}: {summary}"),
        PeerPayload::IncidentAck { by, version, .. } => {
            format!("ACK by {by} (incident v{version})")
        }
        PeerPayload::ResourceOffer {
            kind,
            quantity,
            zone,
            ..
        } => format!("OFFER {quantity} × {kind} in zone {zone}"),
        PeerPayload::AssignmentUpdate {
            assignee,
            resource_id,
            ..
        } => format!("ASSIGNMENT {resource_id} → {assignee}"),
        PeerPayload::Note { text } => text.clone(),
        PeerPayload::CatchUp { zone, window_ms } => {
            format!("CATCH-UP request for zone {zone}, last {window_ms} ms")
        }
        PeerPayload::Rumor { item, .. } => describe(item),
    }
}

/// An incident this user published or received: (id, zone, owner, version).
type Known = Arc<Mutex<Vec<(Uuid, ZoneId, String, u64)>>>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    let subs = if a.subscribe.is_empty() {
        vec![a.zone]
    } else {
        a.subscribe.clone()
    };
    let cfg = DissemConfig {
        forwarding: a.forwarding,
        suppression: a.suppression,
        fanout: a.fanout,
        hops: a.hops,
        forward_rate: a.forward_rate,
        ..Default::default()
    };
    let received: Known = Default::default();
    let rx = received.clone();
    let on_item: OnItem = Arc::new(move |item: &Item| {
        let mut list = rx.lock().unwrap();
        let tag = match &item.payload {
            PeerPayload::IncidentSummary {
                incident_id,
                zone,
                version,
                ..
            } => {
                list.push((*incident_id, *zone, item.origin.clone(), *version));
                format!("#{} ", list.len())
            }
            _ => String::new(),
        };
        println!(
            "[recv] {tag}{} — from {} via {} ({} hop(s), {:.1} ms)",
            describe(&item.payload),
            item.origin,
            item.from,
            item.hops,
            item.latency_us as f64 / 1e3
        );
    });
    let resolver = Arc::new(if a.directory.len() == 1 {
        Resolver::directory(a.directory[0].clone())
    } else {
        Resolver::cluster(a.directory.clone())
    });
    let d = Disseminator::bind(
        &a.user,
        a.zone,
        Bind::Own(&a.listen),
        P2pConfig::default(),
        cfg,
        resolver,
        on_item,
    )
    .await?;
    let local = d.peer().local_addr();
    let advertise = match &a.advertise {
        Some(x) => x.clone(),
        None if !local.ip().is_unspecified() => local.to_string(),
        None => {
            let ip = local_ip_towards(&a.directory[0])
                .await
                .ok_or_else(|| anyhow::anyhow!("cannot reach directory {}", a.directory[0]))?;
            format!("{ip}:{}", local.port())
        }
    };
    d.peer().advertise(advertise.clone());
    let lease_ms = a.heartbeat.max(1) * 3_000;
    let rec = d.peer().record();
    d.peer()
        .configure_presence(rec.role, rec.capabilities, Some(lease_ms));
    d.subscribe(&subs).await?;
    d.on_undeliverable(Arc::new(|to, _, _| {
        println!("[undeliverable] {to} did not answer (left for the offline layer)")
    }));
    println!(
        "{} in zone {}, subscribed to {:?}, at {advertise} ({:?}, {:?}, fanout {})",
        a.user,
        a.zone,
        subs,
        d.config().forwarding,
        d.config().suppression,
        d.config().fanout
    );

    // Presence lease: refresh it; if the directory forgot us, register again.
    let hb = d.clone();
    let period = Duration::from_secs(a.heartbeat.max(1));
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(period).await;
            if let Ok(false) = hb.peer().heartbeat(None).await {
                let subs = hb.subscriptions();
                let _ = hb.subscribe(&subs).await;
            }
        }
    });

    let mine: Known = Default::default();
    if let Some(n) = a.publish_count {
        let gap = Duration::from_secs_f64(1.0 / a.rate.max(0.01));
        for i in 0..n {
            let item = incident(
                a.zone,
                Uuid::new_v4(),
                1,
                1 + (i % 5) as u8,
                &format!("scripted incident {i}"),
                i,
            );
            let p = d.publish(a.zone, item).await;
            println!(
                "[sent] #{i}: {}/{} first sends ok, {} subscribers, {} hops",
                p.sent_ok, p.targets, p.subscribers, p.hops
            );
            tokio::time::sleep(gap).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        println!("{:?}\n{:?}", d.stats(), d.peer().stats());
        return Ok(());
    }

    let (tx, mut lines) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let help = "commands: incident <sev> <text> | update <k> <sev> <text> | ack <k> | offer <kind> <qty> | subscribe <zone>... | who | stats | quit";
    while let Some(line) = lines.recv().await {
        let words: Vec<&str> = line.split_whitespace().collect();
        let (zone, item) = match words.as_slice() {
            [] => continue,
            ["quit" | "exit"] => break,
            ["stats"] => {
                println!("{:?}\n{:?}", d.stats(), d.peer().stats());
                continue;
            }
            ["who"] => {
                for z in d.subscriptions() {
                    let users = d
                        .peer()
                        .query_peers(None, Some(sub_tag(z)), None)
                        .await
                        .map(|r| r.into_iter().map(|r| r.user_id).collect::<Vec<_>>());
                    println!("zone {z}: {users:?}");
                }
                continue;
            }
            ["subscribe", zones @ ..] => {
                let zones: Vec<ZoneId> = zones.iter().filter_map(|z| z.parse().ok()).collect();
                match d.subscribe(&zones).await {
                    Ok(()) => println!("subscribed to {zones:?}"),
                    Err(e) => println!("subscribe failed: {e}"),
                }
                continue;
            }
            ["incident", sev, rest @ ..] => {
                let id = Uuid::new_v4();
                let n = {
                    let mut m = mine.lock().unwrap();
                    m.push((id, a.zone, a.user.clone(), 1));
                    m.len()
                };
                println!("your incident #{n}");
                let sev = sev.parse().unwrap_or(3);
                (a.zone, incident(a.zone, id, 1, sev, &rest.join(" "), 0))
            }
            ["update", k, sev, rest @ ..] => {
                let Some((id, zone, v)) = k.parse::<usize>().ok().and_then(|k| {
                    let mut m = mine.lock().unwrap();
                    let e = m.get_mut(k.checked_sub(1)?)?;
                    e.3 += 1;
                    Some((e.0, e.1, e.3))
                }) else {
                    println!("no incident #{k} of yours");
                    continue;
                };
                let sev = sev.parse().unwrap_or(3);
                (zone, incident(zone, id, v, sev, &rest.join(" "), 0))
            }
            ["ack", k] => {
                let Some((id, zone, owner, v)) = k
                    .parse::<usize>()
                    .ok()
                    .and_then(|k| received.lock().unwrap().get(k.checked_sub(1)?).cloned())
                else {
                    println!("no received incident #{k}");
                    continue;
                };
                let p = d.ack_incident(id, zone, &owner, v).await;
                println!(
                    "[ack] to {owner} and zone {zone}: {}/{} sends ok",
                    p.sent_ok, p.targets
                );
                continue;
            }
            ["offer", kind, qty] => (
                a.zone,
                PeerPayload::ResourceOffer {
                    resource_id: Uuid::new_v4(),
                    kind: kind.to_string(),
                    quantity: qty.parse().unwrap_or(1),
                    zone: a.zone,
                    expires_at_ms: common::unix_ms() + 600_000,
                    version: 1,
                },
            ),
            _ => {
                println!("{help}");
                continue;
            }
        };
        let p = d.publish(zone, item).await;
        println!(
            "[sent] to zone {zone}: {}/{} first sends ok, {} subscribers, {} hops",
            p.sent_ok, p.targets, p.subscribers, p.hops
        );
    }
    Ok(())
}

fn incident(zone: ZoneId, id: Uuid, version: u64, severity: u8, text: &str, i: u32) -> PeerPayload {
    PeerPayload::IncidentSummary {
        incident_id: id,
        category: Category::ALL[i as usize % Category::ALL.len()],
        zone,
        severity,
        version,
        summary: text.to_string(),
    }
}

/// The local address this machine uses to reach `remote` (no packet is sent).
async fn local_ip_towards(remote: &str) -> Option<std::net::IpAddr> {
    let s = tokio::net::UdpSocket::bind("0.0.0.0:0").await.ok()?;
    s.connect(remote).await.ok()?;
    Some(s.local_addr().ok()?.ip())
}
