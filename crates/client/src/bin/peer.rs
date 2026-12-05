//! Phase 2 demo: direct P2P exchange between campus users (docs/p2p.md,
//! "Demo").
//!
//! ```text
//! # the stand-in directory (until the replicated Discovery Service replaces it)
//! peer directory --listen 0.0.0.0:7400
//! # one user per terminal / PC
//! peer run --user alice --zone 2 --listen 0.0.0.0:7501 --directory 192.168.1.5:7400
//! peer run --user bob   --zone 2 --listen 0.0.0.0:7502 --directory 192.168.1.5:7400
//! ```
//! Then type at a user's prompt:
//! ```text
//! send bob the east stairwell is blocked
//! incident bob 4 smoke on floor 2 of lab B
//! offer bob first-aid-kit 3
//! lookup bob
//! stats
//! ```
//! Received messages are printed with their one-way latency. `--send-to bob
//! --count 100 --rate 10` sends a scripted stream instead of reading stdin.

use clap::{Parser, Subcommand};
use client::p2p::directory::{DirectoryServer, Resolver};
use client::p2p::*;
use common::peer::{Envelope, PeerPayload};
use common::Category;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the stand-in directory (Register / Lookup / Forward).
    Directory {
        #[arg(long, default_value = "0.0.0.0:7400")]
        listen: String,
        /// Also relay peer messages the sender could not deliver (P6).
        #[arg(long)]
        forward: bool,
    },
    /// Run one campus user.
    Run(RunArgs),
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long)]
    user: String,
    #[arg(long, default_value_t = 1)]
    zone: u32,
    #[arg(long, default_value = "0.0.0.0:0")]
    listen: String,
    /// Address other peers use; default: this machine's address towards the
    /// directory, with the listening port.
    #[arg(long)]
    advertise: Option<String>,
    #[arg(long)]
    directory: String,
    #[arg(long, value_enum, default_value_t = Transport::Datagram)]
    transport: Transport,
    #[arg(long, value_enum, default_value_t = Sessions::Cached)]
    sessions: Sessions,
    #[arg(long, value_enum, default_value_t = AckMode::PerMessage)]
    ack: AckMode,
    #[arg(long, value_enum, default_value_t = Resolve::Invalidate)]
    resolve: Resolve,
    #[arg(long, value_enum, default_value_t = Fallback::None)]
    fallback: Fallback,
    /// Scripted mode: send `--count` incident summaries to this user.
    #[arg(long)]
    send_to: Option<String>,
    #[arg(long, default_value_t = 20)]
    count: u32,
    #[arg(long, default_value_t = 5.0)]
    rate: f64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Args::parse().cmd {
        Cmd::Directory { listen, forward } => {
            let d = DirectoryServer::start(&listen, forward).await?;
            println!("directory on {} (forwarding: {forward})", d.addr);
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let c = &d.counters;
                println!(
                    "users {}  lookups {}  registrations {}  forwarded {}",
                    d.records().len(),
                    c.lookups.load(std::sync::atomic::Ordering::Relaxed),
                    c.registrations.load(std::sync::atomic::Ordering::Relaxed),
                    c.forwarded.load(std::sync::atomic::Ordering::Relaxed),
                );
            }
        }
        Cmd::Run(a) => run(a).await,
    }
}

/// The local address this machine uses to reach `remote` (no packet is sent).
async fn local_ip_towards(remote: &str) -> Option<std::net::IpAddr> {
    let s = tokio::net::UdpSocket::bind("0.0.0.0:0").await.ok()?;
    s.connect(remote).await.ok()?;
    Some(s.local_addr().ok()?.ip())
}

fn describe(p: &PeerPayload) -> String {
    match p {
        PeerPayload::Note { text } => text.clone(),
        PeerPayload::CatchUp { zone, window_ms } => {
            format!("CATCH-UP request for zone {zone}, last {window_ms} ms")
        }
        PeerPayload::IncidentSummary {
            severity,
            category,
            zone,
            summary,
            ..
        } => format!("INCIDENT {category:?} sev {severity} zone {zone}: {summary}"),
        PeerPayload::ResourceOffer { kind, quantity, zone, .. } => {
            format!("OFFER {quantity} × {kind} in zone {zone}")
        }
        PeerPayload::AssignmentUpdate {
            assignee,
            resource_id,
            ..
        } => format!("ASSIGNMENT {resource_id} → {assignee}"),
        PeerPayload::IncidentAck {
            incident_id, by, ..
        } => format!("ACK {incident_id} by {by}"),
        PeerPayload::Rumor {
            origin, hops, item, ..
        } => format!("{} (from {origin}, {hops} hops)", describe(item)),
    }
}

async fn run(a: RunArgs) -> anyhow::Result<()> {
    let cfg = P2pConfig {
        transport: a.transport,
        sessions: a.sessions,
        ack: a.ack,
        resolve: a.resolve,
        fallback: a.fallback,
        ..Default::default()
    };
    let handler: Handler = Arc::new(|env: &Envelope, us| {
        println!(
            "[recv] from {} ({:.1} ms): {}",
            env.from,
            us as f64 / 1e3,
            describe(&env.payload)
        );
    });
    let resolver = Arc::new(Resolver::directory(a.directory.clone()));
    let peer = Peer::bind(&a.user, a.zone, Bind::Own(&a.listen), cfg, resolver.clone(), handler).await?;
    let port = peer.local_addr().port();
    let advertise = match a.advertise {
        Some(x) => x,
        None if !peer.local_addr().ip().is_unspecified() => peer.local_addr().to_string(),
        None => {
            let ip = local_ip_towards(&a.directory)
                .await
                .ok_or_else(|| anyhow::anyhow!("cannot reach directory {}", a.directory))?;
            format!("{ip}:{port}")
        }
    };
    peer.advertise(advertise.clone());
    peer.register().await?;
    println!(
        "{} (zone {}) listening on {}, registered as {advertise}",
        a.user,
        a.zone,
        peer.local_addr()
    );

    if let Some(to) = a.send_to {
        let gap = Duration::from_secs_f64(1.0 / a.rate.max(0.01));
        for i in 0..a.count {
            let payload = PeerPayload::IncidentSummary {
                incident_id: Uuid::new_v4(),
                category: Category::ALL[i as usize % 6],
                zone: a.zone,
                severity: 1 + (i % 5) as u8,
                version: 1,
                summary: format!("scripted update {i}"),
            };
            match peer.send(&to, payload).await {
                Ok(d) => println!(
                    "[sent] #{i} to {to}: acked in {:.1} ms, {} attempt(s)",
                    d.elapsed.as_secs_f64() * 1e3,
                    d.attempts
                ),
                Err(e) => println!("[fail] #{i} to {to}: {e}"),
            }
            tokio::time::sleep(gap).await;
        }
        println!("{:?}", peer.stats());
        return Ok(());
    }

    // Stdin is read on a plain thread (the workspace's tokio has no io-std).
    let (tx, mut lines) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    while let Some(line) = lines.recv().await {
        let words: Vec<&str> = line.split_whitespace().collect();
        let payload = match words.as_slice() {
            [] => continue,
            ["quit" | "exit"] => break,
            ["stats"] => {
                println!("{:?}", peer.stats());
                continue;
            }
            ["lookup", user] => {
                println!("{:?}", resolver.lookup(user).await);
                continue;
            }
            ["send", _, rest @ ..] => PeerPayload::Note { text: rest.join(" ") },
            ["incident", _, sev, rest @ ..] => PeerPayload::IncidentSummary {
                incident_id: Uuid::new_v4(),
                category: Category::Fire,
                zone: a.zone,
                severity: sev.parse().unwrap_or(3),
                version: 1,
                summary: rest.join(" "),
            },
            ["offer", _, kind, qty] => PeerPayload::ResourceOffer {
                resource_id: Uuid::new_v4(),
                kind: kind.to_string(),
                quantity: qty.parse().unwrap_or(1),
                zone: a.zone,
                expires_at_ms: common::unix_ms() + 600_000,
                version: 1,
            },
            _ => {
                println!("commands: send <user> <text> | incident <user> <severity> <text> | offer <user> <kind> <qty> | lookup <user> | stats | quit");
                continue;
            }
        };
        let to = words[1];
        match peer.send(to, payload).await {
            Ok(d) => println!(
                "[sent] to {to}: acked in {:.1} ms, {} attempt(s)",
                d.elapsed.as_secs_f64() * 1e3,
                d.attempts
            ),
            Err(e) => println!("[fail] to {to}: {e}"),
        }
    }
    Ok(())
}
